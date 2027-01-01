"""Exact-wire tests for the two-peer nonblocking BloodPG transport slice."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import select
import socket
import struct
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
ORACLE = HERE.parent / "oracle"
sys.path.insert(0, str(HERE))
from check import frame, reference

QUERY_COUNT = 1024
SERVER_SEND_BUFFER = 1024
PROCESS_LIMIT_SECONDS = 8.0
CLIENT_LIMIT_SECONDS = 8.0
TERMINATE = frame(b"X", b"")
READY = frame(b"Z", b"I")


def startup_packet() -> bytes:
    body = (
        struct.pack("!I", 196608)
        + b"user\0synthetic-user\0"
        + b"database\0postgres\0"
        + b"client_encoding\0UTF8\0"
        + b"options\0-c TimeZone=UTC -c DateStyle=ISO,MDY\0\0"
    )
    return struct.pack("!I", len(body) + 4) + body


def startup_reply() -> bytes:
    parameters = (
        (b"server_version", b"18.6"),
        (b"server_encoding", b"UTF8"),
        (b"client_encoding", b"UTF8"),
        (b"DateStyle", b"ISO, MDY"),
        (b"TimeZone", b"UTC"),
    )
    return (
        frame(b"R", bytes(4))
        + b"".join(frame(b"S", name + b"\0" + value + b"\0") for name, value in parameters)
        + READY
    )


def query_packet(sql: bytes = b"SELECT 42") -> bytes:
    return frame(b"Q", sql + b"\0")


def select_42_reply() -> bytes:
    fixtures = json.loads((ORACLE / "fixtures.json").read_text(encoding="utf-8"))
    matches = [case for case in fixtures["cases"] if case.get("sql") == "SELECT 42"]
    if len(matches) != 1:
        raise AssertionError(f"expected one SELECT 42 fixture, found {len(matches)}")
    return b"".join(reference(raw) for raw in matches[0]["expected"]["raw_backend_frames"])


def wait_readable(sock: socket.socket, deadline: float, label: str) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not select.select([sock], [], [], remaining)[0]:
        raise TimeoutError(f"deadline waiting for {label}")


def receive_exact(sock: socket.socket, count: int, deadline: float, label: str) -> bytes:
    result = bytearray()
    while len(result) < count:
        wait_readable(sock, deadline, label)
        chunk = sock.recv(count - len(result))
        if not chunk:
            raise AssertionError(f"EOF after {len(result)} of {count} bytes from {label}")
        result.extend(chunk)
    return bytes(result)


def require_eof(sock: socket.socket, deadline: float, label: str) -> None:
    wait_readable(sock, deadline, f"EOF from {label}")
    extra = sock.recv(1)
    if extra:
        raise AssertionError(f"unexpected trailing bytes from {label}: {extra.hex()}")


class RunningProbe:
    def __init__(self, executable: Path, send_buffer: int = SERVER_SEND_BUFFER) -> None:
        self.a_client, self.a_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, self.b_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.stdout_seen = bytearray()
        self.a_child.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, send_buffer)
        for child in (self.a_child, self.b_child):
            child.setblocking(False)
            if child.getblocking():
                raise AssertionError("inherited server socket must be nonblocking")
        if self.a_child.fileno() == self.b_child.fileno():
            raise AssertionError("server socket descriptors must be distinct")
        for client in (self.a_client, self.b_client):
            client.settimeout(CLIENT_LIMIT_SECONDS)
        inherited = (self.a_child.fileno(), self.b_child.fileno())
        self.process = subprocess.Popen(
            [str(executable), *(str(fd) for fd in inherited)],
            pass_fds=inherited,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.a_child.close()
        self.b_child.close()

    def wait_marker(self, marker: bytes, deadline: float, label: str) -> None:
        fd = self.process.stdout.fileno()
        while marker not in self.stdout_seen:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
                raise TimeoutError(f"deadline waiting for Blood marker {label}")
            chunk = os.read(fd, 4096)
            if not chunk:
                raise AssertionError(f"Blood exited before marker {label}: {bytes(self.stdout_seen)!r}")
            self.stdout_seen.extend(chunk)

    def finish(self, deadline: float) -> dict[str, int]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("deadline expired before Blood process cleanup")
        stdout, stderr = self.process.communicate(timeout=remaining)
        output = bytes(self.stdout_seen) + (stdout or b"")
        if self.process.returncode != 0:
            raise AssertionError(f"Blood exited {self.process.returncode}: stdout={output!r}, stderr={stderr!r}")
        if stderr:
            raise AssertionError(f"unexpected Blood stderr: {stderr!r}")
        match = re.search(
            rb"MUX_OK partial_sends=(\d+) send_would_block=(\d+) eof=(\d+) "
            rb"disconnects=(\d+) startup_partial=(\d+) query_partial=(\d+) "
            rb"truncated=(\d+) pending_disconnects=(\d+) pending_overflows=(\d+) "
            rb"closed=(\d+)\n",
            output,
        )
        if not match:
            raise AssertionError(f"missing final Blood report: {output!r}")
        names = (
            "partial_sends",
            "send_would_block",
            "eof",
            "disconnects",
            "startup_partial",
            "query_partial",
            "truncated",
            "pending_disconnects",
            "pending_overflows",
            "closed",
        )
        return dict(zip(names, map(int, match.groups()), strict=True))

    def close(self) -> None:
        for sock in (self.a_client, self.b_client, self.a_child, self.b_child):
            try:
                sock.close()
            except OSError:
                pass
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=2)


def startup_fragment_does_not_block_peer(executable: Path, query_reply: bytes) -> None:
    probe = RunningProbe(executable)
    deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
    try:
        startup = startup_packet()
        split = len(startup) // 2
        probe.a_client.sendall(startup[:split])
        probe.wait_marker(b"MUX_NEED_MORE token=1 phase=startup\n", deadline, "A startup NeedMore")

        probe.b_client.sendall(startup + query_packet() + TERMINATE)
        probe.b_client.shutdown(socket.SHUT_WR)
        expected_b = startup_reply() + query_reply
        if receive_exact(probe.b_client, len(expected_b), deadline, "B startup and SELECT") != expected_b:
            raise AssertionError("B startup or SELECT 42 wire bytes differ")
        require_eof(probe.b_client, deadline, "B after Terminate")

        # A is still missing half of StartupMessage until after B's full reply and EOF.
        probe.a_client.sendall(startup[split:] + query_packet() + TERMINATE)
        probe.a_client.shutdown(socket.SHUT_WR)
        expected_a = startup_reply() + query_reply
        if receive_exact(probe.a_client, len(expected_a), deadline, "A startup and SELECT") != expected_a:
            raise AssertionError("A startup or SELECT 42 wire bytes differ")
        require_eof(probe.a_client, deadline, "A after Terminate")

        stats = probe.finish(deadline)
        if stats["startup_partial"] < 1 or stats["closed"] != 2:
            raise AssertionError(f"missing startup fragment or cleanup evidence: {stats}")
        print(f"startup fragment with B progress: {stats}")
    finally:
        probe.close()


def query_fragment_does_not_block_peer(executable: Path, query_reply: bytes) -> None:
    probe = RunningProbe(executable)
    deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
    try:
        startup = startup_packet()
        for peer, label in ((probe.a_client, "A"), (probe.b_client, "B")):
            peer.sendall(startup)
            if receive_exact(peer, len(startup_reply()), deadline, f"{label} startup") != startup_reply():
                raise AssertionError(f"{label} startup wire bytes differ")

        query = query_packet()
        split = 3
        probe.a_client.sendall(query[:split])
        probe.wait_marker(b"MUX_NEED_MORE token=1 phase=query\n", deadline, "A query NeedMore")

        probe.b_client.sendall(query + TERMINATE)
        probe.b_client.shutdown(socket.SHUT_WR)
        if receive_exact(probe.b_client, len(query_reply), deadline, "B SELECT") != query_reply:
            raise AssertionError("B SELECT 42 wire bytes differ")
        require_eof(probe.b_client, deadline, "B after Terminate")

        probe.a_client.sendall(query[split:] + TERMINATE)
        probe.a_client.shutdown(socket.SHUT_WR)
        if receive_exact(probe.a_client, len(query_reply), deadline, "A SELECT") != query_reply:
            raise AssertionError("A SELECT 42 wire bytes differ")
        require_eof(probe.a_client, deadline, "A after Terminate")

        stats = probe.finish(deadline)
        if stats["query_partial"] < 1 or stats["closed"] != 2:
            raise AssertionError(f"missing query fragment or cleanup evidence: {stats}")
        print(f"query fragment with B progress: {stats}")
    finally:
        probe.close()


def blocked_peer_does_not_block_peer(executable: Path, query_reply: bytes) -> None:
    probe = RunningProbe(executable, send_buffer=SERVER_SEND_BUFFER)
    deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
    try:
        startup = startup_packet()
        for peer, label in ((probe.a_client, "A"), (probe.b_client, "B")):
            peer.sendall(startup)
            if receive_exact(peer, len(startup_reply()), deadline, f"{label} startup") != startup_reply():
                raise AssertionError(f"{label} startup wire bytes differ")

        probe.a_client.sendall(query_packet() * QUERY_COUNT)
        probe.wait_marker(b"MUX_BLOCKED token=1\n", deadline, "A output WouldBlock")

        # B is verified while A's completed replies are still undrained.
        probe.b_client.sendall(query_packet() + TERMINATE)
        probe.b_client.shutdown(socket.SHUT_WR)
        if receive_exact(probe.b_client, len(query_reply), deadline, "B during A backpressure") != query_reply:
            raise AssertionError("B did not complete with exact SELECT 42 bytes during A backpressure")
        require_eof(probe.b_client, deadline, "B after Terminate")

        expected_a = query_reply * QUERY_COUNT
        if receive_exact(probe.a_client, len(expected_a), deadline, "A backpressured SELECTs") != expected_a:
            raise AssertionError("A backpressured SELECT 42 wire bytes differ")
        probe.a_client.sendall(TERMINATE)
        probe.a_client.shutdown(socket.SHUT_WR)
        require_eof(probe.a_client, deadline, "A after Terminate")

        stats = probe.finish(deadline)
        if stats["send_would_block"] < 1 or stats["closed"] != 2:
            raise AssertionError(f"missing backpressure or cleanup evidence: {stats}")
        print(f"backpressure with B progress: {stats}")
    finally:
        probe.close()


def eof_cleanup_keeps_peer_progress(executable: Path, query_reply: bytes) -> None:
    probe = RunningProbe(executable)
    deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
    try:
        startup = startup_packet()
        split = len(startup) // 2
        probe.a_client.sendall(startup[:split])
        probe.wait_marker(b"MUX_NEED_MORE token=1 phase=startup\n", deadline, "A startup before disconnect")
        probe.a_client.close()

        probe.b_client.sendall(startup + query_packet() + TERMINATE)
        probe.b_client.shutdown(socket.SHUT_WR)
        expected_b = startup_reply() + query_reply
        if receive_exact(probe.b_client, len(expected_b), deadline, "B after A disconnect") != expected_b:
            raise AssertionError("B wire bytes differ after A disconnect")
        require_eof(probe.b_client, deadline, "B after Terminate")

        stats = probe.finish(deadline)
        if stats["eof"] < 1 or stats["truncated"] < 1 or stats["closed"] != 2:
            raise AssertionError(f"missing EOF/truncated cleanup evidence: {stats}")
        print(f"EOF disconnect with B progress: {stats}")
    finally:
        probe.close()


def eof_after_complete_query_drains_reply(executable: Path, query_reply: bytes) -> None:
    probe = RunningProbe(executable)
    deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
    try:
        startup = startup_packet()
        for peer, label in ((probe.a_client, "A"), (probe.b_client, "B")):
            peer.sendall(startup)
            if receive_exact(peer, len(startup_reply()), deadline, f"{label} startup") != startup_reply():
                raise AssertionError(f"{label} startup wire bytes differ")

        eof_queries = 32
        probe.a_client.sendall(query_packet() * eof_queries)
        probe.a_client.shutdown(socket.SHUT_WR)
        probe.b_client.sendall(query_packet() + TERMINATE)
        probe.b_client.shutdown(socket.SHUT_WR)

        expected_a = query_reply * eof_queries
        if receive_exact(probe.a_client, len(expected_a), deadline, "A SELECTs before EOF close") != expected_a:
            raise AssertionError("A's complete requests were not drained before EOF cleanup")
        require_eof(probe.a_client, deadline, "A after write-side EOF")
        if receive_exact(probe.b_client, len(query_reply), deadline, "B during A EOF cleanup") != query_reply:
            raise AssertionError("B SELECT 42 wire bytes differ during A EOF cleanup")
        require_eof(probe.b_client, deadline, "B after Terminate")

        stats = probe.finish(deadline)
        if stats["eof"] < 1 or stats["closed"] != 2:
            raise AssertionError(f"missing complete-request EOF cleanup evidence: {stats}")
        print(f"complete query drains before EOF cleanup: {stats}")
    finally:
        probe.close()


def main(executable: Path) -> None:
    query_reply = select_42_reply()
    startup_fragment_does_not_block_peer(executable, query_reply)
    query_fragment_does_not_block_peer(executable, query_reply)
    blocked_peer_does_not_block_peer(executable, query_reply)
    eof_cleanup_keeps_peer_progress(executable, query_reply)
    eof_after_complete_query_drains_reply(executable, query_reply)
    print(
        "multiplex transport passed: exact startup and SELECT 42 bytes on both peers; "
        "B progressed past A startup/query fragments and A output backpressure; EOF and Terminate cleaned up"
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(strict=True))
