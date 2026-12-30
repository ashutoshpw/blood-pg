"""Private bounded socketpair smoke for the Linux int4 process entry."""

from __future__ import annotations

import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import tempfile
import time


MAX_BACKEND_FRAME = 1_048_576
TERMINATE = b"X\x00\x00\x00\x04"


def frontend_query(sql: str) -> bytes:
    payload = sql.encode("utf-8") + b"\0"
    return b"Q" + struct.pack("!I", len(payload) + 4) + payload


def startup() -> bytes:
    parameters = (
        b"user\0synthetic-user\0"
        b"database\0postgres\0"
        b"client_encoding\0UTF8\0"
        b"options\0-c TimeZone=UTC -c DateStyle=ISO,MDY\0\0"
    )
    body = struct.pack("!I", 196608) + parameters
    return struct.pack("!I", len(body) + 4) + body


def read_exact(peer: socket.socket, length: int) -> bytes:
    result = bytearray()
    while len(result) < length:
        part = peer.recv(length - len(result))
        if not part:
            raise AssertionError(f"peer closed after {len(result)} of {length} bytes")
        result.extend(part)
    return bytes(result)


def read_until_ready(peer: socket.socket) -> list[tuple[bytes, bytes]]:
    frames: list[tuple[bytes, bytes]] = []
    total = 0
    while True:
        tag = read_exact(peer, 1)
        length = struct.unpack("!I", read_exact(peer, 4))[0]
        if length < 4 or length > MAX_BACKEND_FRAME:
            raise AssertionError(f"invalid backend frame length {length}")
        body = read_exact(peer, length - 4)
        total += length + 1
        if total > MAX_BACKEND_FRAME:
            raise AssertionError("backend response exceeded the smoke bound")
        frames.append((tag, body))
        if tag == b"Z":
            if len(body) != 1:
                raise AssertionError(f"invalid ReadyForQuery body {body!r}")
            return frames


def wait_until_fragment_is_consumed(fd: int, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        readable, _, _ = select.select([fd], [], [], 0.01)
        if not readable:
            return
    raise AssertionError("Blood did not consume the partial startup bytes")


def expect_ready(frames: list[tuple[bytes, bytes]], status: bytes) -> None:
    if not frames or frames[-1] != (b"Z", status):
        raise AssertionError(f"expected ReadyForQuery {status!r}, got {frames!r}")


def expect_command(
    frames: list[tuple[bytes, bytes]], command: bytes, status: bytes
) -> None:
    expect_ready(frames, status)
    commands = [body[:-1] for tag, body in frames if tag == b"C" and body.endswith(b"\0")]
    if commands != [command]:
        raise AssertionError(f"expected command tag {command!r}, got {commands!r}")


def data_rows(frames: list[tuple[bytes, bytes]]) -> list[list[bytes | None]]:
    rows = []
    for tag, body in frames:
        if tag != b"D":
            continue
        if len(body) < 2:
            raise AssertionError("truncated DataRow")
        count = struct.unpack("!H", body[:2])[0]
        offset = 2
        row: list[bytes | None] = []
        for _ in range(count):
            if offset + 4 > len(body):
                raise AssertionError("truncated DataRow field length")
            length = struct.unpack("!I", body[offset : offset + 4])[0]
            offset += 4
            if length == 0xFFFFFFFF:
                row.append(None)
                continue
            if length > len(body) - offset:
                raise AssertionError("truncated DataRow field")
            row.append(body[offset : offset + length])
            offset += length
        if offset != len(body):
            raise AssertionError("DataRow had trailing bytes")
        rows.append(row)
    return rows


def start_probe(
    probe: Path, mode: str, root: Path
) -> tuple[socket.socket, subprocess.Popen[bytes], int]:
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    monitor_fd = os.dup(server.fileno())
    child = subprocess.Popen(
        [str(probe), mode, str(root)],
        stdin=server,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    server.close()
    client.settimeout(3.0)
    return client, child, monitor_fd


def fragmented_startup(client: socket.socket, monitor_fd: int) -> None:
    packet = startup()
    cuts = (1, 4, 9, len(packet))
    start = 0
    for end in cuts:
        client.sendall(packet[start:end])
        wait_until_fragment_is_consumed(monitor_fd)
        start = end
    frames = read_until_ready(client)
    expect_ready(frames, b"I")
    if not frames or frames[0] != (b"R", b"\0\0\0\0"):
        raise AssertionError(f"startup did not begin with synthetic AuthenticationOk: {frames!r}")


def query(
    client: socket.socket,
    child: subprocess.Popen[bytes],
    sql: str,
) -> list[tuple[bytes, bytes]]:
    client.sendall(frontend_query(sql))
    frames = read_until_ready(client)
    if child.poll() is not None:
        raise AssertionError(f"Blood exited before the connection was closed for {sql!r}")
    return frames


def terminate_cleanly(
    client: socket.socket, child: subprocess.Popen[bytes]
) -> None:
    client.sendall(TERMINATE)
    client.shutdown(socket.SHUT_WR)
    if client.recv(1) != b"":
        raise AssertionError("Blood returned bytes after Terminate")
    stdout, stderr = child.communicate(timeout=5)
    if child.returncode != 0 or stdout or stderr:
        raise AssertionError(
            f"Blood exit after Terminate: code={child.returncode}, stdout={stdout!r}, stderr={stderr!r}"
        )


def run_process(probe: Path, mode: str, root: Path, *, first: bool) -> None:
    client, child, monitor_fd = start_probe(probe, mode, root)
    try:
        if first:
            fragmented_startup(client, monitor_fd)
            os.close(monitor_fd)
            monitor_fd = -1
        else:
            os.close(monitor_fd)
            monitor_fd = -1
            client.sendall(startup())
            expect_ready(read_until_ready(client), b"I")

        if first:
            expect_command(query(client, child, "CREATE TABLE items (id int4, value int4)"), b"CREATE TABLE", b"I")
            expect_command(query(client, child, "INSERT INTO items (id, value) VALUES (7, 70)"), b"INSERT 0 1", b"I")
            expect_command(query(client, child, "BEGIN"), b"BEGIN", b"T")
            expect_command(query(client, child, "UPDATE items SET value = 99 WHERE id = 7"), b"UPDATE 1", b"T")

            failed = query(client, child, "SELECT * FROM absent_items")
            expect_ready(failed, b"E")
            if not any(tag == b"E" for tag, _ in failed):
                raise AssertionError(f"missing-relation query had no ErrorResponse: {failed!r}")

            expect_command(query(client, child, "ROLLBACK"), b"ROLLBACK", b"I")
            rolled_back = query(client, child, "SELECT * FROM items")
            expect_ready(rolled_back, b"I")
            if data_rows(rolled_back) != [[b"7", b"70"]]:
                raise AssertionError(f"rollback did not restore the committed row: {rolled_back!r}")

            expect_command(query(client, child, "BEGIN"), b"BEGIN", b"T")
            expect_command(query(client, child, "UPDATE items SET value = 99 WHERE id = 7"), b"UPDATE 1", b"T")
            committed = query(client, child, "COMMIT")
            expect_command(committed, b"COMMIT", b"I")
        else:
            reopened = query(client, child, "SELECT * FROM items")
            expect_ready(reopened, b"I")
            if data_rows(reopened) != [[b"7", b"99"]]:
                raise AssertionError(f"restart did not read the acknowledged commit: {reopened!r}")

        terminate_cleanly(client, child)
    finally:
        if monitor_fd >= 0:
            os.close(monitor_fd)
        client.close()
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=5)


def main(probe: Path) -> None:
    if sys.platform != "linux":
        raise SystemExit("linux socket smoke requires Linux")
    probe = probe.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-socket-") as temporary:
        root = Path(temporary).resolve(strict=True)
        if root.stat().st_mode & 0o777 != 0o700:
            raise AssertionError(f"temporary root is not private: {oct(root.stat().st_mode & 0o777)}")
        run_process(probe, "fresh", root, first=True)
        run_process(probe, "reopen", root, first=False)
    print("interactive Linux socket passed: fragmented startup, per-query replies, rollback/error, acknowledged commit, restart read")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 tests/int4/linux_socket_check.py ABSOLUTE_PROBE")
    main(Path(sys.argv[1]))
