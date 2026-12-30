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
NO_REPLY_WINDOW = 0.05
TERMINATE = b"X\x00\x00\x00\x04"
BackendFrame = tuple[bytes, bytes]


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


def startup_response() -> list[BackendFrame]:
    parameters = (
        (b"server_version", b"18.6"),
        (b"server_encoding", b"UTF8"),
        (b"client_encoding", b"UTF8"),
        (b"DateStyle", b"ISO, MDY"),
        (b"TimeZone", b"UTC"),
    )
    return [
        (b"R", b"\0\0\0\0"),
        *[(b"S", name + b"\0" + value + b"\0") for name, value in parameters],
        (b"Z", b"I"),
    ]


def command_response(command: bytes, status: bytes) -> list[BackendFrame]:
    return [(b"C", command + b"\0"), (b"Z", status)]


def pair_row_description() -> BackendFrame:
    body = bytearray(struct.pack("!H", 2))
    for name, attribute in ((b"id", 1), (b"value", 2)):
        body.extend(name + b"\0")
        body.extend(struct.pack("!IhIhIh", 16_384, attribute, 23, 4, 0xFFFFFFFF, 0))
    return b"T", bytes(body)


def pair_data_row(first: bytes, second: bytes) -> BackendFrame:
    body = bytearray(struct.pack("!H", 2))
    for value in (first, second):
        body.extend(struct.pack("!I", len(value)))
        body.extend(value)
    return b"D", bytes(body)


def select_response(first: bytes, second: bytes, status: bytes) -> list[BackendFrame]:
    return [
        pair_row_description(),
        pair_data_row(first, second),
        (b"C", b"SELECT 1\0"),
        (b"Z", status),
    ]


def missing_relation_response(name: bytes, position: int, status: bytes) -> list[BackendFrame]:
    message = b'relation "' + name + b'" does not exist'
    error_body = (
        b"SERROR\0VERROR\0C42P01\0M"
        + message
        + b"\0P"
        + str(position).encode("ascii")
        + b"\0\0"
    )
    return [(b"E", error_body), (b"Z", status)]


def read_exact(peer: socket.socket, length: int) -> bytes:
    result = bytearray()
    while len(result) < length:
        part = peer.recv(length - len(result))
        if not part:
            raise AssertionError(f"peer closed after {len(result)} of {length} bytes")
        result.extend(part)
    return bytes(result)


def read_until_ready(peer: socket.socket) -> list[BackendFrame]:
    frames: list[BackendFrame] = []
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


def show_frames(frames: list[BackendFrame]) -> str:
    return "[" + ", ".join(f"{tag!r}:{body.hex()}" for tag, body in frames) + "]"


def expect_frames(label: str, actual: list[BackendFrame], expected: list[BackendFrame]) -> None:
    if actual != expected:
        raise AssertionError(
            f"{label}: expected {show_frames(expected)}, got {show_frames(actual)}"
        )


def expect_mismatch_rejected(
    label: str, actual: list[BackendFrame], expected: list[BackendFrame]
) -> None:
    try:
        expect_frames(label, actual, expected)
    except AssertionError:
        return
    raise AssertionError(f"negative control was accepted: {label}")


def negative_controls() -> int:
    commit = command_response(b"COMMIT", b"I")
    contradictory_commit = [
        missing_relation_response(b"wrong", 15, b"E")[0],
        *commit,
    ]
    expect_mismatch_rejected("ErrorResponse followed by COMMIT", contradictory_commit, commit)

    selected = select_response(b"7", b"70", b"I")
    expect_mismatch_rejected("SELECT without RowDescription", selected[1:], selected)
    wrong_select_tag = [*selected[:-2], (b"C", b"UPDATE 1\0"), selected[-1]]
    expect_mismatch_rejected("SELECT with UPDATE tag", wrong_select_tag, selected)

    missing = missing_relation_response(b"absent_items", 15, b"E")
    wrong_sqlstate = [
        (b"E", missing[0][1].replace(b"C42P01\0", b"C42601\0")),
        missing[1],
    ]
    expect_mismatch_rejected("missing relation with wrong SQLSTATE", wrong_sqlstate, missing)
    return 4


def wait_until_bytes_consumed(fd: int, label: str, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        readable, _, _ = select.select([fd], [], [], 0.01)
        if not readable:
            return
    raise AssertionError(f"Blood did not consume the {label} prefix")


def expect_no_response(peer: socket.socket, child: subprocess.Popen[bytes], label: str) -> None:
    readable, _, _ = select.select([peer], [], [], NO_REPLY_WINDOW)
    if child.poll() is not None:
        raise AssertionError(f"Blood exited before the {label} frame was complete")
    if readable:
        data = peer.recv(64)
        raise AssertionError(f"Blood replied before the {label} frame was complete: {data.hex()}")


def expect_no_trailing_response(peer: socket.socket, label: str) -> None:
    readable, _, _ = select.select([peer], [], [], NO_REPLY_WINDOW)
    if readable:
        data = peer.recv(64)
        raise AssertionError(f"unexpected trailing bytes after {label}: {data.hex()}")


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
    start = 0
    for end in (1, 4, 9, len(packet)):
        client.sendall(packet[start:end])
        wait_until_bytes_consumed(monitor_fd, "startup")
        start = end
    expect_frames("fragmented startup", read_until_ready(client), startup_response())
    expect_no_trailing_response(client, "startup")


def fragmented_query(
    client: socket.socket,
    child: subprocess.Popen[bytes],
    monitor_fd: int,
    sql: str,
    expected: list[BackendFrame],
) -> list[BackendFrame]:
    packet = frontend_query(sql)
    start = 0
    for end in (1, 4, len(packet)):
        client.sendall(packet[start:end])
        wait_until_bytes_consumed(monitor_fd, "Query")
        if end < len(packet):
            expect_no_response(client, child, "Query")
        start = end
    actual = read_until_ready(client)
    if child.poll() is not None:
        raise AssertionError("Blood exited before the connection was closed")
    expect_frames(f"Query {sql!r}", actual, expected)
    expect_no_trailing_response(client, f"Query {sql!r}")
    return actual


def query(
    client: socket.socket,
    child: subprocess.Popen[bytes],
    sql: str,
    expected: list[BackendFrame],
) -> list[BackendFrame]:
    client.sendall(frontend_query(sql))
    actual = read_until_ready(client)
    if child.poll() is not None:
        raise AssertionError("Blood exited before the connection was closed")
    expect_frames(f"Query {sql!r}", actual, expected)
    expect_no_trailing_response(client, f"Query {sql!r}")
    return actual


def send_fragmented_terminate(
    client: socket.socket,
    child: subprocess.Popen[bytes],
    monitor_fd: int,
) -> None:
    packet = TERMINATE
    start = 0
    for end in (1, 4):
        client.sendall(packet[start:end])
        wait_until_bytes_consumed(monitor_fd, "Terminate")
        expect_no_response(client, child, "Terminate")
        start = end
    client.sendall(packet[start:])


def wait_for_terminate_exit(client: socket.socket, child: subprocess.Popen[bytes]) -> None:
    stdout, stderr = child.communicate(timeout=5)
    if child.returncode != 0 or stdout or stderr:
        raise AssertionError(
            f"Blood exit after Terminate: code={child.returncode}, stdout={stdout!r}, stderr={stderr!r}"
        )
    if client.recv(1) != b"":
        raise AssertionError("Blood returned bytes after Terminate")


def run_process(probe: Path, mode: str, root: Path, *, first: bool) -> None:
    client, child, monitor_fd = start_probe(probe, mode, root)
    try:
        if first:
            fragmented_startup(client, monitor_fd)
        else:
            client.sendall(startup())
            expect_frames("reopen startup", read_until_ready(client), startup_response())
            expect_no_trailing_response(client, "reopen startup")

        if first:
            fragmented_query(
                client,
                child,
                monitor_fd,
                "CREATE TABLE items (id int4, value int4)",
                command_response(b"CREATE TABLE", b"I"),
            )
            query(
                client,
                child,
                "INSERT INTO items (id, value) VALUES (7, 70)",
                command_response(b"INSERT 0 1", b"I"),
            )
            query(client, child, "BEGIN", command_response(b"BEGIN", b"T"))
            query(
                client,
                child,
                "UPDATE items SET value = 99 WHERE id = 7",
                command_response(b"UPDATE 1", b"T"),
            )
            query(
                client,
                child,
                "SELECT * FROM absent_items",
                missing_relation_response(b"absent_items", 15, b"E"),
            )
            query(client, child, "ROLLBACK", command_response(b"ROLLBACK", b"I"))
            query(client, child, "SELECT * FROM items", select_response(b"7", b"70", b"I"))

            query(client, child, "BEGIN", command_response(b"BEGIN", b"T"))
            query(
                client,
                child,
                "UPDATE items SET value = 99 WHERE id = 7",
                command_response(b"UPDATE 1", b"T"),
            )
            query(client, child, "COMMIT", command_response(b"COMMIT", b"I"))
        else:
            query(client, child, "SELECT * FROM items", select_response(b"7", b"99", b"I"))

        send_fragmented_terminate(client, child, monitor_fd)
        os.close(monitor_fd)
        monitor_fd = -1
        wait_for_terminate_exit(client, child)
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
    controls = negative_controls()
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-socket-") as temporary:
        root = Path(temporary).resolve(strict=True)
        if root.stat().st_mode & 0o777 != 0o700:
            raise AssertionError(f"temporary root is not private: {oct(root.stat().st_mode & 0o777)}")
        run_process(probe, "fresh", root, first=True)
        run_process(probe, "reopen", root, first=False)
    print(
        "interactive Linux socket passed: exact startup and SQL frames, fragmented Q/X, "
        f"{controls} rejected response controls, rollback/error, acknowledged commit, restart read"
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 tests/int4/linux_socket_check.py ABSOLUTE_PROBE")
    main(Path(sys.argv[1]))
