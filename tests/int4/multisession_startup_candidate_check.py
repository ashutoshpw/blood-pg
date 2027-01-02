#!/usr/bin/env python3
"""Exercise locked two-peer startup admission on private partial-repair copies."""

from __future__ import annotations

import argparse
import fcntl
import os
from pathlib import Path
import platform
import select
import signal
import socket
import struct
import subprocess
import sys
import time
from typing import Final


REPO_ROOT = Path(__file__).resolve().parents[2]
INT4_DIR = REPO_ROOT / "tests" / "int4"
INTERRUPT_DIR = REPO_ROOT / "tests" / "linux_multisession_interrupt"
PROCESS_LEDGER_DIR = REPO_ROOT / "tests" / "process_ledger"
for directory in (PROCESS_LEDGER_DIR, INT4_DIR, INTERRUPT_DIR):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

import check as interrupt_check  # noqa: E402
import check_linux  # noqa: E402
import linux_socket_check as socket_wire  # noqa: E402
import repair_check  # noqa: E402


CandidateBoundary = interrupt_check.Boundary
POSITIVE_BOUNDARIES: Final = (
    CandidateBoundary.MARKER_SYNCED_REPLY_LOST,
    CandidateBoundary.COMMIT_ACKNOWLEDGED,
)
SQL_SELECT: Final = "SELECT id, value FROM bloodpg_multisession.items ORDER BY id"
EXPECTED_ROWS: Final = ((1, b"10"), (2, b"201"))
EXPECTED_END: Final = 12_472
P_MARKER: Final = b"P"
R_MARKER: Final = b"R"
Q_MARKER: Final = b"Q"
P_GRANT: Final = b"p"
R_GRANT: Final = b"r"
Q_GRANT: Final = b"q"
MAX_EVENT_BYTES: Final = 8
MAX_SOCKET_READ_BYTES: Final = 4096
CANDIDATE_TIMEOUT_SECONDS: Final = 15.0
OUTPUT_TIMEOUT_SECONDS: Final = 5.0


class CandidateCheckError(RuntimeError):
    """The candidate, lock gate, or retained process evidence violated its contract."""


def fail(message: str) -> None:
    raise CandidateCheckError(message)


def expected_select_reply() -> bytes:
    description = bytearray(struct.pack("!H", 2))
    for name, attribute in ((b"id", 1), (b"value", 2)):
        description.extend(name + b"\0")
        description.extend(struct.pack("!IhIhih", 16_400, attribute, 23, 4, -1, 0))
    rows = bytearray()
    for first, second in EXPECTED_ROWS:
        rows.extend(struct.pack("!H", 2))
        for value in (str(first).encode("ascii"), second):
            rows.extend(struct.pack("!I", len(value)))
            rows.extend(value)
    return _select_frames(description, rows)


def _select_frames(description: bytearray, rows: bytearray) -> bytes:
    frames: list[tuple[bytes, bytes]] = [(b"T", bytes(description))]
    offset = 0
    while offset < len(rows):
        row_count = int.from_bytes(rows[offset : offset + 2], "big")
        if row_count != 2:
            fail("local SELECT response builder made a non-pair row")
        row_start = offset
        offset += 2
        for _ in range(row_count):
            if len(rows) - offset < 4:
                fail("local SELECT response builder made a truncated field length")
            value_length = int.from_bytes(rows[offset : offset + 4], "big")
            offset += 4 + value_length
            if offset > len(rows):
                fail("local SELECT response builder made a truncated field value")
        frames.append((b"D", bytes(rows[row_start:offset])))
    frames.extend(((b"C", b"SELECT 2\0"), (b"Z", b"I")))
    return interrupt_check._wire_backend_frames(frames)


def _snapshot_same(left: check_linux.FileSnapshot, right: check_linux.FileSnapshot) -> bool:
    return left.control == right.control and left.wal == right.wal and left.data == right.data


def _check_exact_recovery_image(
    observed: check_linux.FileSnapshot,
    partial: check_linux.FileSnapshot,
    clean: check_linux.FileSnapshot,
    label: str,
) -> None:
    if observed.control != partial.control or observed.control != clean.control:
        fail(f"{label}: recovery changed or mismatched the control image")
    if observed.wal != partial.wal or observed.wal != clean.wal:
        fail(f"{label}: recovery changed or mismatched the WAL image")
    if observed.data != clean.data:
        fail(f"{label}: repaired data differs from the independent clean reference")


def _probe_lock(lock_path: Path, *, should_be_held: bool, label: str) -> None:
    flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(lock_path, flags)
    except OSError as error:
        fail(f"{label}: cannot open an independent lock descriptor: {error}")
    acquired = False
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except BlockingIOError:
            acquired = False
        except OSError as error:
            fail(f"{label}: exclusive lock probe failed: {error}")
        if should_be_held and acquired:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            acquired = False
            fail(f"{label}: candidate did not hold the exclusive database lock")
        if not should_be_held and not acquired:
            fail(f"{label}: exclusive lock was not reacquired after candidate exit")
        if acquired:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            acquired = False
    finally:
        if acquired:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(descriptor)


def _assert_no_peer_bytes(peers: tuple[socket.socket, socket.socket], label: str) -> None:
    readable, _, _ = select.select(list(peers), [], [], 0)
    for peer in readable:
        try:
            data = peer.recv(1, socket.MSG_PEEK)
        except BlockingIOError:
            continue
        if not data:
            fail(f"{label}: a peer closed before candidate admission completed")
        fail(f"{label}: candidate exposed backend bytes before the gate: {data.hex()}")


def _assert_no_extra_bytes(peer: socket.socket, label: str, *, expect_eof: bool) -> None:
    readable, _, _ = select.select([peer], [], [], 0)
    if not readable:
        if expect_eof:
            fail(f"{label}: candidate process exited without closing its peer socket")
        return
    try:
        data = peer.recv(1, socket.MSG_PEEK)
    except BlockingIOError:
        if expect_eof:
            fail(f"{label}: peer socket was not at EOF after process exit")
        return
    except ConnectionResetError:
        if expect_eof:
            return
        fail(f"{label}: candidate reset the peer before its gate completed")
    if data:
        fail(f"{label}: trailing backend bytes after the exact response: {data.hex()}")
    if not expect_eof:
        fail(f"{label}: candidate closed the peer before its gate completed")


def _pump(pipes: interrupt_check._PipeCollector) -> None:
    pipes.drain(0)


def _send_control(peer: socket.socket, payload: bytes, label: str) -> None:
    deadline = time.monotonic() + OUTPUT_TIMEOUT_SECONDS
    view = memoryview(payload)
    while view:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: timed out sending sideband bytes")
        _, writable, _ = select.select([], [peer], [], remaining)
        if not writable:
            fail(f"{label}: sideband became unwritable before its deadline")
        try:
            count = peer.send(view)
        except BlockingIOError:
            continue
        if count <= 0:
            fail(f"{label}: sideband write made no progress")
        view = view[count:]


def _receive_marker(
    peer: socket.socket,
    expected: bytes,
    process: subprocess.Popen[bytes],
    pipes: interrupt_check._PipeCollector,
    label: str,
    event_capture: bytearray,
) -> None:
    if len(expected) != 1:
        fail(f"{label}: marker must be one byte")
    deadline = time.monotonic() + OUTPUT_TIMEOUT_SECONDS
    while True:
        _pump(pipes)
        if process.poll() is not None:
            fail(f"{label}: candidate exited before its sideband marker")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: sideband marker did not arrive before the deadline")
        readable, _, _ = select.select([peer], [], [], remaining)
        if not readable:
            fail(f"{label}: sideband marker did not arrive before the deadline")
        chunk = peer.recv(MAX_EVENT_BYTES)
        if not chunk:
            fail(f"{label}: sideband closed before marker {expected!r}")
        event_capture.extend(chunk)
        if len(event_capture) > MAX_EVENT_BYTES:
            fail(f"{label}: sideband exceeded its byte bound")
        if chunk != expected:
            fail(f"{label}: expected marker {expected!r}, received {chunk!r}")
        return


def _send_frontend(
    peer: socket.socket,
    payload: bytes,
    capture: bytearray,
    label: str,
    pump: object,
) -> None:
    interrupt_check._send_bytes(
        peer,
        payload,
        CANDIDATE_TIMEOUT_SECONDS,
        label,
        capture=capture,
        pump=pump,  # type: ignore[arg-type]
    )
    peer.shutdown(socket.SHUT_WR)


def _finish_event_stream(peer: socket.socket, event_capture: bytearray, label: str) -> None:
    deadline = time.monotonic() + OUTPUT_TIMEOUT_SECONDS
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: sideband did not close after candidate exit")
        readable, _, _ = select.select([peer], [], [], remaining)
        if not readable:
            fail(f"{label}: sideband did not close after candidate exit")
        chunk = peer.recv(MAX_EVENT_BYTES + 1)
        if not chunk:
            return
        event_capture.extend(chunk)
        if len(event_capture) > MAX_EVENT_BYTES:
            fail(f"{label}: sideband exceeded its byte bound")


def _wait_candidate(
    process: subprocess.Popen[bytes],
    pipes: interrupt_check._PipeCollector,
    timeout: float,
    label: str,
) -> int:
    deadline = time.monotonic() + timeout
    while process.poll() is None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: candidate did not exit before the deadline")
        pipes.drain(min(remaining, 0.05))
    remaining = max(0.1, deadline - time.monotonic())
    pipes.finish(remaining)
    return process.wait(timeout=remaining)


def _record_candidate(
    trace: interrupt_check.ControllerTrace,
    label: str,
    command: tuple[str, ...],
    stdout: bytes,
    stderr: bytes,
    returncode: int,
    metadata: dict[str, object],
) -> None:
    trace.post_kill_captures.append(
        (f"startup-{label}", interrupt_check.CommandCapture(command, stdout, stderr, returncode))
    )
    trace.post_kill_metadata.setdefault("startup_candidate_runs", {})
    runs = trace.post_kill_metadata["startup_candidate_runs"]
    if not isinstance(runs, dict):
        fail("candidate trace metadata was replaced by a non-dictionary")
    runs[label] = metadata


def _launch_candidate(
    executable: Path,
    root: Path,
    trace: interrupt_check.ControllerTrace,
    label: str,
    *,
    startup_a: bytes,
    startup_b: bytes,
    preloaded_event: bytes = b"",
) -> tuple[
    socket.socket,
    socket.socket,
    socket.socket,
    subprocess.Popen[bytes],
    interrupt_check._PipeCollector,
    tuple[str, ...],
]:
    peer_a, child_a = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    peer_b, child_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    event_peer, child_event = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    peer_a.setblocking(False)
    peer_b.setblocking(False)
    event_peer.setblocking(False)
    interrupt_check._send_bytes(
        peer_a,
        startup_a,
        CANDIDATE_TIMEOUT_SECONDS,
        f"{label} A startup input",
        capture=trace.peer_sent["A"],
    )
    interrupt_check._send_bytes(
        peer_b,
        startup_b,
        CANDIDATE_TIMEOUT_SECONDS,
        f"{label} B startup input",
        capture=trace.peer_sent["B"],
    )
    if preloaded_event:
        _send_control(event_peer, preloaded_event, f"{label} preloaded sideband")

    command = (
        str(executable),
        str(child_a.fileno()),
        str(child_b.fileno()),
        str(child_event.fileno()),
        str(root),
    )
    try:
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=check_linux._environment(root.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=(child_a.fileno(), child_b.fileno(), child_event.fileno()),
            bufsize=0,
            umask=0o077,
        )
    except BaseException:
        peer_a.close()
        peer_b.close()
        event_peer.close()
        child_a.close()
        child_b.close()
        child_event.close()
        raise
    child_a.close()
    child_b.close()
    child_event.close()
    pipes = interrupt_check._PipeCollector(process)
    trace.post_kill_metadata.setdefault("startup_candidate_commands", {})
    commands = trace.post_kill_metadata["startup_candidate_commands"]
    if not isinstance(commands, dict):
        fail("candidate command metadata was replaced by a non-dictionary")
    commands[label] = list(command)
    return peer_a, peer_b, event_peer, process, pipes, command


def _terminate_if_needed(
    process: subprocess.Popen[bytes] | None,
    pipes: interrupt_check._PipeCollector | None,
) -> int:
    if process is None:
        return -signal.SIGKILL
    if process.poll() is None:
        try:
            os.kill(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        code = process.wait(timeout=CANDIDATE_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        return -signal.SIGKILL
    if pipes is not None:
        try:
            pipes.finish(CANDIDATE_TIMEOUT_SECONDS)
        except interrupt_check.CheckError:
            pass
    return code


def _close_candidate_sockets(peers: tuple[socket.socket, ...]) -> None:
    for peer in peers:
        try:
            peer.close()
        except OSError:
            pass


def run_positive_candidate(
    executable: Path,
    root: Path,
    partial: check_linux.FileSnapshot,
    clean: check_linux.FileSnapshot,
    trace: interrupt_check.ControllerTrace,
    label: str,
) -> None:
    candidate_before = check_linux.read_layout(root)
    if not _snapshot_same(candidate_before, partial):
        fail(f"{label}: candidate copy does not equal the original exact partial image")
    trace.snapshots[f"{label}-startup-before"] = candidate_before
    expected_startup = interrupt_check._wire_backend_frames(socket_wire.startup_response())
    expected_query = expected_select_reply()
    event_capture = bytearray()
    process: subprocess.Popen[bytes] | None = None
    pipes: interrupt_check._PipeCollector | None = None
    peers: tuple[socket.socket, ...] = ()
    command: tuple[str, ...] = ()
    returncode = -signal.SIGKILL
    recorded = False
    run_metadata: dict[str, object] = {"kind": "positive", "root": str(root)}
    try:
        peer_a, peer_b, event_peer, process, pipes, command = _launch_candidate(
            executable,
            root,
            trace,
            label,
            startup_a=socket_wire.startup(),
            startup_b=socket_wire.startup(),
        )
        peers = (peer_a, peer_b, event_peer)
        _receive_marker(event_peer, P_MARKER, process, pipes, f"{label} P", event_capture)
        p_snapshot = check_linux.read_layout(root)
        if not _snapshot_same(p_snapshot, partial):
            fail(f"{label} P: recovery changed the original partial file image")
        trace.snapshots[f"{label}-startup-P"] = p_snapshot
        _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} P")
        _assert_no_peer_bytes((peer_a, peer_b), f"{label} P")
        _send_control(event_peer, P_GRANT, f"{label} p grant")

        _receive_marker(event_peer, R_MARKER, process, pipes, f"{label} R", event_capture)
        r_snapshot = check_linux.read_layout(root)
        _check_exact_recovery_image(r_snapshot, partial, clean, f"{label} R")
        trace.snapshots[f"{label}-startup-R"] = r_snapshot
        _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} R")
        _assert_no_peer_bytes((peer_a, peer_b), f"{label} R")
        _send_control(event_peer, R_GRANT, f"{label} r grant")

        pump = lambda: _pump(pipes)
        startup_a = interrupt_check._read_ready_response(
            peer_a,
            OUTPUT_TIMEOUT_SECONDS,
            f"{label} A startup response",
            capture=trace.peer_received["A"],
            pump=pump,
        )
        startup_b = interrupt_check._read_ready_response(
            peer_b,
            OUTPUT_TIMEOUT_SECONDS,
            f"{label} B startup response",
            capture=trace.peer_received["B"],
            pump=pump,
        )
        if startup_a != expected_startup or startup_b != expected_startup:
            fail(f"{label}: startup responses differ from exact synthetic wire bytes")
        _send_frontend(
            peer_a,
            socket_wire.frontend_query(SQL_SELECT),
            trace.peer_sent["A"],
            f"{label} A fixed SELECT",
            pump,
        )
        _send_frontend(
            peer_b,
            socket_wire.frontend_query(SQL_SELECT),
            trace.peer_sent["B"],
            f"{label} B fixed SELECT",
            pump,
        )
        reply_a = interrupt_check._read_ready_response(
            peer_a,
            OUTPUT_TIMEOUT_SECONDS,
            f"{label} A SELECT response",
            capture=trace.peer_received["A"],
            pump=pump,
        )
        reply_b = interrupt_check._read_ready_response(
            peer_b,
            OUTPUT_TIMEOUT_SECONDS,
            f"{label} B SELECT response",
            capture=trace.peer_received["B"],
            pump=pump,
        )
        if reply_a != expected_query or reply_b != expected_query:
            fail(f"{label}: SELECT responses differ from the exact recovered-row wire bytes")

        _receive_marker(event_peer, Q_MARKER, process, pipes, f"{label} Q", event_capture)
        q_snapshot = check_linux.read_layout(root)
        _check_exact_recovery_image(q_snapshot, partial, clean, f"{label} Q")
        trace.snapshots[f"{label}-startup-Q"] = q_snapshot
        _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} Q")
        _assert_no_extra_bytes(peer_a, f"{label} A Q", expect_eof=False)
        _assert_no_extra_bytes(peer_b, f"{label} B Q", expect_eof=False)
        _send_control(event_peer, Q_GRANT, f"{label} q grant")
        event_peer.shutdown(socket.SHUT_WR)

        returncode = _wait_candidate(process, pipes, CANDIDATE_TIMEOUT_SECONDS, label)
        if returncode != 0:
            fail(f"{label}: candidate exited {returncode}: {bytes(pipes.stderr)!r}")
        if bytes(pipes.stdout) != f"MSS_RECOVERED_END={EXPECTED_END}\n".encode("ascii"):
            fail(f"{label}: candidate stdout is not the exact recovered-end marker")
        if pipes.stderr:
            fail(f"{label}: candidate wrote unexpected stderr: {bytes(pipes.stderr)!r}")
        _assert_no_extra_bytes(peer_a, f"{label} A after exit", expect_eof=True)
        _assert_no_extra_bytes(peer_b, f"{label} B after exit", expect_eof=True)
        _finish_event_stream(event_peer, event_capture, label)
        if bytes(event_capture) != b"PRQ":
            fail(f"{label}: candidate sideband was not exactly P, R, Q: {bytes(event_capture)!r}")
        _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=False, label=f"{label} post-exit")
        after = check_linux.read_layout(root)
        _check_exact_recovery_image(after, partial, clean, f"{label} after exit")
        trace.snapshots[f"{label}-startup-after-exit"] = after
        run_metadata.update(
            {
                "returncode": returncode,
                "stdout_hex": bytes(pipes.stdout).hex(),
                "stderr_hex": bytes(pipes.stderr).hex(),
                "events_hex": bytes(event_capture).hex(),
                "startup_A_hex": startup_a.hex(),
                "startup_B_hex": startup_b.hex(),
                "select_A_hex": reply_a.hex(),
                "select_B_hex": reply_b.hex(),
                "lock_probes": ["P:contended", "R:contended", "Q:contended", "post-exit:acquired"],
            }
        )
        _record_candidate(
            trace,
            label,
            command,
            bytes(pipes.stdout),
            bytes(pipes.stderr),
            returncode,
            run_metadata,
        )
        recorded = True
    finally:
        if process is not None and pipes is not None and not recorded:
            returncode = _terminate_if_needed(process, pipes)
            _record_candidate(
                trace,
                label,
                command,
                bytes(pipes.stdout),
                bytes(pipes.stderr),
                returncode,
                {
                    **run_metadata,
                    "failure_returncode": returncode,
                    "events_hex": bytes(event_capture).hex(),
                },
            )
        if pipes is not None:
            pipes.close()
        _close_candidate_sockets(peers)


def _run_failure_candidate(
    executable: Path,
    root: Path,
    partial: check_linux.FileSnapshot,
    clean: check_linux.FileSnapshot,
    trace: interrupt_check.ControllerTrace,
    label: str,
    *,
    startup_a: bytes,
    startup_b: bytes,
    gate_action: str,
    query_b: str = SQL_SELECT,
    preloaded_event: bytes = b"",
    corrupt_wal: bool = False,
) -> None:
    event_capture = bytearray()
    process: subprocess.Popen[bytes] | None = None
    pipes: interrupt_check._PipeCollector | None = None
    peers: tuple[socket.socket, ...] = ()
    command: tuple[str, ...] = ()
    returncode = -signal.SIGKILL
    recorded = False
    metadata: dict[str, object] = {"kind": "negative", "root": str(root), "gate_action": gate_action}
    try:
        if corrupt_wal:
            wal_path = root / check_linux.DATABASE_NAME / "wal"
            original = wal_path.read_bytes()
            corrupt_offset = EXPECTED_END - 1
            if len(original) < EXPECTED_END:
                fail(f"{label}: partial WAL is shorter than its published certified prefix")
            corrupted = (
                original[:corrupt_offset]
                + bytes((original[corrupt_offset] ^ 1,))
                + original[corrupt_offset + 1 :]
            )
            descriptor = os.open(
                wal_path,
                os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
            )
            try:
                count = os.pwrite(descriptor, corrupted[corrupt_offset : corrupt_offset + 1], corrupt_offset)
            finally:
                os.close(descriptor)
            if count != 1 or wal_path.read_bytes() != corrupted:
                fail(f"{label}: could not corrupt published WAL byte {corrupt_offset}")
            expected_before = check_linux.read_layout(root)
            metadata["corrupted_published_wal_offset"] = corrupt_offset
        else:
            expected_before = partial
        if not corrupt_wal and not _snapshot_same(check_linux.read_layout(root), partial):
            fail(f"{label}: negative candidate did not start from the exact partial image")

        peer_a, peer_b, event_peer, process, pipes, command = _launch_candidate(
            executable,
            root,
            trace,
            label,
            startup_a=startup_a,
            startup_b=startup_b,
            preloaded_event=preloaded_event,
        )
        peers = (peer_a, peer_b, event_peer)
        if gate_action == "incomplete-startup":
            peer_a.shutdown(socket.SHUT_WR)

        if gate_action in {"wrong-p", "duplicate-p", "unsupported-query", "recovery-error", "extra-final-grant"}:
            _receive_marker(event_peer, P_MARKER, process, pipes, f"{label} P", event_capture)
            p_snapshot = check_linux.read_layout(root)
            if not _snapshot_same(p_snapshot, expected_before):
                fail(f"{label} P: files changed before its recovery gate")
            trace.snapshots[f"{label}-startup-P"] = p_snapshot
            _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} P")
            _assert_no_peer_bytes((peer_a, peer_b), f"{label} P")

        if gate_action == "wrong-p":
            _send_control(event_peer, R_GRANT, f"{label} wrong P grant")
        elif gate_action == "duplicate-p":
            _send_control(event_peer, P_GRANT + P_GRANT, f"{label} duplicate P grant")
        elif gate_action == "recovery-error":
            _send_control(event_peer, P_GRANT, f"{label} recovery P grant")
        elif gate_action == "unsupported-query":
            _send_control(event_peer, P_GRANT, f"{label} unsupported-query P grant")
            _receive_marker(event_peer, R_MARKER, process, pipes, f"{label} R", event_capture)
            r_snapshot = check_linux.read_layout(root)
            _check_exact_recovery_image(r_snapshot, expected_before, clean, f"{label} R")
            trace.snapshots[f"{label}-startup-R"] = r_snapshot
            _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} R")
            _assert_no_peer_bytes((peer_a, peer_b), f"{label} R")
            _send_control(event_peer, R_GRANT, f"{label} r grant")
            expected_startup = interrupt_check._wire_backend_frames(socket_wire.startup_response())
            pump = lambda: _pump(pipes)
            startup_reply_a = interrupt_check._read_ready_response(
                peer_a,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} A startup response",
                capture=trace.peer_received["A"],
                pump=pump,
            )
            startup_reply_b = interrupt_check._read_ready_response(
                peer_b,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} B startup response",
                capture=trace.peer_received["B"],
                pump=pump,
            )
            if startup_reply_a != expected_startup or startup_reply_b != expected_startup:
                fail(f"{label}: startup replies differ from exact bytes before query rejection")
            _send_frontend(
                peer_a,
                socket_wire.frontend_query(SQL_SELECT),
                trace.peer_sent["A"],
                f"{label} A valid SELECT",
                pump,
            )
            _send_frontend(
                peer_b,
                socket_wire.frontend_query(query_b),
                trace.peer_sent["B"],
                f"{label} B unsupported SELECT",
                pump,
            )
        elif gate_action == "extra-final-grant":
            _send_control(event_peer, P_GRANT, f"{label} P grant")
            _receive_marker(event_peer, R_MARKER, process, pipes, f"{label} R", event_capture)
            _check_exact_recovery_image(check_linux.read_layout(root), expected_before, clean, f"{label} R")
            _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} R")
            _assert_no_peer_bytes((peer_a, peer_b), f"{label} R")
            _send_control(event_peer, R_GRANT, f"{label} r grant")
            expected_startup = interrupt_check._wire_backend_frames(socket_wire.startup_response())
            pump = lambda: _pump(pipes)
            startup_reply_a = interrupt_check._read_ready_response(
                peer_a,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} A startup response",
                capture=trace.peer_received["A"],
                pump=pump,
            )
            startup_reply_b = interrupt_check._read_ready_response(
                peer_b,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} B startup response",
                capture=trace.peer_received["B"],
                pump=pump,
            )
            if startup_reply_a != expected_startup or startup_reply_b != expected_startup:
                fail(f"{label}: startup reply mismatch")
            _send_frontend(
                peer_a,
                socket_wire.frontend_query(SQL_SELECT),
                trace.peer_sent["A"],
                f"{label} A fixed SELECT",
                pump,
            )
            _send_frontend(
                peer_b,
                socket_wire.frontend_query(SQL_SELECT),
                trace.peer_sent["B"],
                f"{label} B fixed SELECT",
                pump,
            )
            expected_query = expected_select_reply()
            reply_a = interrupt_check._read_ready_response(
                peer_a,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} A SELECT response",
                capture=trace.peer_received["A"],
                pump=pump,
            )
            reply_b = interrupt_check._read_ready_response(
                peer_b,
                OUTPUT_TIMEOUT_SECONDS,
                f"{label} B SELECT response",
                capture=trace.peer_received["B"],
                pump=pump,
            )
            if reply_a != expected_query or reply_b != expected_query:
                fail(f"{label}: exact SQL replies were not produced before the final gate")
            _receive_marker(event_peer, Q_MARKER, process, pipes, f"{label} Q", event_capture)
            q_snapshot = check_linux.read_layout(root)
            _check_exact_recovery_image(q_snapshot, expected_before, clean, f"{label} Q")
            trace.snapshots[f"{label}-startup-Q"] = q_snapshot
            _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=True, label=f"{label} Q")
            _send_control(event_peer, Q_GRANT + b"x", f"{label} Q grant with trailing byte")
            event_peer.shutdown(socket.SHUT_WR)
        elif gate_action not in {"wrong-p", "duplicate-p", "recovery-error"}:
            if gate_action == "preloaded-grant":
                pass
            elif gate_action not in {"invalid-startup", "incomplete-startup"}:
                fail(f"{label}: unknown negative gate action {gate_action!r}")

        returncode = _wait_candidate(process, pipes, CANDIDATE_TIMEOUT_SECONDS, label)
        if returncode == 0:
            fail(f"{label}: invalid candidate input unexpectedly succeeded")
        if pipes.stdout:
            fail(f"{label}: failed candidate emitted stdout: {bytes(pipes.stdout)!r}")
        if not pipes.stderr:
            fail(f"{label}: failed candidate did not preserve a diagnostic")

        if gate_action == "recovery-error":
            if bytes(event_capture) != P_MARKER:
                fail(f"{label}: recovery failure did not stop after P without emitting R")
            after = check_linux.read_layout(root)
            if not _snapshot_same(after, expected_before):
                fail(f"{label}: failed recovery changed its corrupted private file image")
        elif gate_action in {"wrong-p", "duplicate-p"}:
            if bytes(event_capture) != P_MARKER:
                fail(f"{label}: invalid P grant allowed a later sideband marker")
            after = check_linux.read_layout(root)
            if not _snapshot_same(after, partial):
                fail(f"{label}: invalid P grant changed the partial file image")
        elif gate_action == "unsupported-query":
            if bytes(event_capture) != b"PR":
                fail(f"{label}: unsupported query advanced to the final Q gate")
            after = check_linux.read_layout(root)
            _check_exact_recovery_image(after, partial, clean, f"{label} unsupported query")
        elif gate_action == "extra-final-grant":
            if bytes(event_capture) != b"PRQ":
                fail(f"{label}: extra final sideband byte changed the marker order")
            after = check_linux.read_layout(root)
            _check_exact_recovery_image(after, partial, clean, f"{label} extra final grant")
        else:
            if event_capture:
                fail(f"{label}: startup rejection emitted sideband bytes: {bytes(event_capture)!r}")
            after = check_linux.read_layout(root)
            if not _snapshot_same(after, partial):
                fail(f"{label}: startup rejection changed the partial file image")

        _finish_event_stream(event_peer, event_capture, label)
        _assert_no_extra_bytes(peer_a, f"{label} A failed run", expect_eof=True)
        _assert_no_extra_bytes(peer_b, f"{label} B failed run", expect_eof=True)
        _probe_lock(root / check_linux.DATABASE_NAME / "lock", should_be_held=False, label=f"{label} post-exit")
        trace.snapshots[f"{label}-startup-after-exit"] = after
        metadata.update(
            {
                "returncode": returncode,
                "stdout_hex": bytes(pipes.stdout).hex(),
                "stderr_hex": bytes(pipes.stderr).hex(),
                "events_hex": bytes(event_capture).hex(),
                "post_exit_lock": "acquired",
            }
        )
        _record_candidate(trace, label, command, bytes(pipes.stdout), bytes(pipes.stderr), returncode, metadata)
        recorded = True
    finally:
        if process is not None and pipes is not None and not recorded:
            returncode = _terminate_if_needed(process, pipes)
            _record_candidate(
                trace,
                label,
                command,
                bytes(pipes.stdout),
                bytes(pipes.stderr),
                returncode,
                {**metadata, "failure_returncode": returncode, "events_hex": bytes(event_capture).hex()},
            )
        if pipes is not None:
            pipes.close()
        _close_candidate_sockets(peers)


def _copy_candidate_root(
    source: Path,
    trace: interrupt_check.ControllerTrace,
    name: str,
) -> Path:
    if trace.private_root is None:
        fail("startup controller hook has no private run root")
    destination = trace.private_root / name
    repair_check.copy_reference_root(source, destination)
    return destination


def _negative_controls(
    executable: Path,
    partial_root: Path,
    partial: check_linux.FileSnapshot,
    clean: check_linux.FileSnapshot,
    trace: interrupt_check.ControllerTrace,
) -> None:
    valid = socket_wire.startup()
    malformed = b"\x00\x00\x00\x07\x00\x03\x00"
    incomplete = valid[:7]
    scenarios = (
        ("startup-malformed", malformed, valid, "invalid-startup", b"", False),
        ("startup-incomplete", incomplete, valid, "incomplete-startup", b"", False),
        ("grant-wrong-at-P", valid, valid, "wrong-p", b"", False),
        ("grant-duplicate-at-P", valid, valid, "duplicate-p", b"", False),
        ("grant-early-before-P", valid, valid, "preloaded-grant", R_GRANT, False),
        ("query-unsupported", valid, valid, "unsupported-query", b"", False),
        ("recovery-invalid-published-WAL", valid, valid, "recovery-error", b"", True),
        ("grant-extra-after-Q", valid, valid, "extra-final-grant", b"", False),
    )
    for name, start_a, start_b, gate_action, preload, corrupt in scenarios:
        root = _copy_candidate_root(partial_root, trace, f"startup-negative-{name}")
        _run_failure_candidate(
            executable,
            root,
            partial,
            clean,
            trace,
            name,
            startup_a=start_a,
            startup_b=start_b,
            gate_action=gate_action,
            query_b="SELECT 42" if gate_action == "unsupported-query" else SQL_SELECT,
            preloaded_event=preload,
            corrupt_wal=corrupt,
        )


def run_case(
    publication: Path,
    repair: Path,
    candidate: Path,
    boundary: CandidateBoundary,
    *,
    include_negative_controls: bool,
    mode: str,
) -> interrupt_check.ControllerResult:
    publication = interrupt_check._validate_binary_path(publication)
    repair = interrupt_check._validate_binary_path(repair)
    candidate = interrupt_check._validate_binary_path(candidate)

    def handoff(
        executable: Path,
        root: Path,
        selected_boundary: CandidateBoundary,
        trace: interrupt_check.ControllerTrace,
    ) -> Path:
        if executable != publication:
            fail("candidate handoff received a different publication executable")
        reference_root = repair_check.run_post_kill_repair(
            publication,
            repair,
            root,
            selected_boundary,
            trace,
        )
        partial = check_linux.read_layout(root)
        clean = check_linux.read_layout(reference_root)
        trace.snapshots[f"{mode}-{selected_boundary.value}-startup-partial"] = partial
        trace.snapshots[f"{mode}-{selected_boundary.value}-startup-clean"] = clean
        if partial.control != clean.control or partial.wal != clean.wal:
            fail("partial-repair root changed control or WAL before startup candidate copy")
        candidate_root = _copy_candidate_root(
            root,
            trace,
            f"startup-positive-{mode}-{selected_boundary.value}",
        )
        run_positive_candidate(
            candidate,
            candidate_root,
            partial,
            clean,
            trace,
            f"positive-{mode}-{selected_boundary.value}",
        )
        if include_negative_controls:
            _negative_controls(candidate, root, partial, clean, trace)
        return reference_root

    return interrupt_check.run_controller(
        publication,
        boundary,
        post_kill_repair=handoff,
    )


def _require_linux() -> None:
    if platform.system() != "Linux":
        fail("startup candidate controller requires Linux local file locks and socketpairs")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-normal", type=Path, required=True)
    parser.add_argument("--repair-normal", type=Path, required=True)
    parser.add_argument("--candidate-normal", type=Path, required=True)
    parser.add_argument("--publication-release", type=Path, required=True)
    parser.add_argument("--repair-release", type=Path, required=True)
    parser.add_argument("--candidate-release", type=Path, required=True)
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    _require_linux()

    configurations = (
        ("normal", args.publication_normal, args.repair_normal, args.candidate_normal),
        ("release", args.publication_release, args.repair_release, args.candidate_release),
    )
    outcomes: list[interrupt_check.ControllerResult] = []
    for mode, publication, repair, candidate in configurations:
        for boundary in POSITIVE_BOUNDARIES:
            include_negatives = mode == "normal" and boundary is CandidateBoundary.MARKER_SYNCED_REPLY_LOST
            outcome = run_case(
                publication,
                repair,
                candidate,
                boundary,
                include_negative_controls=include_negatives,
                mode=mode,
            )
            outcomes.append(outcome)
            print(
                f"startup candidate {mode} {interrupt_check.EVENT_FOR_BOUNDARY[boundary]} passed; "
                f"original two clean reopens retained; evidence={outcome.evidence_dir}",
                flush=True,
            )
    print(f"startup candidate passed {len(outcomes)} publication-boundary runs", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (CandidateCheckError, interrupt_check.CheckError, OSError, subprocess.SubprocessError) as error:
        print(f"startup candidate check failed: {error}", file=sys.stderr)
        raise SystemExit(1)
