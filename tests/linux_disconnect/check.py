"""Bounded half-close and COMMIT acknowledgment checks for the Linux socket entry."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import socket
import stat
import struct
import sys
import time
from types import ModuleType
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
SOCKET_TIMEOUT_SECONDS = 3.0
CHILD_TIMEOUT_SECONDS = 5.0
EOF_FAILURE = b"blood failure: int4_probe.linux_socket.Error\n"


def load_helper(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load test helper at {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


socket_helpers = load_helper(
    "bloodpg_linux_disconnect_socket_helpers",
    REPO_ROOT / "tests" / "int4" / "linux_socket_check.py",
)
interrupt_helpers = load_helper(
    "bloodpg_linux_disconnect_interrupt_helpers",
    REPO_ROOT / "tests" / "linux_socket_interrupt" / "check.py",
)
BackendFrame = socket_helpers.BackendFrame


def parse_backend_stream(raw: bytes) -> list[BackendFrame]:
    """Decode only complete bounded backend frames from bytes drained to socket EOF."""
    frames: list[BackendFrame] = []
    offset = 0
    while offset < len(raw):
        remaining = len(raw) - offset
        if remaining < 5:
            raise AssertionError(
                f"backend stream ended inside a frame header at byte {offset}"
            )
        tag = raw[offset : offset + 1]
        length = struct.unpack_from("!I", raw, offset + 1)[0]
        if length < 4 or length > socket_helpers.MAX_BACKEND_FRAME:
            raise AssertionError(f"invalid backend frame length {length} at byte {offset}")
        frame_end = offset + 1 + length
        if frame_end > len(raw):
            raise AssertionError(
                f"backend stream ended inside frame {tag!r} at byte {offset}: "
                f"need {frame_end - offset} bytes, got {len(raw) - offset}"
            )
        frames.append((tag, raw[offset + 5 : frame_end]))
        offset = frame_end
        if offset > socket_helpers.MAX_BACKEND_FRAME:
            raise AssertionError("drained backend stream exceeded the socket helper bound")
    return frames


def require_protocol_eof_exit(
    returncode: int | None, stdout: bytes, stderr: bytes, label: str
) -> None:
    """Require the process error emitted by the socket entry's UnexpectedEof branch."""
    if returncode != 1:
        raise AssertionError(f"{label}: EOF exit status {returncode!r}, expected 1")
    if stdout:
        raise AssertionError(f"{label}: protocol EOF wrote stdout: {stdout!r}")
    if stderr != EOF_FAILURE:
        if b"storage" in stderr or b"PublishError" in stderr or b"IoError" in stderr:
            raise AssertionError(
                f"{label}: storage or I/O failure is not an intentional protocol EOF: "
                f"{stderr!r}"
            )
        raise AssertionError(
            f"{label}: expected the socket entry's protocol EOF error {EOF_FAILURE!r}, "
            f"got {stderr!r}"
        )


def require_same_layout(
    label: str, actual: Any, expected: Any
) -> None:
    """Compare all control, WAL, and complete derived-data bytes."""
    require_same_metadata(label, actual, expected)
    interrupt_helpers.require_data_matches(label, actual.data, expected.data)


def require_same_metadata(label: str, actual: Any, expected: Any) -> None:
    """Compare the certified control and WAL bytes without constraining derived data."""
    if actual.control != expected.control:
        raise AssertionError(f"{label}: control bytes changed")
    if actual.wal != expected.wal:
        raise AssertionError(f"{label}: WAL bytes changed")


def require_wal_extension(label: str, actual: bytes, previous: bytes) -> None:
    if len(actual) <= len(previous):
        raise AssertionError(
            f"{label}: WAL did not grow (observed {len(actual)} bytes, "
            f"previously {len(previous)} bytes)"
        )
    if not actual.startswith(previous):
        raise AssertionError(f"{label}: WAL did not preserve the certified prefix")


def drain_after_write_eof(
    scenario: Any, session: Any, request: bytes, *, label: str
) -> bytes:
    """Half-close the client writer, then capture every response byte through peer EOF."""
    if request:
        session.request_bytes.extend(request)
        session.peer.sendall(request)
    session.peer.shutdown(socket.SHUT_WR)
    scenario.event(
        "client_write_eof_sent",
        session=session.label,
        request_bytes=len(request),
        commit_ack_observed_before_eof=False,
    )

    raw = bytearray()
    deadline = time.monotonic() + SOCKET_TIMEOUT_SECONDS
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"{label}: peer did not close after client write EOF")
        session.peer.settimeout(remaining)
        part = session.peer.recv(65_536)
        if not part:
            break
        if len(raw) + len(part) > socket_helpers.MAX_BACKEND_FRAME:
            raise AssertionError(f"{label}: response exceeded the drain bound")
        raw.extend(part)
        session.response_bytes.extend(part)

    session.peer.close()
    session.closed = True
    scenario.event(
        "socket_drained_to_eof",
        session=session.label,
        response_bytes=len(raw),
        child_reaped=False,
    )
    return bytes(raw)


def collect_child_outcome(session: Any) -> None:
    stdout, stderr = session.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
    session.stdout = stdout
    session.stderr = stderr
    session.returncode = session.child.returncode


def observe_commit_ack_before_child_reap(
    scenario: Any, session: Any, raw: bytes, *, label: str
) -> list[BackendFrame]:
    frames = parse_backend_stream(raw)
    record_complete_commit_ack(scenario, session.label, frames)
    collect_child_outcome(session)
    require_protocol_eof_exit(
        session.returncode,
        session.stdout or b"",
        session.stderr or b"",
        label,
    )
    return frames


def record_complete_commit_ack(
    scenario: Any, session_label: str, frames: list[BackendFrame]
) -> None:
    expected = socket_helpers.command_response(b"COMMIT", b"I")
    socket_helpers.expect_frames("complete COMMIT reply drained after write EOF", frames, expected)
    frame_records = [interrupt_helpers.frame_json(frame) for frame in frames]
    scenario.acknowledgments.append(
        {
            "session": session_label,
            "sql": "COMMIT",
            "frames": frame_records,
            "observed_before_write_eof": False,
            "observed_while_draining_to_socket_eof": True,
            "state_at_write_eof": "in-flight-until-complete-reply-was-read",
        }
    )
    scenario.event(
        "commit_ack_observed_during_eof_drain",
        session=session_label,
        frames=frame_records,
        observed_before_write_eof=False,
        observed_after_write_eof=True,
    )


def run_select_reopen(
    scenario: Any,
    label: str,
    expected_value: bytes,
    expected_layout: Any,
    *,
    data_stable: bool = True,
) -> Any:
    session = scenario.start(label, "reopen")
    try:
        scenario.query(
            session,
            "SELECT * FROM items",
            socket_helpers.select_response(b"7", expected_value, b"I"),
            role="post-disconnect-state-check",
        )
        scenario.finish_clean(session)
        actual = scenario.record_layout(f"after-{label}")
        if data_stable:
            require_same_layout(f"after {label}", actual, expected_layout)
        else:
            require_same_metadata(f"after {label}", actual, expected_layout)
        return actual
    finally:
        if not session.closed:
            session.peer.close()
            session.closed = True


def require_empty_eof_response(raw: bytes, label: str) -> None:
    frames = parse_backend_stream(raw)
    socket_helpers.expect_frames(label, frames, [])


def run_staged_eof(scenario: Any, certified: Any) -> None:
    session = scenario.start("staged-update-no-commit", "reopen")
    scenario.query(
        session,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="transaction-start",
    )
    scenario.query(
        session,
        "UPDATE items SET value = 55 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="staged-update-before-half-close",
    )
    staged = scenario.record_layout("staged-update-before-eof")
    require_same_layout("staged update before EOF", staged, certified)

    raw = drain_after_write_eof(scenario, session, b"", label="staged update EOF")
    require_empty_eof_response(raw, "staged update EOF")
    collect_child_outcome(session)
    require_protocol_eof_exit(
        session.returncode, session.stdout or b"", session.stderr or b"", "staged update EOF"
    )
    after = scenario.record_layout("after-staged-update-eof")
    require_same_layout("after staged update EOF", after, certified)
    scenario.event(
        "uncommitted_state_not_acknowledged",
        session=session.label,
        sql="UPDATE items SET value = 55 WHERE id = 7",
        commit_ack_recorded=False,
    )
    run_select_reopen(scenario, "reopen-after-staged-eof", b"99", certified)


def run_truncated_commit_eof(scenario: Any, certified: Any) -> None:
    session = scenario.start("truncated-commit-query", "reopen")
    scenario.query(
        session,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="transaction-start",
    )
    scenario.query(
        session,
        "UPDATE items SET value = 66 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="staged-update-before-truncated-commit",
    )
    before = scenario.record_layout("before-truncated-commit-eof")
    require_same_layout("before truncated COMMIT EOF", before, certified)

    complete_query = socket_helpers.frontend_query("COMMIT")
    if not complete_query.endswith(b"\0") or len(complete_query) < 2:
        raise AssertionError("COMMIT helper did not produce the expected NUL-terminated Q")
    truncated_query = complete_query[:-1]
    raw = drain_after_write_eof(
        scenario, session, truncated_query, label="one-byte-short COMMIT EOF"
    )
    require_empty_eof_response(raw, "one-byte-short COMMIT EOF")
    collect_child_outcome(session)
    require_protocol_eof_exit(
        session.returncode,
        session.stdout or b"",
        session.stderr or b"",
        "one-byte-short COMMIT EOF",
    )
    after = scenario.record_layout("after-truncated-commit-eof")
    require_same_layout("after truncated COMMIT EOF", after, certified)
    scenario.event(
        "partial_commit_not_acknowledged",
        session=session.label,
        complete_query_bytes=len(complete_query),
        sent_query_bytes=len(truncated_query),
        missing_bytes=1,
        commit_ack_recorded=False,
    )
    run_select_reopen(scenario, "reopen-after-truncated-commit", b"99", certified)


def run_complete_commit_eof(scenario: Any, certified: Any) -> Any:
    session = scenario.start("complete-commit-write-eof", "reopen")
    scenario.query(
        session,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="transaction-start",
    )
    scenario.query(
        session,
        "UPDATE items SET value = 77 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="staged-update-before-complete-commit",
    )
    before = scenario.record_layout("before-complete-commit-eof")
    require_same_layout("before complete COMMIT EOF", before, certified)

    commit_query = socket_helpers.frontend_query("COMMIT")
    raw = drain_after_write_eof(
        scenario, session, commit_query, label="complete COMMIT followed by write EOF"
    )
    frames = observe_commit_ack_before_child_reap(
        scenario,
        session,
        raw,
        label="complete COMMIT followed by write EOF",
    )
    committed = scenario.record_layout("after-complete-commit-eof")
    if committed.control == certified.control:
        raise AssertionError("complete COMMIT reply arrived without changing certified control")
    require_wal_extension("complete COMMIT", committed.wal, certified.wal)
    first = run_select_reopen(
        scenario,
        "reopen-after-complete-commit-1",
        b"77",
        committed,
        data_stable=False,
    )
    second = run_select_reopen(scenario, "reopen-after-complete-commit-2", b"77", first)
    require_same_layout("second complete-COMMIT reopen versus first", second, first)
    if len(scenario.acknowledgments) != 2:
        raise AssertionError(
            f"expected only the baseline and fully read COMMIT acknowledgments, got "
            f"{len(scenario.acknowledgments)}"
        )
    scenario.event(
        "complete_commit_recovery_verified",
        expected_row=[7, 77],
        separate_sql_reopens=2,
        full_layout_stable=True,
    )
    return committed


def seed_certified_commit(scenario: Any) -> Any:
    session = scenario.start("baseline-acknowledged-commit", "fresh")
    scenario.query(
        session,
        "CREATE TABLE items (id int4, value int4)",
        socket_helpers.command_response(b"CREATE TABLE", b"I"),
        role="setup",
    )
    scenario.query(
        session,
        "INSERT INTO items (id, value) VALUES (7, 70)",
        socket_helpers.command_response(b"INSERT 0 1", b"I"),
        role="setup",
    )
    scenario.query(
        session,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="transaction-start",
    )
    scenario.query(
        session,
        "UPDATE items SET value = 99 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="staged-update-before-acknowledged-commit",
    )
    scenario.query(
        session,
        "COMMIT",
        socket_helpers.command_response(b"COMMIT", b"I"),
        role="client-observed-baseline-commit",
    )
    certified = scenario.record_layout("after-observed-baseline-commit-99")
    scenario.finish_clean(session)
    after_clean_close = scenario.record_layout("after-baseline-clean-close")
    require_same_layout("baseline clean close", after_clean_close, certified)
    return certified


def negative_controls() -> int:
    commit = socket_helpers.command_response(b"COMMIT", b"I")
    socket_helpers.expect_mismatch_rejected("missing COMMIT reply", [], commit)
    socket_helpers.expect_mismatch_rejected("truncated COMMIT reply", commit[:1], commit)
    socket_helpers.expect_mismatch_rejected(
        "UPDATE reply must not acknowledge COMMIT",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        commit,
    )
    socket_helpers.expect_mismatch_rejected(
        "COMMIT with ReadyForQuery(T) is not complete",
        socket_helpers.command_response(b"COMMIT", b"T"),
        commit,
    )

    for label, returncode, stderr in (
        ("clean exit is not protocol EOF", 0, EOF_FAILURE),
        ("storage error is not protocol EOF", 1, b"blood failure: storage.linux_files.Error\n"),
        (
            "publish error is not protocol EOF",
            1,
            b"blood failure: storage.linux_publish.PublishError\n",
        ),
    ):
        try:
            require_protocol_eof_exit(returncode, b"", stderr, label)
        except AssertionError:
            continue
        raise AssertionError(f"negative control was accepted: {label}")

    incomplete_header = b"C\x00\x00"
    try:
        parse_backend_stream(incomplete_header)
    except AssertionError:
        pass
    else:
        raise AssertionError("negative control was accepted: partial backend frame")
    return 8


def run_scenario(probe: Path) -> None:
    if not sys.platform.startswith("linux"):
        raise SystemExit("Linux disconnect check requires Linux")
    probe = probe.resolve(strict=True)
    if not probe.is_file() or not os.access(probe, os.X_OK):
        raise SystemExit(f"probe must be an executable regular file: {probe}")

    scenario = interrupt_helpers.Scenario(probe)
    try:
        root_info = scenario.root.stat()
        if stat.S_IMODE(root_info.st_mode) != interrupt_helpers.DIR_MODE:
            raise AssertionError("disconnect database root is not private mode 0700")
        controls = negative_controls()
        certified = seed_certified_commit(scenario)
        recovered = run_select_reopen(
            scenario,
            "first-reopen-after-baseline-commit",
            b"99",
            certified,
            data_stable=False,
        )
        stable = run_select_reopen(
            scenario,
            "second-reopen-after-baseline-commit",
            b"99",
            recovered,
        )
        run_staged_eof(scenario, stable)
        run_truncated_commit_eof(scenario, stable)
        run_complete_commit_eof(scenario, stable)
        scenario.close_success()
    except BaseException as error:
        scenario.report_failure(error)
        raise
    print(
        "Linux half-close checks passed: staged and one-byte-short COMMIT EOF preserved the "
        "prior acknowledged bytes; complete COMMIT was read before EOF and survived two "
        f"separate SQL reopens; {controls} negative controls rejected"
    )


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 tests/linux_disconnect/check.py ABSOLUTE_PROBE")
    run_scenario(Path(sys.argv[1]))


if __name__ == "__main__":
    main()
