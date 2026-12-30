#!/usr/bin/env python3
"""Check caller-bounded positional writes and real process interruption."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile


REPO_ROOT = Path(__file__).resolve().parents[2]
PROCESS_LEDGER_DIR = REPO_ROOT / "tests/process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

import check_linux as process_check_linux
import check_interrupt as process_interrupt
import ledger as process_ledger


WAL_WRITE_REQUEST_CAP = 389
BODY_WRITE_REQUEST_CAP = 11
DATA_WRITE_REQUEST_CAP = 1021
CONTROL_HEADER_BYTES = 8
CONTROL_SLOT_BYTES = 40
CONTROL_BODY_BYTES = 32
PROCESS_TIMEOUT_SECONDS = 10
FRESH_QUERIES = process_check_linux.QUERY_PREFIX + ("COMMIT",)
PARTIAL_EVENTS = ("partial_wal_write", "partial_body_write")


class CheckError(RuntimeError):
    """An actionable failure in the isolated partial-write check."""


def fail(message: str) -> None:
    raise CheckError(message)


def require_executable(path: Path, label: str) -> Path:
    if not path.is_absolute():
        fail(f"{label} binary path must be absolute: {path}")
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        fail(f"{label} binary does not exist: {path}: {error}")
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        fail(f"{label} binary is not executable: {resolved}")
    return resolved


def run_child(
    executable: Path,
    mode: str,
    root: Path,
    event: str,
    queries: tuple[str, ...],
) -> bytes:
    if mode not in ("fresh", "reopen") or not root.is_absolute():
        fail(f"invalid child invocation: mode={mode!r}, root={root}")
    command = [str(executable), mode, str(root), event]
    try:
        result = subprocess.run(
            command,
            input=process_check_linux.query_stream(queries),
            cwd=root.parent,
            env=process_check_linux._environment(root.parent),
            capture_output=True,
            check=False,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=0,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not complete {mode} child for {event}: {error}")
    if result.returncode != 0:
        fail(
            f"{mode} child for {event} exited {result.returncode}; "
            f"stdout={result.stdout[:512]!r}; stderr={result.stderr[:512]!r}"
        )
    if result.stderr:
        fail(f"{mode} child for {event} wrote stderr: {result.stderr[:512]!r}")
    return result.stdout


def database_files(root: Path) -> dict[str, bytes]:
    process_check_linux.read_layout(root)
    database = root / process_check_linux.DATABASE_NAME
    return {name: (database / name).read_bytes() for name in sorted(process_check_linux.FILE_NAMES)}


def require_lock_released(root: Path, context: str) -> None:
    lock_path = root / process_check_linux.DATABASE_NAME / "lock"
    flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(lock_path, flags)
    except OSError as error:
        fail(f"{context}: could not independently open the lock file: {error}")
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            fail(f"{context}: exclusive lock remained unavailable after supervisor SIGKILL: {error}")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        except OSError as error:
            fail(f"{context}: could not release independent lock probe: {error}")
    finally:
        os.close(descriptor)


def require_supervised_sigkill(capture: process_interrupt.ProcessCapture, event: str) -> None:
    if not capture.stop_verified:
        fail(f"{event}: existing supervisor did not verify kernel SIGSTOP")
    if capture.lock_contended is not True:
        fail(f"{event}: independent lock probe did not see contention at SIGSTOP")
    if not capture.killed_by_supervisor or capture.returncode != -signal.SIGKILL:
        fail(
            f"{event}: existing supervisor did not parent-kill and reap SIGKILL; "
            f"killed={capture.killed_by_supervisor}, returncode={capture.returncode}"
        )
    if capture.stderr != f"STOP {event}\n".encode("ascii"):
        fail(f"{event}: unexpected stop marker bytes {capture.stderr!r}")


def append_prefix_length(
    previous: bytes,
    complete: bytes,
    observed: bytes,
    cap: int,
    context: str,
) -> int:
    if len(complete) < len(previous) or complete[: len(previous)] != previous:
        fail(f"{context}: completed file does not retain the pre-publication prefix")
    actual = len(observed) - len(previous)
    if actual <= 0 or actual > cap or len(observed) >= len(complete):
        fail(
            f"{context}: expected a nonempty strict append prefix of at most {cap} bytes, "
            f"found {actual} bytes"
        )
    if observed != complete[: len(observed)]:
        fail(f"{context}: stopped file is not a direct prefix of the completed file")
    return actual


def in_place_prefix_lengths(
    old: bytes,
    complete: bytes,
    observed: bytes,
    cap: int,
    context: str,
) -> tuple[int, ...]:
    if len(old) != len(complete) or len(old) != len(observed):
        fail(f"{context}: in-place write changed the file length")
    if cap <= 0 or cap >= len(old):
        fail(f"{context}: invalid partial write cap {cap}")
    candidates = tuple(
        count
        for count in range(1, cap + 1)
        if observed == complete[:count] + old[count:]
    )
    if not candidates:
        fail(f"{context}: stopped file is not an observed nonempty prefix write of at most {cap} bytes")
    if observed == old or observed == complete:
        fail(f"{context}: observed bytes are not a partial in-place write")
    return candidates


def _operations(
    raw: bytes,
    *,
    commit_delivered: bool,
    context: str,
) -> tuple[process_ledger.OperationResponse, ...]:
    count = len(process_ledger.OPERATION_PREFIX) + int(commit_delivered)
    replies = process_check_linux.split_at_ready(raw, count, context)
    names = process_ledger.OPERATION_PREFIX + (("commit",) if commit_delivered else ())
    operations = [
        process_ledger.OperationResponse(name, response)
        for name, response in zip(names, replies, strict=True)
    ]
    if not commit_delivered:
        operations.append(process_ledger.OperationResponse("commit", b"", True))
    return tuple(operations)


def recover_twice(
    clean_binary: Path,
    root: Path,
    *,
    immutable_control: bytes,
    immutable_wal: bytes,
    dirty_data: bytes,
    expected_data: bytes | None,
    context: str,
) -> tuple[process_ledger.RecoveryObservation, ...]:
    observations: list[process_ledger.RecoveryObservation] = []
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        stdout = run_child(
            clean_binary,
            "reopen",
            root,
            "none",
            process_check_linux.RECOVERY_QUERIES,
        )
        replies = process_check_linux.split_at_ready(
            stdout,
            len(process_check_linux.RECOVERY_QUERIES),
            f"{context} clean SQL recovery observation {pass_number}",
        )
        after = process_check_linux.read_layout(root)
        if after.control != immutable_control or after.wal != immutable_wal:
            fail(f"{context}: control or WAL changed during clean recovery observation {pass_number}")
        if after.data == dirty_data:
            fail(f"{context}: dirty derived data remains after clean recovery observation {pass_number}")
        if expected_data is not None and after.data != expected_data:
            fail(f"{context}: derived data differs from the clean reference after observation {pass_number}")
        if repaired_data is None:
            repaired_data = after.data
        elif after.data != repaired_data:
            fail(f"{context}: derived data changed between clean recovery observations")
        observations.append(process_ledger.RecoveryObservation(items=replies[0], created=replies[1]))
    return tuple(observations)


def evaluate(
    outcome: process_ledger.Outcome,
    operations: tuple[process_ledger.OperationResponse, ...],
    recoveries: tuple[process_ledger.RecoveryObservation, ...],
    context: str,
) -> process_ledger.LedgerReport:
    try:
        return process_ledger.evaluate_process_run(
            process_ledger.ProcessRun(outcome, operations, recoveries)
        )
    except process_ledger.LedgerMismatch as error:
        fail(f"independent SQL ledger rejected {context}: {error}")


def prepare_reference_states(
    clean_binary: Path,
    parent: Path,
) -> tuple[process_check_linux.FileSnapshot, process_check_linux.FileSnapshot, bytes, bytes, bytes]:
    old_root = parent / "reference-old-state"
    process_check_linux._create_empty_root(old_root)
    old_stdout = run_child(clean_binary, "fresh", old_root, "none", process_check_linux.QUERY_PREFIX)
    process_check_linux.split_at_ready(
        old_stdout,
        len(process_ledger.OPERATION_PREFIX),
        "clean pre-COMMIT SQL prefix",
    )
    old_state = process_check_linux.read_layout(old_root)
    old_dirty = process_check_linux.seed_dirty_data(old_root)
    old_recoveries = recover_twice(
        clean_binary,
        old_root,
        immutable_control=old_state.control,
        immutable_wal=old_state.wal,
        dirty_data=old_dirty,
        expected_data=None,
        context="clean pre-COMMIT reference",
    )
    evaluate(
        process_ledger.Outcome.PRE_MARKER,
        _operations(old_stdout, commit_delivered=False, context="clean pre-COMMIT reference"),
        old_recoveries,
        "clean pre-COMMIT reference",
    )
    old_repaired_data = process_check_linux.read_layout(old_root).data

    committed_root = parent / "reference-committed-state"
    process_check_linux._create_empty_root(committed_root)
    committed_stdout = run_child(clean_binary, "fresh", committed_root, "none", FRESH_QUERIES)
    process_check_linux.split_at_ready(committed_stdout, 7, "clean acknowledged COMMIT")
    committed_state = process_check_linux.read_layout(committed_root)
    committed_dirty = process_check_linux.seed_dirty_data(committed_root)
    committed_recoveries = recover_twice(
        clean_binary,
        committed_root,
        immutable_control=committed_state.control,
        immutable_wal=committed_state.wal,
        dirty_data=committed_dirty,
        expected_data=None,
        context="clean acknowledged COMMIT reference",
    )
    evaluate(
        process_ledger.Outcome.CLEAN,
        _operations(committed_stdout, commit_delivered=True, context="clean acknowledged COMMIT reference"),
        committed_recoveries,
        "clean acknowledged COMMIT reference",
    )
    committed_repaired_data = process_check_linux.read_layout(committed_root).data
    return old_state, committed_state, committed_stdout, old_repaired_data, committed_repaired_data


def check_completed_caps(clean_binary: Path, partial_binary: Path, parent: Path) -> bytes:
    clean_root = parent / "complete-clean-publication"
    capped_root = parent / "complete-capped-publication"
    process_check_linux._create_empty_root(clean_root)
    process_check_linux._create_empty_root(capped_root)
    clean_stdout = run_child(clean_binary, "fresh", clean_root, "none", FRESH_QUERIES)
    capped_stdout = run_child(partial_binary, "fresh", capped_root, "none", FRESH_QUERIES)
    process_check_linux.split_at_ready(clean_stdout, 7, "clean completed publication")
    process_check_linux.split_at_ready(capped_stdout, 7, "capped completed publication")
    if capped_stdout != clean_stdout:
        fail("capped completed publication SQL replies differ byte-for-byte from clean binary")
    clean_files = database_files(clean_root)
    capped_files = database_files(capped_root)
    if capped_files != clean_files:
        fail("capped completed publication files differ byte-for-byte from clean binary")

    clean_repair_root = parent / "complete-clean-repair"
    capped_repair_root = parent / "complete-capped-repair"
    process_check_linux._create_empty_root(clean_repair_root)
    process_check_linux._create_empty_root(capped_repair_root)
    clean_operations_raw = run_child(clean_binary, "fresh", clean_repair_root, "none", FRESH_QUERIES)
    capped_operations_raw = run_child(partial_binary, "fresh", capped_repair_root, "none", FRESH_QUERIES)
    clean_operations = _operations(clean_operations_raw, commit_delivered=True, context="clean repair fixture")
    capped_operations = _operations(capped_operations_raw, commit_delivered=True, context="capped repair fixture")
    if clean_operations_raw != capped_operations_raw:
        fail("capped repair fixture SQL replies differ byte-for-byte from clean binary")
    clean_before = process_check_linux.read_layout(clean_repair_root)
    capped_before = process_check_linux.read_layout(capped_repair_root)
    if clean_before != capped_before:
        fail("capped repair fixture files differ before data repair")

    clean_dirty = process_check_linux.seed_dirty_data(clean_repair_root)
    capped_dirty = process_check_linux.seed_dirty_data(capped_repair_root)
    if clean_dirty != capped_dirty:
        fail("clean and capped repair fixtures did not receive identical dirty bytes")
    clean_replies = run_child(
        clean_binary, "reopen", clean_repair_root, "none", process_check_linux.RECOVERY_QUERIES
    )
    capped_replies = run_child(
        partial_binary, "reopen", capped_repair_root, "none", process_check_linux.RECOVERY_QUERIES
    )
    clean_recovery = process_check_linux.split_at_ready(clean_replies, 2, "clean completed repair")
    capped_recovery = process_check_linux.split_at_ready(capped_replies, 2, "capped completed repair")
    if capped_replies != clean_replies:
        fail("capped completed repair SQL replies differ byte-for-byte from clean binary")
    clean_after_first = process_check_linux.read_layout(clean_repair_root)
    capped_after_first = process_check_linux.read_layout(capped_repair_root)
    if clean_after_first != capped_after_first:
        fail("capped completed repair differs from clean immediately after the first reopen")
    if clean_after_first.control != clean_before.control or clean_after_first.wal != clean_before.wal:
        fail("first clean data repair changed its committed control or WAL bytes")
    if clean_after_first.data == clean_dirty:
        fail("first clean repair reopen left its data file dirty")
    clean_files_after_first = database_files(clean_repair_root)
    capped_files_after_first = database_files(capped_repair_root)
    if clean_files_after_first != capped_files_after_first:
        fail("capped completed repair database files differ after the first reopen")
    clean_replies_second = run_child(
        clean_binary, "reopen", clean_repair_root, "none", process_check_linux.RECOVERY_QUERIES
    )
    capped_replies_second = run_child(
        partial_binary, "reopen", capped_repair_root, "none", process_check_linux.RECOVERY_QUERIES
    )
    clean_recovery_second = process_check_linux.split_at_ready(
        clean_replies_second, 2, "second clean completed repair"
    )
    capped_recovery_second = process_check_linux.split_at_ready(
        capped_replies_second, 2, "second capped completed repair"
    )
    if capped_replies_second != clean_replies_second:
        fail("second capped completed repair SQL replies differ byte-for-byte from clean binary")
    if clean_replies_second != clean_replies or capped_replies_second != capped_replies:
        fail("completed repair SQL replies changed on the second clean reopen")
    clean_after = process_check_linux.read_layout(clean_repair_root)
    capped_after = process_check_linux.read_layout(capped_repair_root)
    if clean_after != capped_after:
        differences = tuple(
            name for name in ("control", "wal", "data")
            if getattr(clean_after, name) != getattr(capped_after, name)
        )
        fail(f"capped completed data repair files differ from clean binary: {differences}")
    if clean_after != clean_after_first or capped_after != capped_after_first:
        fail("completed data repair file bytes changed between the first and second reopen")
    clean_files_after_second = database_files(clean_repair_root)
    capped_files_after_second = database_files(capped_repair_root)
    if clean_files_after_second != capped_files_after_second:
        fail("capped completed data repair database files differ from clean binary")
    if clean_files_after_second != clean_files_after_first or capped_files_after_second != capped_files_after_first:
        fail("completed repair database files changed between the first and second reopen")
    if clean_after.control != clean_before.control or clean_after.wal != clean_before.wal:
        fail("clean data repair changed its committed control or WAL bytes")
    if clean_after.data == clean_dirty:
        fail("clean repair fixture remained dirty after reopen")
    evaluate(
        process_ledger.Outcome.CLEAN,
        clean_operations,
        (
            process_ledger.RecoveryObservation(clean_recovery[0], clean_recovery[1]),
            process_ledger.RecoveryObservation(clean_recovery_second[0], clean_recovery_second[1]),
        ),
        "clean completed repair",
    )
    evaluate(
        process_ledger.Outcome.CLEAN,
        capped_operations,
        (
            process_ledger.RecoveryObservation(capped_recovery[0], capped_recovery[1]),
            process_ledger.RecoveryObservation(capped_recovery_second[0], capped_recovery_second[1]),
        ),
        "capped completed repair replies",
    )
    print("completion: capped publication and data repair files and SQL replies match clean binary")
    return clean_after.data


def check_partial_publication(
    clean_binary: Path,
    partial_binary: Path,
    parent: Path,
    event: str,
    old_state: process_check_linux.FileSnapshot,
    committed_state: process_check_linux.FileSnapshot,
    committed_stdout: bytes,
    old_repaired_data: bytes,
) -> None:
    root = parent / event
    process_check_linux._create_empty_root(root)
    capture = process_interrupt.supervise_interruption(
        partial_binary,
        "fresh",
        root,
        event,
        FRESH_QUERIES,
    )
    require_supervised_sigkill(capture, event)
    require_lock_released(root, event)
    expected_replies = process_check_linux.split_at_ready(committed_stdout, 7, "clean COMMIT reference")
    process_check_linux.split_at_ready(capture.stdout, 6, f"{event} stopped SQL prefix")
    if capture.stdout != b"".join(expected_replies[:6]):
        fail(f"{event}: stopped SQL output differs from clean six-reply prefix")
    after_stop = process_check_linux.read_layout(root)
    if event == "partial_wal_write":
        prefix_bytes = append_prefix_length(
            old_state.wal,
            committed_state.wal,
            after_stop.wal,
            WAL_WRITE_REQUEST_CAP,
            event,
        )
        if after_stop.control != old_state.control or after_stop.data != old_state.data:
            fail("partial WAL stop changed the old control or data image")
        prefix_evidence = f"exact WAL append prefix length {prefix_bytes} bytes"
    elif event == "partial_body_write":
        slot = CONTROL_HEADER_BYTES + 2 * CONTROL_SLOT_BYTES
        old_body = old_state.control[slot : slot + CONTROL_BODY_BYTES]
        complete_body = committed_state.control[slot : slot + CONTROL_BODY_BYTES]
        observed_body = after_stop.control[slot : slot + CONTROL_BODY_BYTES]
        candidates = in_place_prefix_lengths(
            old_body,
            complete_body,
            observed_body,
            BODY_WRITE_REQUEST_CAP,
            event,
        )
        if after_stop.control[:slot] != old_state.control[:slot]:
            fail("partial control body stop changed earlier control slots")
        if after_stop.control[slot + CONTROL_BODY_BYTES :] != old_state.control[slot + CONTROL_BODY_BYTES :]:
            fail("partial control body stop changed bytes outside the slot body")
        if after_stop.control[slot + CONTROL_SLOT_BYTES - 1] != 0:
            fail("partial control body stop changed the third publication marker")
        if after_stop.wal != committed_state.wal or after_stop.data != old_state.data:
            fail("partial control body stop did not leave complete WAL and old data bytes")
        prefix_evidence = (
            "control body write count candidates under the 11-byte cap: "
            + ", ".join(str(count) for count in candidates)
        )
    else:
        fail(f"unsupported partial publication event {event!r}")

    dirty = process_check_linux.seed_dirty_data(root)
    dirty_state = process_check_linux.read_layout(root)
    if dirty_state.control != after_stop.control or dirty_state.wal != after_stop.wal:
        fail(f"{event}: dirty repair fixture changed publication evidence")
    recoveries = recover_twice(
        clean_binary,
        root,
        immutable_control=after_stop.control,
        immutable_wal=after_stop.wal,
        dirty_data=dirty,
        expected_data=old_repaired_data,
        context=event,
    )
    report = evaluate(
        process_ledger.Outcome.PRE_MARKER,
        _operations(capture.stdout, commit_delivered=False, context=event),
        recoveries,
        event,
    )
    if report.recovered_state is not process_ledger.RecoveryState.UNPUBLISHED:
        fail(f"{event}: expected the old whole state after pre-marker interruption")
    print(
        f"{event}: supervisor SIGSTOP then SIGKILL; {prefix_evidence}; "
        "lock contended at stop and reacquired after kill; two clean SQL reopens returned old whole state"
    )


def check_partial_repair(
    clean_binary: Path,
    partial_binary: Path,
    parent: Path,
    committed_state: process_check_linux.FileSnapshot,
    committed_repaired_data: bytes,
    committed_stdout: bytes,
) -> None:
    root = parent / "partial_repair_write"
    process_check_linux._create_empty_root(root)
    fresh_stdout = run_child(clean_binary, "fresh", root, "none", FRESH_QUERIES)
    if fresh_stdout != committed_stdout:
        fail("acknowledged repair fixture SQL replies differ from clean commit reference")
    operations = _operations(fresh_stdout, commit_delivered=True, context="acknowledged repair fixture")
    committed = process_check_linux.read_layout(root)
    if committed != committed_state:
        fail("acknowledged repair fixture files differ from clean commit reference")
    dirty = process_check_linux.seed_dirty_data(root)
    before_stop = process_check_linux.read_layout(root)
    if before_stop.control != committed.control or before_stop.wal != committed.wal or before_stop.data != dirty:
        fail("dirty repair fixture does not preserve the acknowledged WAL/control state")

    capture = process_interrupt.supervise_interruption(
        partial_binary,
        "reopen",
        root,
        "partial_repair_write",
        process_check_linux.RECOVERY_QUERIES,
    )
    require_supervised_sigkill(capture, "partial_repair_write")
    require_lock_released(root, "partial_repair_write")
    if capture.stdout:
        fail(f"partial repair stop delivered SQL bytes before recovery completed: {capture.stdout[:128]!r}")
    after_stop = process_check_linux.read_layout(root)
    if after_stop.control != committed.control or after_stop.wal != committed.wal:
        fail("partial data repair changed acknowledged control or WAL bytes")
    candidates = in_place_prefix_lengths(
        dirty,
        committed_repaired_data,
        after_stop.data,
        DATA_WRITE_REQUEST_CAP,
        "partial data repair",
    )

    recoveries = recover_twice(
        clean_binary,
        root,
        immutable_control=committed.control,
        immutable_wal=committed.wal,
        dirty_data=dirty,
        expected_data=committed_repaired_data,
        context="partial acknowledged data repair",
    )
    report = evaluate(
        process_ledger.Outcome.CLEAN,
        operations,
        recoveries,
        "partial acknowledged data repair",
    )
    if not report.commit_acknowledged or report.recovered_state is not process_ledger.RecoveryState.PUBLISHED:
        fail("interrupted repair failed to retain the acknowledged COMMIT")
    print(
        "partial_repair_write: supervisor SIGSTOP then SIGKILL after the first capped pwrite; "
        f"data repair byte count candidates under the 1,021-byte cap: {candidates}; "
        "lock contended at stop "
        "and reacquired after kill; two clean SQL reopens retained acknowledged COMMIT"
    )


def check(clean_path: Path, partial_path: Path) -> None:
    if not sys.platform.startswith("linux"):
        fail("tests/linux_partial/check.py requires Linux")
    clean_binary = require_executable(clean_path, "clean")
    partial_binary = require_executable(partial_path, "partial")
    if clean_binary == partial_binary:
        fail("clean and partial probes must be separate executable files")

    parent = Path(tempfile.mkdtemp(prefix="bloodpg-linux-partial-")).resolve(strict=True)
    os.chmod(parent, 0o700)
    try:
        parent_info = parent.stat()
        if stat.S_IMODE(parent_info.st_mode) != 0o700 or parent_info.st_uid != os.geteuid():
            fail(f"private evidence root has unexpected mode or owner: {parent}")
        old_state, committed_state, committed_stdout, old_repaired_data, committed_repaired_data = (
            prepare_reference_states(clean_binary, parent)
        )
        completed_repaired_data = check_completed_caps(clean_binary, partial_binary, parent)
        if completed_repaired_data != committed_repaired_data:
            fail("capped completed repair differs from the clean committed data image")
        for event in PARTIAL_EVENTS:
            check_partial_publication(
                clean_binary,
                partial_binary,
                parent,
                event,
                old_state,
                committed_state,
                committed_stdout,
                old_repaired_data,
            )
        check_partial_repair(
            clean_binary,
            partial_binary,
            parent,
            committed_state,
            committed_repaired_data,
            committed_stdout,
        )
    except BaseException as error:
        print(
            f"preserved private partial-write evidence at {parent}: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        raise
    else:
        try:
            shutil.rmtree(parent)
        except OSError as error:
            fail(f"could not remove successful private evidence workspace {parent}: {error}")


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_partial/check.py ABSOLUTE_CLEAN_BINARY ABSOLUTE_PARTIAL_BINARY")
    check(Path(args[0]).expanduser(), Path(args[1]).expanduser())
    print("linux partial-write smoke passed; constrained requests only, no power-loss claim")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux partial-write check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
