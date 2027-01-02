#!/usr/bin/env python3
"""Run publication-to-partial-repair interruption cases on private Linux roots."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import fcntl
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import time
from typing import Final


TEST_DIR = Path(__file__).resolve().parent
if str(TEST_DIR) not in sys.path:
    sys.path.insert(0, str(TEST_DIR))

import check  # noqa: E402
import repair_build  # noqa: E402


REPAIR_BOUNDARIES: Final = (
    check.Boundary.MARKER_SYNCED_REPLY_LOST,
    check.Boundary.COMMIT_ACKNOWLEDGED,
)
REPAIR_EVENTS: Final = {
    check.Boundary.MARKER_SYNCED_REPLY_LOST: "after_marker_sync",
    check.Boundary.COMMIT_ACKNOWLEDGED: "post_reply",
}
REPAIR_STOP_TIMEOUT_SECONDS: Final = 10.0
REPAIR_KILL_TIMEOUT_SECONDS: Final = 60.0
REPAIR_DATA_MODE: Final = 0o600
REPAIR_DIRECTORY_MODE: Final = 0o700


def fail(message: str) -> None:
    raise check.CheckError(message)


def _database_directory(root: Path) -> Path:
    return root / check.check_linux.DATABASE_NAME


def _require_private_directory(path: Path) -> None:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"cannot stat private database directory {path}: {error}")
    if not stat.S_ISDIR(info.st_mode):
        fail(f"private database path is not a directory: {path}")
    if stat.S_IMODE(info.st_mode) != REPAIR_DIRECTORY_MODE:
        fail(f"private database directory has mode {stat.S_IMODE(info.st_mode):04o}: {path}")


def _file_identity(path: Path) -> tuple[int, int]:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"cannot stat private database file {path}: {error}")
    if not stat.S_ISREG(info.st_mode):
        fail(f"private database entry is not a regular file: {path}")
    if stat.S_IMODE(info.st_mode) != REPAIR_DATA_MODE:
        fail(f"private database file has mode {stat.S_IMODE(info.st_mode):04o}: {path}")
    if info.st_nlink != 1:
        fail(f"private database file has {info.st_nlink} hard links: {path}")
    return info.st_dev, info.st_ino


def _file_paths(root: Path) -> dict[str, Path]:
    database = _database_directory(root)
    return {name: database / name for name in sorted(check.check_linux.FILE_NAMES)}


def _write_new_file(path: Path, content: bytes) -> None:
    if type(content) is not bytes:
        fail(f"private file content must be exact bytes: {path}")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, REPAIR_DATA_MODE)
    except OSError as error:
        fail(f"cannot create private copied file {path}: {error}")
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != REPAIR_DATA_MODE:
            fail(f"new private copy has an invalid kind or mode: {path}")
        view = memoryview(content)
        offset = 0
        while offset < len(view):
            try:
                written = os.write(descriptor, view[offset:])
            except OSError as error:
                fail(f"cannot write private copied file {path}: {error}")
            if written <= 0:
                fail(f"private copied file made no write progress: {path}")
            offset += written
    finally:
        os.close(descriptor)


def copy_reference_root(original_root: Path, reference_root: Path) -> None:
    """Byte-copy the four files to distinct private inodes without hardlinks."""

    _require_private_directory(original_root)
    _require_private_directory(_database_directory(original_root))
    check.check_linux.read_layout(original_root)
    if reference_root.exists() or reference_root.is_symlink():
        fail(f"refusing to overwrite an existing reference root: {reference_root}")
    if not reference_root.is_absolute() or reference_root.parent != original_root.parent:
        fail("reference root must be a new sibling of the original private root")
    try:
        reference_root.mkdir(mode=REPAIR_DIRECTORY_MODE)
        os.chmod(reference_root, REPAIR_DIRECTORY_MODE)
        reference_database = _database_directory(reference_root)
        reference_database.mkdir(mode=REPAIR_DIRECTORY_MODE)
        os.chmod(reference_database, REPAIR_DIRECTORY_MODE)
    except OSError as error:
        fail(f"cannot create private reference directories: {error}")
    _require_private_directory(reference_root)
    _require_private_directory(reference_database)

    source_paths = _file_paths(original_root)
    source_bytes: dict[str, bytes] = {}
    for name, source in source_paths.items():
        _file_identity(source)
        try:
            source_bytes[name] = source.read_bytes()
        except OSError as error:
            fail(f"cannot read original database file {source}: {error}")
        _write_new_file(_database_directory(reference_root) / name, source_bytes[name])

    check.check_linux.read_layout(reference_root)
    destination_paths = _file_paths(reference_root)
    source_ids = {_file_identity(path) for path in source_paths.values()}
    destination_ids = {_file_identity(path) for path in destination_paths.values()}
    if len(source_ids) != len(check.check_linux.FILE_NAMES):
        fail("original database files do not have distinct filesystem identities")
    if len(destination_ids) != len(check.check_linux.FILE_NAMES):
        fail("reference database files do not have distinct filesystem identities")
    if source_ids & destination_ids:
        fail("reference database shares an inode with the original root")
    for name, destination in destination_paths.items():
        try:
            copied = destination.read_bytes()
        except OSError as error:
            fail(f"cannot verify private copied file {destination}: {error}")
        if copied != source_bytes[name]:
            fail(f"reference copy differs from original {name} bytes")


def write_dirty_data(root: Path, dirty: bytes) -> None:
    """Overwrite the existing derived data inode and verify every byte."""

    if type(dirty) is not bytes or len(dirty) != repair_build.DATA_FILE_BYTES:
        fail("dirty data image has the wrong type or length")
    path = _database_directory(root) / "data"
    identity_before = _file_identity(path)
    try:
        descriptor = os.open(
            path,
            os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
        )
    except OSError as error:
        fail(f"cannot open derived data file for dirty seeding: {error}")
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != REPAIR_DATA_MODE
            or info.st_nlink != 1
            or (info.st_dev, info.st_ino) != identity_before
            or info.st_size != repair_build.DATA_FILE_BYTES
        ):
            fail("derived data file identity, mode, links, or size changed before seeding")
        offset = 0
        while offset < len(dirty):
            try:
                written = os.pwrite(descriptor, dirty[offset:], offset)
            except OSError as error:
                fail(f"cannot seed derived data file at offset {offset}: {error}")
            if written <= 0:
                fail(f"derived data seed made no write progress at offset {offset}")
            offset += written
        observed = bytearray()
        while len(observed) < len(dirty):
            try:
                chunk = os.pread(descriptor, len(dirty) - len(observed), len(observed))
            except OSError as error:
                fail(f"cannot read back dirty data at offset {len(observed)}: {error}")
            if not chunk:
                fail(f"dirty data readback ended at {len(observed)} bytes")
            observed.extend(chunk)
    finally:
        os.close(descriptor)
    if bytes(observed) != dirty:
        fail("dirty data readback differs from the exact complement image")
    if _file_identity(path) != identity_before:
        fail("dirty seeding replaced or linked the existing data inode")


def _wait_for_repair_marker(
    process: subprocess.Popen[bytes],
    pipes: check._PipeCollector,
    timeout: float,
) -> bytes:
    expected_stderr = (
        b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n"
    )
    deadline = time.monotonic() + timeout
    while True:
        stdout = bytes(pipes.stdout)
        stderr = bytes(pipes.stderr)
        if stdout:
            fail(f"repair stop child wrote unexpected stdout before stopping: {stdout!r}")
        if not expected_stderr.startswith(stderr):
            fail(f"repair stop child stderr diverged from its exact marker: {stderr!r}")
        if stderr == expected_stderr:
            return stderr
        if process.poll() is not None:
            fail("repair stop child exited before its exact stop marker")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail("repair stop marker did not arrive before the deadline")
        pipes.drain(min(remaining, 0.01))


def _wait_for_repair_sigstop(
    process: subprocess.Popen[bytes],
    pipes: check._PipeCollector,
    event: str,
    timeout: float,
    trace: check.ControllerTrace,
) -> check.WaitObservation:
    required = (
        "waitid",
        "P_PID",
        "WSTOPPED",
        "WEXITED",
        "WNOHANG",
        "WNOWAIT",
        "CLD_STOPPED",
        "CLD_EXITED",
    )
    missing = tuple(name for name in required if not hasattr(os, name))
    if missing:
        fail(f"Linux Python runtime lacks waitid support: {', '.join(missing)}")
    deadline = time.monotonic() + timeout
    flags = os.WSTOPPED | os.WEXITED | os.WNOHANG | os.WNOWAIT
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"repair child did not enter SIGSTOP at {event} before the deadline")
        try:
            status = os.waitid(os.P_PID, process.pid, flags)
        except ChildProcessError as error:
            trace.post_kill_metadata["repair_waitid_error"] = str(error)
            fail(f"repair child status was consumed before SIGSTOP at {event}: {error}")
        if status is not None and getattr(status, "si_pid", 0):
            trace.post_kill_metadata["repair_waitid"] = {
                "child_pid": status.si_pid,
                "si_code": status.si_code,
                "si_status": status.si_status,
            }
        if check._wait_status_state(status, event) == "stopped":
            pipes.drain(0)
            return check.WaitObservation(status.si_pid, status.si_code, status.si_status)
        pipes.drain(min(remaining, 0.005))


def _record_repair_capture(
    trace: check.ControllerTrace,
    command: tuple[str, ...],
    stdout: bytes,
    stderr: bytes,
    returncode: int,
    capture_index: int,
) -> None:
    trace.post_kill_captures[capture_index] = (
        "repair-stop",
        check.CommandCapture(command, stdout, stderr, returncode),
    )
    trace.post_kill_metadata["repair_command"] = list(command)
    trace.post_kill_metadata["repair_returncode"] = returncode


def run_stopped_repair_probe(
    repair_binary: Path,
    root: Path,
    trace: check.ControllerTrace,
    *,
    while_stopped: Callable[[], None],
    stop_timeout: float = REPAIR_STOP_TIMEOUT_SECONDS,
    kill_timeout: float = REPAIR_KILL_TIMEOUT_SECONDS,
) -> int:
    """Stop once at the exact repair marker, then kill and reap the direct child."""

    executable = check._validate_binary_path(repair_binary)
    command = (str(executable), "reopen-interrupt", str(root))
    process: subprocess.Popen[bytes] | None = None
    pipes: check._PipeCollector | None = None
    child_reaped = False
    returncode = -signal.SIGKILL
    wait_observation: check.WaitObservation | None = None
    capture_recorded = False
    capture_index: int | None = None
    try:
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=check.check_linux._environment(root.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            umask=0o077,
        )
        trace.post_kill_metadata["repair_pid"] = process.pid
        pipes = check._PipeCollector(process)
        capture_index = len(trace.post_kill_captures)
        trace.post_kill_captures.append(
            ("repair-stop", check.CommandCapture(command, b"", b"", -signal.SIGSTOP))
        )
        marker = _wait_for_repair_marker(process, pipes, stop_timeout)
        wait_observation = _wait_for_repair_sigstop(
            process,
            pipes,
            "partial_repair_write",
            stop_timeout,
            trace,
        )
        pipes.drain(0)
        stdout = bytes(pipes.stdout)
        stderr = bytes(pipes.stderr)
        if stdout:
            fail(f"stopped repair child wrote unexpected stdout: {stdout!r}")
        written = repair_build.parse_repair_stop(stderr)
        if stderr != marker:
            fail("repair stop child output changed after the exact marker was captured")

        trace.post_kill_metadata["repair_waitid"] = {
            "child_pid": wait_observation.child_pid,
            "si_code": wait_observation.si_code,
            "si_status": wait_observation.si_status,
        }
        while_stopped()
        returncode, killed = check._kill_and_reap(process, pipes, kill_timeout)
        child_reaped = True
        if not killed or returncode != -signal.SIGKILL:
            fail(f"repair child was not SIGKILLed and reaped: {returncode}")
        stdout = bytes(pipes.stdout)
        stderr = bytes(pipes.stderr)
        if stdout or stderr != marker:
            fail("repair child output changed while it was killed and reaped")
        if capture_index is None:
            fail("repair child capture slot was not reserved before supervision")
        _record_repair_capture(trace, command, stdout, stderr, returncode, capture_index)
        capture_recorded = True
        trace.post_kill_metadata["repair_killed"] = True
        trace.post_kill_metadata["repair_reaped"] = True
        return written
    except BaseException as error:
        if process is not None and pipes is not None and not child_reaped:
            try:
                returncode, killed = check._kill_and_reap(process, pipes, kill_timeout)
                child_reaped = True
                trace.post_kill_metadata["repair_killed"] = killed
                trace.post_kill_metadata["repair_reaped"] = True
            except BaseException as cleanup_error:
                trace.post_kill_metadata["repair_cleanup_error"] = (
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
        if process is not None and pipes is not None and not capture_recorded and capture_index is not None:
            _record_repair_capture(
                trace,
                command,
                bytes(pipes.stdout),
                bytes(pipes.stderr),
                returncode,
                capture_index,
            )
            capture_recorded = True
        try:
            trace.snapshots["repair-failure-root"] = check.check_linux.read_layout(root)
        except Exception as snapshot_error:
            trace.post_kill_metadata["repair_failure_snapshot_error"] = (
                f"{type(snapshot_error).__name__}: {snapshot_error}"
            )
        if wait_observation is not None:
            trace.post_kill_metadata["repair_waitid"] = {
                "child_pid": wait_observation.child_pid,
                "si_code": wait_observation.si_code,
                "si_status": wait_observation.si_status,
            }
        trace.post_kill_metadata["repair_error"] = f"{type(error).__name__}: {error}"
        cleanup_detail = trace.post_kill_metadata.get("repair_cleanup_error")
        if cleanup_detail is not None:
            raise check.CheckError(f"{error}; repair child cleanup failed: {cleanup_detail}") from error
        raise
    finally:
        if pipes is not None:
            pipes.close()
        if process is not None:
            for handle in (process.stdout, process.stderr):
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass


def _probe_lock_reacquisition(lock_path: Path) -> None:
    flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(lock_path, flags)
    except OSError as error:
        fail(f"cannot independently open the repair lock file after kill: {error}")
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            fail(f"repair lock remained held after the child was reaped: {error}")
        except OSError as error:
            fail(f"repair lock reacquisition failed: {error}")
        fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _run_reference_reopen(
    publication_binary: Path,
    reference_root: Path,
    trace: check.ControllerTrace,
) -> check.check_linux.FileSnapshot:
    command = (str(publication_binary), "reopen-interrupt", str(reference_root))
    capture = check._run_bounded_command(command, reference_root, check.REOPEN_TIMEOUT_SECONDS, trace)
    trace.post_kill_captures.append(("repair-reference-reopen", capture))
    if capture.returncode != 0:
        fail(f"independent clean reference reopen exited {capture.returncode}")
    if capture.stderr:
        fail(f"independent clean reference reopen wrote stderr: {capture.stderr!r}")
    recovered_end = check.parse_recovered_end(capture.stdout)
    if recovered_end != check.INTERRUPT_WAL_ENDS.after_commit:
        fail(f"independent clean reference recovered end {recovered_end}, expected 12472")
    if check.rows_for_verified_end(recovered_end, check.INTERRUPT_WAL_ENDS) != ((1, 10), (2, 201)):
        fail("independent clean reference does not map to the exact committed rows")
    snapshot = check.check_linux.read_layout(reference_root)
    trace.snapshots["repair-reference-clean"] = snapshot
    return snapshot


def run_post_kill_repair(
    publication_binary: Path,
    repair_binary: Path,
    root: Path,
    boundary: check.Boundary,
    trace: check.ControllerTrace,
) -> Path:
    """Run the repair stop and return only the separate clean reference root."""

    if boundary not in REPAIR_BOUNDARIES:
        fail("repair handoff supports only after_marker_sync and post_reply")
    if trace.private_root is None:
        fail("repair handoff has no private run root")
    published = check.check_linux.read_layout(root)
    trace.snapshots["repair-published-before"] = published
    if trace.snapshots.get("stopped-child") != published:
        fail("published root changed between the publication lock refusal and repair handoff")

    reference_root = trace.private_root / "repair-reference-root"
    copy_reference_root(root, reference_root)
    reference_initial = check.check_linux.read_layout(reference_root)
    trace.snapshots["repair-reference-copied"] = reference_initial
    if reference_initial != published:
        fail("byte-copied reference does not match the published root")

    publication_executable = check._validate_binary_path(publication_binary)
    _run_reference_reopen(publication_executable, reference_root, trace)
    reference_clean = check.check_linux.read_layout(reference_root)
    if reference_clean.control != published.control or reference_clean.wal != published.wal:
        fail("clean reference reopen changed control or WAL bytes")
    if len(reference_clean.data) != repair_build.DATA_FILE_BYTES:
        fail("clean reference data image has an unexpected length")

    dirty = repair_build.dirty_complement(reference_clean.data)
    write_dirty_data(root, dirty)
    dirty_snapshot = check.check_linux.read_layout(root)
    trace.snapshots["repair-dirty-seeded"] = dirty_snapshot
    if dirty_snapshot.data != dirty:
        fail("actual root did not retain the complete dirty complement image")
    if dirty_snapshot.control != published.control or dirty_snapshot.wal != published.wal:
        fail("dirty seeding changed published control or WAL bytes")

    lock_path = _database_directory(root) / "lock"

    def verify_held_repair_lock() -> None:
        check.process_supervision.probe_exclusive_lock(lock_path)
        trace.post_kill_metadata["repair_lock_contention"] = [
            "exclusive:contended",
            "shared:contended",
        ]
        capture_count = len(trace.reopen_captures)
        check._verify_held_lock_rejection(
            publication_executable,
            root,
            trace,
            snapshot_prefix="repair",
        )
        if len(trace.reopen_captures) != capture_count + 1:
            fail("repair lock refusal did not record exactly one clean publication-probe child")
        refusal = trace.reopen_captures[-1]
        trace.post_kill_captures.append(("repair-lock-refusal", refusal))
        trace.post_kill_metadata["repair_lock_refusal"] = {
            "returncode": refusal.returncode,
            "stdout_bytes": len(refusal.stdout),
            "stderr_bytes": len(refusal.stderr),
        }

    written = run_stopped_repair_probe(
        repair_binary,
        root,
        trace,
        while_stopped=verify_held_repair_lock,
    )

    _probe_lock_reacquisition(lock_path)
    trace.post_kill_metadata["repair_lock_reacquired_after_kill"] = True
    partial = check.check_linux.read_layout(root)
    trace.snapshots["repair-partial-after-kill"] = partial
    if partial.control != published.control or partial.wal != published.wal:
        fail("interrupted repair changed published control or WAL bytes")
    repair_build.verify_partial_image(reference_clean.data, dirty, partial.data, written)
    return reference_root


def run_repair_controller(
    publication_binary: Path,
    repair_binary: Path,
    boundary: check.Boundary,
) -> check.ControllerResult:
    if boundary not in REPAIR_BOUNDARIES:
        fail("repair controller supports only after_marker_sync and post_reply")
    publication_executable = check._validate_binary_path(publication_binary)
    repair_executable = check._validate_binary_path(repair_binary)

    def handoff(
        executable: Path,
        root: Path,
        selected_boundary: check.Boundary,
        trace: check.ControllerTrace,
    ) -> Path:
        if executable != publication_executable:
            fail("publication controller passed a different executable to repair handoff")
        return run_post_kill_repair(
            publication_executable,
            repair_executable,
            root,
            selected_boundary,
            trace,
        )

    return check.run_controller(
        publication_executable,
        boundary,
        post_kill_repair=handoff,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("publication_probe", type=Path, help="staged publication probe")
    parser.add_argument("repair_probe", type=Path, help="staged recovery-only repair probe")
    parser.add_argument(
        "event",
        nargs="?",
        choices=tuple(REPAIR_EVENTS.values()),
        help="run one repair event; by default run both required events",
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    selected = (
        tuple(boundary for boundary, event in REPAIR_EVENTS.items() if event == args.event)
        if args.event is not None
        else REPAIR_BOUNDARIES
    )
    try:
        for boundary in selected:
            result = run_repair_controller(args.publication_probe, args.repair_probe, boundary)
            print(
                f"{result.trace.event}: rows={result.report.recovered_rows!r} "
                f"certified_end={result.report.certified_wal_end} "
                f"commit_acknowledged={result.report.commit_acknowledged} "
                f"evidence={result.evidence_dir}"
            )
    except (check.CheckError, OSError, subprocess.SubprocessError) as error:
        print(f"multi-session repair interruption failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
