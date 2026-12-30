"""Supervise synthetic Linux publication and repair interruption schedules."""

from __future__ import annotations

from dataclasses import dataclass, field
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import selectors
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

import check_linux
from ledger import (
    LedgerReport,
    LedgerMismatch,
    MAX_RESPONSE_BYTES,
    OPERATION_PREFIX,
    OperationResponse,
    Outcome,
    ProcessRun,
    RecoveryObservation,
    evaluate_process_run,
)


PUBLICATION_PHASES = (
    "wal_write",
    "wal_sync",
    "body_write",
    "body_sync",
    "marker_write",
    "marker_sync",
    "reply",
)
PUBLICATION_EVENTS = tuple(
    f"{boundary}_{phase}"
    for phase in PUBLICATION_PHASES
    for boundary in ("before", "after")
)
REPAIR_EVENTS = (
    "before_repair_write",
    "after_repair_write",
    "before_repair_sync",
    "after_repair_sync",
)
STOP_PREFIX = b"STOP "
MAX_STDOUT_BYTES = MAX_RESPONSE_BYTES * 8
MAX_STDERR_BYTES = 4096
MAX_ARTIFACT_DIRECTORY_ENTRIES = 128


class CheckError(RuntimeError):
    """An actionable failure in the isolated process-interruption check."""


@dataclass
class ProcessCapture:
    command: tuple[str, ...]
    stdin: bytes
    stdout: bytes = b""
    stderr: bytes = b""
    returncode: int | None = None
    stop_verified: bool = False
    lock_contended: bool | None = None
    killed_by_supervisor: bool = False
    error: str | None = None


@dataclass
class ScenarioTrace:
    kind: str
    event: str
    root: Path
    scenario_dir: Path
    mount: dict[str, object]
    captures: list[ProcessCapture] = field(default_factory=list)
    snapshots: list[tuple[str, check_linux.FileSnapshot]] = field(default_factory=list)
    snapshot_errors: list[tuple[str, str]] = field(default_factory=list)
    operations: list[OperationResponse] = field(default_factory=list)
    recoveries: list[RecoveryObservation] = field(default_factory=list)
    outcome: Outcome | None = None
    ledger_report: LedgerReport | None = None


def fail(message: str) -> None:
    raise CheckError(message)


def outcome_for_publication_event(event: str) -> Outcome:
    if event not in PUBLICATION_EVENTS:
        fail(f"unsupported publication event {event!r}")
    if event in ("after_marker_write", "before_marker_sync"):
        return Outcome.MARKER_UNCERTAIN
    if event in ("after_marker_sync", "before_reply"):
        return Outcome.MARKER_SYNCED_REPLY_LOST
    if event == "after_reply":
        return Outcome.CLEAN
    return Outcome.PRE_MARKER


def command_for(
    executable: Path,
    mode: str,
    root: Path,
    event: str,
) -> tuple[str, ...]:
    if mode not in ("fresh", "reopen"):
        fail(f"unsupported instrumented child mode {mode!r}")
    if not executable.is_absolute() or not root.is_absolute():
        fail("instrumented binary and private root paths must be absolute")
    return (str(executable), mode, str(root), event)


def probe_exclusive_lock(lock_path: Path) -> None:
    """Require both shared and exclusive opens to contend with the child."""
    flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(lock_path, flags)
    except OSError as error:
        fail(f"cannot independently open the child's lock file {lock_path}: {error}")
    try:
        for mode, name in (
            (fcntl.LOCK_EX, "exclusive"),
            (fcntl.LOCK_SH, "shared"),
        ):
            try:
                fcntl.flock(descriptor, mode | fcntl.LOCK_NB)
            except BlockingIOError as error:
                if error.errno in (errno.EACCES, errno.EAGAIN):
                    continue
                fail(f"independent {name} lock probe failed with errno {error.errno}: {error}")
            except OSError as error:
                fail(f"independent {name} lock probe failed: {error}")
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                if name == "exclusive":
                    fail("instrumented child did not retain an exclusive lock at STOP")
                fail("instrumented child retained only a shared lock at STOP")
    finally:
        os.close(descriptor)


def _append_bounded(target: bytearray, data: bytes, limit: int, stream: str) -> None:
    if len(target) + len(data) > limit:
        remaining = max(limit + 1 - len(target), 0)
        target.extend(data[:remaining])
        fail(f"instrumented child {stream} exceeded the {limit}-byte capture bound")
    target.extend(data)


def _wait_for_kernel_sigstop(
    process: subprocess.Popen[bytes],
    deadline: float,
    event: str,
) -> None:
    """Observe an unconsumed direct-child stop or exit status with waitid."""
    required = ("waitid", "P_PID", "WSTOPPED", "WEXITED", "WNOHANG", "WNOWAIT")
    missing = tuple(name for name in required if not hasattr(os, name))
    if missing:
        fail(f"Linux Python runtime lacks waitid stop support: {', '.join(missing)}")
    flags = os.WSTOPPED | os.WEXITED | os.WNOHANG | os.WNOWAIT
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"instrumented child did not self-stop at {event} before the deadline")
        try:
            status = os.waitid(os.P_PID, process.pid, flags)
        except ChildProcessError as error:
            fail(f"direct child status was consumed before waitid confirmed {event}: {error}")
        if status is not None and status.si_pid:
            if status.si_code == os.CLD_STOPPED:
                if status.si_status != signal.SIGSTOP:
                    fail(
                        f"instrumented child stopped with signal {status.si_status} at {event}; "
                        f"expected SIGSTOP ({signal.SIGSTOP})"
                    )
                return
            if status.si_code == os.CLD_EXITED:
                fail(
                    f"instrumented child exited with status {status.si_status} after STOP {event} "
                    "instead of self-stopping"
                )
            fail(
                f"instrumented child changed state after STOP {event}: "
                f"si_code={status.si_code}, si_status={status.si_status}"
            )
        time.sleep(min(0.005, remaining))


def _capture_read(
    selector: selectors.BaseSelector,
    key: selectors.SelectorKey,
    buffers: dict[str, bytearray],
) -> bool:
    stream = str(key.data)
    descriptor = int(key.fd)
    try:
        data = os.read(descriptor, 65536)
    except BlockingIOError:
        return False
    if not data:
        selector.unregister(descriptor)
        return True
    _append_bounded(
        buffers[stream],
        data,
        MAX_STDOUT_BYTES if stream == "stdout" else MAX_STDERR_BYTES,
        stream,
    )
    return False


def _drain_after_exit(
    process: subprocess.Popen[bytes],
    stdout: bytearray,
    stderr: bytearray,
    timeout_seconds: float,
) -> None:
    selector = selectors.DefaultSelector()
    buffers = {"stdout": stdout, "stderr": stderr}
    for stream, handle in (("stdout", process.stdout), ("stderr", process.stderr)):
        if handle is None:
            continue
        descriptor = handle.fileno()
        os.set_blocking(descriptor, False)
        selector.register(descriptor, selectors.EVENT_READ, stream)
    deadline = time.monotonic() + timeout_seconds
    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail("child output pipes did not close after the direct child was reaped")
            ready = selector.select(remaining)
            if not ready:
                fail("child output pipes did not close after the direct child was reaped")
            for key, _ in ready:
                _capture_read(selector, key, buffers)
    finally:
        selector.close()


def supervise_interruption(
    executable: Path,
    mode: str,
    root: Path,
    event: str,
    queries: tuple[str, ...],
    *,
    trace: ScenarioTrace | None = None,
    timeout_seconds: float = check_linux.PROCESS_TIMEOUT_SECONDS,
) -> ProcessCapture:
    """Send Q/X input, observe one STOP, check the lock, SIGKILL, and reap."""
    command = command_for(executable, mode, root, event)
    stdin_bytes = check_linux.query_stream(queries)
    capture = ProcessCapture(command=command, stdin=stdin_bytes)
    if trace is not None:
        trace.captures.append(capture)

    process: subprocess.Popen[bytes] | None = None
    stdout = bytearray()
    stderr = bytearray()
    selector = selectors.DefaultSelector()
    failure: BaseException | None = None
    did_kill = False
    try:
        try:
            process = subprocess.Popen(
                command,
                cwd=root.parent,
                env=check_linux._environment(root.parent),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
                umask=0,
            )
        except OSError as error:
            fail(f"could not start instrumented child {' '.join(command)}: {error}")

        if process.stdin is None or process.stdout is None or process.stderr is None:
            fail("instrumented child did not receive all three private pipes")
        stdin_fd = process.stdin.fileno()
        stdout_fd = process.stdout.fileno()
        stderr_fd = process.stderr.fileno()
        for descriptor in (stdin_fd, stdout_fd, stderr_fd):
            os.set_blocking(descriptor, False)
        selector.register(stdin_fd, selectors.EVENT_WRITE, "stdin")
        selector.register(stdout_fd, selectors.EVENT_READ, "stdout")
        selector.register(stderr_fd, selectors.EVENT_READ, "stderr")

        input_offset = 0
        stdin_open = True
        event_line_seen = False
        expected_line = STOP_PREFIX + event.encode("ascii") + b"\n"
        deadline = time.monotonic() + timeout_seconds
        buffers = {"stdout": stdout, "stderr": stderr}

        while not event_line_seen:
            returncode = process.poll()
            if returncode is not None:
                fail(
                    f"instrumented child exited {returncode} before blocking at {event}: "
                    f"stdout={bytes(stdout[:512])!r}; stderr={bytes(stderr[:512])!r}"
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail(f"instrumented child exceeded {timeout_seconds:g}s deadline waiting for {event}")
            ready = selector.select(remaining)
            if not ready:
                fail(f"instrumented child exceeded {timeout_seconds:g}s deadline waiting for {event}")

            for key, _ in ready:
                stream = str(key.data)
                if stream == "stdin":
                    try:
                        sent = os.write(stdin_fd, stdin_bytes[input_offset:])
                    except BrokenPipeError as error:
                        fail(f"instrumented child closed stdin before Q/X plus EOF: {error}")
                    if sent <= 0:
                        fail("instrumented child stdin made no progress")
                    input_offset += sent
                    if input_offset == len(stdin_bytes):
                        selector.unregister(stdin_fd)
                        process.stdin.close()
                        stdin_open = False
                else:
                    _capture_read(selector, key, buffers)
                    if stream == "stderr" and b"\n" in stderr:
                        first_line = stderr.split(b"\n", 1)[0] + b"\n"
                        if first_line != expected_line:
                            fail(
                                f"instrumented child stop event mismatch: expected {expected_line!r}, "
                                f"received {first_line!r}"
                            )
                        if stdin_open:
                            fail("instrumented child announced STOP before receiving Q/X and EOF")
                        _wait_for_kernel_sigstop(process, deadline, event)
                        if process.poll() is not None:
                            fail(f"instrumented child exited after kernel stop at {event}")
                        probe_exclusive_lock(root / check_linux.DATABASE_NAME / "lock")
                        capture.stop_verified = True
                        capture.lock_contended = True
                        event_line_seen = True
                        break

        if not capture.stop_verified:
            fail(f"instrumented child did not reach STOP {event}")
    except BaseException as error:
        failure = error
    finally:
        if process is not None:
            try:
                returncode = process.poll()
                if returncode is None:
                    try:
                        os.kill(process.pid, signal.SIGKILL)
                        did_kill = True
                        capture.killed_by_supervisor = True
                    except ProcessLookupError:
                        # The direct child may exit between poll and kill. wait()
                        # below still reaps it; a verified stop will then fail
                        # the required SIGKILL status check.
                        pass
                returncode = process.wait(timeout=max(timeout_seconds, 1.0))
                capture.returncode = returncode
                if capture.stop_verified and (not did_kill or returncode != -signal.SIGKILL):
                    if failure is None:
                        failure = CheckError(
                            f"child at {event} was not reaped with SIGKILL: "
                            f"killed={did_kill}, returncode={returncode}"
                        )
                _drain_after_exit(process, stdout, stderr, max(timeout_seconds, 1.0))
            except BaseException as error:
                if failure is None:
                    failure = error
            finally:
                for handle in (process.stdin, process.stdout, process.stderr):
                    if handle is not None:
                        try:
                            handle.close()
                        except OSError as error:
                            if failure is None:
                                failure = CheckError(f"could not close an instrumented child pipe: {error}")
        selector.close()
        capture.stdout = bytes(stdout)
        capture.stderr = bytes(stderr)

    if failure is not None:
        if isinstance(failure, CheckError):
            raise failure
        raise CheckError(f"instrumented child supervision failed at {event}: {failure}") from failure
    if capture.returncode != -signal.SIGKILL:
        fail(f"instrumented child at {event} returned {capture.returncode}, expected SIGKILL")
    expected_stderr = STOP_PREFIX + event.encode("ascii") + b"\n"
    if capture.stderr != expected_stderr:
        fail(f"instrumented child stderr was not exactly {expected_stderr!r}: {capture.stderr!r}")
    return capture


def _mount_details(path: Path) -> dict[str, object]:
    resolved = path.resolve(strict=True)
    details: dict[str, object] = {
        "kernel": platform.uname()._asdict(),
        "python": sys.version,
        "path": str(resolved),
    }
    try:
        info = os.statvfs(resolved)
        details["statvfs"] = {
            "block_size": info.f_bsize,
            "fragment_size": info.f_frsize,
            "blocks": info.f_blocks,
            "blocks_free": info.f_bfree,
            "blocks_available": info.f_bavail,
            "flags": info.f_flag,
        }
    except OSError as error:
        details["statvfs_error"] = str(error)

    def unescape_mount(value: str) -> str:
        return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)

    best: tuple[int, str] | None = None
    try:
        for line in Path("/proc/self/mountinfo").read_text(encoding="utf-8").splitlines():
            fields = line.split()
            if len(fields) < 6:
                continue
            mountpoint = unescape_mount(fields[4])
            try:
                resolved.relative_to(mountpoint)
            except ValueError:
                continue
            if best is None or len(mountpoint) > best[0]:
                best = (len(mountpoint), line)
    except OSError as error:
        details["mountinfo_error"] = str(error)
    details["mountinfo"] = None if best is None else best[1]
    return details


def _record_snapshot(trace: ScenarioTrace, label: str, root: Path) -> check_linux.FileSnapshot:
    snapshot = check_linux.read_layout(root)
    trace.snapshots.append((label, snapshot))
    return snapshot


def _run_clean_child(
    trace: ScenarioTrace,
    executable: Path,
    mode: str,
    root: Path,
    queries: tuple[str, ...],
) -> bytes:
    command = (str(executable), mode, str(root))
    capture = ProcessCapture(command=command, stdin=check_linux.query_stream(queries))
    trace.captures.append(capture)

    def observe_spawn(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        try:
            result = subprocess.run(command, **kwargs)
        except subprocess.TimeoutExpired as error:
            capture.stdout = error.stdout if type(error.stdout) is bytes else b""
            capture.stderr = error.stderr if type(error.stderr) is bytes else b""
            capture.error = str(error)
            raise
        except OSError as error:
            capture.error = str(error)
            raise
        capture.stdout = result.stdout if type(result.stdout) is bytes else b""
        capture.stderr = result.stderr if type(result.stderr) is bytes else b""
        capture.returncode = result.returncode
        return result

    return check_linux.run_child(executable, mode, root, queries, spawn=observe_spawn)


def _prepare_operations(raw: bytes, count: int, *, disconnected_commit: bool) -> list[OperationResponse]:
    names = OPERATION_PREFIX + ("commit",)
    responses = check_linux.split_at_ready(raw, count, "instrumented COMMIT process")
    operations = [
        OperationResponse(name, response)
        for name, response in zip(names[:count], responses, strict=True)
    ]
    if disconnected_commit:
        operations.append(OperationResponse("commit", b"", True))
    elif count == len(names):
        operations[-1] = OperationResponse("commit", operations[-1].raw, True)
    return operations


def _recover_twice(
    trace: ScenarioTrace,
    clean_binary: Path,
    root: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    dirty: bytes,
) -> tuple[RecoveryObservation, ...]:
    repaired: bytes | None = None
    observations: list[RecoveryObservation] = []
    for pass_number in (1, 2):
        stdout = _run_clean_child(
            trace,
            clean_binary,
            "reopen",
            root,
            check_linux.RECOVERY_QUERIES,
        )
        replies = check_linux.split_at_ready(
            stdout,
            len(check_linux.RECOVERY_QUERIES),
            f"clean reopen process {pass_number}",
        )
        after = _record_snapshot(trace, f"clean-reopen-{pass_number}", root)
        if after.control != immutable_control:
            fail(f"control bytes changed during clean reopen process {pass_number}")
        if after.wal != immutable_wal:
            fail(f"WAL bytes changed during clean reopen process {pass_number}")
        if pass_number == 1:
            if not any(after.data):
                fail("first clean reopen left an all-zero derived data file")
            if after.data == dirty:
                fail("first clean reopen did not replace the known dirty derived data")
            repaired = after.data
        elif not any(after.data):
            fail("second clean reopen left an all-zero derived data file")
        elif after.data != repaired:
            fail("derived data bytes changed across the second clean reopen")
        observation = RecoveryObservation(items=replies[0], created=replies[1])
        observations.append(observation)
        trace.recoveries.append(observation)
    return tuple(observations)


def _evaluate(trace: ScenarioTrace, outcome: Outcome) -> LedgerReport:
    trace.outcome = outcome
    try:
        report = evaluate_process_run(
            ProcessRun(
                outcome=outcome,
                operations=tuple(trace.operations),
                recovery_passes=tuple(trace.recoveries),
            )
        )
    except LedgerMismatch as error:
        raise CheckError(f"independent ledger rejected {trace.event}: {error}") from error
    trace.ledger_report = report
    return report


def _run_publication_schedule(
    trace: ScenarioTrace,
    instrumented_binary: Path,
    clean_binary: Path,
) -> LedgerReport:
    check_linux._create_empty_root(trace.root)
    capture = supervise_interruption(
        instrumented_binary,
        "fresh",
        trace.root,
        trace.event,
        check_linux.QUERY_PREFIX + ("COMMIT",),
        trace=trace,
    )
    outcome = outcome_for_publication_event(trace.event)
    if outcome is Outcome.CLEAN:
        trace.operations.extend(_prepare_operations(capture.stdout, 7, disconnected_commit=False))
    else:
        trace.operations.extend(_prepare_operations(capture.stdout, 6, disconnected_commit=True))
    after_interrupt = _record_snapshot(trace, "after-interrupted-fresh", trace.root)
    dirty = check_linux.seed_dirty_data(trace.root)
    dirty_snapshot = _record_snapshot(trace, "dirty-before-clean-reopen", trace.root)
    if dirty_snapshot.control != after_interrupt.control or dirty_snapshot.wal != after_interrupt.wal:
        fail("seeding dirty derived data changed the control or WAL file")
    observations = _recover_twice(
        trace,
        clean_binary,
        trace.root,
        after_interrupt.control,
        after_interrupt.wal,
        dirty,
    )
    if len(observations) != 2:
        fail(f"expected exactly two clean reopen observations, got {len(observations)}")
    return _evaluate(trace, outcome)


def _run_repair_schedule(
    trace: ScenarioTrace,
    instrumented_binary: Path,
    clean_binary: Path,
) -> LedgerReport:
    check_linux._create_empty_root(trace.root)
    clean_stdout = _run_clean_child(
        trace,
        clean_binary,
        "fresh",
        trace.root,
        check_linux.QUERY_PREFIX + ("COMMIT",),
    )
    clean_operations = check_linux.split_at_ready(
        clean_stdout,
        len(OPERATION_PREFIX) + 1,
        "acknowledged clean fresh COMMIT",
    )
    trace.operations.extend(
        OperationResponse(name, raw)
        for name, raw in zip(OPERATION_PREFIX + ("commit",), clean_operations, strict=True)
    )
    committed = _record_snapshot(trace, "after-clean-acknowledged-commit", trace.root)
    dirty = check_linux.seed_dirty_data(trace.root)
    before_interrupt = _record_snapshot(trace, "dirty-before-interrupted-reopen", trace.root)
    if before_interrupt.control != committed.control or before_interrupt.wal != committed.wal:
        fail("seeding dirty derived data changed the control or WAL file")

    for pass_number in (1, 2):
        label = f"after-interrupted-repair-{pass_number}"
        try:
            capture = supervise_interruption(
                instrumented_binary,
                "reopen",
                trace.root,
                trace.event,
                check_linux.RECOVERY_QUERIES,
                trace=trace,
            )
        except Exception:
            try:
                _record_snapshot(trace, label, trace.root)
            except Exception as snapshot_error:
                trace.snapshot_errors.append((label, str(snapshot_error)))
            raise
        try:
            after_interrupt = _record_snapshot(trace, label, trace.root)
        except Exception as snapshot_error:
            trace.snapshot_errors.append((label, str(snapshot_error)))
            raise
        if capture.stdout:
            fail(f"interrupted repair pass {pass_number} emitted stdout: {capture.stdout!r}")
        if after_interrupt.control != committed.control:
            fail(f"control bytes changed during interrupted repair pass {pass_number}")
        if after_interrupt.wal != committed.wal:
            fail(f"WAL bytes changed during interrupted repair pass {pass_number}")

    _recover_twice(
        trace,
        clean_binary,
        trace.root,
        committed.control,
        committed.wal,
        dirty,
    )
    return _evaluate(trace, Outcome.CLEAN)


def _write_private(path: Path, data: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    with path.open("wb") as handle:
        handle.write(data)
    os.chmod(path, 0o600)


def _file_summary(raw: bytes) -> dict[str, object]:
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def _capture_current_files(database: Path, destination: Path) -> dict[str, object]:
    limits = {
        "lock": 0,
        "control": check_linux.CONTROL_BYTES,
        "wal": check_linux.MAX_WAL_BYTES,
        "data": check_linux.DATA_BYTES,
    }
    metadata: dict[str, object] = {"entries": [], "files": {}}
    try:
        database_info = database.lstat()
    except FileNotFoundError:
        metadata["database"] = {"exists": False}
        return metadata
    except OSError as error:
        metadata["database"] = {"exists": None, "error": str(error)}
        return metadata
    metadata["database"] = {
        "exists": True,
        "mode": stat.S_IMODE(database_info.st_mode),
        "kind": stat.S_IFMT(database_info.st_mode),
    }
    if not stat.S_ISDIR(database_info.st_mode):
        return metadata

    try:
        entries: list[str] = []
        entries_truncated = False
        for entry in database.iterdir():
            if len(entries) == MAX_ARTIFACT_DIRECTORY_ENTRIES:
                entries_truncated = True
                break
            entries.append(entry.name)
    except OSError as error:
        metadata["entry_error"] = str(error)
        return metadata
    metadata["entries"] = sorted(entries)
    metadata["entries_truncated"] = entries_truncated
    files: dict[str, object] = {}
    metadata["files"] = files
    for name, limit in limits.items():
        path = database / name
        record: dict[str, object] = {"exists": True}
        files[name] = record
        try:
            path_info = path.lstat()
        except FileNotFoundError:
            record["exists"] = False
            continue
        except OSError as error:
            record["lstat_error"] = str(error)
            continue
        record.update(
            {
                "mode": stat.S_IMODE(path_info.st_mode),
                "kind": stat.S_IFMT(path_info.st_mode),
                "declared_size": path_info.st_size,
                "links": path_info.st_nlink,
            }
        )
        if stat.S_ISLNK(path_info.st_mode):
            try:
                target = os.readlink(path)
                record["symlink_target"] = target[:4096]
                record["symlink_target_truncated"] = len(target) > 4096
            except OSError as error:
                record["readlink_error"] = str(error)
            continue
        if not stat.S_ISREG(path_info.st_mode):
            continue

        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        flags |= getattr(os, "O_NONBLOCK", 0)
        try:
            descriptor = os.open(path, flags)
            try:
                opened_info = os.fstat(descriptor)
                record["opened_size"] = opened_info.st_size
                if not stat.S_ISREG(opened_info.st_mode):
                    record["open_kind_changed"] = True
                    continue
                maximum_read = limit + 1
                prefix = bytearray()
                while len(prefix) < maximum_read:
                    chunk = os.read(descriptor, min(65536, maximum_read - len(prefix)))
                    if not chunk:
                        break
                    prefix.extend(chunk)
            finally:
                os.close(descriptor)
        except OSError as error:
            record["read_error"] = str(error)
            continue

        captured = bytes(prefix[:limit])
        truncated = (
            path_info.st_size > limit
            or opened_info.st_size > limit
            or len(prefix) > limit
        )
        record["captured_bytes"] = len(captured)
        record["truncated"] = truncated
        if not truncated and len(captured) != opened_info.st_size:
            record["short_read"] = True
        _write_private(destination / f"{name}.bin", captured)
    return metadata


def _write_failure_artifacts(trace: ScenarioTrace, error: BaseException) -> None:
    evidence = trace.scenario_dir / "failure-artifacts"
    evidence.mkdir(mode=0o700, exist_ok=True)
    os.chmod(evidence, 0o700)
    _write_private(evidence / "failure.txt", (f"{type(error).__name__}: {error}\n").encode())
    schedule: dict[str, object] = {
        "kind": trace.kind,
        "event": trace.event,
        "root": str(trace.root),
        "mount": trace.mount,
        "snapshot_errors": [
            {"label": label, "error": message}
            for label, message in trace.snapshot_errors
        ],
        "processes": [
            {
                "command": list(capture.command),
                "returncode": capture.returncode,
                "stop_verified": capture.stop_verified,
                "lock_contended": capture.lock_contended,
                "killed_by_supervisor": capture.killed_by_supervisor,
                "error": capture.error,
            }
            for capture in trace.captures
        ],
    }
    _write_private(
        evidence / "schedule.json",
        (json.dumps(schedule, indent=2, sort_keys=True) + "\n").encode(),
    )

    captures_dir = evidence / "captures"
    captures_dir.mkdir(mode=0o700)
    ledger_dir = evidence / "ledger"
    ledger_dir.mkdir(mode=0o700)
    operation_records: list[dict[str, object]] = []
    recovery_records: list[dict[str, object]] = []
    for index, capture in enumerate(trace.captures, start=1):
        stem = f"{index:02d}-{capture.command[1]}-{capture.command[-1] if len(capture.command) == 4 else 'clean'}"
        _write_private(captures_dir / f"{stem}-stdin.bin", capture.stdin)
        _write_private(captures_dir / f"{stem}-stdout.bin", capture.stdout)
        _write_private(captures_dir / f"{stem}-stderr.bin", capture.stderr)
    for index, operation in enumerate(trace.operations, start=1):
        path = ledger_dir / f"operation-{index:02d}-{operation.operation}.bin"
        _write_private(path, operation.raw)
        operation_records.append(
            {
                "operation": operation.operation,
                "disconnected_after": operation.disconnected_after,
                "file": str(path.relative_to(evidence)),
                "raw": _file_summary(operation.raw),
            }
        )
    for index, observation in enumerate(trace.recoveries, start=1):
        pass_dir = ledger_dir / f"recovery-{index:02d}"
        pass_dir.mkdir(mode=0o700)
        for name, raw in (("items", observation.items), ("created", observation.created)):
            path = pass_dir / f"{name}.bin"
            _write_private(path, raw)
            recovery_records.append(
                {
                    "pass": index,
                    "table": name,
                    "file": str(path.relative_to(evidence)),
                    "raw": _file_summary(raw),
                }
            )
    ledger_report = None
    if trace.ledger_report is not None:
        ledger_report = {
            key: value.value if hasattr(value, "value") else value
            for key, value in vars(trace.ledger_report).items()
        }
    ledger = {
        "outcome": None if trace.outcome is None else trace.outcome.value,
        "report": ledger_report,
        "operations": operation_records,
        "recovery_responses": recovery_records,
    }
    _write_private(evidence / "ledger.json", (json.dumps(ledger, indent=2, sort_keys=True) + "\n").encode())

    images_dir = evidence / "images"
    images_dir.mkdir(mode=0o700)
    for label, snapshot in trace.snapshots:
        phase = images_dir / label
        phase.mkdir(mode=0o700)
        for name in ("control", "wal", "data"):
            _write_private(phase / f"{name}.bin", getattr(snapshot, name))
    current = images_dir / "current"
    current.mkdir(mode=0o700)
    try:
        root_info = trace.root.lstat()
    except FileNotFoundError:
        current_metadata: dict[str, object] = {"root": {"exists": False}}
    except OSError as error:
        current_metadata = {"root": {"exists": None, "error": str(error)}}
    else:
        current_metadata = {
            "root": {
                "exists": True,
                "mode": stat.S_IMODE(root_info.st_mode),
                "kind": stat.S_IFMT(root_info.st_mode),
            }
        }
        if stat.S_ISDIR(root_info.st_mode):
            current_metadata["database"] = _capture_current_files(
                trace.root / check_linux.DATABASE_NAME,
                current,
            )
    _write_private(
        current / "current-file-metadata.json",
        (json.dumps(current_metadata, indent=2, sort_keys=True) + "\n").encode(),
    )


def check_scenario(
    instrumented_binary: Path,
    clean_binary: Path,
    private_parent: Path,
    kind: str,
    event: str,
    *,
    preserve_failures: bool = False,
    trace_sink: list[ScenarioTrace] | None = None,
) -> LedgerReport:
    if kind not in ("publication", "repair"):
        fail(f"unsupported schedule kind {kind!r}")
    if kind == "publication" and event not in PUBLICATION_EVENTS:
        fail(f"unsupported publication event {event!r}")
    if kind == "repair" and event not in REPAIR_EVENTS:
        fail(f"unsupported repair event {event!r}")
    suffix = f"{kind}-{event}"
    scenario_dir = private_parent / suffix
    scenario_dir.mkdir(mode=0o700)
    os.chmod(scenario_dir, 0o700)
    root = scenario_dir / "root"
    trace = ScenarioTrace(
        kind=kind,
        event=event,
        root=root,
        scenario_dir=scenario_dir,
        mount=_mount_details(private_parent),
    )
    if trace_sink is not None:
        trace_sink.append(trace)
    try:
        if kind == "publication":
            report = _run_publication_schedule(trace, instrumented_binary, clean_binary)
        else:
            report = _run_repair_schedule(trace, instrumented_binary, clean_binary)
        shutil.rmtree(scenario_dir)
        return report
    except BaseException as error:
        if preserve_failures:
            _write_failure_artifacts(trace, error)
        raise


def _validate_binary(argument: str, label: str) -> Path:
    supplied = Path(argument).expanduser()
    if not supplied.is_absolute():
        fail(f"{label} binary path must be absolute: {supplied}")
    try:
        executable = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"{label} binary does not exist: {supplied}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"{label} binary is not an executable regular file: {executable}")
    return executable


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail(
            "usage: python3 tests/process_ledger/check_interrupt.py "
            "ABSOLUTE_INSTRUMENTED_BINARY ABSOLUTE_CLEAN_BINARY"
        )
    if not sys.platform.startswith("linux"):
        fail("tests/process_ledger/check_interrupt.py requires Linux")
    instrumented = _validate_binary(args[0], "instrumented")
    clean = _validate_binary(args[1], "clean")
    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-process-interrupt-"))
    os.chmod(workspace, 0o700)
    try:
        for event in PUBLICATION_EVENTS:
            report = check_scenario(
                instrumented,
                clean,
                workspace,
                "publication",
                event,
                preserve_failures=True,
            )
            print(f"COMMIT {event}: ledger recovered {report.recovered_state.value}")
        for event in REPAIR_EVENTS:
            report = check_scenario(
                instrumented,
                clean,
                workspace,
                "repair",
                event,
                preserve_failures=True,
            )
            print(f"repair {event}: ledger recovered {report.recovered_state.value}")
    except BaseException:
        if any(workspace.iterdir()):
            print(f"private failure artifacts preserved at {workspace}", file=sys.stderr)
        else:
            shutil.rmtree(workspace)
        raise
    if any(workspace.iterdir()):
        fail(f"private workspace contains entries after successful schedules: {workspace}")
    shutil.rmtree(workspace)
    print("linux process-interruption check passed for 18 schedules; no durability claim")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (CheckError, check_linux.CheckError) as error:
        print(f"linux process-interruption check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
