#!/usr/bin/env python3
"""Check real BloodPG writer exclusion at staged Linux process stops."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time


REPO_ROOT = Path(__file__).resolve().parents[2]
TESTS_ROOT = REPO_ROOT / "tests"
sys.path.insert(0, str(TESTS_ROOT))
from linux_interrupt import check as interrupt_check  # noqa: E402

sys.path.insert(0, str(TESTS_ROOT / "process_ledger"))
import check_linux  # noqa: E402
import check_interrupt as ledger_interrupt  # noqa: E402
from ledger import (  # noqa: E402
    LedgerMismatch,
    OPERATION_PREFIX,
    OperationResponse,
    Outcome,
    ProcessRun,
    RecoveryObservation,
    _parse_response,
    evaluate_process_run,
)


PROCESS_TIMEOUT_SECONDS = 8.0
CONTENDER_TIMEOUT_SECONDS = 3.0
MAX_STDOUT_BYTES = 1_048_576
MAX_STDERR_BYTES = 65_536
CONTENDER_QUERY = "UPDATE items SET amount = 81 WHERE id = 7"
INVALID_CONTROL_QUERY = "SELECT * FROM definitely_missing"
REPAIR_EVENT = "before_repair_sync"


class CheckError(RuntimeError):
    """An actionable failure in the isolated contention check."""


@dataclass(frozen=True)
class ProcessResult:
    returncode: int
    stdout: bytes
    stderr: bytes
    stdin_bytes_supplied: int
    elapsed_seconds: float


@dataclass(frozen=True)
class FullSnapshot:
    contents: tuple[tuple[str, bytes], ...]
    identities: tuple[tuple[str, tuple[int, ...]], ...]


@dataclass
class Holder:
    process: subprocess.Popen[bytes]
    event: str
    stdout: bytearray
    stderr: bytearray
    stop_confirmed: bool = False
    killed: bool = False
    returncode: int | None = None


def fail(message: str) -> None:
    raise CheckError(message)


def validate_binary(argument: str, label: str) -> Path:
    path = Path(argument).expanduser()
    if not path.is_absolute():
        fail(f"{label} binary path must be absolute: {path}")
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        fail(f"{label} binary does not exist: {path}: {error}")
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        fail(f"{label} binary is not an executable regular file: {resolved}")
    return resolved


def _append_bounded(target: bytearray, data: bytes, limit: int, stream: str, context: str) -> None:
    if len(target) + len(data) > limit:
        fail(f"{context}: {stream} exceeded the {limit}-byte capture bound")
    target.extend(data)


def _read_ready(selector: selectors.BaseSelector, key: selectors.SelectorKey, buffers: dict[str, bytearray]) -> bool:
    stream = str(key.data)
    try:
        chunk = os.read(int(key.fd), 65_536)
    except BlockingIOError:
        return False
    except OSError as error:
        fail(f"could not read child {stream}: {error}")
    if not chunk:
        selector.unregister(int(key.fd))
        return True
    limit = MAX_STDOUT_BYTES if stream == "stdout" else MAX_STDERR_BYTES
    _append_bounded(buffers[stream], chunk, limit, stream, "child capture")
    return False


def _wait_for_stop(process: subprocess.Popen[bytes], event: str, deadline: float) -> None:
    required = ("waitid", "P_PID", "WSTOPPED", "WEXITED", "WNOHANG", "WNOWAIT", "CLD_STOPPED")
    missing = tuple(name for name in required if not hasattr(os, name))
    if missing:
        fail(f"Linux Python runtime lacks kernel stop confirmation: {', '.join(missing)}")
    flags = os.WSTOPPED | os.WEXITED | os.WNOHANG | os.WNOWAIT
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"staged holder did not enter a kernel-confirmed stop at {event}")
        try:
            status = os.waitid(os.P_PID, process.pid, flags)
        except ChildProcessError as error:
            fail(f"holder status was consumed before stop confirmation at {event}: {error}")
        if status is not None and status.si_pid:
            if status.si_code != os.CLD_STOPPED or status.si_status != signal.SIGSTOP:
                fail(
                    f"holder did not stop with SIGSTOP at {event}: "
                    f"si_code={status.si_code}, si_status={status.si_status}"
                )
            return
        time.sleep(min(0.005, remaining))


def _drain_stopped_holder(holder: Holder, selector: selectors.BaseSelector) -> None:
    buffers = {"stdout": holder.stdout, "stderr": holder.stderr}
    for key in tuple(selector.get_map().values()):
        if _read_ready(selector, key, buffers):
            continue


@contextmanager
def stopped_holder(
    executable: Path,
    mode: str,
    root: Path,
    event: str,
    queries: tuple[str, ...],
) -> Iterator[Holder]:
    command = [str(executable), mode, str(root), event]
    try:
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=check_linux._environment(root.parent),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            close_fds=True,
            umask=0,
        )
    except OSError as error:
        fail(f"could not start staged holder {' '.join(command)}: {error}")
    if process.stdin is None or process.stdout is None or process.stderr is None:
        fail("staged holder did not receive all three private pipes")

    holder = Holder(process, event, bytearray(), bytearray())
    selector = selectors.DefaultSelector()
    try:
        try:
            stream = check_linux.query_stream(queries)
            sent = process.stdin.write(stream)
            process.stdin.close()
        except OSError as error:
            fail(f"could not send the bounded query stream to holder at {event}: {error}")
        if sent != len(stream):
            fail(f"holder at {event} accepted only {sent} of {len(stream)} input bytes")

        for handle, name in ((process.stdout, "stdout"), (process.stderr, "stderr")):
            os.set_blocking(handle.fileno(), False)
            selector.register(handle.fileno(), selectors.EVENT_READ, name)

        expected_line = f"STOP {event}\n".encode("ascii")
        deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
        while expected_line not in holder.stderr:
            if process.poll() is not None:
                fail(
                    f"staged holder exited {process.returncode} before {event}; "
                    f"stdout={bytes(holder.stdout[:512])!r}; stderr={bytes(holder.stderr[:512])!r}"
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail(f"staged holder exceeded {PROCESS_TIMEOUT_SECONDS:g}s waiting for {event}")
            ready = selector.select(remaining)
            if not ready:
                fail(f"staged holder exceeded {PROCESS_TIMEOUT_SECONDS:g}s waiting for {event}")
            buffers = {"stdout": holder.stdout, "stderr": holder.stderr}
            for key, _ in ready:
                _read_ready(selector, key, buffers)
                if key.data == "stderr" and b"\n" in holder.stderr:
                    first_line = holder.stderr.split(b"\n", 1)[0] + b"\n"
                    if first_line != expected_line:
                        fail(f"holder announced an unexpected stop: expected {expected_line!r}, got {first_line!r}")
                    break

        _wait_for_stop(process, event, deadline)
        if process.poll() is not None:
            fail(f"staged holder exited immediately after its stop at {event}")
        _drain_stopped_holder(holder, selector)
        if bytes(holder.stderr) != expected_line:
            fail(f"holder stderr at {event} is not exactly {expected_line!r}: {bytes(holder.stderr)!r}")
        holder.stop_confirmed = True
        yield holder
    finally:
        selector.close()
        try:
            if process.poll() is None:
                os.kill(process.pid, signal.SIGKILL)
                holder.killed = True
            holder.returncode = process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
            if holder.stop_confirmed and (not holder.killed or holder.returncode != -signal.SIGKILL):
                fail(
                    f"holder at {event} was not safely killed and reaped: "
                    f"killed={holder.killed}, status={holder.returncode}"
                )
            if holder.returncode is not None and holder.returncode == -signal.SIGKILL:
                # The event marker was written before SIGSTOP. Killing the
                # still-stopped direct child must not change either pipe.
                for handle, target, label, limit in (
                    (process.stdout, holder.stdout, "stdout", MAX_STDOUT_BYTES),
                    (process.stderr, holder.stderr, "stderr", MAX_STDERR_BYTES),
                ):
                    if handle is None:
                        continue
                    while True:
                        try:
                            chunk = os.read(handle.fileno(), 65_536)
                        except BlockingIOError:
                            break
                        if not chunk:
                            break
                        _append_bounded(target, chunk, limit, label, "holder reap")
            if holder.stderr and holder.stderr != f"STOP {event}\n".encode("ascii"):
                fail(f"holder stderr changed while stopped at {event}: {bytes(holder.stderr)!r}")
        except subprocess.TimeoutExpired as error:
            fail(f"could not reap staged holder at {event}: {error}")
        finally:
            for handle in (process.stdin, process.stdout, process.stderr):
                if handle is not None:
                    handle.close()


def full_snapshot(root: Path) -> FullSnapshot:
    layout = check_linux.read_layout(root)
    database = root / check_linux.DATABASE_NAME
    lock_bytes = (database / "lock").read_bytes()
    if lock_bytes:
        fail(f"lock file unexpectedly contains {len(lock_bytes)} bytes")
    contents = (
        ("lock", lock_bytes),
        ("control", layout.control),
        ("wal", layout.wal),
        ("data", layout.data),
    )
    identities: list[tuple[str, tuple[int, ...]]] = []
    paths = (("root", root), ("database", database)) + tuple(
        (name, database / name) for name, _ in contents
    )
    for label, path in paths:
        try:
            info = path.lstat()
        except OSError as error:
            fail(f"cannot stat {label} while capturing complete files: {error}")
        expected_directory = label in ("root", "database")
        if expected_directory and not stat.S_ISDIR(info.st_mode):
            fail(f"{label} changed kind while capturing identities")
        if not expected_directory and not stat.S_ISREG(info.st_mode):
            fail(f"{label} is not a regular file while capturing identities")
        identities.append(
            (
                label,
                (
                    info.st_dev,
                    info.st_ino,
                    stat.S_IFMT(info.st_mode),
                    stat.S_IMODE(info.st_mode),
                    info.st_size,
                    info.st_nlink,
                    info.st_uid,
                    info.st_gid,
                ),
            )
        )
    return FullSnapshot(contents, tuple(identities))


def run_bounded_child(
    executable: Path,
    root: Path,
    queries: tuple[str, ...],
    *,
    label: str,
    timeout_seconds: float,
) -> ProcessResult:
    started_at = time.monotonic()
    command = [str(executable), "reopen", str(root)]
    query_bytes = check_linux.query_stream(queries)
    try:
        input_file = tempfile.TemporaryFile(mode="w+b", dir=root.parent)
        input_file.write(query_bytes)
        input_file.flush()
        input_file.seek(0)
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=check_linux._environment(root.parent),
            stdin=input_file,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            close_fds=True,
            umask=0,
        )
    except OSError as error:
        fail(f"could not start {label} {' '.join(command)}: {error}")
    finally:
        if "input_file" in locals():
            input_file.close()
    if process.stdout is None or process.stderr is None:
        fail(f"{label} did not receive both output pipes")

    stdout = bytearray()
    stderr = bytearray()
    selector = selectors.DefaultSelector()
    failure: BaseException | None = None
    returncode: int | None = None
    try:
        for handle, name in ((process.stdout, "stdout"), (process.stderr, "stderr")):
            os.set_blocking(handle.fileno(), False)
            selector.register(handle.fileno(), selectors.EVENT_READ, name)

        deadline = time.monotonic() + timeout_seconds
        buffers = {"stdout": stdout, "stderr": stderr}
        while True:
            returncode = process.poll()
            if returncode is not None and not selector.get_map():
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail(f"{label} exceeded its {timeout_seconds:g}s process/output deadline")
            ready = selector.select(min(remaining, 0.05)) if selector.get_map() else ()
            for key, _ in ready:
                _read_ready(selector, key, buffers)
        returncode = process.wait(timeout=max(0.1, deadline - time.monotonic()))
    except BaseException as error:
        failure = error
    finally:
        selector.close()
        if process.poll() is None:
            try:
                os.kill(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as error:
            if failure is None:
                failure = CheckError(f"could not reap {label}: {error}")
        for handle in (process.stdin, process.stdout, process.stderr):
            if handle is not None:
                handle.close()
    if failure is not None:
        if isinstance(failure, CheckError):
            raise failure
        raise CheckError(f"{label} failed while supervised: {failure}") from failure
    if returncode is None:
        fail(f"{label} has no exit status")
    return ProcessResult(returncode, bytes(stdout), bytes(stderr), len(query_bytes), time.monotonic() - started_at)


def require_specific_lock_refusal(result: ProcessResult, label: str) -> None:
    if result.returncode != 1:
        fail(f"{label}: expected normal BloodPG failure status 1, received {result.returncode}")
    if result.elapsed_seconds > 1.5:
        fail(f"{label}: nonblocking lock refusal took {result.elapsed_seconds:.3f}s")
    if result.stdout:
        fail(f"{label}: lock-refused contender emitted stdout: {result.stdout[:256]!r}")
    if result.stderr != b"blood failure: std.sys.IoError\n":
        fail(f"{label}: refusal did not expose the expected lock I/O error type: {result.stderr[:512]!r}")


def operation_responses(raw: bytes, count: int, context: str) -> tuple[bytes, ...]:
    return interrupt_check.parse_operation_replies(raw, count, context)


def check_update_response(raw: bytes, context: str) -> None:
    replies = check_linux.split_at_ready(raw, 1, context)
    response = _parse_one_response(replies[0], context)
    if response.get("command") != "UPDATE 1" or response.get("protocol", {}).get("ready_status") != "I":
        fail(f"{context}: expected UPDATE 1 with idle status, received {response!r}")


def check_item_value(raw: bytes, amount: int, context: str) -> None:
    replies = check_linux.split_at_ready(raw, 1, context)
    parsed = _parse_one_response(replies[0], context)
    expected_rows = [["7", str(amount)]]
    if (
        parsed.get("rows") != expected_rows
        or parsed.get("command") != "SELECT 1"
        or parsed.get("error") is not None
        or parsed.get("protocol", {}).get("ready_status") != "I"
    ):
        fail(f"{context}: expected items row {expected_rows!r}, received {parsed!r}")


def _parse_one_response(raw: bytes, context: str) -> dict[str, object]:
    try:
        return _parse_response(raw, context)
    except Exception as error:
        fail(f"{context}: response parser rejected bytes: {error}")


def _operation_ledger(
    replies: tuple[bytes, ...],
    outcome: Outcome,
) -> tuple[OperationResponse, ...]:
    names = OPERATION_PREFIX + ("commit",)
    if outcome is Outcome.PRE_MARKER:
        if len(replies) != 6:
            fail(f"pre-marker holder supplied {len(replies)} responses instead of six")
        operations = [OperationResponse(name, raw) for name, raw in zip(OPERATION_PREFIX, replies, strict=True)]
        operations.append(OperationResponse("commit", b"", True))
        return tuple(operations)
    if len(replies) != len(names):
        fail(f"completed COMMIT supplied {len(replies)} responses instead of seven")
    return tuple(OperationResponse(name, raw) for name, raw in zip(names, replies, strict=True))


def recover_twice(
    clean_binary: Path,
    root: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    data_before: bytes,
    dirty: bytes | None,
    label: str,
) -> tuple[RecoveryObservation, ...]:
    observations: list[RecoveryObservation] = []
    prior_data: bytes | None = None
    for pass_number in (1, 2):
        stdout = check_linux.run_child(
            clean_binary,
            "reopen",
            root,
            check_linux.RECOVERY_QUERIES,
        )
        responses = check_linux.split_at_ready(stdout, 2, f"{label} clean reopen {pass_number}")
        snapshot = full_snapshot(root)
        if dict(snapshot.contents)["control"] != immutable_control:
            fail(f"{label}: control bytes changed during clean reopen {pass_number}")
        if dict(snapshot.contents)["wal"] != immutable_wal:
            fail(f"{label}: WAL bytes changed during clean reopen {pass_number}")
        data = dict(snapshot.contents)["data"]
        if pass_number == 1:
            if dirty is not None and data == dirty:
                fail(f"{label}: first clean reopen did not replace the known dirty data image")
            if dirty is None and data == data_before:
                fail(f"{label}: first clean reopen did not apply the published or prior redo image")
            if not any(data):
                fail(f"{label}: first clean reopen left an all-zero data file")
        elif data != prior_data:
            fail(f"{label}: data bytes changed across clean reopen processes")
        prior_data = data
        observations.append(RecoveryObservation(items=responses[0], created=responses[1]))
    return tuple(observations)


def _reopen_query_twice(clean_binary: Path, root: Path, label: str) -> FullSnapshot:
    expected_control: bytes | None = None
    expected_wal: bytes | None = None
    expected_data: bytes | None = None
    final: FullSnapshot | None = None
    for pass_number in (1, 2):
        output = check_linux.run_child(clean_binary, "reopen", root, ("SELECT * FROM items",))
        check_item_value(output, 81, f"{label} clean reopen {pass_number}")
        snapshot = full_snapshot(root)
        current = dict(snapshot.contents)
        if expected_control is None:
            expected_control = current["control"]
            expected_wal = current["wal"]
            expected_data = current["data"]
        elif current["control"] != expected_control or current["wal"] != expected_wal:
            fail(f"{label}: clean reopen changed control or WAL bytes on pass {pass_number}")
        elif current["data"] != expected_data:
            fail(f"{label}: repeated clean reopen changed data bytes on pass {pass_number}")
        final = snapshot
    if final is None:
        fail(f"{label}: no final clean reopen snapshot was captured")
    return final


def _assert_same_snapshot(before: FullSnapshot, after: FullSnapshot, label: str) -> None:
    if before.contents != after.contents:
        before_map = {name: len(data) for name, data in before.contents}
        after_map = {name: len(data) for name, data in after.contents}
        fail(f"{label}: complete file bytes changed: lengths {before_map!r} -> {after_map!r}")
    if before.identities != after.identities:
        fail(f"{label}: directory or file identity/metadata changed")


def _inode_identities(snapshot: FullSnapshot) -> tuple[tuple[str, tuple[int, int]], ...]:
    return tuple((label, (metadata[0], metadata[1])) for label, metadata in snapshot.identities)


def _write_trace(case_dir: Path, trace: dict[str, object], captures: dict[str, bytes]) -> None:
    trace_path = case_dir / "trace.json"
    trace_path.write_text(json.dumps(trace, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.chmod(trace_path, 0o600)
    for name, data in captures.items():
        path = case_dir / f"{name}.bin"
        path.write_bytes(data)
        os.chmod(path, 0o600)


def run_case(
    case_dir: Path,
    instrumented_binary: Path,
    clean_binary: Path,
    *,
    label: str,
    mode: str,
    event: str,
    expected_outcome: Outcome,
    reply_count: int,
    reference_replies: tuple[bytes, ...],
) -> str:
    case_dir.mkdir(mode=0o700)
    os.chmod(case_dir, 0o700)
    root = case_dir / "root"
    trace: dict[str, object] = {"label": label, "mode": mode, "event": event}
    captures: dict[str, bytes] = {}
    keep = False
    try:
        dirty: bytes | None = None
        if mode == "fresh":
            check_linux._create_empty_root(root)
            holder_queries = interrupt_check.QUERY_SCHEDULE
            outcome_operations: tuple[OperationResponse, ...] | None = None
        elif mode == "reopen":
            check_linux._create_empty_root(root)
            fixture = check_linux.run_child(clean_binary, "fresh", root, interrupt_check.QUERY_SCHEDULE)
            fixture_replies = operation_responses(fixture, 7, f"{label} acknowledged fixture COMMIT")
            if fixture != b"".join(reference_replies):
                fail(f"{label}: unmodified COMMIT fixture differed from the shared reference stream")
            outcome_operations = _operation_ledger(fixture_replies, Outcome.CLEAN)
            dirty = check_linux.seed_dirty_data(root)
            holder_queries = check_linux.RECOVERY_QUERIES
        else:
            fail(f"{label}: unsupported holder mode {mode!r}")

        with stopped_holder(instrumented_binary, mode, root, event, holder_queries) as holder:
            captures["holder.stdout"] = bytes(holder.stdout)
            captures["holder.stderr"] = bytes(holder.stderr)
            if mode == "fresh":
                replies = operation_responses(bytes(holder.stdout), reply_count, f"{label} stopped COMMIT")
                expected_prefix = b"".join(reference_replies[:reply_count])
                if bytes(holder.stdout) != expected_prefix:
                    fail(f"{label}: stopped stream differed from the clean COMMIT prefix")
                outcome_operations = _operation_ledger(replies, expected_outcome)
            elif holder.stdout:
                fail(f"{label}: repair holder emitted stdout before the stop: {bytes(holder.stdout)!r}")

            before_contender = full_snapshot(root)
            trace["pre_contender_identity"] = before_contender.identities
            trace["pre_contender_lengths"] = {name: len(data) for name, data in before_contender.contents}
            ledger_interrupt.probe_exclusive_lock(root / check_linux.DATABASE_NAME / "lock")
            refusal = run_bounded_child(
                clean_binary,
                root,
                (CONTENDER_QUERY,),
                label=f"{label} separate BloodPG contender",
                timeout_seconds=CONTENDER_TIMEOUT_SECONDS,
            )
            captures["contender.stdout"] = refusal.stdout
            captures["contender.stderr"] = refusal.stderr
            trace["contender_status"] = refusal.returncode
            trace["contender_input_bytes_supplied"] = refusal.stdin_bytes_supplied
            trace["contender_elapsed_seconds"] = refusal.elapsed_seconds
            require_specific_lock_refusal(refusal, label)
            _wait_for_stop(holder.process, event, time.monotonic() + 1.0)
            if holder.process.poll() is not None:
                fail(f"{label}: stopped holder exited while the contender ran")
            ledger_interrupt.probe_exclusive_lock(root / check_linux.DATABASE_NAME / "lock")
            holder_stdout_before = bytes(holder.stdout)
            holder_selector = _selector_for_holder(holder)
            try:
                _drain_stopped_holder(holder, holder_selector)
            finally:
                holder_selector.close()
            if bytes(holder.stderr) != f"STOP {event}\n".encode("ascii"):
                fail(f"{label}: holder output changed while the contender ran")
            if bytes(holder.stdout) != holder_stdout_before:
                fail(f"{label}: stopped holder emitted stdout while the contender ran")
            after_contender = full_snapshot(root)
            _assert_same_snapshot(before_contender, after_contender, f"{label} refused contender")

        trace["holder_returncode"] = holder.returncode
        if holder.returncode != -signal.SIGKILL:
            fail(f"{label}: stopped holder was not safely killed and reaped")
        stopped_files = full_snapshot(root)
        if stopped_files.identities != before_contender.identities or stopped_files.contents != before_contender.contents:
            fail(f"{label}: files changed while the stopped holder was killed and reaped")

        immutable = dict(stopped_files.contents)
        if mode == "reopen":
            dirty_before = dirty
        else:
            dirty_before = None
        recoveries = recover_twice(
            clean_binary,
            root,
            immutable["control"],
            immutable["wal"],
            immutable["data"],
            dirty_before,
            label,
        )
        if outcome_operations is None:
            fail(f"{label}: operation response ledger was not initialized")
        try:
            report = evaluate_process_run(
                ProcessRun(expected_outcome, outcome_operations, recoveries)
            )
        except LedgerMismatch as error:
            fail(f"{label}: independent process ledger rejected recovery: {error}")
        trace["recovered_state"] = report.recovered_state.value
        trace["recovery_passes"] = report.recovery_pass_count

        before_success = full_snapshot(root)
        success = run_bounded_child(
            clean_binary,
            root,
            (CONTENDER_QUERY,),
            label=f"{label} unlocked positive control",
            timeout_seconds=CONTENDER_TIMEOUT_SECONDS,
        )
        captures["unlocked.stdout"] = success.stdout
        captures["unlocked.stderr"] = success.stderr
        trace["unlocked_status"] = success.returncode
        if success.returncode != 0 or success.stderr:
            fail(
                f"{label}: same SQL request did not succeed unlocked: status={success.returncode}, "
                f"stderr={success.stderr[:512]!r}"
            )
        if success.stdin_bytes_supplied != len(check_linux.query_stream((CONTENDER_QUERY,))):
            fail(f"{label}: unlocked contender was not supplied the complete changing SQL request")
        check_update_response(success.stdout, f"{label} unlocked UPDATE")
        after_success = full_snapshot(root)
        before_success_files = dict(before_success.contents)
        after_success_files = dict(after_success.contents)
        if before_success_files["control"] == after_success_files["control"]:
            fail(f"{label}: unlocked UPDATE did not publish new control bytes")
        if before_success_files["wal"] == after_success_files["wal"]:
            fail(f"{label}: unlocked UPDATE did not append WAL bytes")
        if _inode_identities(before_success) != _inode_identities(after_success):
            fail(f"{label}: unlocked UPDATE replaced a database file identity")

        _reopen_query_twice(clean_binary, root, label)

        before_invalid = full_snapshot(root)
        invalid = run_bounded_child(
            clean_binary,
            root,
            (INVALID_CONTROL_QUERY,),
            label=f"{label} unlocked invalid-SQL negative control",
            timeout_seconds=CONTENDER_TIMEOUT_SECONDS,
        )
        captures["invalid.stdout"] = invalid.stdout
        captures["invalid.stderr"] = invalid.stderr
        trace["invalid_sql_status"] = invalid.returncode
        if invalid.returncode != 0 or invalid.stderr:
            fail(
                f"{label}: invalid-SQL control did not return a protocol error cleanly: "
                f"status={invalid.returncode}, stderr={invalid.stderr[:256]!r}"
            )
        invalid_responses = check_linux.split_at_ready(invalid.stdout, 1, f"{label} invalid-SQL control")
        invalid_response = _parse_one_response(invalid_responses[0], f"{label} invalid-SQL control")
        error = invalid_response.get("error")
        if (
            not isinstance(error, dict)
            or error.get("sqlstate") != "42P01"
            or "definitely_missing" not in str(error.get("message", ""))
            or invalid_response.get("protocol", {}).get("ready_status") != "I"
        ):
            fail(f"{label}: invalid-SQL control did not produce its expected 42P01 response: {invalid_response!r}")
        _assert_same_snapshot(before_invalid, full_snapshot(root), f"{label} invalid-SQL control")

        trace["status"] = "passed"
        _write_trace(case_dir, trace, captures)
        shutil.rmtree(case_dir)
        keep = False
        return report.recovered_state.value
    except BaseException as error:
        trace["status"] = "failed"
        trace["error"] = f"{type(error).__name__}: {error}"
        keep = True
        try:
            _write_trace(case_dir, trace, captures)
        except BaseException as preservation_error:
            print(
                f"{label} failed: {error!r}; could not preserve the failure trace at "
                f"{case_dir}: {preservation_error!r}",
                file=sys.stderr,
            )
            raise CheckError(
                f"{label} failed with {type(error).__name__}: {error}; "
                f"failure-artifact preservation also failed with "
                f"{type(preservation_error).__name__}: {preservation_error}"
            ) from error
        print(f"{label} failure artifacts preserved at {case_dir}; original failure: {error}", file=sys.stderr)
        raise
    finally:
        if not keep and case_dir.exists():
            shutil.rmtree(case_dir)


def _selector_for_holder(holder: Holder) -> selectors.DefaultSelector:
    selector = selectors.DefaultSelector()
    for handle, name in ((holder.process.stdout, "stdout"), (holder.process.stderr, "stderr")):
        if handle is not None:
            descriptor = handle.fileno()
            os.set_blocking(descriptor, False)
            selector.register(descriptor, selectors.EVENT_READ, name)
    return selector


def check(instrumented_binary: Path, clean_binary: Path) -> None:
    if not sys.platform.startswith("linux"):
        fail("tests/linux_contention/check.py requires Linux")
    if instrumented_binary == clean_binary:
        fail("instrumented and unmodified binaries must be separate files")

    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-contention-"))
    try:
        os.chmod(workspace, 0o700)
        if stat.S_IMODE(workspace.stat().st_mode) != 0o700 or workspace.stat().st_uid != os.geteuid():
            fail(f"private workspace has unexpected ownership or mode: {workspace}")
        reference_root = workspace / "reference"
        check_linux._create_empty_root(reference_root)
        reference_stream = check_linux.run_child(
            clean_binary,
            "fresh",
            reference_root,
            interrupt_check.QUERY_SCHEDULE,
        )
        reference_replies = operation_responses(reference_stream, 7, "unmodified reference COMMIT")
        shutil.rmtree(reference_root)

        cases = (
            ("pre-marker", "fresh", "before_marker_write", Outcome.PRE_MARKER, 6),
            ("after-acknowledged-commit", "fresh", "after_reply", Outcome.CLEAN, 7),
            ("during-repair-before-sync", "reopen", REPAIR_EVENT, Outcome.CLEAN, 7),
        )
        for label, mode, event, outcome, reply_count in cases:
            recovered = run_case(
                workspace / label,
                instrumented_binary,
                clean_binary,
                label=label,
                mode=mode,
                event=event,
                expected_outcome=outcome,
                reply_count=reply_count,
                reference_replies=reference_replies,
            )
            print(f"{label}: refused a separate writer while SIGSTOP-held; ledger recovered {recovered}")
        if any(workspace.iterdir()):
            fail(f"private contention workspace contains entries after successful checks: {workspace}")
    except BaseException as error:
        print(f"private contention failure artifacts preserved at {workspace}; failure: {error}", file=sys.stderr)
        raise
    shutil.rmtree(workspace)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_contention/check.py ABSOLUTE_STAGED_BINARY ABSOLUTE_UNMODIFIED_BINARY")
    staged = validate_binary(args[0], "staged interrupt")
    clean = validate_binary(args[1], "unmodified int4")
    check(staged, clean)
    print(
        "linux writer contention check passed: 3 kernel-confirmed stops, "
        "three locked BloodPG refusals, ledger recovery, unlocked SQL persistence, "
        "and invalid-SQL controls; no power-loss claim"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (CheckError, check_linux.CheckError, interrupt_check.CheckError, ledger_interrupt.CheckError) as error:
        print(f"linux contention check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
