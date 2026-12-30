#!/usr/bin/env python3
"""Inject bounded Linux I/O errors into private BloodPG probe children."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re
import signal
import shutil
import stat
import subprocess
import sys
import tempfile
from typing import Iterable


REPO_ROOT = Path(__file__).resolve().parents[2]
PROCESS_LEDGER_DIR = REPO_ROOT / "tests" / "process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

from check_linux import (  # noqa: E402
    CONTROL_BYTES,
    DATA_BYTES,
    DATABASE_NAME,
    FILE_NAMES,
    MAX_WAL_BYTES,
    QUERY_PREFIX,
    RECOVERY_QUERIES,
    _require_directory,
    query_stream,
    seed_dirty_data,
    split_at_ready,
)
from ledger import (  # noqa: E402
    OPERATION_PREFIX,
    LedgerMismatch,
    OperationResponse,
    Outcome,
    ProcessRun,
    RecoveryObservation,
    evaluate_process_run,
)


STRACE_VERSION = "strace -- version 5.16"
BLOOD_VERSION = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
SUPPORTED_ERRNOS = ("EIO", "ENOSPC")
PROCESS_TIMEOUT_SECONDS = 12
BUILD_TIMEOUT_SECONDS = 300
MAX_STDOUT_BYTES = 1_048_576
MAX_STDERR_BYTES = 1_048_576
MAX_TRACE_BYTES = 4_194_304
PROCESS_GROUP_WAIT_SECONDS = 2.0
PROCESS_OUTPUT_DRAIN_SECONDS = 2.0
PUBLISH_ERROR_STDERR = b"blood failure: storage.linux_publish.PublishError\n"
SYS_ERROR_STDERR = b"blood failure: std.sys.IoError\n"
REPAIR_ERROR_STDERR = b"blood failure: storage.linux_repair.Error\n"
POSITIONAL_WRITE_SYSCALLS = frozenset(("pwrite64", "pwritev", "pwritev2"))
POSITIONAL_READ_SYSCALLS = frozenset(("pread64", "preadv", "preadv2"))
READ_SYSCALLS = POSITIONAL_READ_SYSCALLS | {"read"}
SYNC_SYSCALLS = frozenset(("fsync", "fdatasync"))
TRACE_SYSCALLS = ",".join(
    (
        "pwrite64",
        "pwritev",
        "pwritev2",
        "pread64",
        "preadv",
        "preadv2",
        "read",
        "write",
        "writev",
        "fsync",
        "fdatasync",
        "ftruncate",
        "fallocate",
        "truncate",
        "rename",
        "renameat",
        "renameat2",
        "unlink",
        "unlinkat",
        "mkdir",
        "mkdirat",
        "openat",
        "openat2",
        "close",
    )
)
MUTATING_SYSCALLS = POSITIONAL_WRITE_SYSCALLS | SYNC_SYSCALLS | {
    "write",
    "writev",
    "ftruncate",
    "fallocate",
    "truncate",
    "rename",
    "renameat",
    "renameat2",
    "unlink",
    "unlinkat",
    "mkdir",
    "mkdirat",
    "openat",
    "openat2",
}
SYSCALL_LINE = re.compile(
    r"^(?:(?:\[pid\s+\d+\]|\d+)\s+)?([a-zA-Z0-9_]+)\((.*)\)\s+=\s+(.*)$"
)
FD_PATH = re.compile(r"^(-?\d+)<([^>]+)>")
POSITIONAL_TAIL = re.compile(r",\s*(\d+),\s*(\d+)\s*$")
READ_TAIL = re.compile(r",\s*(\d+)\s*$")
ERRNO = re.compile(r"\bE[A-Z0-9]+\b")


class CheckError(RuntimeError):
    """An actionable failure in this local Linux regression."""


class MisidentifiedInjection(CheckError):
    """An EIO happened, but not at the baseline syscall phase we selected."""


def fail(message: str) -> None:
    raise CheckError(message)


@dataclass(frozen=True)
class TraceEvent:
    line_index: int
    ordinal: int
    syscall: str
    fd: int | None
    path: str | None
    args: str
    offset: int | None
    count: int | None
    result: str
    errno: str | None
    injected: bool
    line: str


@dataclass(frozen=True)
class EventTarget:
    phase: str
    syscall: str
    ordinal: int
    file_name: str
    offset: int | None
    count: int | None
    baseline_line_index: int
    baseline_fd: int


@dataclass(frozen=True)
class ChildRun:
    returncode: int
    stdout: bytes
    stderr: bytes
    trace: str
    command: tuple[str, ...]


def _terminate_process_group(process: subprocess.Popen[bytes]) -> None:
    """Kill the private session created for one probe/tool and reap its leader."""
    group_id = process.pid
    try:
        os.killpg(group_id, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError as error:
        fail(f"could not kill private process group {group_id}: {error}")

    try:
        process.wait(timeout=PROCESS_GROUP_WAIT_SECONDS)
    except subprocess.TimeoutExpired:
        try:
            process.kill()
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=PROCESS_GROUP_WAIT_SECONDS)
        except subprocess.TimeoutExpired as error:
            fail(f"private process group leader {group_id} did not exit after SIGKILL: {error}")
    except OSError as error:
        fail(f"could not reap private process group leader {group_id}: {error}")


def _communicate_bounded(
    process: subprocess.Popen[bytes],
    input_bytes: bytes | None,
    timeout: float,
) -> tuple[bytes, bytes]:
    try:
        stdout, stderr = process.communicate(input=input_bytes, timeout=timeout)
    except subprocess.TimeoutExpired:
        _terminate_process_group(process)
        raise
    except KeyboardInterrupt:
        _terminate_process_group(process)
        raise
    return stdout or b"", stderr or b""


def _collect_after_abort(process: subprocess.Popen[bytes]) -> tuple[bytes, bytes]:
    try:
        stdout, stderr = process.communicate(timeout=PROCESS_OUTPUT_DRAIN_SECONDS)
    except subprocess.TimeoutExpired:
        _terminate_process_group(process)
        try:
            stdout, stderr = process.communicate(timeout=PROCESS_OUTPUT_DRAIN_SECONDS)
        except subprocess.TimeoutExpired as final_error:
            fail(f"private child output pipes stayed open after group cleanup: {final_error}")
    except OSError as error:
        fail(f"could not collect output after private process cleanup: {error}")
    return stdout or b"", stderr or b""


def _save_process_output(directory: Path, stdout: bytes, stderr: bytes) -> None:
    _write_private(directory / "stdout.bin", stdout[:MAX_STDOUT_BYTES])
    _write_private(directory / "stderr.bin", stderr[:MAX_STDERR_BYTES])
    _write_json(
        directory / "process-output.json",
        {
            "stdout_bytes": len(stdout),
            "stderr_bytes": len(stderr),
            "stdout_truncated": len(stdout) > MAX_STDOUT_BYTES,
            "stderr_truncated": len(stderr) > MAX_STDERR_BYTES,
        },
    )


def _write_private(path: Path, data: bytes) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
        path.chmod(0o600)
    except OSError as error:
        fail(f"could not preserve private evidence at {path}: {error}")


def _replace_private(path: Path, data: bytes) -> None:
    try:
        path.write_bytes(data)
        path.chmod(0o600)
    except OSError as error:
        fail(f"could not update private evidence at {path}: {error}")


def _write_json(path: Path, value: object) -> None:
    encoded = json.dumps(value, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    if path.exists():
        _replace_private(path, encoded)
    else:
        _write_private(path, encoded)


def _record_failure_report(evidence: Path | None, description: str) -> str:
    if evidence is None:
        return description
    try:
        _write_json(evidence / "failure.json", {"error": description})
    except CheckError as report_error:
        return f"{description}; could not preserve failure.json: {report_error}"
    return description


def _check_private_directory(path: Path, *, expected_mode: int = 0o700) -> None:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"missing private directory {path}: {error}")
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        fail(f"not an owned directory: {path}")
    actual_mode = stat.S_IMODE(info.st_mode)
    if actual_mode != expected_mode:
        fail(f"directory {path} has mode {actual_mode:04o}, expected {expected_mode:04o}")


def _create_evidence_root(supplied: str | None) -> Path:
    if supplied is None:
        path = Path(tempfile.mkdtemp(prefix="bloodpg-linux-io-errors-"))
    else:
        path = Path(supplied).expanduser()
        if not path.is_absolute():
            fail(f"evidence directory must be absolute: {path}")
        if path.exists() or path.is_symlink():
            fail(f"refusing to overwrite existing evidence directory: {path}")
        if not path.parent.is_dir():
            fail(f"evidence parent does not exist: {path.parent}")
        try:
            path.mkdir(mode=0o700)
        except OSError as error:
            fail(f"cannot create evidence directory {path}: {error}")
    path = path.resolve(strict=True)
    _check_private_directory(path)
    return path


def _create_case_directory(path: Path) -> Path:
    if not path.parent.exists():
        _create_case_directory(path.parent)
    try:
        path.mkdir(mode=0o700)
    except OSError as error:
        fail(f"cannot create case directory {path}: {error}")
    _check_private_directory(path)
    return path


def _private_environment(home: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "TMPDIR": str(home),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
    }


def _check_tool_version(command: list[str], expected: str, label: str) -> None:
    try:
        process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={**os.environ, "BLOOD_NO_VERDICT_CACHE": "1"},
            start_new_session=True,
            umask=0o077,
        )
        stdout, stderr = _communicate_bounded(process, None, 10)
    except subprocess.TimeoutExpired:
        stdout, stderr = _collect_after_abort(process)
        fail(
            f"could not check {label}: command exceeded 10s; "
            f"stdout={stdout[:256]!r}, stderr={stderr[:256]!r}"
        )
    except KeyboardInterrupt:
        if "process" in locals():
            _collect_after_abort(process)
        raise
    except OSError as error:
        fail(f"could not check {label}: {error}")
    output = stdout.decode("utf-8", errors="replace").strip()
    first_line = output.splitlines()[0] if output else ""
    error_output = stderr.decode("utf-8", errors="replace").strip()
    if process.returncode != 0 or first_line != expected:
        fail(
            f"{label} version mismatch: expected {expected!r}, exit={process.returncode}, "
            f"stdout={output!r}, stderr={error_output!r}"
        )


def _blood_binary() -> Path:
    supplied = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    path = Path(supplied).expanduser()
    if not path.is_absolute():
        fail(f"BLOOD must be an absolute path: {supplied}")
    try:
        path = path.resolve(strict=True)
    except OSError as error:
        fail(f"Blood compiler is unavailable at {path}: {error}")
    if not path.is_file() or not os.access(path, os.X_OK):
        fail(f"Blood compiler is not executable: {path}")
    _check_tool_version([str(path), "--version"], BLOOD_VERSION, "Blood")
    return path


def _strace_binary() -> Path:
    supplied = shutil.which("strace")
    if supplied is None:
        fail("installed strace was not found on PATH")
    path = Path(supplied).resolve(strict=True)
    _check_tool_version([str(path), "-V"], STRACE_VERSION, "strace")
    return path


def _build_probe(evidence: Path) -> Path:
    build_dir = _create_case_directory(evidence / "build")
    blood = _blood_binary()
    output = build_dir / "int4-probe"
    command = (
        str(blood),
        "build",
        "int4_probe.linux.main",
        "--offline",
        "-o",
        str(output),
    )
    try:
        process = subprocess.Popen(
            command,
            cwd=REPO_ROOT / "tests" / "int4",
            env={**os.environ, "BLOOD_NO_VERDICT_CACHE": "1"},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            umask=0o077,
        )
        stdout, stderr = _communicate_bounded(process, None, BUILD_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        stdout, stderr = _collect_after_abort(process)
        _write_private(build_dir / "stdout.bin", stdout[:MAX_STDOUT_BYTES])
        _write_private(build_dir / "stderr.bin", stderr[:MAX_STDERR_BYTES])
        _write_json(
            build_dir / "build.json",
            {
                "command": list(command),
                "returncode": process.returncode,
                "cwd": str(REPO_ROOT / "tests" / "int4"),
                "timed_out": True,
            },
        )
        fail(
            f"existing int4_probe.linux.main build exceeded {BUILD_TIMEOUT_SECONDS}s; "
            f"evidence remains in {build_dir}"
        )
    except KeyboardInterrupt:
        if "process" in locals():
            stdout, stderr = _collect_after_abort(process)
            _write_private(build_dir / "stdout.bin", stdout[:MAX_STDOUT_BYTES])
            _write_private(build_dir / "stderr.bin", stderr[:MAX_STDERR_BYTES])
            _write_json(
                build_dir / "build.json",
                {
                    "command": list(command),
                    "returncode": process.returncode,
                    "cwd": str(REPO_ROOT / "tests" / "int4"),
                    "interrupted": True,
                },
            )
        raise
    except OSError as error:
        fail(f"could not build the existing int4_probe.linux.main: {error}")
    _write_private(build_dir / "stdout.bin", stdout[:MAX_STDOUT_BYTES])
    _write_private(build_dir / "stderr.bin", stderr[:MAX_STDERR_BYTES])
    _write_json(
        build_dir / "build.json",
        {
            "command": list(command),
            "returncode": process.returncode,
            "cwd": str(REPO_ROOT / "tests" / "int4"),
            "stdout_bytes": len(stdout),
            "stderr_bytes": len(stderr),
        },
    )
    if process.returncode != 0:
        fail(
            "existing int4_probe.linux.main build failed; see build/stdout.bin and build/stderr.bin"
        )
    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success without an executable probe at {output}")
    return output.resolve(strict=True)


def _parse_trace(trace: str) -> tuple[TraceEvent, ...]:
    events: list[TraceEvent] = []
    counts: dict[str, int] = {}
    for line_index, line in enumerate(trace.splitlines()):
        matched = SYSCALL_LINE.match(line)
        if matched is None:
            continue
        syscall, args, result = matched.groups()
        ordinal = counts.get(syscall, 0) + 1
        counts[syscall] = ordinal

        fd_match = FD_PATH.match(args)
        fd = int(fd_match.group(1)) if fd_match is not None else None
        path = fd_match.group(2) if fd_match is not None else None
        offset: int | None = None
        count: int | None = None
        if syscall in POSITIONAL_WRITE_SYSCALLS | POSITIONAL_READ_SYSCALLS:
            tail = POSITIONAL_TAIL.search(args)
            if tail is not None:
                count, offset = (int(tail.group(1)), int(tail.group(2)))
        elif syscall == "read":
            tail = READ_TAIL.search(args)
            if tail is not None:
                count = int(tail.group(1))

        errno_match = ERRNO.search(result)
        events.append(
            TraceEvent(
                line_index=line_index,
                ordinal=ordinal,
                syscall=syscall,
                fd=fd,
                path=path,
                args=args,
                offset=offset,
                count=count,
                result=result,
                errno=errno_match.group(0) if errno_match is not None else None,
                injected="(INJECTED)" in result,
                line=line,
            )
        )
    return tuple(events)


def _event_path_matches(event: TraceEvent, database: Path, file_name: str) -> bool:
    return event.path == str(database / file_name)


def _matching_events(
    events: Iterable[TraceEvent],
    *,
    database: Path,
    file_name: str,
    syscalls: frozenset[str] | set[str],
) -> list[TraceEvent]:
    return [
        event
        for event in events
        if event.syscall in syscalls and _event_path_matches(event, database, file_name)
    ]


def _first_after(
    events: Iterable[TraceEvent],
    *,
    after: TraceEvent,
    database: Path,
    file_name: str,
    syscalls: frozenset[str] | set[str],
    phase: str,
) -> TraceEvent:
    matches = [
        event
        for event in events
        if event.line_index > after.line_index
        and event.syscall in syscalls
        and _event_path_matches(event, database, file_name)
    ]
    if not matches:
        fail(f"baseline trace has no {phase} event after {after.line}")
    return matches[0]


def _target(phase: str, event: TraceEvent, file_name: str) -> EventTarget:
    if event.fd is None or event.path is None:
        fail(f"baseline {phase} lacks -yy fd/path evidence: {event.line}")
    if event.result.startswith("-1"):
        fail(f"baseline {phase} did not succeed: {event.line}")
    return EventTarget(
        phase=phase,
        syscall=event.syscall,
        ordinal=event.ordinal,
        file_name=file_name,
        offset=event.offset,
        count=event.count,
        baseline_line_index=event.line_index,
        baseline_fd=event.fd,
    )


def _publication_targets(trace: str, root: Path) -> dict[str, EventTarget]:
    events = _parse_trace(trace)
    database = root / DATABASE_NAME
    wal_writes = _matching_events(
        events,
        database=database,
        file_name="wal",
        syscalls=POSITIONAL_WRITE_SYSCALLS,
    )
    if not wal_writes:
        fail("successful fresh baseline has no -yy positional WAL writes")

    final_wal_write = wal_writes[-1]
    final_wal_sync = _first_after(
        events,
        after=final_wal_write,
        database=database,
        file_name="wal",
        syscalls=SYNC_SYSCALLS,
        phase="final transaction WAL sync",
    )
    final_body_write = _first_after(
        events,
        after=final_wal_sync,
        database=database,
        file_name="control",
        syscalls=POSITIONAL_WRITE_SYSCALLS,
        phase="final transaction control body write",
    )
    if final_body_write.count != 32:
        fail(f"baseline final control body write was not one 32-byte body: {final_body_write.line}")
    final_body_sync = _first_after(
        events,
        after=final_body_write,
        database=database,
        file_name="control",
        syscalls=SYNC_SYSCALLS,
        phase="final transaction control body sync",
    )
    final_marker_write = _first_after(
        events,
        after=final_body_sync,
        database=database,
        file_name="control",
        syscalls=POSITIONAL_WRITE_SYSCALLS,
        phase="final transaction marker write",
    )
    if final_marker_write.count != 1:
        fail(f"baseline final marker write was not one byte: {final_marker_write.line}")
    if final_body_write.offset is None or final_marker_write.offset != final_body_write.offset + 39:
        fail(
            "baseline marker offset does not follow its control body at byte 39: "
            f"body={final_body_write.line!r}, marker={final_marker_write.line!r}"
        )
    final_marker_sync = _first_after(
        events,
        after=final_marker_write,
        database=database,
        file_name="control",
        syscalls=SYNC_SYSCALLS,
        phase="final transaction marker sync",
    )

    return {
        "final_wal_write": _target("final transaction WAL positional write", final_wal_write, "wal"),
        "final_wal_sync": _target("final transaction WAL fsync barrier", final_wal_sync, "wal"),
        "final_body_write": _target("final transaction control body positional write", final_body_write, "control"),
        "final_body_sync": _target("final transaction control body fsync barrier", final_body_sync, "control"),
        "final_marker_write": _target("final transaction publication marker positional write", final_marker_write, "control"),
        "final_marker_sync": _target("final transaction publication marker fsync barrier", final_marker_sync, "control"),
    }


def _reopen_targets(trace: str, root: Path) -> dict[str, EventTarget]:
    events = _parse_trace(trace)
    database = root / DATABASE_NAME
    wal_syncs = _matching_events(events, database=database, file_name="wal", syscalls=SYNC_SYSCALLS)
    control_syncs = _matching_events(events, database=database, file_name="control", syscalls=SYNC_SYSCALLS)
    if not wal_syncs or not control_syncs:
        fail("successful reopen baseline is missing WAL or control preflight syncs")
    wal_sync = wal_syncs[0]
    controls_after_wal = [event for event in control_syncs if event.line_index > wal_sync.line_index]
    if not controls_after_wal:
        fail("successful reopen baseline did not sync control after WAL")
    control_sync = controls_after_wal[0]
    if wal_sync.line_index >= control_sync.line_index:
        fail("successful reopen baseline did not sync WAL before control")

    data_write = _first_after(
        events,
        after=control_sync,
        database=database,
        file_name="data",
        syscalls=POSITIONAL_WRITE_SYSCALLS,
        phase="derived data repair write",
    )
    if data_write.offset != 0:
        fail(f"baseline repair did not start at data offset zero: {data_write.line}")
    data_sync = _first_after(
        events,
        after=data_write,
        database=database,
        file_name="data",
        syscalls=SYNC_SYSCALLS,
        phase="derived data repair sync",
    )
    data_readback = _first_after(
        events,
        after=data_sync,
        database=database,
        file_name="data",
        syscalls=READ_SYSCALLS,
        phase="derived data repair readback",
    )
    return {
        "reopen_wal_sync": _target("reopen WAL fsync preflight", wal_sync, "wal"),
        "reopen_control_sync": _target("reopen control fsync preflight", control_sync, "control"),
        "repair_data_write": _target("derived data repair positional write", data_write, "data"),
        "repair_data_sync": _target("derived data repair fsync barrier", data_sync, "data"),
        "repair_data_readback": _target("derived data repair readback", data_readback, "data"),
    }


def _target_dict(target: EventTarget) -> dict[str, object]:
    return asdict(target)


def _event_dict(event: TraceEvent) -> dict[str, object]:
    return {
        "line_index": event.line_index,
        "ordinal": event.ordinal,
        "syscall": event.syscall,
        "fd": event.fd,
        "path": event.path,
        "args": event.args,
        "offset": event.offset,
        "count": event.count,
        "result": event.result,
        "errno": event.errno,
        "injected": event.injected,
        "line": event.line,
    }


def _injected_event(events: Iterable[TraceEvent], context: str) -> TraceEvent:
    injected = [event for event in events if event.injected]
    if len(injected) != 1:
        fail(f"{context}: expected exactly one strace-injected syscall, found {len(injected)}")
    return injected[0]


def _require_errno(event: TraceEvent, expected_errno: str, context: str) -> None:
    if event.errno != expected_errno or not event.result.startswith("-1"):
        raise MisidentifiedInjection(
            f"{context}: injected syscall errno expected {expected_errno}, "
            f"got {event.errno!r}: {event.line}"
        )


def _target_differences(event: TraceEvent, target: EventTarget, root: Path) -> list[str]:
    expected_path = str(root / DATABASE_NAME / target.file_name)
    differences: list[str] = []
    if event.syscall != target.syscall:
        differences.append(f"syscall expected {target.syscall}, got {event.syscall}")
    if event.ordinal != target.ordinal:
        differences.append(f"ordinal expected {target.ordinal}, got {event.ordinal}")
    if event.path != expected_path:
        differences.append(f"path expected {expected_path}, got {event.path!r}")
    if event.offset != target.offset:
        differences.append(f"offset expected {target.offset}, got {event.offset}")
    if event.count != target.count:
        differences.append(f"count expected {target.count}, got {event.count}")
    return differences


def _require_target(event: TraceEvent, target: EventTarget, root: Path) -> None:
    differences = _target_differences(event, target, root)
    if differences:
        raise MisidentifiedInjection(
            f"injected error did not hit {target.phase}: "
            + "; ".join(differences)
            + f"; trace={event.line}"
        )


def _parse_syscall_trace(trace_path: Path) -> tuple[str, tuple[TraceEvent, ...]]:
    try:
        size = trace_path.stat().st_size
        if size > MAX_TRACE_BYTES:
            fail(f"strace output exceeds the {MAX_TRACE_BYTES}-byte trace bound: {trace_path}")
        raw = trace_path.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read strace output {trace_path}: {error}")
    return raw, _parse_trace(raw)


def _preserve_trace_file(trace_path: Path) -> bool:
    try:
        info = trace_path.lstat()
    except FileNotFoundError:
        return False
    except OSError as error:
        fail(f"cannot inspect strace output {trace_path}: {error}")
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        fail(f"strace output is not an owned regular file: {trace_path}")
    try:
        trace_path.chmod(0o600)
    except OSError as error:
        fail(f"cannot secure strace output {trace_path}: {error}")
    return True


def _run_traced_child(
    *,
    strace: Path,
    executable: Path,
    mode: str,
    root: Path,
    queries: tuple[str, ...],
    case_dir: Path,
    inject: EventTarget | None,
    inject_errno: str | None = None,
) -> ChildRun:
    trace_path = case_dir / "trace.log"
    command: list[str] = [
        str(strace),
        "-f",
        "-qq",
        "-yy",
        "-s",
        "128",
        "-o",
        str(trace_path),
        "-e",
        f"trace={TRACE_SYSCALLS}",
    ]
    if inject is not None:
        if inject_errno not in SUPPORTED_ERRNOS:
            fail(f"unsupported strace injection errno {inject_errno!r}")
        command.extend(
            (
                "-e",
                f"inject={inject.syscall}:error={inject_errno}:when={inject.ordinal}",
            )
        )
    elif inject_errno is not None:
        fail("strace injection errno was provided without an injection target")
    command.extend(("--", str(executable), mode, str(root)))
    environment = _private_environment(case_dir)
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=case_dir,
            env=environment,
            start_new_session=True,
            umask=0o077,
        )
        stdout, stderr = _communicate_bounded(
            process,
            query_stream(queries),
            PROCESS_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        stdout, stderr = _collect_after_abort(process)
        _save_process_output(case_dir, stdout, stderr)
        trace_exists = _preserve_trace_file(trace_path)
        _write_json(
            case_dir / "command.json",
            {
                "command": list(command),
                "returncode": process.returncode,
                "timed_out": True,
                "trace_preserved": trace_exists,
            },
        )
        fail(f"{mode} child exceeded {PROCESS_TIMEOUT_SECONDS}s; evidence remains in {case_dir}")
    except KeyboardInterrupt:
        if "process" in locals():
            stdout, stderr = _collect_after_abort(process)
            _save_process_output(case_dir, stdout, stderr)
            trace_exists = _preserve_trace_file(trace_path)
            _write_json(
                case_dir / "command.json",
                {
                    "command": list(command),
                    "returncode": process.returncode,
                    "interrupted": True,
                    "trace_preserved": trace_exists,
                },
            )
        raise
    except OSError as error:
        fail(f"could not start a new {mode} Blood probe child: {error}")

    if len(stdout) > MAX_STDOUT_BYTES or len(stderr) > MAX_STDERR_BYTES:
        _save_process_output(case_dir, stdout, stderr)
        fail(f"{mode} child exceeded the bounded output capture in {case_dir}")
    _save_process_output(case_dir, stdout, stderr)
    if not _preserve_trace_file(trace_path):
        fail(f"strace did not create its trace at {trace_path}")
    trace, _ = _parse_syscall_trace(trace_path)
    return ChildRun(
        returncode=process.returncode,
        stdout=stdout,
        stderr=stderr,
        trace=trace,
        command=tuple(command),
    )


def _save_responses(case_dir: Path, names: tuple[str, ...], raw_responses: tuple[bytes, ...]) -> None:
    if raw_responses and len(names) != len(raw_responses):
        fail(f"{case_dir.name}: response names and raw response count differ")
    _write_json(
        case_dir / "responses.json",
        {
            "expected_names": list(names),
            "response_count": len(raw_responses),
            "responses": [
                {"name": name, "length": len(raw), "hex": raw.hex()}
                for name, raw in zip(names, raw_responses)
            ],
        },
    )


def _snapshot_root(root: Path) -> dict[str, bytes]:
    database = root / DATABASE_NAME
    _require_directory(root, 0o700)
    _require_directory(database, 0o700)
    try:
        names = {path.name for path in database.iterdir()}
    except OSError as error:
        fail(f"cannot list private database root {database}: {error}")
    if names != set(FILE_NAMES):
        fail(f"private file set changed at {database}: {sorted(names)!r}")
    size_bounds = {
        "control": (CONTROL_BYTES, CONTROL_BYTES),
        "data": (DATA_BYTES, DATA_BYTES),
        "lock": (0, 0),
        "wal": (0, MAX_WAL_BYTES),
    }
    if set(size_bounds) != set(FILE_NAMES):
        fail(f"snapshot size contract does not cover the expected file set: {FILE_NAMES!r}")
    metadata: dict[str, os.stat_result] = {}
    for name in sorted(FILE_NAMES):
        path = database / name
        try:
            info = path.lstat()
        except OSError as error:
            fail(f"cannot inspect file image {path}: {error}")
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
            fail(f"unexpected file kind or owner at {path}")
        if stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1:
            fail(f"unexpected mode or hard-link count at {path}")
        minimum, maximum = size_bounds[name]
        if not minimum <= info.st_size <= maximum:
            fail(
                f"file image size at {path} is outside {minimum}..{maximum} bytes: "
                f"{info.st_size}"
            )
        metadata[name] = info

    images: dict[str, bytes] = {}
    for name in sorted(FILE_NAMES):
        path = database / name
        expected = metadata[name]
        _, maximum = size_bounds[name]
        descriptor = -1
        try:
            descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            opened = os.fstat(descriptor)
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_uid != os.geteuid()
                or stat.S_IMODE(opened.st_mode) != 0o600
                or opened.st_nlink != 1
                or opened.st_dev != expected.st_dev
                or opened.st_ino != expected.st_ino
                or opened.st_size != expected.st_size
            ):
                fail(f"file metadata changed before reading image {path}")
            data = bytearray()
            while len(data) <= maximum:
                chunk = os.read(descriptor, min(65_536, maximum + 1 - len(data)))
                if not chunk:
                    break
                data.extend(chunk)
            if len(data) > maximum or len(data) != expected.st_size:
                fail(f"file image changed size while reading {path}")
            images[name] = bytes(data)
        except OSError as error:
            fail(f"cannot preserve file image {path}: {error}")
        finally:
            if descriptor >= 0:
                os.close(descriptor)
    if len(images["control"]) != CONTROL_BYTES or not images["control"].startswith(b"BPGCTL01"):
        fail(f"control image has an unexpected length or header at {database}")
    if not 0 <= len(images["wal"]) <= MAX_WAL_BYTES:
        fail(f"WAL image length is outside 0..{MAX_WAL_BYTES} at {database}")
    if len(images["data"]) != DATA_BYTES or len(images["lock"]) != 0:
        fail(f"data or lock image has an unexpected length at {database}")
    return images


def _save_snapshot(case_dir: Path, label: str, images: dict[str, bytes]) -> None:
    directory = case_dir / label
    if not directory.exists():
        _create_case_directory(directory)
    for name, image in sorted(images.items()):
        path = directory / f"{name}.bin"
        if path.exists():
            _replace_private(path, image)
        else:
            _write_private(path, image)


def _create_empty_root(root: Path) -> None:
    try:
        root.mkdir(mode=0o700)
    except OSError as error:
        fail(f"cannot create isolated fresh root {root}: {error}")
    _check_private_directory(root)
    if any(root.iterdir()):
        fail(f"isolated fresh root was not empty before starting its child: {root}")


def _clone_root(root: Path, images: dict[str, bytes]) -> None:
    _create_empty_root(root)
    database = root / DATABASE_NAME
    try:
        database.mkdir(mode=0o700)
    except OSError as error:
        fail(f"cannot create isolated database directory {database}: {error}")
    _check_private_directory(database)
    for name, image in sorted(images.items()):
        _write_private(database / name, image)


def _target_descriptor(target: EventTarget) -> str:
    location = "no-offset" if target.offset is None else f"offset={target.offset}"
    count = "no-count" if target.count is None else f"count={target.count}"
    return (
        f"{target.phase}: {target.syscall} ordinal={target.ordinal} "
        f"database/{target.file_name} {location} {count}"
    )


def _assert_no_post_error_mutation(
    events: tuple[TraceEvent, ...],
    injected: TraceEvent,
    root: Path,
    context: str,
) -> None:
    database = root / DATABASE_NAME
    offenders: list[str] = []
    for event in events:
        if event.line_index <= injected.line_index or event.syscall not in MUTATING_SYSCALLS:
            continue
        if event.path is not None and (event.path == str(database) or event.path.startswith(str(database) + "/")):
            offenders.append(event.line)
        elif str(database) in event.args:
            offenders.append(event.line)
    if offenders:
        fail(f"{context}: database mutation or barrier happened after injected error: {offenders!r}")


def _expected_error_stderr(mode: str, injection_target: EventTarget) -> bytes:
    if mode == "fresh" and (
        injection_target.phase.startswith("final transaction")
        or injection_target.phase.startswith("earlier transaction")
    ):
        return PUBLISH_ERROR_STDERR
    if mode == "reopen" and injection_target.phase.startswith("reopen "):
        return SYS_ERROR_STDERR
    if mode == "reopen" and injection_target.phase.startswith("derived data repair"):
        return REPAIR_ERROR_STDERR
    fail(f"no expected failure diagnostic for mode={mode!r}, phase={injection_target.phase!r}")


def _assert_failed_child(run: ChildRun, case: str, expected_stderr: bytes) -> None:
    if run.returncode != 1:
        fail(f"{case}: injected-error child exited {run.returncode}, expected exit 1")
    if run.stdout:
        fail(f"{case}: buffered driver emitted stdout after injected error: {run.stdout[:256]!r}")
    if run.stderr != expected_stderr:
        fail(
            f"{case}: injected error produced unexpected diagnostic: "
            f"expected={expected_stderr!r}, got={run.stderr!r}"
        )


def _run_failure_case(
    *,
    case_dir: Path,
    executable: Path,
    strace: Path,
    mode: str,
    target: EventTarget,
    inject_target: EventTarget,
    source_images: dict[str, bytes] | None,
    queries: tuple[str, ...],
    expected_names: tuple[str, ...],
    expected_errno: str,
    inject_errno: str,
    negative_control: str | None,
) -> dict[str, object]:
    _create_case_directory(case_dir)
    root = case_dir / "private-root"
    if mode == "fresh":
        if source_images is not None:
            fail(f"{case_dir.name}: fresh failure case cannot clone a baseline image")
        _create_empty_root(root)
        _write_json(case_dir / "before.json", {"root_entries": []})
    elif mode == "reopen":
        if source_images is None:
            fail(f"{case_dir.name}: reopen failure case needs a successful initial image")
        _clone_root(root, source_images)
        dirty = seed_dirty_data(root)
        before = _snapshot_root(root)
        if before["data"] != dirty:
            fail(f"{case_dir.name}: dirty repair input image differs before child start")
        _save_snapshot(case_dir, "before", before)
    else:
        fail(f"unsupported failure mode {mode!r}")

    _write_json(
        case_dir / "phase.json",
        {
            "mode": mode,
            "expected_target": _target_descriptor(target),
            "expected_target_fields": _target_dict(target),
            "injection_directive_target": _target_descriptor(inject_target),
            "expected_errno": expected_errno,
            "injection_errno": inject_errno,
            "injection": f"{inject_target.syscall}:error={inject_errno}:when={inject_target.ordinal}",
            "negative_control": negative_control,
            "query_schedule": list(queries),
            "expected_error_stderr": _expected_error_stderr(mode, inject_target).decode("ascii"),
        },
    )
    run = _run_traced_child(
        strace=strace,
        executable=executable,
        mode=mode,
        root=root,
        queries=queries,
        case_dir=case_dir,
        inject=inject_target,
        inject_errno=inject_errno,
    )
    _save_responses(case_dir, expected_names, ())
    _write_json(case_dir / "command.json", {"command": list(run.command), "returncode": run.returncode})
    _assert_failed_child(run, case_dir.name, _expected_error_stderr(mode, inject_target))
    events = _parse_trace(run.trace)
    injected = _injected_event(events, case_dir.name)
    _require_errno(injected, inject_errno, case_dir.name)
    _require_target(injected, inject_target, root)
    differences = _target_differences(injected, target, root)
    if negative_control == "errno":
        if expected_errno == inject_errno:
            fail(f"{case_dir.name}: wrong-errno control uses matching errno {expected_errno}")
        try:
            _require_errno(injected, expected_errno, case_dir.name)
        except MisidentifiedInjection:
            pass
        else:
            fail(f"{case_dir.name}: wrong-errno control unexpectedly accepted {expected_errno}")
        if differences:
            raise MisidentifiedInjection(
                f"{case_dir.name}: wrong-errno control missed {target.phase}: "
                + "; ".join(differences)
            )
    elif negative_control == "phase":
        if not differences:
            fail(f"{case_dir.name}: negative control unexpectedly matched {target.phase}")
    elif negative_control is not None:
        fail(f"{case_dir.name}: unsupported negative control {negative_control!r}")
    elif differences:
        raise MisidentifiedInjection(
            f"{case_dir.name}: {expected_errno} missed its intended phase: "
            + "; ".join(differences)
        )
    if negative_control is None and injected.errno != expected_errno:
        fail(f"{case_dir.name}: expected errno {expected_errno}, got {injected.errno!r}")
    _assert_no_post_error_mutation(events, injected, root, case_dir.name)
    after = _snapshot_root(root)
    _save_snapshot(case_dir, "after", after)
    _write_json(
        case_dir / "result.json",
        {
            "status": (
                "expected_errno_mismatch_rejected"
                if negative_control == "errno"
                else "expected_mismatch_rejected"
                if negative_control == "phase"
                else f"expected_{expected_errno.lower()}_verified"
            ),
            "returncode": run.returncode,
            "expected_errno": expected_errno,
            "injection_errno": inject_errno,
            "stdout_bytes": len(run.stdout),
            "stderr_bytes": len(run.stderr),
            "injected_event": _event_dict(injected),
            "expected_target_differences": differences,
            "post_error_database_mutations": 0,
            "database_root": str(root),
            "file_image_bytes": {name: len(data) for name, data in sorted(after.items())},
        },
    )
    return {
        "case": case_dir.name,
        "mode": mode,
        "expected_target": _target_descriptor(target),
        "actual_injected_event": injected.line,
        "expected_errno": expected_errno,
        "injection_errno": inject_errno,
        "negative_control": negative_control,
        "status": "passed",
        "evidence": str(case_dir),
    }


def _baseline_case_directory(evidence: Path, name: str) -> Path:
    return _create_case_directory(evidence / "baseline" / name)


def _run_baseline(
    evidence: Path,
    executable: Path,
    strace: Path,
) -> tuple[dict[str, bytes], dict[str, EventTarget], dict[str, EventTarget], dict[str, object]]:
    _create_case_directory(evidence / "baseline")
    fresh_dir = _baseline_case_directory(evidence, "fresh")
    fresh_root = fresh_dir / "private-root"
    _create_empty_root(fresh_root)
    _write_json(
        fresh_dir / "phase.json",
        {"mode": "fresh", "query_schedule": list(QUERY_PREFIX + ("COMMIT",)), "injection": None},
    )
    fresh_run = _run_traced_child(
        strace=strace,
        executable=executable,
        mode="fresh",
        root=fresh_root,
        queries=QUERY_PREFIX + ("COMMIT",),
        case_dir=fresh_dir,
        inject=None,
    )
    if fresh_run.returncode != 0 or fresh_run.stderr:
        fail(
            "successful fresh baseline failed; inspect baseline/fresh/stdout.bin and stderr.bin: "
            f"exit={fresh_run.returncode}, stderr={fresh_run.stderr[:256]!r}"
        )
    operation_names = (*OPERATION_PREFIX, "commit")
    operation_replies = split_at_ready(fresh_run.stdout, len(operation_names), "fresh successful baseline")
    _save_responses(fresh_dir, operation_names, operation_replies)
    _write_json(fresh_dir / "command.json", {"command": list(fresh_run.command), "returncode": fresh_run.returncode})
    initial_images = _snapshot_root(fresh_root)
    _save_snapshot(fresh_dir, "after", initial_images)
    publication_targets = _publication_targets(fresh_run.trace, fresh_root)

    recovery_observations: list[RecoveryObservation] = []
    recovery_targets: dict[str, EventTarget] | None = None
    repaired_data: bytes | None = None
    root = fresh_root
    for pass_number in (1, 2):
        reopen_dir = _baseline_case_directory(evidence, f"reopen-{pass_number}")
        if pass_number == 1:
            dirty = seed_dirty_data(root)
            before_images = _snapshot_root(root)
            if before_images["data"] != dirty:
                fail("baseline dirty derived data image did not match before reopen")
            _save_snapshot(reopen_dir, "before", before_images)
        else:
            _save_snapshot(reopen_dir, "before", _snapshot_root(root))
        _write_json(
            reopen_dir / "phase.json",
            {"mode": "reopen", "pass": pass_number, "query_schedule": list(RECOVERY_QUERIES), "injection": None},
        )
        reopen_run = _run_traced_child(
            strace=strace,
            executable=executable,
            mode="reopen",
            root=root,
            queries=RECOVERY_QUERIES,
            case_dir=reopen_dir,
            inject=None,
        )
        if reopen_run.returncode != 0 or reopen_run.stderr:
            fail(
                f"successful reopen baseline {pass_number} failed; evidence remains in {reopen_dir}: "
                f"exit={reopen_run.returncode}, stderr={reopen_run.stderr[:256]!r}"
            )
        replies = split_at_ready(reopen_run.stdout, len(RECOVERY_QUERIES), f"reopen baseline {pass_number}")
        _save_responses(reopen_dir, RECOVERY_QUERIES, replies)
        _write_json(reopen_dir / "command.json", {"command": list(reopen_run.command), "returncode": reopen_run.returncode})
        after_images = _snapshot_root(root)
        _save_snapshot(reopen_dir, "after", after_images)
        if after_images["control"] != initial_images["control"] or after_images["wal"] != initial_images["wal"]:
            fail(f"successful reopen baseline {pass_number} changed WAL or control bytes")
        if pass_number == 1:
            if after_images["data"] == before_images["data"] or not any(after_images["data"]):
                fail("successful first reopen did not replace dirty data with a nonzero repair image")
            repaired_data = after_images["data"]
            recovery_targets = _reopen_targets(reopen_run.trace, root)
        elif after_images["data"] != repaired_data:
            fail("successful second reopen changed the repaired data image")
        recovery_observations.append(RecoveryObservation(items=replies[0], created=replies[1]))

    try:
        ledger_report = evaluate_process_run(
            ProcessRun(
                outcome=Outcome.CLEAN,
                operations=tuple(
                    OperationResponse(name, raw)
                    for name, raw in zip(operation_names, operation_replies, strict=True)
                ),
                recovery_passes=tuple(recovery_observations),
            )
        )
    except LedgerMismatch as error:
        fail(f"actual successful baseline replies failed the merged process ledger: {error}")
    if recovery_targets is None:
        fail("successful baseline did not discover reopen syscall targets")
    report = {
        "outcome": ledger_report.outcome.value,
        "recovered_state": ledger_report.recovered_state.value,
        "commit_acknowledged": ledger_report.commit_acknowledged,
        "terminal_acknowledged": ledger_report.terminal_acknowledged,
        "recovery_pass_count": ledger_report.recovery_pass_count,
        "operation_reply_count": len(operation_replies),
        "recovery_reply_count": 2 * len(recovery_observations),
    }
    _write_json(evidence / "baseline" / "ledger.json", report)
    return initial_images, publication_targets, recovery_targets, report


def run_check(evidence: Path, expected_errno: str = "EIO") -> dict[str, object]:
    if not sys.platform.startswith("linux"):
        fail("tests/linux_io_errors/check.py requires Linux")
    if expected_errno not in SUPPORTED_ERRNOS:
        fail(f"unsupported requested errno {expected_errno!r}")
    if QUERY_PREFIX != (
        "CREATE TABLE items (id int4, amount int4)",
        "INSERT INTO items (id, amount) VALUES (7, 70)",
        "BEGIN",
        "UPDATE items SET amount = 80 WHERE id = 7",
        "CREATE TABLE created (id int4, amount int4)",
        "INSERT INTO created (id, amount) VALUES (9, 90)",
    ):
        fail("merged process-ledger query prefix changed; review this regression before running")
    if RECOVERY_QUERIES != ("SELECT * FROM items", "SELECT * FROM created"):
        fail("merged process-ledger recovery schedule changed; review this regression before running")
    strace = _strace_binary()
    executable = _build_probe(evidence)
    _write_json(
        evidence / "schedule.json",
        {
            "publication_queries": list(QUERY_PREFIX + ("COMMIT",)),
            "recovery_queries": list(RECOVERY_QUERIES),
            "source": "tests/process_ledger/check_linux.py",
            "strace_version": STRACE_VERSION,
            "expected_errno": expected_errno,
        },
    )
    initial_images, publication_targets, recovery_targets, ledger_report = _run_baseline(
        evidence,
        executable,
        strace,
    )

    cases: list[dict[str, object]] = []
    publication_case_targets = (
        "final_wal_write",
        "final_wal_sync",
        "final_body_write",
        "final_body_sync",
        "final_marker_write",
        "final_marker_sync",
    )
    for key in publication_case_targets:
        target = publication_targets[key]
        cases.append(
            _run_failure_case(
                case_dir=evidence / "injected" / key,
                executable=executable,
                strace=strace,
                mode="fresh",
                target=target,
                inject_target=target,
                source_images=None,
                queries=QUERY_PREFIX + ("COMMIT",),
                expected_names=(*OPERATION_PREFIX, "commit"),
                expected_errno=expected_errno,
                inject_errno=expected_errno,
                negative_control=None,
            )
        )

    reopen_case_targets = (
        "reopen_wal_sync",
        "reopen_control_sync",
        "repair_data_write",
        "repair_data_sync",
        "repair_data_readback",
    )
    if expected_errno == "ENOSPC":
        reopen_case_targets = tuple(
            key for key in reopen_case_targets if key != "repair_data_readback"
        )
    for key in reopen_case_targets:
        target = recovery_targets[key]
        cases.append(
            _run_failure_case(
                case_dir=evidence / "injected" / key,
                executable=executable,
                strace=strace,
                mode="reopen",
                target=target,
                inject_target=target,
                source_images=initial_images,
                queries=RECOVERY_QUERIES,
                expected_names=RECOVERY_QUERIES,
                expected_errno=expected_errno,
                inject_errno=expected_errno,
                negative_control=None,
            )
        )

    fresh_baseline_dir = evidence / "baseline" / "fresh"
    fresh_trace = (fresh_baseline_dir / "trace.log").read_text(encoding="utf-8")
    fresh_root = fresh_baseline_dir / "private-root"
    fresh_events = _parse_trace(fresh_trace)
    wal_writes = _matching_events(
        fresh_events,
        database=fresh_root / DATABASE_NAME,
        file_name="wal",
        syscalls=POSITIONAL_WRITE_SYSCALLS,
    )
    if len(wal_writes) < 2:
        fail("fixed process-ledger schedule lacks an earlier WAL write for the negative control")
    earlier_wal = _target("earlier transaction WAL positional write", wal_writes[0], "wal")
    final_wal = publication_targets["final_wal_write"]
    if earlier_wal.offset == final_wal.offset:
        fail("negative-control WAL write does not have a distinct baseline offset")
    cases.append(
        _run_failure_case(
            case_dir=evidence / "negative-controls" / "wrong-final-wal-ordinal",
            executable=executable,
            strace=strace,
            mode="fresh",
            target=final_wal,
            inject_target=earlier_wal,
            source_images=None,
            queries=QUERY_PREFIX + ("COMMIT",),
            expected_names=(*OPERATION_PREFIX, "commit"),
            expected_errno=expected_errno,
            inject_errno=expected_errno,
            negative_control="phase",
        )
    )
    body_sync = publication_targets["final_body_sync"]
    marker_sync = publication_targets["final_marker_sync"]
    if body_sync.syscall != marker_sync.syscall or body_sync.ordinal == marker_sync.ordinal:
        fail("baseline does not distinguish the final control body and marker sync occurrences")
    cases.append(
        _run_failure_case(
            case_dir=evidence / "negative-controls" / "wrong-final-control-sync-phase",
            executable=executable,
            strace=strace,
            mode="fresh",
            target=marker_sync,
            inject_target=body_sync,
            source_images=None,
            queries=QUERY_PREFIX + ("COMMIT",),
            expected_names=(*OPERATION_PREFIX, "commit"),
            expected_errno=expected_errno,
            inject_errno=expected_errno,
            negative_control="phase",
        )
    )

    if expected_errno == "ENOSPC":
        cases.append(
            _run_failure_case(
                case_dir=evidence / "negative-controls" / "wrong-final-wal-errno",
                executable=executable,
                strace=strace,
                mode="fresh",
                target=final_wal,
                inject_target=final_wal,
                source_images=None,
                queries=QUERY_PREFIX + ("COMMIT",),
                expected_names=(*OPERATION_PREFIX, "commit"),
                expected_errno=expected_errno,
                inject_errno="EIO",
                negative_control="errno",
            )
        )

    summary = {
        "status": "passed",
        "expected_errno": expected_errno,
        "baseline_ledger": ledger_report,
        "injected_cases": len(publication_case_targets) + len(reopen_case_targets),
        "negative_controls": sum(case["negative_control"] is not None for case in cases),
        "case_count": len(cases),
        "cases": cases,
        "evidence_directory": str(evidence),
        "limits": [
            f"strace substitutes the selected child syscall result with {expected_errno}; it does not create kernel or device writeback failure",
            "processes and ordinary file images do not establish crash or power-loss durability",
            "failed roots are not reopened by the Blood probe; the parent only reads file images for evidence",
        ],
    }
    _write_json(evidence / "summary.json", summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--evidence-dir",
        help="new absolute private directory for preserved traces, replies and file images",
    )
    parser.add_argument(
        "--errno",
        choices=SUPPORTED_ERRNOS,
        default="EIO",
        help="errno substituted by strace (default: EIO)",
    )
    arguments = parser.parse_args(sys.argv[1:] if argv is None else argv)
    evidence: Path | None = None
    try:
        evidence = _create_evidence_root(arguments.evidence_dir)
        summary = run_check(evidence, arguments.errno)
    except CheckError as error:
        description = _record_failure_report(evidence, str(error))
        print(f"Linux I/O error fencing check failed: {description}", file=sys.stderr)
        if evidence is not None:
            print(f"private evidence: {evidence}", file=sys.stderr)
        return 1
    except Exception as error:
        description = f"unexpected {type(error).__name__}: {error}"
        description = _record_failure_report(evidence, description)
        print(f"Linux I/O error fencing check failed: {description}", file=sys.stderr)
        if evidence is not None:
            print(f"private evidence: {evidence}", file=sys.stderr)
        return 1
    print(
        "Linux I/O error fencing check passed: "
        f"{summary['injected_cases']} injected cases, {summary['negative_controls']} negative controls, "
        f"baseline ledger={summary['baseline_ledger']['recovered_state']}"
    )
    print(f"private evidence: {evidence}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
