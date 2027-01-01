#!/usr/bin/env python3
"""Run the fixed multi-session candidate in a private child process.

Usage:

    PYTHONDONTWRITEBYTECODE=1 python3 tests/live_multisession/process_wrapper.py \
      --server /absolute/path/to/multisession-server \
      --trace /private/postgres-evidence/trace.jsonl \
      --evidence-dir /tmp/new-candidate-evidence

Obtain the reference trace separately with the pinned PostgreSQL 18.6 tools::

    PG_BIN=/tmp/bpg-ref/pg/bin PYTHONDONTWRITEBYTECODE=1 \
      python3 tests/live_multisession/reference_trace.py --live

The requested evidence path must not exist. If omitted, a new private
directory is retained under the platform temporary directory. The wrapper
validates the supplied PostgreSQL reference trace with
``reference_trace.extract_reference_trace`` before launching the server.
It does not start PostgreSQL or build the server.

The child command is frozen as::

    <server> <fd_A> <fd_B> <fd_event> <empty_root>

Only the three child ends of private ``AF_UNIX/SOCK_STREAM`` socketpairs are
inherited. The A and B streams carry PostgreSQL protocol traffic. The event
stream is full duplex: owner events travel to the controller, and the
controller sends exactly two ``R`` release grants, one for each validated
Read Committed wait chain. The server must keep both holder releases, their
later owner events, and their SQL replies held until the corresponding grant.
The child receives a newly created empty root and initializes the fixed
``(1, 10), (2, 200)`` fixture before accepting Query traffic.

``run.json`` is private machine-readable evidence. It retains the full
candidate comparison, reset and workload captures, owner events, byte counts,
and controller timeline when the driver returns. On a ``CandidateError`` it
retains the partial timeline and error. The report can be called live
BloodPG evidence only when the caller supplied the real built server and a
trace produced by the private PostgreSQL 18.6 harness. The offline wrapper
tests use scripted child processes and a synthetic trace; they exercise the
real Python candidate driver and evidence serialization, but do not establish
live BloodPG concurrency.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, fields, is_dataclass
from enum import Enum
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Mapping, Sequence

import candidate
import reference_trace


POST_RUN_WAIT_SECONDS = 5.0
TERMINATE_GRACE_SECONDS = 1.0
KILL_GRACE_SECONDS = 1.0
_SOCKETS = 3


@dataclass(frozen=True)
class ProcessOutcome:
    """Result of one wrapped run and the location of its retained evidence."""

    passed: bool
    evidence_dir: Path
    process_id: int | None
    return_code: int | None
    error: str | None


def _new_evidence_dir(
    requested: Path | None,
    *,
    prefix: str = "bloodpg-live-candidate-",
) -> Path:
    if requested is None:
        path = Path(tempfile.mkdtemp(prefix=prefix))
    else:
        path = requested.expanduser().absolute()
        path.mkdir(mode=0o700, parents=True, exist_ok=False)
    os.chmod(path, 0o700)
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"evidence path is not a private directory: {path}")
    return path


def _write_json(path: Path, value: object) -> None:
    with path.open("x", encoding="utf-8") as handle:
        os.chmod(path, 0o600)
        json.dump(value, handle, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
        handle.write("\n")


def _write_json_atomic(path: Path, value: object) -> None:
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600)
        handle = os.fdopen(descriptor, "w", encoding="utf-8")
        descriptor = -1
        with handle:
            json.dump(value, handle, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
            handle.write("\n")
        os.replace(temporary, path)
    except BaseException:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)
        raise


def _json_value(value: object) -> object:
    """Convert result dataclasses and enums without discarding evidence fields."""
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _json_value(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Enum):
        return {"name": value.name, "value": _json_value(value.value)}
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, Path):
        return str(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError(f"cannot serialize candidate evidence value of type {type(value).__name__}")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _positive_timeout(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite positive number")
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return number


def _child_environment(evidence_dir: Path) -> dict[str, str]:
    """Give the isolated test child a small environment with no ambient PG settings."""
    return {
        "PATH": os.defpath,
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "TMPDIR": str(evidence_dir),
        "PYTHONDONTWRITEBYTECODE": "1",
    }


def _close_sockets(sockets: Sequence[socket.socket], errors: list[str]) -> None:
    for sock in sockets:
        try:
            sock.close()
        except OSError as error:
            errors.append(f"socket close failed: {error}")


def _signal_group(process: subprocess.Popen[bytes], sig: signal.Signals) -> str | None:
    try:
        os.killpg(process.pid, sig)
        return None
    except ProcessLookupError:
        return None
    except OSError as error:
        return f"could not send {sig.name} to candidate process group: {error}"


def _process_group_state(process_group_id: int) -> tuple[bool | None, str | None]:
    """Return whether the owned group exists, or why that could not be checked."""
    try:
        os.killpg(process_group_id, 0)
        return True, None
    except ProcessLookupError:
        return False, None
    except PermissionError as error:
        return True, f"could not inspect candidate process group: {error}"
    except OSError as error:
        return None, f"could not inspect candidate process group: {error}"


def _wait_for_shutdown(
    process: subprocess.Popen[bytes],
    timeout: float,
) -> tuple[int | None, bool, str | None]:
    """Reap the leader and keep checking its original group until the deadline."""
    deadline = time.monotonic() + timeout
    while True:
        return_code = process.poll()
        group_exists, group_error = _process_group_state(process.pid)
        if group_error is not None:
            return return_code, False, group_error
        if not group_exists:
            return return_code, True, None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return return_code, False, None
        time.sleep(min(0.01, remaining))


def _reap_direct_child(
    process: subprocess.Popen[bytes],
    *,
    wait_timeout: float,
    kill_timeout: float,
    errors: list[str],
) -> int | None:
    """Reap the directly owned child, escalating to a bounded direct SIGKILL."""
    return_code = process.poll()
    if return_code is not None:
        return return_code
    try:
        return process.wait(timeout=wait_timeout)
    except subprocess.TimeoutExpired:
        errors.append("candidate direct child remained after group shutdown; sending direct SIGKILL")
    except OSError as error:
        errors.append(f"could not wait for candidate direct child: {error}")

    try:
        process.kill()
    except ProcessLookupError:
        pass
    except OSError as error:
        errors.append(f"could not kill candidate direct child: {error}")
    try:
        return process.wait(timeout=kill_timeout)
    except subprocess.TimeoutExpired:
        errors.append("candidate direct child was not reaped after bounded SIGKILL wait")
    except OSError as error:
        errors.append(f"could not reap candidate direct child: {error}")
    return process.poll()


def _stop_process(
    process: subprocess.Popen[bytes],
    *,
    terminate_grace: float,
    kill_grace: float,
) -> tuple[int | None, list[str]]:
    """Bound shutdown of the owned process group and reap its direct child.

    The server starts a new session, so its PID is also the private process
    group ID. The leader can exit before descendants; all checks and signals
    therefore continue to target that original group after the leader is
    reaped.
    """
    errors: list[str] = []
    return_code = process.poll()
    group_exists, group_error = _process_group_state(process.pid)
    if group_error is not None:
        errors.append(group_error)
    if group_exists is False:
        if return_code is None:
            errors.append("candidate leader remained alive after its owned process group disappeared")
            try:
                process.terminate()
            except OSError as error:
                errors.append(f"could not terminate candidate direct child: {error}")
            return_code = _reap_direct_child(
                process,
                wait_timeout=terminate_grace,
                kill_timeout=kill_grace,
                errors=errors,
            )
        return return_code, errors

    if return_code is not None:
        errors.append("candidate server exited while its owned process group still had members")

    signal_error = _signal_group(process, signal.SIGTERM)
    if signal_error is not None:
        errors.append(signal_error)
    return_code, group_exited, group_error = _wait_for_shutdown(process, terminate_grace)
    if group_error is not None:
        errors.append(group_error)

    if not group_exited:
        signal_error = _signal_group(process, signal.SIGKILL)
        if signal_error is not None:
            errors.append(signal_error)
        return_code, group_exited, group_error = _wait_for_shutdown(process, kill_grace)
        if group_error is not None:
            errors.append(group_error)
        if not group_exited:
            errors.append(
                "could not verify candidate process group exit after bounded SIGKILL; "
                "live processes or unreaped zombies may remain"
            )

    if return_code is None:
        return_code = _reap_direct_child(
            process,
            wait_timeout=kill_grace,
            kill_timeout=kill_grace,
            errors=errors,
        )
    return return_code, errors


def _candidate_payload(result: object) -> dict[str, object]:
    timeline = tuple(getattr(result, "timeline"))
    return {
        "comparison": _json_value(getattr(result, "comparison")),
        "resets": _json_value(getattr(result, "resets")),
        "workload": _json_value(getattr(result, "workload")),
        "events": _json_value(getattr(result, "events")),
        "received_bytes": _json_value(getattr(result, "received_bytes")),
        "sent_bytes": _json_value(getattr(result, "sent_bytes")),
        "timeline": _json_value(timeline),
        "query_count": sum(1 for item in timeline if getattr(item, "kind", None) == "query_sent"),
    }


@dataclass(frozen=True)
class _OwnedProcessRun:
    """Result of one child lifecycle, before wrapper-specific postchecks."""

    root: Path
    argv: list[str] | None
    process_id: int | None
    return_code: int | None
    result: object | None
    failure: BaseException | None
    partial_timeline: object
    cleanup_errors: tuple[str, ...]
    stdout_path: Path
    stderr_path: Path


def _run_owned_process(
    server_path: Path,
    evidence_dir: Path,
    *,
    command_prefix: Sequence[str],
    driver: Callable[[Sequence[socket.socket]], object],
    root_name: str = "candidate-root",
    post_run_wait: float = POST_RUN_WAIT_SECONDS,
    terminate_grace: float = TERMINATE_GRACE_SECONDS,
    kill_grace: float = KILL_GRACE_SECONDS,
) -> _OwnedProcessRun:
    """Run one three-socket driver against a bounded, isolated child process.

    The process lifecycle is shared by the v1 candidate wrapper and the
    deadlock integration. The caller owns reference validation and all
    post-run checks. ``command_prefix`` is inserted after the executable,
    preserving the v1 command when it is empty.
    """
    post_run_wait = _positive_timeout(post_run_wait, "post-run process wait")
    terminate_grace = _positive_timeout(terminate_grace, "SIGTERM grace")
    kill_grace = _positive_timeout(kill_grace, "SIGKILL grace")
    root = evidence_dir / root_name
    stdout_path = evidence_dir / "server.stdout"
    stderr_path = evidence_dir / "server.stderr"
    parent_sockets: list[socket.socket] = []
    child_sockets: list[socket.socket] = []
    process: subprocess.Popen[bytes] | None = None
    process_id: int | None = None
    return_code: int | None = None
    run_result: object | None = None
    failure: BaseException | None = None
    partial_timeline: object = ()
    cleanup_errors: list[str] = []
    argv: list[str] | None = None
    stdout_handle: Any = None
    stderr_handle: Any = None

    try:
        server = Path(server_path).expanduser().resolve(strict=True)
        if not server.is_file() or not os.access(server, os.X_OK):
            raise ValueError(f"candidate server is not an executable file: {server}")
        root.mkdir(mode=0o700, exist_ok=False)
        os.chmod(root, 0o700)
        if any(root.iterdir()):
            raise ValueError(f"candidate root is not empty before launch: {root}")

        for _ in range(_SOCKETS):
            parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            parent_sockets.append(parent)
            child_sockets.append(child)

        fd_a, fd_b, fd_event = (sock.fileno() for sock in child_sockets)
        argv = [
            str(server),
            *(str(argument) for argument in command_prefix),
            str(fd_a),
            str(fd_b),
            str(fd_event),
            str(root),
        ]
        stdout_handle = stdout_path.open("xb")
        stderr_handle = stderr_path.open("xb")
        os.chmod(stdout_path, 0o600)
        os.chmod(stderr_path, 0o600)
        process = subprocess.Popen(
            argv,
            pass_fds=(fd_a, fd_b, fd_event),
            close_fds=True,
            start_new_session=True,
            cwd=str(root),
            env=_child_environment(evidence_dir),
            stdout=stdout_handle,
            stderr=stderr_handle,
        )
        process_id = process.pid
        _close_sockets(child_sockets, cleanup_errors)
        child_sockets.clear()

        run_result = driver(parent_sockets)
        partial_timeline = tuple(getattr(run_result, "timeline", ()))
        try:
            return_code = process.wait(timeout=post_run_wait)
        except subprocess.TimeoutExpired as error:
            raise TimeoutError(
                f"candidate server did not exit within {post_run_wait:.3f}s after clean socket EOF"
            ) from error
        if return_code != 0:
            raise RuntimeError(f"candidate server exited with status {return_code}")
    except BaseException as error:
        failure = error
        partial_timeline = getattr(error, "timeline", partial_timeline)
    finally:
        _close_sockets(parent_sockets, cleanup_errors)
        _close_sockets(child_sockets, cleanup_errors)
        if process is not None:
            try:
                stopped_code, stop_errors = _stop_process(
                    process,
                    terminate_grace=terminate_grace,
                    kill_grace=kill_grace,
                )
                cleanup_errors.extend(stop_errors)
                if return_code is None:
                    return_code = stopped_code
            except BaseException as error:
                cleanup_errors.append(f"candidate process cleanup failed: {type(error).__name__}: {error}")
        for handle in (stdout_handle, stderr_handle):
            if handle is not None:
                try:
                    handle.close()
                except OSError as error:
                    cleanup_errors.append(f"candidate log close failed: {error}")

    return _OwnedProcessRun(
        root=root,
        argv=argv,
        process_id=process_id,
        return_code=return_code,
        result=run_result,
        failure=failure,
        partial_timeline=partial_timeline,
        cleanup_errors=tuple(cleanup_errors),
        stdout_path=stdout_path,
        stderr_path=stderr_path,
    )


def run_candidate_process(
    server_path: Path,
    trace_path: Path,
    evidence_dir: Path | None = None,
    *,
    candidate_options: Mapping[str, object] | None = None,
    post_run_wait: float = POST_RUN_WAIT_SECONDS,
    terminate_grace: float = TERMINATE_GRACE_SECONDS,
    kill_grace: float = KILL_GRACE_SECONDS,
) -> ProcessOutcome:
    """Run ``candidate.run_candidate`` against one owned child process.

    The wrapper owns every socket, child-process endpoint, private root, log
    file, and evidence file it creates. ``candidate_options`` exists for
    short deterministic wrapper tests; ordinary use keeps the candidate
    controller's documented deadlines.
    """
    post_run_wait = _positive_timeout(post_run_wait, "post-run process wait")
    terminate_grace = _positive_timeout(terminate_grace, "SIGTERM grace")
    kill_grace = _positive_timeout(kill_grace, "SIGKILL grace")
    output_dir = _new_evidence_dir(evidence_dir)
    failure: BaseException | None = None
    partial_timeline: object = ()
    cleanup_errors: tuple[str, ...] = ()
    reference_info: dict[str, object] = {"trace_path": str(trace_path)}
    execution: _OwnedProcessRun | None = None

    try:
        trace = Path(trace_path).expanduser().resolve(strict=True)
        reference = reference_trace.extract_reference_trace(trace)
        reference_info = {
            "trace_path": str(trace),
            "trace_sha256": _sha256(trace),
            "summary": _json_value(reference.summary()),
        }
        _write_json(output_dir / "reference.json", reference_info)

        def drive(sockets: Sequence[socket.socket]) -> object:
            return candidate.run_candidate(
                sockets[0],
                sockets[1],
                sockets[2],
                reference,
                **dict(candidate_options or {}),
            )

        execution = _run_owned_process(
            server_path,
            output_dir,
            command_prefix=(),
            driver=drive,
            post_run_wait=post_run_wait,
            terminate_grace=terminate_grace,
            kill_grace=kill_grace,
        )
        failure = execution.failure
        partial_timeline = execution.partial_timeline
        cleanup_errors = execution.cleanup_errors
    except BaseException as error:
        failure = error

    candidate_data: dict[str, object] | None = None
    run_result = None if execution is None else execution.result
    if run_result is not None:
        try:
            candidate_data = _candidate_payload(run_result)
        except BaseException as error:
            if failure is None:
                failure = error
            partial_timeline = getattr(run_result, "timeline", partial_timeline)
    return_code = None if execution is None else execution.return_code
    passed = failure is None and candidate_data is not None and return_code == 0 and not cleanup_errors
    error_message: str | None = None
    if failure is not None:
        error_message = str(failure)
    if cleanup_errors:
        cleanup_message = "; ".join(cleanup_errors)
        error_message = (
            f"{error_message}; cleanup: {cleanup_message}"
            if error_message
            else cleanup_message
        )

    report: dict[str, object] = {
        "format_version": 1,
        "status": "passed" if passed else "failed",
        "reference": reference_info,
        "process": {
            "argv": None if execution is None else execution.argv,
            "pid": None if execution is None else execution.process_id,
            "return_code": return_code,
            "cleanup_errors": list(cleanup_errors),
        },
        "candidate": candidate_data,
        "partial_timeline": _json_value(partial_timeline),
        "error": None
        if error_message is None
        else {
            "type": type(failure).__name__ if failure is not None else "CleanupError",
            "message": error_message,
        },
    }
    try:
        _write_json_atomic(output_dir / "run.json", report)
    except BaseException as error:
        passed = False
        if failure is None:
            failure = error
    return ProcessOutcome(
        passed=passed,
        evidence_dir=output_dir,
        process_id=None if execution is None else execution.process_id,
        return_code=return_code,
        error=None if passed else (str(failure) if failure is not None else "; ".join(cleanup_errors)),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="built server executable")
    parser.add_argument("--trace", required=True, type=Path, help="validated PostgreSQL 18.6 trace.jsonl")
    parser.add_argument("--evidence-dir", type=Path, help="new private directory to retain evidence")
    args = parser.parse_args(argv)
    try:
        outcome = run_candidate_process(args.server, args.trace, args.evidence_dir)
    except (OSError, ValueError, reference_trace.ReferenceTraceError) as error:
        print(f"candidate process wrapper failed before run: {error}", file=sys.stderr)
        return 1
    print(f"candidate process evidence: {outcome.evidence_dir}")
    if not outcome.passed:
        print(f"candidate process failed: {outcome.error}", file=sys.stderr)
        return 1
    print("candidate process wrapper completed successfully")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
