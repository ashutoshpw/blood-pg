#!/usr/bin/env python3
"""Run the fixed deadlock controller against an isolated candidate process.

This module exposes a Python API only. The integration owner binds a user
facing command after the deadlock comparator has merged. A caller must supply
the comparator explicitly so a missing dependency cannot turn into a pass.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
import os
from pathlib import Path
import socket
import sys

HERE = Path(__file__).resolve().parent
INT4_DIR = HERE.parent / "int4"
if str(INT4_DIR) not in sys.path:
    sys.path.insert(0, str(INT4_DIR))

import deadlock_candidate
import deadlock_reference
import multisession_linux_check
import process_wrapper


DeadlockComparator = Callable[
    [deadlock_reference.DeadlockReference, deadlock_candidate.DeadlockCandidateRun],
    dict[str, object],
]


def _failure_message(error: BaseException | None, cleanup_errors: Sequence[str]) -> str | None:
    message = None if error is None else str(error)
    if cleanup_errors:
        cleanup_message = "; ".join(cleanup_errors)
        message = f"{message}; cleanup: {cleanup_message}" if message else cleanup_message
    return message


def _error_record(error: BaseException | None) -> dict[str, str] | None:
    if error is None:
        return None
    return {"type": type(error).__name__, "message": str(error)}


def run_deadlock_process(
    server_path: Path,
    trace_path: Path,
    evidence_dir: Path | None = None,
    *,
    compare_deadlock: DeadlockComparator,
    candidate_options: Mapping[str, object] | None = None,
    post_run_wait: float = process_wrapper.POST_RUN_WAIT_SECONDS,
    terminate_grace: float = process_wrapper.TERMINATE_GRACE_SECONDS,
    kill_grace: float = process_wrapper.KILL_GRACE_SECONDS,
) -> process_wrapper.ProcessOutcome:
    """Run, reopen, and compare one fixed deadlock process schedule.

    ``compare_deadlock`` is mandatory. It receives the validated immutable
    PostgreSQL reference object and the complete candidate result, returns a
    JSON-compatible dictionary, or raises to reject the comparison.
    """
    if not callable(compare_deadlock):
        raise TypeError("compare_deadlock must be a callable")

    output_dir = process_wrapper._new_evidence_dir(
        evidence_dir,
        prefix="bloodpg-live-deadlock-",
    )
    failure: BaseException | None = None
    candidate_failure: BaseException | None = None
    reference: deadlock_reference.DeadlockReference | None = None
    reference_info: dict[str, object] = {"trace_path": str(trace_path), "status": "not_validated"}
    execution: process_wrapper._OwnedProcessRun | None = None
    candidate_data: object = None
    partial_timeline: object = ()
    candidate_file_written = False
    reference_file_written = False
    comparison_file_written = False
    marker_info: dict[str, object] = {"status": "not_run"}
    reopen_info: dict[str, object] = {"status": "not_run", "attempts": []}
    comparison_info: dict[str, object] = {"status": "not_run"}
    cleanup_errors: tuple[str, ...] = ()

    try:
        trace = Path(trace_path).expanduser().resolve(strict=True)
        trace_sha256 = process_wrapper._sha256(trace)
        reference = deadlock_reference.extract_deadlock_reference(trace)
        reference_info = {
            "trace_path": str(trace),
            "trace_sha256": trace_sha256,
            "status": "validated",
            "summary": reference.as_dict(),
        }
        process_wrapper._write_json(output_dir / "reference.json", reference_info)
        reference_file_written = True

        server = Path(server_path).expanduser().resolve(strict=True)
        if not server.is_file() or not os.access(server, os.X_OK):
            raise ValueError(f"candidate server is not an executable file: {server}")

        def drive(sockets: Sequence[socket.socket]) -> object:
            return deadlock_candidate.run_deadlock_candidate(
                sockets[0],
                sockets[1],
                sockets[2],
                **dict(candidate_options or {}),
            )

        execution = process_wrapper._run_owned_process(
            server,
            output_dir,
            command_prefix=("deadlock",),
            driver=drive,
            post_run_wait=post_run_wait,
            terminate_grace=terminate_grace,
            kill_grace=kill_grace,
        )
        cleanup_errors = execution.cleanup_errors
        partial_timeline = execution.partial_timeline
        failure = execution.failure

        if execution.result is not None:
            try:
                candidate_data = process_wrapper._json_value(execution.result)
                json.dumps(candidate_data, ensure_ascii=False, allow_nan=False)
            except BaseException as error:
                if failure is None:
                    failure = error

        if failure is None and execution.result is None:
            failure = RuntimeError("deadlock controller returned no candidate result")
        if failure is None and execution.return_code != 0:
            failure = RuntimeError(
                f"candidate server returned status {execution.return_code!r}"
            )
        if failure is None and cleanup_errors:
            failure = RuntimeError("candidate process cleanup reported errors")
        candidate_failure = failure

        if failure is None:
            run_result = execution.result
            if run_result is None:
                raise RuntimeError("deadlock controller returned no candidate result")
            certified_end = getattr(run_result, "certified_end", None)
            if type(certified_end) is not int:
                raise ValueError("deadlock candidate result has no integer certified_end")
            try:
                marker_output = execution.stdout_path.read_bytes()
                marker_end = multisession_linux_check.certified_end(marker_output, "CERTIFIED")
                if marker_end != certified_end:
                    raise ValueError(
                        "server certified-end marker "
                        f"{marker_end} differs from controller end {certified_end}"
                    )
                marker_info = {
                    "status": "passed",
                    "kind": "CERTIFIED",
                    "end": marker_end,
                    "stdout_sha256": process_wrapper._sha256(execution.stdout_path),
                }
            except BaseException as error:
                if marker_info.get("status") != "failed":
                    marker_info = {"status": "failed", "error": str(error)}
                raise

            try:
                reopen_info = {
                    "status": "passed",
                    **multisession_linux_check.verify_reopens(
                        server,
                        execution.root,
                        marker_end,
                        "deadlock candidate",
                        [],
                        reopen_command="reopen-deadlock",
                    ),
                }
            except multisession_linux_check.ReopenVerificationError as error:
                reopen_info = {
                    "status": "failed",
                    "attempts": list(error.attempts),
                    "error": str(error),
                }
                raise

            comparison_info = {"status": "failed"}
            try:
                if reference is None:
                    raise RuntimeError("validated deadlock reference disappeared before comparison")
                comparison = compare_deadlock(reference, run_result)
                if not isinstance(comparison, dict):
                    raise TypeError("deadlock comparator must return a dict")
                comparison_data = process_wrapper._json_value(comparison)
                json.dumps(comparison_data, ensure_ascii=False, allow_nan=False)
                process_wrapper._write_json_atomic(output_dir / "comparison.json", comparison_data)
                comparison_file_written = True
                comparison_info = {"status": "passed", "path": "comparison.json"}
            except BaseException as error:
                comparison_info = {"status": "failed", "error": str(error)}
                raise
    except BaseException as error:
        if failure is None:
            failure = error

    if execution is None:
        candidate_failure = failure
    if execution is not None:
        cleanup_errors = execution.cleanup_errors
        if execution.result is not None and candidate_data is None:
            partial_timeline = getattr(execution.result, "timeline", partial_timeline)
    try:
        candidate_report = {
            "format_version": 1,
            "status": "captured" if candidate_data is not None else "partial_or_unavailable",
            "result": candidate_data,
            "partial_timeline": process_wrapper._json_value(partial_timeline),
            "error": _error_record(candidate_failure),
        }
        process_wrapper._write_json_atomic(output_dir / "candidate.json", candidate_report)
        candidate_file_written = True
    except BaseException as error:
        if failure is None:
            failure = error

    passed = (
        failure is None
        and reference is not None
        and execution is not None
        and candidate_data is not None
        and execution.return_code == 0
        and not cleanup_errors
        and marker_info.get("status") == "passed"
        and reopen_info.get("status") == "passed"
        and comparison_file_written
    )
    error_message = _failure_message(failure, cleanup_errors)
    report: dict[str, object] = {
        "format_version": 1,
        "status": "passed" if passed else "failed",
        "reference": {
            **reference_info,
            "file": "reference.json" if reference_file_written else None,
        },
        "process": {
            "argv": None if execution is None else execution.argv,
            "pid": None if execution is None else execution.process_id,
            "return_code": None if execution is None else execution.return_code,
            "root": None if execution is None else str(execution.root),
            "stdout": None if execution is None else str(execution.stdout_path),
            "stderr": None if execution is None else str(execution.stderr_path),
            "cleanup_errors": list(cleanup_errors),
        },
        "candidate": {
            "file": "candidate.json" if candidate_file_written else None,
            "status": "captured" if candidate_data is not None else "partial_or_unavailable",
        },
        "marker": marker_info,
        "reopens": reopen_info,
        "comparison": {
            **comparison_info,
            "file_written": comparison_file_written,
        },
        "error": None if passed else _error_record(failure),
    }
    try:
        process_wrapper._write_json_atomic(output_dir / "run.json", report)
    except BaseException as error:
        if failure is None:
            failure = error
        passed = False
        error_message = _failure_message(failure, cleanup_errors)

    return process_wrapper.ProcessOutcome(
        passed=passed,
        evidence_dir=output_dir,
        process_id=None if execution is None else execution.process_id,
        return_code=None if execution is None else execution.return_code,
        error=None if passed else error_message or "deadlock process integration failed",
    )


__all__ = ["DeadlockComparator", "run_deadlock_process"]
