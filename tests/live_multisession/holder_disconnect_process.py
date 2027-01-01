#!/usr/bin/env python3
"""Run, reopen, and compare one fixed holder-disconnect candidate process.

The caller supplies the PostgreSQL reference trace and an explicit comparator.
Scripted process tests cover this wrapper's evidence and lifecycle controls;
they do not establish live BloodPG disconnect behavior.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
from typing import Literal

HERE = Path(__file__).resolve().parent
INT4_DIR = HERE.parent / "int4"
if str(INT4_DIR) not in sys.path:
    sys.path.insert(0, str(INT4_DIR))

import holder_disconnect_candidate
import holder_disconnect_reference
import multisession_linux_check
import process_wrapper


HolderDisconnectComparator = Callable[
    [
        holder_disconnect_reference.HolderDisconnectReference,
        holder_disconnect_candidate.HolderDisconnectCandidateRun,
    ],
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


def _capture_trace_snapshot(source_path: Path, snapshot_path: Path) -> tuple[str, int]:
    """Copy one source read into an exclusive private snapshot and hash its bytes."""
    digest = hashlib.sha256()
    byte_count = 0
    with source_path.open("rb") as source, snapshot_path.open("xb") as snapshot:
        os.fchmod(snapshot.fileno(), 0o600)
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
            remaining = memoryview(chunk)
            while remaining:
                written = snapshot.write(remaining)
                if written is None or written <= 0:
                    raise OSError("reference snapshot write made no progress")
                byte_count += written
                remaining = remaining[written:]
    return digest.hexdigest(), byte_count


class ReferenceSnapshotIntegrityError(RuntimeError):
    """The retained reference snapshot changed or disappeared after capture."""


def _snapshot_identity(snapshot_path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    byte_count = 0
    with snapshot_path.open("rb") as snapshot:
        while chunk := snapshot.read(1024 * 1024):
            digest.update(chunk)
            byte_count += len(chunk)
    return digest.hexdigest(), byte_count


def _verify_reference_snapshot(
    snapshot_path: Path,
    expected_sha256: str,
    expected_byte_count: int,
) -> dict[str, object]:
    try:
        actual_sha256, actual_byte_count = _snapshot_identity(snapshot_path)
    except OSError as error:
        raise ReferenceSnapshotIntegrityError(
            f"reference snapshot is missing or unreadable after comparator: {error}"
        ) from error

    if actual_byte_count != expected_byte_count:
        raise ReferenceSnapshotIntegrityError(
            "reference snapshot byte count changed after comparator: "
            f"expected {expected_byte_count}, got {actual_byte_count}"
        )
    if actual_sha256 != expected_sha256:
        raise ReferenceSnapshotIntegrityError(
            "reference snapshot hash changed after comparator: "
            f"expected {expected_sha256}, got {actual_sha256}"
        )
    return {
        "status": "passed",
        "trace_sha256": actual_sha256,
        "snapshot_byte_count": actual_byte_count,
    }


def run_holder_disconnect_process(
    server_path: Path,
    trace_path: Path,
    *,
    expected_method: Literal["terminate", "socket-close"],
    compare_holder_disconnect: HolderDisconnectComparator,
) -> process_wrapper.ProcessOutcome:
    """Run, reopen, and compare one fixed holder-disconnect server process.

    ``compare_holder_disconnect`` is mandatory. It receives the validated
    PostgreSQL reference and complete candidate result, returns a JSON object,
    or raises to reject the comparison. Comparison runs only after the server
    exits successfully, the certified-end marker matches, and two clean
    reopens return the same file images.
    """
    if not callable(compare_holder_disconnect):
        raise TypeError("compare_holder_disconnect must be a callable")

    output_dir = process_wrapper._new_evidence_dir(
        None,
        prefix="bloodpg-live-holder-disconnect-",
    )
    failure: BaseException | None = None
    candidate_failure: BaseException | None = None
    reference: holder_disconnect_reference.HolderDisconnectReference | None = None
    reference_info: dict[str, object] = {
        "source_trace_path": str(trace_path),
        "snapshot_path": None,
        "status": "not_captured",
    }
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
        source_trace = Path(trace_path).expanduser().resolve(strict=True)
        snapshot_path = output_dir / "reference-trace.jsonl"
        reference_info = {
            "source_trace_path": str(source_trace),
            "snapshot_path": str(snapshot_path),
            "status": "capturing",
        }

        trace_sha256, snapshot_byte_count = _capture_trace_snapshot(
            source_trace,
            snapshot_path,
        )
        reference_info = {
            "source_trace_path": str(source_trace),
            "snapshot_path": str(snapshot_path),
            "trace_sha256": trace_sha256,
            "snapshot_byte_count": snapshot_byte_count,
            "status": "captured",
        }

        try:
            reference = holder_disconnect_reference.extract_holder_disconnect_reference(
                snapshot_path,
                expected_method,
            )
        except BaseException as error:
            reference_info = {
                **reference_info,
                "status": "validation_failed",
                "validation_error": _error_record(error),
            }
            raise

        summary = {
            **reference.as_dict(),
            "source_trace_path": str(source_trace),
            "snapshot_path": str(snapshot_path),
            "trace_sha256": trace_sha256,
            "snapshot_byte_count": snapshot_byte_count,
        }
        reference_info = {
            **reference_info,
            "status": "validated",
            "summary": summary,
        }
        process_wrapper._write_json(output_dir / "reference.json", reference_info)
        reference_file_written = True

        server = Path(server_path).expanduser().resolve(strict=True)
        if not server.is_file() or not os.access(server, os.X_OK):
            raise ValueError(f"candidate server is not an executable file: {server}")

        def drive(sockets: Sequence[socket.socket]) -> object:
            return holder_disconnect_candidate.run_holder_disconnect_candidate(
                sockets[0],
                sockets[1],
                sockets[2],
                expected_method=expected_method,
            )

        execution = process_wrapper._run_owned_process(
            server,
            output_dir,
            command_prefix=("holder-disconnect", expected_method),
            driver=drive,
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
            failure = RuntimeError("holder-disconnect controller returned no candidate result")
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
                raise RuntimeError("holder-disconnect controller returned no candidate result")
            result_method = getattr(run_result, "expected_method", None)
            if result_method != expected_method:
                raise ValueError(
                    "candidate method "
                    f"{result_method!r} differs from requested method {expected_method!r}"
                )
            certified_end = getattr(run_result, "certified_end", None)
            if type(certified_end) is not int:
                raise ValueError("holder-disconnect candidate result has no integer certified_end")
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
                        "holder-disconnect candidate",
                        [],
                        reopen_command="reopen-holder-disconnect",
                    ),
                }
            except multisession_linux_check.ReopenVerificationError as error:
                reopen_info = {
                    "status": "failed",
                    "attempts": list(error.attempts),
                    "error": str(error),
                }
                raise

            if reference is None:
                raise RuntimeError(
                    "validated holder-disconnect reference disappeared before comparison"
                )

            comparison: object = None
            callback_error: BaseException | None = None
            try:
                comparison = compare_holder_disconnect(reference, run_result)
            except BaseException as error:
                callback_error = error

            snapshot_integrity: dict[str, object] | None = None
            snapshot_integrity_error: BaseException | None = None
            try:
                snapshot_integrity = _verify_reference_snapshot(
                    snapshot_path,
                    trace_sha256,
                    snapshot_byte_count,
                )
            except BaseException as error:
                snapshot_integrity_error = error

            if snapshot_integrity_error is not None:
                comparison_info = {
                    "status": "failed",
                    "snapshot_integrity": {
                        "status": "failed",
                        "error": _error_record(snapshot_integrity_error),
                    },
                }
                if callback_error is not None:
                    comparison_info["callback_error"] = _error_record(callback_error)
                    raise ReferenceSnapshotIntegrityError(
                        "reference snapshot integrity failed after comparator: "
                        f"{snapshot_integrity_error}; comparator also raised "
                        f"{type(callback_error).__name__}: {callback_error}"
                    ) from snapshot_integrity_error
                raise snapshot_integrity_error

            comparison_info = {
                "status": "failed",
                "snapshot_integrity": snapshot_integrity,
            }
            if callback_error is not None:
                comparison_info["callback_error"] = _error_record(callback_error)
                raise callback_error

            try:
                if not isinstance(comparison, dict):
                    raise TypeError("holder-disconnect comparator must return a dict")
                json.dumps(comparison, ensure_ascii=False, allow_nan=False)
                process_wrapper._write_json_atomic(
                    output_dir / "comparison.json",
                    comparison,
                )
                comparison_file_written = True
                comparison_info = {
                    "status": "passed",
                    "path": "comparison.json",
                    "snapshot_integrity": snapshot_integrity,
                }
            except BaseException as error:
                comparison_info = {
                    "status": "failed",
                    "error": str(error),
                    "snapshot_integrity": snapshot_integrity,
                }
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
        error=None if passed else error_message or "holder-disconnect process integration failed",
    )


__all__ = ["HolderDisconnectComparator", "run_holder_disconnect_process"]
