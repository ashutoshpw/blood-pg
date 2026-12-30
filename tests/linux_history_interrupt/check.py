#!/usr/bin/env python3
"""Interrupt one bounded merged SQL history on real Linux child processes."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
PROCESS_LEDGER_DIR = REPO_ROOT / "tests/process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

import check_interrupt as supervision  # noqa: E402
import check_linux  # noqa: E402
from history_schedule import (  # noqa: E402
    HISTORY,
    SEEDS,
    combined_statements,
    final_commit_query,
    manifest as schedule_manifest,
    publication_query_indices,
    queries as schedule_queries,
    target_publication_query,
)


PUBLICATION_EVENTS = (
    "before_marker_write",
    "after_marker_write",
    "after_marker_sync",
    "after_reply",
)
REPAIR_EVENTS = supervision.REPAIR_EVENTS
FAILURE_ENVIRONMENT = "BLOOD_HISTORY_INTERRUPT_FAILURE_DIR"
RECOVERY_QUERIES = (
    "SELECT id, amount FROM history",
    "SELECT id, amount FROM history",
)


class CheckError(RuntimeError):
    """An actionable failure in the bounded Linux history interrupt check."""


class FailureArtifactError(CheckError):
    """Failure artifact setup failed and the caller must retain its source workspace."""

    def __init__(self, message: str, source_workspace: Path) -> None:
        super().__init__(message)
        self.source_workspace = source_workspace


def fail(message: str) -> None:
    raise CheckError(message)


def validate_binary(argument: str, label: str) -> Path:
    supplied = Path(argument).expanduser()
    if not supplied.is_absolute():
        fail(f"{label} binary path must be absolute: {supplied}")
    try:
        binary = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"{label} binary does not exist: {supplied}: {error}")
    if not binary.is_file() or not os.access(binary, os.X_OK):
        fail(f"{label} binary is not an executable regular file: {binary}")
    return binary


def _record_snapshot(trace: supervision.ScenarioTrace, label: str) -> check_linux.FileSnapshot:
    try:
        snapshot = check_linux.read_layout(trace.root)
    except check_linux.CheckError as error:
        fail(f"{trace.event} {label}: {error}")
    trace.snapshots.append((label, snapshot))
    return snapshot


def _model_prefix(statements: tuple[Any, ...], replies: tuple[bytes, ...], context: str) -> Any:
    if len(statements) != len(replies):
        fail(f"{context}: statement and complete-response counts differ")
    model = HISTORY.AcknowledgedModel()
    for index, (statement, raw) in enumerate(zip(statements, replies, strict=True), start=1):
        try:
            HISTORY._apply_acknowledged_statement(
                model,
                statement,
                raw,
                f"{context} query {index} ({statement.label}: {statement.sql})",
            )
        except (HISTORY.CheckError, HISTORY.LedgerMismatch) as error:
            fail(f"{context}: acknowledged model rejected response {index}: {error}")
    return model


def _validate_model_invariants(model: Any, context: str) -> None:
    if model.transaction is not None:
        fail(f"{context}: the response prefix unexpectedly leaves a transaction open")
    if not model.table_created:
        fail(f"{context}: no CREATE TABLE response was acknowledged")
    missing = model.committed_insert_ids - model.rows.keys()
    leaked = model.aborted_insert_ids & model.rows.keys()
    if missing:
        fail(f"{context}: previously acknowledged committed rows disappeared: {sorted(missing)}")
    if leaked:
        fail(f"{context}: rolled-back or failed-block rows are visible: {sorted(leaked)}")


def _validate_pending_publication(model: Any, context: str) -> tuple[dict[int, int], dict[int, int]]:
    transaction = model.transaction
    if transaction is None or transaction.failed:
        fail(f"{context}: fourth publication is not a healthy pending transaction")
    old_rows = dict(model.rows)
    new_rows = dict(transaction.rows)
    for name, rows in (("pre-publication", old_rows), ("published candidate", new_rows)):
        missing = model.committed_insert_ids - rows.keys()
        leaked = model.aborted_insert_ids & rows.keys()
        if missing:
            fail(f"{context}: {name} lost previously acknowledged rows: {sorted(missing)}")
        if leaked:
            fail(f"{context}: {name} exposes rolled-back or failed-block rows: {sorted(leaked)}")
    if old_rows == new_rows:
        fail(f"{context}: target COMMIT makes no state change")
    return old_rows, new_rows


def selected_commit_context(event: str, statements: tuple[Any, ...]) -> tuple[int, int]:
    selected_query = final_commit_query(statements) if event == "after_reply" else target_publication_query(statements)
    if statements[selected_query - 1].action != "commit":
        fail(f"selected query {selected_query} is not a COMMIT")
    prior_commit_acks = sum(
        1
        for index in publication_query_indices(statements)
        if index < selected_query and statements[index - 1].action == "commit"
    )
    return selected_query, prior_commit_acks


def _selected_commit_acknowledged(
    event: str,
    reply_count: int,
    selected_query: int,
    total_queries: int,
) -> bool:
    if event == "after_reply":
        if selected_query != total_queries or reply_count != selected_query:
            fail("after_reply stop did not include the selected final COMMIT response")
        return True
    if reply_count != selected_query - 1:
        fail(
            f"{event}: expected complete replies through query {selected_query - 1}, "
            f"received {reply_count} before selected COMMIT query {selected_query}"
        )
    return False


def _verify_response_prefix(
    event: str,
    actual_raw: bytes,
    baseline_replies: tuple[bytes, ...],
    statements: tuple[Any, ...],
) -> tuple[Any, int, int, int, bool, dict[str, dict[int, int]]]:
    selected_query, prior_commit_acks = selected_commit_context(event, statements)
    total_queries = len(statements)
    expected_count = selected_query if event == "after_reply" else selected_query - 1
    try:
        actual_replies = check_linux.split_at_ready(
            actual_raw,
            expected_count,
            f"{event} stopped response prefix",
        )
    except check_linux.CheckError as error:
        fail(f"{event}: incomplete or extra response in stopped prefix: {error}")
    expected_replies = baseline_replies[:expected_count]
    if actual_replies != expected_replies:
        fail(
            f"{event}: raw complete response prefix differs from the clean baseline "
            f"at or before response {expected_count}"
        )
    model = _model_prefix(statements[:expected_count], actual_replies, event)
    acknowledged = _selected_commit_acknowledged(event, expected_count, selected_query, total_queries)
    if event == "after_reply":
        _validate_model_invariants(model, event)
        if not acknowledged:
            fail("complete final COMMIT response was present without acknowledgment")
        states = {"acknowledged-final": dict(model.rows)}
    else:
        old_rows, new_rows = _validate_pending_publication(model, event)
        if acknowledged:
            fail(f"{event}: the selected COMMIT was counted as acknowledged before its reply")
        if event == "before_marker_write":
            states = {"pre-marker": old_rows}
        elif event == "after_marker_write":
            states = {"pre-marker": old_rows, "marker-uncertain": new_rows}
        elif event == "after_marker_sync":
            states = {"marker-synced-reply-lost": new_rows}
        else:
            fail(f"unsupported publication event {event!r}")
    return model, expected_count, selected_query, prior_commit_acks, acknowledged, states


def _classify_select(raw: bytes, candidates: dict[str, dict[int, int]], context: str) -> str:
    matches: list[str] = []
    errors: list[str] = []
    for name, rows in candidates.items():
        try:
            HISTORY.expect_select(raw, rows, "I", context)
        except HISTORY.CheckError as error:
            errors.append(f"{name}: {error}")
        else:
            matches.append(name)
    if not matches:
        fail(f"{context}: full SQL response is not any allowed whole state ({'; '.join(errors)})")
    if len(matches) > 1:
        states = [candidates[name] for name in matches]
        if any(state != states[0] for state in states[1:]):
            fail(f"{context}: response ambiguously matches different complete states: {matches!r}")
    return matches[0]


def _check_clean_reopens(
    trace: supervision.ScenarioTrace,
    clean_binary: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    dirty: bytes,
    candidates: dict[str, dict[int, int]],
    allowed_states: set[str],
) -> tuple[str, bytes]:
    recovered_state: str | None = None
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        context = f"{trace.event} clean reopen {pass_number}"
        stdout = supervision._run_clean_child(
            trace,
            clean_binary,
            "reopen",
            trace.root,
            RECOVERY_QUERIES,
        )
        try:
            replies = check_linux.split_at_ready(stdout, len(RECOVERY_QUERIES), context)
        except check_linux.CheckError as error:
            fail(f"{context}: {error}")
        labels = tuple(
            _classify_select(raw, candidates, f"{context} SELECT {repeat}")
            for repeat, raw in enumerate(replies, start=1)
        )
        if len(set(labels)) != 1:
            fail(f"{context}: two SELECTs observed different whole states: {labels!r}")
        state = labels[0]
        if state not in allowed_states:
            fail(f"{context}: state {state!r} is outside allowed outcomes {sorted(allowed_states)!r}")
        if recovered_state is not None and state != recovered_state:
            fail(
                f"{trace.event}: repeated clean reopens changed state "
                f"from {recovered_state!r} to {state!r}"
            )
        recovered_state = state
        after = _record_snapshot(trace, f"clean-reopen-{pass_number}")
        if after.control != immutable_control:
            fail(f"{context}: clean reopen changed control bytes")
        if after.wal != immutable_wal:
            fail(f"{context}: clean reopen changed WAL bytes")
        if after.data == dirty:
            fail(f"{context}: dirty derived data survived a clean SQL reopen")
        if not any(after.data):
            fail(f"{context}: clean SQL reopen left an all-zero data file")
        if repaired_data is not None and after.data != repaired_data:
            fail(f"{context}: repaired data bytes changed across clean reopens")
        repaired_data = after.data
    if recovered_state is None or repaired_data is None:
        fail(f"{trace.event}: clean reopen evidence is missing")
    return recovered_state, repaired_data


def _interrupt_acknowledged_repair(
    trace: supervision.ScenarioTrace,
    instrumented_binary: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    dirty: bytes,
) -> bytes:
    previous_data = dirty
    repaired_data: bytes | None = None
    for event in REPAIR_EVENTS:
        for pass_number in (1, 2):
            label = f"repair-{event}-pass-{pass_number}"
            try:
                capture = supervision.supervise_interruption(
                    instrumented_binary,
                    "reopen",
                    trace.root,
                    event,
                    RECOVERY_QUERIES,
                    trace=trace,
                )
            except supervision.CheckError as error:
                fail(f"{label}: {error}")
            if capture.stdout:
                fail(f"{label}: repair stop emitted unexpected SQL bytes {capture.stdout[:128]!r}")
            after = _record_snapshot(trace, label)
            if after.control != immutable_control:
                fail(f"{label}: repair changed control bytes")
            if after.wal != immutable_wal:
                fail(f"{label}: repair changed WAL bytes")
            if event == "before_repair_write":
                if after.data != previous_data:
                    fail(f"{label}: pre-write stop changed data bytes")
            elif event == "after_repair_write":
                if after.data == dirty or not any(after.data):
                    fail(f"{label}: full repair write did not replace dirty data")
                if repaired_data is None:
                    repaired_data = after.data
                elif after.data != repaired_data:
                    fail(f"{label}: repeated repair produced different data bytes")
            else:
                if repaired_data is None:
                    fail(f"{label}: repair sync hook ran before a full repair write")
                if after.data != repaired_data:
                    fail(f"{label}: repair sync boundary changed repaired bytes")
            previous_data = after.data
    if repaired_data is None:
        fail("acknowledged history did not reach a full repair write")
    return repaired_data


def _new_trace(event: str, private_parent: Path) -> supervision.ScenarioTrace:
    scenario_dir = private_parent / f"scenario-{event}"
    scenario_dir.mkdir(mode=0o700)
    root = scenario_dir / "root"
    try:
        check_linux._create_empty_root(root)
    except check_linux.CheckError as error:
        fail(f"cannot create private root for {event}: {error}")
    root = root.resolve(strict=True)
    trace = supervision.ScenarioTrace(
        kind="linux_history_interrupt",
        event=event,
        root=root,
        scenario_dir=scenario_dir,
        mount=supervision._mount_details(scenario_dir),
    )
    trace.source_workspace = private_parent
    return trace


def _run_case(
    event: str,
    instrumented_binary: Path,
    clean_binary: Path,
    private_parent: Path,
    statements: tuple[Any, ...],
    baseline_replies: tuple[bytes, ...],
    final_model: Any,
) -> dict[str, object]:
    trace = _new_trace(event, private_parent)
    trace.history_evidence = {
        "seeds": list(SEEDS),
        "fourth_publication_query": target_publication_query(statements),
        "final_commit_query": final_commit_query(statements),
        "selected_event": event,
        "selected_query": None,
        "prior_commit_acks": None,
        "selected_commit_acknowledged": False,
        "repair_reseed_count": 0,
    }
    try:
        capture = supervision.supervise_interruption(
            instrumented_binary,
            "fresh",
            trace.root,
            event,
            schedule_queries(statements),
            trace=trace,
        )
        (
            model,
            reply_count,
            selected_query,
            prior_commit_acks,
            acknowledged,
            candidates,
        ) = _verify_response_prefix(
            event,
            capture.stdout,
            baseline_replies,
            statements,
        )
        trace.history_evidence["reply_count"] = reply_count
        trace.history_evidence["selected_query"] = selected_query
        trace.history_evidence["prior_commit_acks"] = prior_commit_acks
        trace.history_evidence["selected_commit_acknowledged"] = acknowledged
        trace.history_evidence["candidate_state_names"] = sorted(candidates)
        interrupted = _record_snapshot(trace, "after-publication-stop-and-kill")
        dirty = check_linux.seed_dirty_data(trace.root)
        trace.history_evidence["repair_reseed_count"] = 1
        dirty_snapshot = _record_snapshot(trace, "dirty-before-repair")
        if dirty_snapshot.control != interrupted.control or dirty_snapshot.wal != interrupted.wal:
            fail(f"{event}: dirty-data setup changed control or WAL")
        if dirty_snapshot.data != dirty:
            fail(f"{event}: dirty-data setup did not persist its complete image")
        if len(interrupted.wal) > check_linux.MAX_WAL_BYTES:
            fail(f"{event}: WAL length {len(interrupted.wal)} exceeds the documented bound")

        if acknowledged:
            expected_rows = dict(final_model.rows)
            if model.rows != expected_rows or model.transaction is not None:
                fail("acknowledged final COMMIT model differs from the clean full-history model")
            repaired_data = _interrupt_acknowledged_repair(
                trace,
                instrumented_binary,
                interrupted.control,
                interrupted.wal,
                dirty,
            )
            recovered, stable_data = _check_clean_reopens(
                trace,
                clean_binary,
                interrupted.control,
                interrupted.wal,
                dirty,
                {"acknowledged-final": expected_rows},
                {"acknowledged-final"},
            )
            if stable_data != repaired_data:
                fail("acknowledged clean reopens changed the bytes written by interrupted repair")
            return {
                "event": event,
                "replies": reply_count,
                "selected_query": selected_query,
                "prior_commit_acks": prior_commit_acks,
                "selected_commit_acknowledged": True,
                "recovered_state": recovered,
                "repair_interruptions": len(REPAIR_EVENTS) * 2,
                "reseed_count": 1,
                "wal_bytes": len(interrupted.wal),
                "repaired_data_sha256": hashlib.sha256(stable_data).hexdigest(),
            }

        allowed = set(candidates)
        recovered, stable_data = _check_clean_reopens(
            trace,
            clean_binary,
            interrupted.control,
            interrupted.wal,
            dirty,
            candidates,
            allowed,
        )
        if event == "before_marker_write" and recovered != "pre-marker":
            fail("pre-marker stop recovered a transaction whose marker had not been written")
        if event == "after_marker_sync" and recovered != "marker-synced-reply-lost":
            fail("synced marker before reply did not preserve the complete new state")
        return {
            "event": event,
            "replies": reply_count,
            "selected_query": selected_query,
            "prior_commit_acks": prior_commit_acks,
            "selected_commit_acknowledged": False,
            "recovered_state": recovered,
            "allowed_states": sorted(allowed),
            "repair_interruptions": 0,
            "reseed_count": 1,
            "wal_bytes": len(interrupted.wal),
            "repaired_data_sha256": hashlib.sha256(stable_data).hexdigest(),
        }
    except Exception as error:
        artifact = preserve_failure(trace, error, statements)
        fail(f"{event}: {type(error).__name__}: {error}; private evidence preserved at {artifact}")


def _failure_parent() -> Path:
    supplied = os.environ.get(FAILURE_ENVIRONMENT)
    requested = Path(supplied).expanduser() if supplied else Path(__file__).resolve().with_name("failures")
    try:
        requested.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = requested.lstat()
    except OSError as error:
        fail(f"cannot prepare private failure-artifact parent {requested}: {error}")
    if not stat.S_ISDIR(info.st_mode):
        fail(f"failure-artifact parent is not a real directory: {requested}")
    return requested.resolve(strict=True)


def _write_private(path: Path, data: bytes) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.fchmod(descriptor, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("private artifact write made no progress")
            view = view[written:]
    finally:
        os.close(descriptor)


def _write_failure_bundle(
    trace: supervision.ScenarioTrace,
    artifact_dir: Path,
    error: Exception,
    statements: tuple[Any, ...],
) -> Path:
    trace.scenario_dir = artifact_dir
    supervision._write_failure_artifacts(trace, error)
    evidence = artifact_dir / "failure-artifacts"
    _write_private(
        evidence / "history-schedule.json",
        (json.dumps(schedule_manifest(statements), indent=2, sort_keys=True) + "\n").encode("utf-8"),
    )
    _write_private(
        evidence / "history-evidence.json",
        (
            json.dumps(
                {
                    "error": f"{type(error).__name__}: {error}",
                    "history_evidence": getattr(trace, "history_evidence", {}),
                },
                indent=2,
                sort_keys=True,
            )
            + "\n"
        ).encode("utf-8"),
    )
    return evidence


def preserve_failure(
    trace: supervision.ScenarioTrace,
    error: Exception,
    statements: tuple[Any, ...],
) -> Path:
    try:
        parent = _failure_parent()
        artifact_dir = Path(tempfile.mkdtemp(prefix=f"{trace.event}-", dir=parent))
        os.chmod(artifact_dir, 0o700)
        return _write_failure_bundle(trace, artifact_dir, error, statements)
    except Exception as artifact_error:
        source_workspace = Path(
            getattr(trace, "source_workspace", trace.root.parent.parent)
        ).resolve(strict=False)
        fallback_path: Path | None = None
        fallback_error: Exception | None = None
        try:
            fallback_path = Path(
                tempfile.mkdtemp(prefix="failure-artifact-fallback-", dir=source_workspace)
            )
            os.chmod(fallback_path, 0o700)
            _write_failure_bundle(trace, fallback_path, error, statements)
        except Exception as error_while_falling_back:
            fallback_error = error_while_falling_back
        if fallback_error is None and fallback_path is not None:
            detail = f"fallback evidence preserved at {fallback_path / 'failure-artifacts'}"
        else:
            detail = f"fallback evidence preservation also failed: {fallback_error}"
        raise FailureArtifactError(
            f"original failure {type(error).__name__}: {error}; "
            f"configured failure-artifact destination failed: {artifact_error}; {detail}; "
            f"source workspace retained at {source_workspace}",
            source_workspace,
        ) from artifact_error


def _expect_rejected(label: str, callback: Any) -> None:
    try:
        callback()
    except (
        CheckError,
        HISTORY.CheckError,
        HISTORY.LedgerMismatch,
        check_linux.CheckError,
        supervision.CheckError,
    ):
        return
    fail(f"negative control was accepted: {label}")


def run_negative_controls(statements: tuple[Any, ...]) -> None:
    try:
        HISTORY.run_negative_controls()
    except HISTORY.CheckError as error:
        fail(f"merged history response controls failed: {error}")
    target, prior_target_acks = selected_commit_context("after_marker_sync", statements)
    final_query, prior_final_acks = selected_commit_context("after_reply", statements)
    if target != target_publication_query(statements) or prior_target_acks != 2:
        fail("negative-control setup did not identify query 36 after two acknowledged COMMITs")
    if final_query != len(statements) or prior_final_acks != 8:
        fail("negative-control setup did not identify the ninth COMMIT at the final query")
    if _selected_commit_acknowledged("after_marker_sync", target - 1, target, len(statements)):
        fail("undelivered selected COMMIT was incorrectly classified as acknowledged")
    _expect_rejected(
        "missing selected response",
        lambda: _selected_commit_acknowledged("after_reply", final_query - 1, final_query, len(statements)),
    )
    _expect_rejected(
        "truncated selected prefix",
        lambda: _selected_commit_acknowledged("after_marker_write", target - 2, target, len(statements)),
    )
    _expect_rejected(
        "truncated full SQL response",
        lambda: check_linux.split_at_ready(b"Z", 1, "negative truncated history response"),
    )
    rows = {42: 420}
    partial_rows = {}
    partial = HISTORY.expected_rows_response(partial_rows, "I")
    _expect_rejected(
        "partial full-state SELECT",
        lambda: HISTORY.expect_select(partial, rows, "I", "negative partial history state"),
    )


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_history_interrupt/check.py ABSOLUTE_INSTRUMENTED ABSOLUTE_CLEAN")
    if not sys.platform.startswith("linux"):
        fail("tests/linux_history_interrupt/check.py requires Linux")
    instrumented = validate_binary(args[0], "instrumented")
    clean = validate_binary(args[1], "clean")
    if instrumented == clean:
        fail("instrumented and clean binaries must be distinct files")

    statements = combined_statements()
    query_bytes = schedule_manifest(statements)["query_stream_bytes"]
    baseline_replies: tuple[bytes, ...]
    final_model: Any
    run_negative_controls(statements)
    print(
        f"history controls passed: seeds {','.join(map(str, SEEDS))}, "
        f"{len(statements)} queries, {query_bytes} input bytes, "
        f"fourth publication query {target_publication_query(statements)}, "
        f"final COMMIT reply {final_commit_query(statements)}"
    )

    private_parent = Path(tempfile.mkdtemp(prefix="bloodpg-linux-history-interrupt-")).resolve(strict=True)
    os.chmod(private_parent, 0o700)
    retain_workspace = False
    try:
        baseline_trace = _new_trace("clean-baseline", private_parent)
        try:
            stdout = supervision._run_clean_child(
                baseline_trace,
                clean,
                "fresh",
                baseline_trace.root,
                schedule_queries(statements),
            )
            baseline_replies = check_linux.split_at_ready(
                stdout,
                len(statements),
                "clean merged history baseline",
            )
            final_model = _model_prefix(statements, baseline_replies, "clean merged history baseline")
            _validate_model_invariants(final_model, "clean merged history baseline")
            baseline_snapshot = _record_snapshot(baseline_trace, "clean-baseline")
            if len(baseline_snapshot.wal) > check_linux.MAX_WAL_BYTES:
                fail(f"clean baseline WAL exceeds {check_linux.MAX_WAL_BYTES} bytes")
        except FailureArtifactError:
            raise
        except Exception as error:
            artifact = preserve_failure(baseline_trace, error, statements)
            fail(f"clean baseline: {error}; private evidence preserved at {artifact}")

        results: list[dict[str, object]] = []
        for event in PUBLICATION_EVENTS:
            results.append(
                _run_case(
                    event,
                    instrumented,
                    clean,
                    private_parent,
                    statements,
                    baseline_replies,
                    final_model,
                )
            )
    except FailureArtifactError as error:
        retain_workspace = True
        fail(str(error))
    finally:
        if not retain_workspace:
            shutil.rmtree(private_parent)

    print(
        "linux history interrupt check passed: "
        + "; ".join(
            f"{item['event']} replies={item['replies']} selected-query={item['selected_query']} "
            f"prior-commit-acks={item['prior_commit_acks']} "
            f"selected-commit-acknowledged={str(item['selected_commit_acknowledged']).lower()} "
            f"state={item['recovered_state']} repair-stops={item['repair_interruptions']}"
            for item in results
        )
        + "; clean SQL reopens matched whole model states; process-kill evidence only"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux history interrupt check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
