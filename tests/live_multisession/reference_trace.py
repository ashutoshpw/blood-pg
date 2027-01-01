#!/usr/bin/env python3
"""Validate and map PostgreSQL multi-session traces to the fixed comparator contract."""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from functools import lru_cache
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from types import ModuleType
from typing import Any, Mapping, Sequence


ROOT = Path(__file__).resolve().parents[2]
_COMPARATOR_PATH = ROOT / "tests" / "matched_multisession" / "comparator.py"
_REFERENCE_HARNESS_PATH = ROOT / "tests" / "pg_multisession" / "check.py"
_COMPARATOR_MODULE_NAME = "bloodpg_live_multisession_comparator_contract"
_REFERENCE_MODULE_NAME = "bloodpg_live_multisession_reference_harness"
_VERIFY_SQL = "SELECT id, value FROM bloodpg_multisession.items ORDER BY id"
_RESET_SQL = (
    "UPDATE bloodpg_multisession.items SET value = 10 WHERE id = 1",
    "UPDATE bloodpg_multisession.items SET value = 200 WHERE id = 2",
)
_RESET_BOUNDARIES = (
    (None, "disjoint.a_begin"),
    ("disjoint.verify_final", "rc_commit_recheck.a_begin"),
    ("rc_commit_recheck.verify_final", "rc_rollback_recheck.a_begin"),
    ("rc_rollback_recheck.verify_final", "no_dirty_reads.no_dirty_ru_a_begin"),
    ("no_dirty_reads.no_dirty_ru_verify_final", "no_dirty_reads.no_dirty_rc_a_begin"),
    ("no_dirty_reads.no_dirty_rc_verify_final", "repeatable_read_conflict.a_begin"),
)
_RC_BLOCKER_PAIRS = (
    ("rc_commit_recheck.b_recheck", "rc_commit_recheck.a_commit"),
    ("rc_rollback_recheck.b_recheck", "rc_rollback_recheck.a_rollback"),
)
_ACTIVITY_QUERY = re.compile(
    r"SELECT pid::text, state, COALESCE\(wait_event_type, ''\), "
    r"COALESCE\(wait_event, ''\), query, pg_blocking_pids\(pid\)::text "
    r"FROM pg_stat_activity WHERE pid = ([1-9][0-9]*)\Z"
)
_HOLDER_QUERY = re.compile(
    r"SELECT pid::text, state, \(xact_start IS NOT NULL\)::text "
    r"FROM pg_stat_activity WHERE pid = ([1-9][0-9]*)\Z"
)
_PID_COLUMNS = (("pg_backend_pid", 23, 4),)
_OBSERVER_IDENTITY_COLUMNS = (("pid", 25, -1), ("application_name", 25, -1))
_INITIAL_ROW_COLUMNS = (("id", 23, 4), ("value", 23, 4))
_HOLDER_COLUMNS = (("pid", 25, -1), ("state", 25, -1), ("text", 25, -1))
_ACTIVITY_COLUMNS = tuple(
    (name, 25, -1)
    for name in ("pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids")
)


class ReferenceTraceError(ValueError):
    """The reference trace is incomplete, inconsistent, or outside the fixed contract."""


@dataclass(frozen=True)
class QueryPair:
    session: str
    pid: int | None
    sql: str
    dispatch_sequence: int
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class ReferenceOperation:
    operation: str
    role: str
    session: str
    pid: int
    dispatch_sequence: int
    completion_sequence: int
    sql: str
    capture: Mapping[str, object]


@dataclass(frozen=True)
class ResetOperation:
    reset_index: int
    row_id: int
    session: str
    pid: int
    dispatch_sequence: int
    completion_sequence: int
    sql: str
    capture: Mapping[str, object]


@dataclass(frozen=True)
class ReferenceTrace:
    operations: tuple[ReferenceOperation, ...]
    resets: tuple[ResetOperation, ...]
    setup_queries: tuple[QueryPair, ...]
    observer_queries: tuple[QueryPair, ...]
    backend_pids: Mapping[str, int]
    blocker_events: tuple[Mapping[str, object], ...]
    event_count: int

    @property
    def workload_responses(self) -> tuple[object, ...]:
        contract = _load_comparator_contract()
        return tuple(
            contract.WorkloadResponse(
                operation=operation.operation,
                role=operation.role,
                session=operation.session,
                dispatch_sequence=operation.dispatch_sequence,
                completion_sequence=operation.completion_sequence,
                sql=operation.sql,
                capture=operation.capture,
            )
            for operation in self.operations
        )

    def summary(self) -> dict[str, object]:
        return {
            "backend_pids": dict(self.backend_pids),
            "blocker_verified_count": len(self.blocker_events),
            "event_count": self.event_count,
            "operation_count": len(self.operations),
            "reset_count": len(self.resets),
            "schedule_count": 5,
            "rc_completion_order": {
                operation: {
                    "dispatch_sequence": entry.dispatch_sequence,
                    "completion_sequence": entry.completion_sequence,
                    "session": entry.session,
                }
                for operation in (
                    "rc_commit_recheck.a_commit",
                    "rc_commit_recheck.b_recheck",
                    "rc_rollback_recheck.a_rollback",
                    "rc_rollback_recheck.b_recheck",
                )
                for entry in self.operations
                if entry.operation == operation
            },
            "setup_query_count": len(self.setup_queries),
            "observer_query_count": len(self.observer_queries),
        }


@dataclass(frozen=True)
class _ComparatorContract:
    operation_specs: tuple[object, ...]
    WorkloadResponse: type
    parse_capture: Any
    validate_reference_side: Any


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ReferenceTraceError(f"cannot load local helper {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@lru_cache(maxsize=1)
def _load_comparator_contract() -> _ComparatorContract:
    """Single import boundary for the comparator's private fixed schedule contract."""
    module = _load_module(_COMPARATOR_MODULE_NAME, _COMPARATOR_PATH)
    specs = tuple(module._OPERATION_SPECS)
    if len(specs) != 47:
        raise ReferenceTraceError(f"comparator contract has {len(specs)} operations, expected 47")
    return _ComparatorContract(
        operation_specs=specs,
        WorkloadResponse=module.WorkloadResponse,
        parse_capture=module._parse_capture,
        validate_reference_side=module._validate_side,
    )


@lru_cache(maxsize=1)
def _load_reference_harness() -> ModuleType:
    return _load_module(_REFERENCE_MODULE_NAME, _REFERENCE_HARNESS_PATH)


def read_trace_events(path: Path) -> tuple[dict[str, object], ...]:
    """Read the harness JSONL trace with strict, contiguous event sequencing."""
    events: list[dict[str, object]] = []
    previous_sequence = 0
    try:
        handle = path.open("r", encoding="utf-8")
    except OSError as error:
        raise ReferenceTraceError(f"cannot open trace {path}: {error}") from error
    with handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                raise ReferenceTraceError(f"trace line {line_number} is blank")
            try:
                item = json.loads(line)
            except json.JSONDecodeError as error:
                raise ReferenceTraceError(
                    f"trace line {line_number} is invalid JSON: {error.msg}"
                ) from error
            if not isinstance(item, dict):
                raise ReferenceTraceError(f"trace line {line_number} must be a JSON object")
            sequence = item.get("sequence")
            if type(sequence) is not int or sequence != previous_sequence + 1:
                raise ReferenceTraceError(
                    f"trace line {line_number} sequence {sequence!r} must follow {previous_sequence}"
                )
            if not isinstance(item.get("event"), str):
                raise ReferenceTraceError(f"trace line {line_number} has no event name")
            previous_sequence = sequence
            events.append(item)
    if not events:
        raise ReferenceTraceError(f"trace {path} is empty")
    return tuple(events)


def pair_query_events(events: Sequence[Mapping[str, object]]) -> tuple[QueryPair, ...]:
    """Pair sends and results by physical session, rejecting overlap and loss."""
    pending: dict[str, Mapping[str, object]] = {}
    pairs: list[QueryPair] = []
    for event in events:
        kind = event.get("event")
        if kind == "query_exception":
            raise ReferenceTraceError(
                f"query exception on session {event.get('session')!r}: {event.get('error')!r}"
            )
        if kind == "query_sent":
            session = event.get("session")
            sql = event.get("sql")
            sequence = event.get("sequence")
            pid = event.get("pid")
            if session not in {"A", "B", "O"} or not isinstance(sql, str):
                raise ReferenceTraceError(f"malformed query_sent event: {event!r}")
            if type(sequence) is not int or sequence <= 0:
                raise ReferenceTraceError(f"invalid query dispatch sequence: {event!r}")
            if pid is not None and (type(pid) is not int or pid <= 0):
                raise ReferenceTraceError(f"invalid query dispatch PID: {event!r}")
            if session in pending:
                raise ReferenceTraceError(f"overlapping query dispatches on session {session!r}")
            pending[session] = event
        elif kind == "query_result":
            session = event.get("session")
            if session not in pending:
                raise ReferenceTraceError(f"query_result on {session!r} has no pending query")
            sent = pending.pop(session)
            sql = event.get("sql")
            response = event.get("response")
            sequence = event.get("sequence")
            pid = event.get("pid")
            sent_pid = sent.get("pid")
            if sql != sent.get("sql"):
                raise ReferenceTraceError(
                    f"{session}: query result SQL {sql!r} does not match sent SQL {sent.get('sql')!r}"
                )
            if not isinstance(response, dict):
                raise ReferenceTraceError(f"{session}: query result has no response capture")
            if type(sequence) is not int or sequence <= sent["sequence"]:
                raise ReferenceTraceError(f"{session}: query completion does not follow dispatch")
            if pid is not None and (type(pid) is not int or pid <= 0):
                raise ReferenceTraceError(f"{session}: query result PID is invalid")
            if sent_pid is not None and pid != sent_pid:
                raise ReferenceTraceError(
                    f"{session}: query result PID {pid!r} differs from dispatch PID {sent_pid!r}"
                )
            pairs.append(
                QueryPair(
                    session=session,
                    pid=pid if pid is not None else sent_pid,
                    sql=sql,
                    dispatch_sequence=sent["sequence"],
                    completion_sequence=sequence,
                    capture=response,
                )
            )
    if pending:
        remaining = {session: event.get("sql") for session, event in pending.items()}
        raise ReferenceTraceError(f"trace ended with incomplete queries: {remaining!r}")
    return tuple(sorted(pairs, key=lambda pair: pair.dispatch_sequence))


def _require_support_select(
    capture: Mapping[str, object],
    context: str,
    expected_columns: Sequence[tuple[str, int, int]],
    expected_rows: int = 1,
) -> list[list[str]]:
    if capture.get("error") is not None:
        raise ReferenceTraceError(f"{context}: SELECT returned an error")
    if capture.get("notices") != []:
        raise ReferenceTraceError(f"{context}: SELECT returned notices")
    if capture.get("command") != f"SELECT {expected_rows}":
        raise ReferenceTraceError(
            f"{context}: command tag {capture.get('command')!r}, expected SELECT {expected_rows!r}"
        )

    protocol = capture.get("protocol")
    if not isinstance(protocol, Mapping):
        raise ReferenceTraceError(f"{context}: SELECT has no protocol summary")
    expected_kinds = ["T", *("D" for _ in range(expected_rows)), "C", "Z"]
    if protocol.get("message_kinds") != expected_kinds or protocol.get("ready_status") != "I":
        raise ReferenceTraceError(
            f"{context}: SELECT frame order/status is {protocol.get('message_kinds')!r}/"
            f"{protocol.get('ready_status')!r}, expected {expected_kinds!r}/'I'"
        )

    descriptor = capture.get("descriptor")
    if not isinstance(descriptor, list) or len(descriptor) != len(expected_columns):
        raise ReferenceTraceError(
            f"{context}: SELECT descriptor has {len(descriptor) if isinstance(descriptor, list) else 'invalid'} "
            f"columns, expected {len(expected_columns)}"
        )
    for index, (field, expected) in enumerate(zip(descriptor, expected_columns, strict=True)):
        name, type_oid, type_size = expected
        if not isinstance(field, Mapping):
            raise ReferenceTraceError(f"{context}: descriptor field {index} is malformed")
        if (
            field.get("name") != name
            or field.get("type_oid") != type_oid
            or field.get("type_size") != type_size
            or field.get("type_modifier") != -1
            or field.get("format_code") != 0
        ):
            raise ReferenceTraceError(
                f"{context}: descriptor field {index} differs from {(name, type_oid, type_size)!r}"
            )
        for key in ("table_oid", "attribute_number"):
            value = field.get(key)
            if type(value) is not int or value < 0:
                raise ReferenceTraceError(f"{context}: descriptor field {index} has invalid {key} {value!r}")

    rows = capture.get("rows")
    if not isinstance(rows, list) or len(rows) != expected_rows:
        raise ReferenceTraceError(
            f"{context}: SELECT returned {len(rows) if isinstance(rows, list) else 'invalid'} rows, "
            f"expected {expected_rows}"
        )
    for row in rows:
        if not isinstance(row, list) or len(row) != len(expected_columns) or any(
            not isinstance(value, str) for value in row
        ):
            raise ReferenceTraceError(f"{context}: SELECT row has invalid shape or NULL values: {row!r}")
    return rows


def _backend_pids(
    events: Sequence[Mapping[str, object]], pairs: Sequence[QueryPair]
) -> dict[str, int]:
    identity_events = [event for event in events if event.get("event") == "backend_identity"]
    identities: dict[str, int] = {}
    for event in identity_events:
        session = event.get("session")
        pid = event.get("pid")
        if session not in {"A", "B", "O"} or type(pid) is not int or pid <= 0:
            raise ReferenceTraceError(f"malformed backend identity event: {event!r}")
        if session in identities:
            raise ReferenceTraceError(f"duplicate backend identity for session {session!r}")
        identities[session] = pid
    if set(identities) != {"A", "B", "O"}:
        raise ReferenceTraceError(f"expected identities for A, B, and O; found {identities!r}")
    if len(set(identities.values())) != 3:
        raise ReferenceTraceError(f"backend sessions do not have distinct PIDs: {identities!r}")

    for session, pid in identities.items():
        identifications = [
            pair for pair in pairs if pair.session == session and pair.sql == "SELECT pg_backend_pid()"
        ]
        if len(identifications) != 1:
            raise ReferenceTraceError(
                f"session {session}: expected one pg_backend_pid query, found {len(identifications)}"
            )
        identity = identifications[0]
        if identity.completion_sequence >= min(
            event["sequence"]
            for event in identity_events
            if event.get("session") == session
        ):
            raise ReferenceTraceError(f"session {session}: identity event preceded its query result")
        rows = _require_support_select(
            identity.capture,
            f"session {session} backend PID identity",
            _PID_COLUMNS,
        )
        if rows != [[str(pid)]]:
            raise ReferenceTraceError(
                f"session {session}: backend PID response {rows!r} differs from identity {pid}"
            )
        if identity.pid not in {None, pid}:
            raise ReferenceTraceError(f"session {session}: identity query carried PID {identity.pid!r}")

    for pair in pairs:
        identity_pair = pair.sql == "SELECT pg_backend_pid()"
        if identity_pair:
            continue
        if pair.pid != identities[pair.session]:
            raise ReferenceTraceError(
                f"{pair.session}: query at sequence {pair.dispatch_sequence} has PID {pair.pid!r}, "
                f"expected {identities[pair.session]}"
            )
    return identities


def _validate_captured_frames(pairs: Sequence[QueryPair]) -> None:
    """Require every recorded response, including support queries, to match its wire frames."""
    contract = _load_comparator_contract()
    for pair in pairs:
        context = f"{pair.session} query at sequence {pair.dispatch_sequence} ({pair.sql})"
        try:
            contract.parse_capture(pair.capture, context)
        except Exception as error:
            raise ReferenceTraceError(f"{context}: raw backend frames do not validate: {error}") from error


def _validate_lifecycle(
    events: Sequence[Mapping[str, object]],
    pairs: Sequence[QueryPair],
    backend_pids: Mapping[str, int],
) -> None:
    required_counts = {
        "server_process_spawned": 1,
        "server_ready": 1,
        "server_stopped_verified": 1,
        "cleanup_complete": 1,
    }
    by_kind: dict[str, list[Mapping[str, object]]] = defaultdict(list)
    for event in events:
        if isinstance(event.get("event"), str):
            by_kind[event["event"]].append(event)
    for kind, count in required_counts.items():
        if len(by_kind[kind]) != count:
            raise ReferenceTraceError(f"expected one {kind} event, found {len(by_kind[kind])}")
    stop_events = by_kind["server_stop_requested"]
    if not stop_events:
        raise ReferenceTraceError("expected at least one server_stop_requested event")

    failures = [event for event in events if event.get("event") in {"cleanup_error", "cleanup_rollback"}]
    if failures:
        raise ReferenceTraceError(f"reference harness recorded cleanup failures: {failures!r}")

    spawned = by_kind["server_process_spawned"][0]
    ready = by_kind["server_ready"][0]
    stopped = by_kind["server_stopped_verified"][0]
    cleanup = by_kind["cleanup_complete"][0]

    def details(event: Mapping[str, object], kind: str) -> Mapping[str, object]:
        value = event.get("details")
        if not isinstance(value, dict):
            raise ReferenceTraceError(f"{kind} has malformed details: {event!r}")
        return value

    process_pid = details(spawned, "server_process_spawned").get("process_pid")
    if type(process_pid) is not int or process_pid <= 0:
        raise ReferenceTraceError(f"server process PID must be a positive integer: {spawned!r}")
    ready_details = details(ready, "server_ready")
    if ready_details.get("process_pid") != process_pid:
        raise ReferenceTraceError("server_ready process PID differs from the spawned process")
    ready_backend_pid = ready.get("pid")
    if ready_backend_pid is not None and (
        type(ready_backend_pid) is not int or ready_backend_pid != backend_pids["O"]
    ):
        raise ReferenceTraceError("server_ready observer PID differs from the identified O backend")

    for event in stop_events:
        stop_details = details(event, "server_stop_requested")
        if stop_details.get("process_pid") != process_pid:
            raise ReferenceTraceError("server_stop_requested process PID differs from the spawned process")
        stop_signal = stop_details.get("signal")
        if not isinstance(stop_signal, str) or stop_signal not in {"SIGINT", "SIGQUIT", "SIGKILL"}:
            raise ReferenceTraceError(f"server_stop_requested has an unknown signal: {event!r}")

    stopped_details = details(stopped, "server_stopped_verified")
    if stopped_details.get("process_pid") != process_pid:
        raise ReferenceTraceError("server_stopped_verified process PID differs from the spawned process")
    stopped_returncode = stopped_details.get("process_returncode")
    if type(stopped_returncode) is not int or stopped_returncode != 0:
        raise ReferenceTraceError("private PostgreSQL process did not stop successfully")
    if stopped_details.get("postmaster_pid_file_absent") is not True:
        raise ReferenceTraceError("private PostgreSQL postmaster.pid absence was not verified")

    cleanup_details = details(cleanup, "cleanup_complete")
    if cleanup_details.get("server_launch_attempted") is not True:
        raise ReferenceTraceError("cleanup did not confirm an attempted private server launch")
    if cleanup_details.get("server_process_pid") != process_pid:
        raise ReferenceTraceError("cleanup process PID differs from the spawned process")
    cleanup_returncode = cleanup_details.get("server_process_returncode")
    if type(cleanup_returncode) is not int or cleanup_returncode != 0:
        raise ReferenceTraceError("cleanup did not confirm a successful private PostgreSQL exit")
    cleanup_errors = cleanup_details.get("cleanup_errors")
    if type(cleanup_errors) is not int or cleanup_errors != 0:
        raise ReferenceTraceError(f"reference harness cleanup was not verified clean: {cleanup!r}")

    spawned_sequence = spawned["sequence"]
    ready_sequence = ready["sequence"]
    first_stop_sequence = min(event["sequence"] for event in stop_events)
    last_stop_sequence = max(event["sequence"] for event in stop_events)
    stopped_sequence = stopped["sequence"]
    cleanup_sequence = cleanup["sequence"]
    if not (
        spawned_sequence
        < ready_sequence
        < first_stop_sequence
        <= last_stop_sequence
        < stopped_sequence
        < cleanup_sequence
    ):
        raise ReferenceTraceError("private server startup, stop, and cleanup events are out of order")
    if cleanup_sequence != events[-1]["sequence"]:
        raise ReferenceTraceError("cleanup_complete must be the final trace event")
    if any(
        pair.dispatch_sequence <= ready_sequence or pair.completion_sequence >= first_stop_sequence
        for pair in pairs
    ):
        raise ReferenceTraceError("query dispatch or completion is outside the live server interval")
    if any(
        event["sequence"] <= ready_sequence or event["sequence"] >= first_stop_sequence
        for event in by_kind["backend_identity"] + by_kind["blocker_verified"]
    ):
        raise ReferenceTraceError("identity or blocker evidence is outside the live server interval")


def _validate_setup(
    pairs: Sequence[QueryPair],
    backend_pids: Mapping[str, int],
    first_reset_sequence: int,
) -> tuple[QueryPair, ...]:
    harness = _load_reference_harness()
    setup = tuple(pair for pair in pairs if pair.dispatch_sequence < first_reset_sequence)
    by_session: dict[str, list[QueryPair]] = defaultdict(list)
    for pair in setup:
        by_session[pair.session].append(pair)

    expected_o_sql = (
        "SELECT pg_backend_pid()",
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({backend_pids['O']}, {backend_pids['A']}, {backend_pids['B']}) ORDER BY pid",
        "SHOW server_version",
        "SHOW server_version_num",
        f"CREATE SCHEMA {harness.SCHEMA}",
        f"CREATE TABLE {harness.TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)",
        f"INSERT INTO {harness.TABLE} (id, value) VALUES (1, 10), (2, 200)",
        _VERIFY_SQL,
    )
    if tuple(pair.sql for pair in by_session["O"]) != expected_o_sql:
        raise ReferenceTraceError(
            f"observer setup SQL differs from the private harness contract: "
            f"{tuple(pair.sql for pair in by_session['O'])!r}"
        )
    for session in ("A", "B"):
        if tuple(pair.sql for pair in by_session[session]) != ("SELECT pg_backend_pid()",):
            raise ReferenceTraceError(f"session {session}: unexpected setup query sequence")

    identity_rows = [
        [str(backend_pids[session]), f"bloodpg-m4-{session}"]
        for session in sorted(backend_pids, key=lambda session: str(backend_pids[session]))
    ]
    identity = by_session["O"][1]
    observed_identity_rows = _require_support_select(
        identity.capture,
        "observer backend identity list",
        _OBSERVER_IDENTITY_COLUMNS,
        expected_rows=3,
    )
    if observed_identity_rows != identity_rows:
        raise ReferenceTraceError("observer identity query did not verify the three named backends")
    harness.require_show(by_session["O"][2].capture, "server version", [[harness.EXPECTED_VERSION]], "server_version")
    harness.require_show(
        by_session["O"][3].capture,
        "server version number",
        [[harness.EXPECTED_SERVER_VERSION_NUM]],
        "server_version_num",
    )
    harness.require_command(by_session["O"][4].capture, "create isolated schema", "CREATE SCHEMA", "I")
    harness.require_command(by_session["O"][5].capture, "create isolated table", "CREATE TABLE", "I")
    harness.require_command(by_session["O"][6].capture, "seed isolated rows", "INSERT 0 2", "I")
    initial_rows = _require_support_select(
        by_session["O"][7].capture,
        "initial rows",
        _INITIAL_ROW_COLUMNS,
        expected_rows=2,
    )
    if initial_rows != [["1", "10"], ["2", "200"]]:
        raise ReferenceTraceError(f"initial fixture rows were unexpected: {initial_rows!r}")
    for session in ("A", "B"):
        identity_pair = by_session[session][0]
        rows = _require_support_select(identity_pair.capture, f"session {session} setup identity", _PID_COLUMNS)
        if rows != [[str(backend_pids[session])]]:
            raise ReferenceTraceError(f"session {session}: setup PID response differs from backend identity")
    return setup


def _activity_waiter_pid(sql: str) -> int | None:
    match = _ACTIVITY_QUERY.fullmatch(sql)
    return int(match.group(1)) if match is not None else None


def _holder_query_pid(sql: str) -> int | None:
    match = _HOLDER_QUERY.fullmatch(sql)
    return int(match.group(1)) if match is not None else None


def _require_idle_select(
    pair: QueryPair,
    context: str,
    expected_columns: Sequence[tuple[str, int, int]],
) -> list[str]:
    rows = _require_support_select(pair.capture, context, expected_columns)
    return rows[0]


def _validate_preliminary_wait_poll(
    row: list[object],
    *,
    waiter: ReferenceOperation,
    previous_b_query: str,
    holder_pid: int,
    waiter_pid: int,
    harness: ModuleType,
    context: str,
) -> None:
    if len(row) != 6 or row[0] != str(waiter_pid):
        raise ReferenceTraceError(f"{context}: poll does not name waiter B: {row!r}")
    blockers = harness.parse_blocker_ids(row[5] or "")
    if row[2] == "Lock":
        harness.validate_blocked_activity(
            row,
            holder_pid=holder_pid,
            waiter_pid=waiter_pid,
            expected_sql=waiter.sql,
        )
        if blockers != {holder_pid}:
            raise ReferenceTraceError(f"{context}: lock poll has the wrong direct blocker set")
        return
    if blockers:
        raise ReferenceTraceError(f"{context}: preliminary poll has unexpected blockers {sorted(blockers)!r}")
    if row[1] == "active" and row[4] == waiter.sql:
        return
    if (
        row[1] in {"idle", "idle in transaction"}
        and row[4] == previous_b_query
        and row[2] == "Client"
        and row[3] == "ClientRead"
    ):
        return
    raise ReferenceTraceError(
        f"{context}: preliminary poll is not a valid idle or active waiter state: {row!r}"
    )


def _validate_resets(
    reset_pairs: Sequence[QueryPair],
    operations: Sequence[ReferenceOperation],
    setup_queries: Sequence[QueryPair],
    all_pairs: Sequence[QueryPair],
    backend_pids: Mapping[str, int],
) -> tuple[ResetOperation, ...]:
    if len(reset_pairs) != 12:
        raise ReferenceTraceError(f"expected 12 reset UPDATEs, found {len(reset_pairs)}")
    by_operation = {entry.operation: entry for entry in operations}
    if len(by_operation) != 47:
        raise ReferenceTraceError(f"expected 47 unique workload operations, found {len(by_operation)}")

    harness = _load_reference_harness()
    initial_rows = [pair for pair in setup_queries if pair.sql == _VERIFY_SQL]
    if len(initial_rows) != 1:
        raise ReferenceTraceError(f"expected one initial fixture verification, found {len(initial_rows)}")
    previous_completion = initial_rows[0].completion_sequence
    reset_operations: list[ResetOperation] = []
    for reset_index, (previous_name, next_name) in enumerate(_RESET_BOUNDARIES, 1):
        row_one, row_two = reset_pairs[(reset_index - 1) * 2 : reset_index * 2]
        if (row_one.sql, row_two.sql) != _RESET_SQL:
            raise ReferenceTraceError(
                f"reset {reset_index}: expected row 1 then row 2 updates, got "
                f"{row_one.sql!r}, {row_two.sql!r}"
            )
        if row_one.session != "O" or row_two.session != "O":
            raise ReferenceTraceError(f"reset {reset_index}: both updates must use observer O")
        if row_one.pid != backend_pids["O"] or row_two.pid != backend_pids["O"]:
            raise ReferenceTraceError(f"reset {reset_index}: observer PID does not match backend identity")
        if row_one.completion_sequence >= row_two.dispatch_sequence:
            raise ReferenceTraceError(f"reset {reset_index}: row 2 dispatch overlaps row 1 response")
        if previous_name is None:
            lower_bound = previous_completion
        else:
            lower_bound = by_operation[previous_name].completion_sequence
        upper_bound = by_operation[next_name].dispatch_sequence
        if row_one.dispatch_sequence <= lower_bound:
            raise ReferenceTraceError(f"reset {reset_index}: reset began before the prior boundary completed")
        if row_two.completion_sequence >= upper_bound:
            raise ReferenceTraceError(f"reset {reset_index}: reset did not finish before {next_name} dispatch")

        for pair in (row_one, row_two):
            statuses = {
                session: _ready_status_before(all_pairs, session, pair.dispatch_sequence)
                for session in ("A", "B", "O")
            }
            if statuses != {"A": "I", "B": "I", "O": "I"}:
                raise ReferenceTraceError(
                    f"reset {reset_index}: sessions were not idle before dispatch: {statuses!r}"
                )
            in_flight = [
                (query.session, query.sql)
                for query in all_pairs
                if query.dispatch_sequence < pair.dispatch_sequence < query.completion_sequence
            ]
            if in_flight:
                raise ReferenceTraceError(
                    f"reset {reset_index}: queries were still in flight before dispatch: {in_flight!r}"
                )
            harness.require_command(pair.capture, f"reset {reset_index} row {1 if pair is row_one else 2}", "UPDATE 1", "I")
            reset_operations.append(
                ResetOperation(
                    reset_index=reset_index,
                    row_id=1 if pair is row_one else 2,
                    session="O",
                    pid=backend_pids["O"],
                    dispatch_sequence=pair.dispatch_sequence,
                    completion_sequence=pair.completion_sequence,
                    sql=pair.sql,
                    capture=pair.capture,
                )
            )
        previous_completion = row_two.completion_sequence
    return tuple(reset_operations)


def _ready_status_before(pairs: Sequence[QueryPair], session: str, sequence: int) -> str:
    completed = [
        pair for pair in pairs if pair.session == session and pair.completion_sequence < sequence
    ]
    if not completed:
        raise ReferenceTraceError(f"session {session}: no completed query before sequence {sequence}")
    latest = max(completed, key=lambda pair: pair.completion_sequence)
    status = latest.capture.get("protocol", {}).get("ready_status")
    if not isinstance(status, str):
        raise ReferenceTraceError(f"session {session}: prior response has no ReadyForQuery status")
    return status


def _validate_blockers(
    events: Sequence[Mapping[str, object]],
    observer_queries: Sequence[QueryPair],
    operations: Sequence[ReferenceOperation],
    backend_pids: Mapping[str, int],
) -> tuple[Mapping[str, object], ...]:
    blocker_events = tuple(event for event in events if event.get("event") == "blocker_verified")
    if len(blocker_events) != 2:
        raise ReferenceTraceError(f"expected two blocker_verified events, found {len(blocker_events)}")
    by_operation = {entry.operation: entry for entry in operations}
    harness = _load_reference_harness()
    activity_pairs = [
        pair
        for pair in observer_queries
        if _activity_waiter_pid(pair.sql) == backend_pids["B"]
    ]
    consumed_polls: set[int] = set()

    for (waiter_name, release_name), event in zip(_RC_BLOCKER_PAIRS, blocker_events, strict=True):
        waiter = by_operation[waiter_name]
        release = by_operation[release_name]
        previous_b_queries = [
            entry
            for entry in operations
            if entry.session == "B" and entry.completion_sequence < waiter.dispatch_sequence
        ]
        if not previous_b_queries:
            raise ReferenceTraceError(f"{waiter_name}: no completed B query precedes the waiter dispatch")
        previous_b_query = max(previous_b_queries, key=lambda entry: entry.completion_sequence).sql
        sequence = event.get("sequence")
        details = event.get("details")
        if type(sequence) is not int or not isinstance(details, dict):
            raise ReferenceTraceError(f"malformed blocker_verified event: {event!r}")
        if event.get("session") != "O" or event.get("pid") != backend_pids["O"]:
            raise ReferenceTraceError(f"blocker_verified was not recorded by the observer backend: {event!r}")
        if not (waiter.dispatch_sequence < sequence < release.dispatch_sequence):
            raise ReferenceTraceError(
                f"{waiter_name}: blocker proof at {sequence} must be after waiter dispatch "
                f"{waiter.dispatch_sequence} and before holder release {release.dispatch_sequence}"
            )
        if details.get("waiter_pid") != backend_pids["B"] or details.get("holder_pid") != backend_pids["A"]:
            raise ReferenceTraceError(f"{waiter_name}: blocker proof names the wrong sessions: {details!r}")
        if details.get("blockers") != [backend_pids["A"]]:
            raise ReferenceTraceError(f"{waiter_name}: expected the exact direct blocker A: {details!r}")
        if details.get("query") != waiter.sql or not isinstance(details.get("wait_event"), str) or not details["wait_event"]:
            raise ReferenceTraceError(f"{waiter_name}: blocker proof query or wait event is invalid: {details!r}")

        polls = [
            pair
            for pair in activity_pairs
            if waiter.dispatch_sequence < pair.dispatch_sequence
            and pair.completion_sequence < sequence
            and pair.dispatch_sequence < sequence
            and id(pair) not in consumed_polls
        ]
        if not polls:
            raise ReferenceTraceError(f"{waiter_name}: blocker proof has no preceding observer query")
        for poll in polls:
            if poll.pid != backend_pids["O"]:
                raise ReferenceTraceError(f"{waiter_name}: blocker poll used an unexpected observer PID")
            row = _require_idle_select(poll, f"{waiter_name} blocker poll", _ACTIVITY_COLUMNS)
            _validate_preliminary_wait_poll(
                row,
                waiter=waiter,
                previous_b_query=previous_b_query,
                holder_pid=backend_pids["A"],
                waiter_pid=backend_pids["B"],
                harness=harness,
                context=f"{waiter_name} blocker poll",
            )
            consumed_polls.add(id(poll))
        last_poll = max(polls, key=lambda pair: pair.completion_sequence)
        last_row = _require_idle_select(
            last_poll,
            f"{waiter_name} verified blocker poll",
            _ACTIVITY_COLUMNS,
        )
        harness.validate_blocked_activity(
            last_row,
            holder_pid=backend_pids["A"],
            waiter_pid=backend_pids["B"],
            expected_sql=waiter.sql,
        )
        if event.get("sql") != last_poll.sql:
            raise ReferenceTraceError(
                f"{waiter_name}: blocker event SQL does not match the verified observer query"
            )
        if details.get("wait_event") != last_row[3]:
            raise ReferenceTraceError(
                f"{waiter_name}: blocker event wait event does not match the verified observer row"
            )

    if len(consumed_polls) != len(activity_pairs):
        raise ReferenceTraceError(
            f"found {len(activity_pairs) - len(consumed_polls)} observer lock polls outside the two wait windows"
        )
    return blocker_events


def _extract_reference_trace(path: Path) -> ReferenceTrace:
    """Convert one successful PostgreSQL harness trace into the canonical 47 operations."""
    events = read_trace_events(path)
    pairs = pair_query_events(events)
    _validate_captured_frames(pairs)
    pids = _backend_pids(events, pairs)
    _validate_lifecycle(events, pairs, pids)
    reset_candidates = [pair for pair in pairs if pair.sql in _RESET_SQL]
    if any(pair.session != "O" for pair in reset_candidates):
        raise ReferenceTraceError("fixture reset UPDATE appeared on a non-observer connection")
    reset_candidates.sort(key=lambda pair: pair.dispatch_sequence)
    if len(reset_candidates) != 12:
        raise ReferenceTraceError(f"expected 12 reset UPDATEs in six pairs, found {len(reset_candidates)}")

    first_reset_sequence = reset_candidates[0].dispatch_sequence
    setup = _validate_setup(pairs, pids, first_reset_sequence)
    contract = _load_comparator_contract()
    specs = contract.operation_specs
    expected_by_session: dict[str, list[object]] = defaultdict(list)
    for spec in specs:
        expected_by_session[spec.session].append(spec)

    actual_by_session: dict[str, list[QueryPair]] = defaultdict(list)
    observer_queries: list[QueryPair] = []
    reset_ids = {id(pair) for pair in reset_candidates}
    verify_sql_by_session = {spec.session: set() for spec in specs}
    for spec in specs:
        verify_sql_by_session[spec.session].add(spec.sql)

    for pair in pairs:
        if pair.dispatch_sequence < first_reset_sequence or id(pair) in reset_ids:
            continue
        if pair.session in {"A", "B"}:
            actual_by_session[pair.session].append(pair)
            continue
        if pair.session != "O":
            raise ReferenceTraceError(f"unexpected session in schedule trace: {pair.session!r}")
        if pair.sql in verify_sql_by_session["O"]:
            actual_by_session["O"].append(pair)
        elif _activity_waiter_pid(pair.sql) == pids["B"] or _holder_query_pid(pair.sql) == pids["A"]:
            observer_queries.append(pair)
        else:
            raise ReferenceTraceError(
                f"unexpected observer query inside the five schedules at sequence "
                f"{pair.dispatch_sequence}: {pair.sql!r}"
            )

    operation_by_name: dict[str, ReferenceOperation] = {}
    for session in ("A", "B", "O"):
        expected = expected_by_session[session]
        actual = sorted(actual_by_session[session], key=lambda pair: pair.dispatch_sequence)
        if len(actual) != len(expected):
            raise ReferenceTraceError(
                f"session {session}: expected {len(expected)} scheduled operations, found {len(actual)}"
            )
        for spec, pair in zip(expected, actual, strict=True):
            if pair.sql != spec.sql:
                raise ReferenceTraceError(
                    f"{spec.operation}: query SQL {pair.sql!r} differs from fixed SQL {spec.sql!r}"
                )
            if pair.pid != pids[session]:
                raise ReferenceTraceError(
                    f"{spec.operation}: query PID {pair.pid!r} differs from session {session} PID {pids[session]}"
                )
            operation_by_name[spec.operation] = ReferenceOperation(
                operation=spec.operation,
                role=spec.session,
                session=spec.session,
                pid=pids[session],
                dispatch_sequence=pair.dispatch_sequence,
                completion_sequence=pair.completion_sequence,
                sql=spec.sql,
                capture=pair.capture,
            )
    operations = tuple(operation_by_name[spec.operation] for spec in specs)
    responses = tuple(
        contract.WorkloadResponse(
            operation=entry.operation,
            role=entry.role,
            session=entry.session,
            dispatch_sequence=entry.dispatch_sequence,
            completion_sequence=entry.completion_sequence,
            sql=entry.sql,
            capture=entry.capture,
        )
        for entry in operations
    )
    try:
        contract.validate_reference_side("reference", responses)
    except Exception as error:
        raise ReferenceTraceError(f"reference workload violates comparator contract: {error}") from error

    reset_operations = _validate_resets(reset_candidates, operations, setup, pairs, pids)
    by_operation = {entry.operation: entry for entry in operations}
    holder_queries = [
        pair for pair in observer_queries if _holder_query_pid(pair.sql) == pids["A"]
    ]
    if len(holder_queries) != 1:
        raise ReferenceTraceError(f"expected one disjoint holder-open observer query, found {len(holder_queries)}")
    holder_query = holder_queries[0]
    disjoint_commit = by_operation["disjoint.b_commit"]
    disjoint_verify = by_operation["disjoint.verify_during_a"]
    if not (disjoint_commit.completion_sequence < holder_query.dispatch_sequence < holder_query.completion_sequence < disjoint_verify.dispatch_sequence):
        raise ReferenceTraceError("disjoint holder-open observation is outside its required schedule boundary")
    holder_row = _require_idle_select(holder_query, "disjoint holder-open observer", _HOLDER_COLUMNS)
    if holder_row != [str(pids["A"]), "idle in transaction", "true"]:
        raise ReferenceTraceError(f"disjoint holder-open query returned {holder_row!r}")

    blocker_events = _validate_blockers(events, observer_queries, operations, pids)
    return ReferenceTrace(
        operations=operations,
        resets=reset_operations,
        setup_queries=setup,
        observer_queries=tuple(sorted(observer_queries, key=lambda pair: pair.dispatch_sequence)),
        backend_pids=pids,
        blocker_events=blocker_events,
        event_count=len(events),
    )


def extract_reference_trace(path: Path) -> ReferenceTrace:
    """Convert a trace and normalize malformed input failures to one public error type."""
    try:
        return _extract_reference_trace(path)
    except ReferenceTraceError:
        raise
    except Exception as error:
        raise ReferenceTraceError(
            f"reference trace could not be validated: {type(error).__name__}: {error}"
        ) from error


def _write_json(path: Path, value: Mapping[str, object]) -> None:
    with path.open("x", encoding="utf-8") as handle:
        os.chmod(path, 0o600)
        json.dump(value, handle, ensure_ascii=False, sort_keys=True, indent=2)
        handle.write("\n")


def _new_evidence_dir(requested: Path | None) -> Path:
    if requested is None:
        return Path(tempfile.mkdtemp(prefix="bloodpg-live-multisession-reference-"))
    try:
        requested.mkdir(mode=0o700, parents=True, exist_ok=False)
    except FileExistsError as error:
        raise ReferenceTraceError(f"evidence directory already exists: {requested}") from error
    os.chmod(requested, 0o700)
    return requested


def _print_summary(trace: ReferenceTrace, trace_path: Path) -> None:
    summary = trace.summary()
    summary["trace"] = str(trace_path)
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--trace", type=Path, help="validate and map an existing PostgreSQL harness trace")
    mode.add_argument("--live", action="store_true", help="run the existing private PG 18.6 reference harness")
    parser.add_argument("--pg-bin", type=Path, help="PostgreSQL 18.6 bin directory; defaults to PG_BIN")
    parser.add_argument("--evidence-dir", type=Path, help="new private evidence directory for --live")
    args = parser.parse_args(argv)

    if args.trace is not None:
        trace = extract_reference_trace(args.trace)
        _print_summary(trace, args.trace)
        return 0

    pg_bin = args.pg_bin or (Path(os.environ["PG_BIN"]) if os.environ.get("PG_BIN") else None)
    if pg_bin is None:
        parser.error("--live requires --pg-bin or PG_BIN")
    evidence_dir = _new_evidence_dir(args.evidence_dir)
    try:
        harness = _load_reference_harness()
        harness.run_live(pg_bin, evidence_dir)
        trace_path = evidence_dir / "trace.jsonl"
        trace = extract_reference_trace(trace_path)
        _write_json(evidence_dir / "reference_trace.json", trace.summary())
        _print_summary(trace, trace_path)
        return 0
    except BaseException as error:
        try:
            _write_json(
                evidence_dir / "reference_trace_failure.json",
                {"error": f"{type(error).__name__}: {error}"},
            )
        except FileExistsError:
            pass
        raise


if __name__ == "__main__":
    raise SystemExit(main())
