#!/usr/bin/env python3
"""Validate the separate PostgreSQL 18.6 two-row deadlock trace."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

import reference_trace


TABLE = "bloodpg_multisession.items"
VERIFY_SQL = f"SELECT id, value FROM {TABLE} ORDER BY id"
FAILED_BLOCK_SQL = f"SELECT value FROM {TABLE} WHERE id = 1"
RESET_SQL = (
    f"UPDATE {TABLE} SET value = 10 WHERE id = 1",
    f"UPDATE {TABLE} SET value = 200 WHERE id = 2",
)
BEGIN_SQL = "BEGIN ISOLATION LEVEL READ COMMITTED"


class DeadlockReferenceError(ValueError):
    """The deadlock trace is incomplete, inconsistent, or outside its contract."""


@dataclass(frozen=True)
class DeadlockResponseProjection:
    """Immutable response fields retained from an already parsed capture."""

    operation: str
    peer: str
    role: str
    sql: str
    command: str | None
    ready_status: str
    rows: tuple[tuple[str | None, ...], ...]
    sqlstate: str | None
    dispatch_sequence: int | None = None
    completion_sequence: int | None = None

    @classmethod
    def from_capture(
        cls,
        *,
        operation: str,
        peer: str,
        role: str,
        sql: str,
        capture: Mapping[str, object],
        dispatch_sequence: int | None = None,
        completion_sequence: int | None = None,
    ) -> DeadlockResponseProjection:
        """Copy comparison fields without decoding or reparsing backend frames."""

        if (
            not isinstance(operation, str)
            or not operation
            or not isinstance(peer, str)
            or peer not in {"A", "B", "O"}
            or not isinstance(role, str)
            or not role
            or not isinstance(sql, str)
            or not sql
        ):
            raise DeadlockReferenceError("response projection identity is incomplete")
        if not isinstance(capture, Mapping):
            raise DeadlockReferenceError(f"{operation}: parsed response capture is malformed")
        protocol = capture.get("protocol")
        if not isinstance(protocol, Mapping):
            raise DeadlockReferenceError(f"{operation}: parsed protocol metadata is missing")
        ready_status = protocol.get("ready_status")
        if not isinstance(ready_status, str) or ready_status not in {"I", "T", "E"}:
            raise DeadlockReferenceError(f"{operation}: parsed ReadyForQuery status is invalid")

        command = capture.get("command")
        if command is not None and not isinstance(command, str):
            raise DeadlockReferenceError(f"{operation}: parsed command tag is malformed")
        raw_rows = capture.get("rows", [])
        if not isinstance(raw_rows, (list, tuple)):
            raise DeadlockReferenceError(f"{operation}: parsed rows are malformed")
        rows: list[tuple[str | None, ...]] = []
        for index, raw_row in enumerate(raw_rows):
            if not isinstance(raw_row, (list, tuple)) or any(
                value is not None and not isinstance(value, str) for value in raw_row
            ):
                raise DeadlockReferenceError(f"{operation}: parsed row {index + 1} is malformed")
            rows.append(tuple(raw_row))

        error = capture.get("error")
        if error is not None and not isinstance(error, Mapping):
            raise DeadlockReferenceError(f"{operation}: parsed ErrorResponse is malformed")
        sqlstate = error.get("sqlstate") if isinstance(error, Mapping) else None
        if sqlstate is not None and not isinstance(sqlstate, str):
            raise DeadlockReferenceError(f"{operation}: parsed SQLSTATE is malformed")
        if (dispatch_sequence is None) != (completion_sequence is None):
            raise DeadlockReferenceError(f"{operation}: response order must include both sequence values")
        if dispatch_sequence is not None and (
            type(dispatch_sequence) is not int
            or type(completion_sequence) is not int
            or dispatch_sequence <= 0
            or completion_sequence <= dispatch_sequence
        ):
            raise DeadlockReferenceError(f"{operation}: response order sequence is invalid")
        return cls(
            operation=operation,
            peer=peer,
            role=role,
            sql=sql,
            command=command,
            ready_status=ready_status,
            rows=tuple(rows),
            sqlstate=sqlstate,
            dispatch_sequence=dispatch_sequence,
            completion_sequence=completion_sequence,
        )

    def as_dict(self) -> dict[str, object]:
        """Return the immutable response projection as JSON-compatible data."""

        value: dict[str, object] = {
            "operation": self.operation,
            "peer": self.peer,
            "role": self.role,
            "sql": self.sql,
            "command": self.command,
            "ready_status": self.ready_status,
            "rows": [list(row) for row in self.rows],
            "sqlstate": self.sqlstate,
        }
        if self.dispatch_sequence is not None:
            value["dispatch_sequence"] = self.dispatch_sequence
            value["completion_sequence"] = self.completion_sequence
        return value


@dataclass(frozen=True)
class DeadlockReference:
    trace_path: Path
    backend_pids: Mapping[str, int]
    victim: str
    survivor: str
    cycle: Mapping[str, Mapping[str, object]]
    deadlock_error_fields: Mapping[str, str]
    deadlock_raw_backend_frames: tuple[str, ...]
    failed_block_error_fields: Mapping[str, str]
    failed_block_raw_backend_frames: tuple[str, ...]
    final_rows: tuple[tuple[str, str], ...]
    event_count: int
    response_projection: tuple[DeadlockResponseProjection, ...]

    def as_dict(self) -> dict[str, object]:
        """Return the validated evidence summary without discarding PG fields."""
        return {
            "format_version": 1,
            "oracle": "PostgreSQL 18.6",
            "trace": str(self.trace_path),
            "event_count": self.event_count,
            "backend_pids": dict(self.backend_pids),
            "victim": self.victim,
            "survivor": self.survivor,
            "cycle": {name: dict(value) for name, value in self.cycle.items()},
            "deadlock_error_fields": dict(self.deadlock_error_fields),
            "deadlock_raw_backend_frames": list(self.deadlock_raw_backend_frames),
            "failed_block_error_fields": dict(self.failed_block_error_fields),
            "failed_block_raw_backend_frames": list(self.failed_block_raw_backend_frames),
            "final_rows": [list(row) for row in self.final_rows],
        }


def _fail(message: str) -> None:
    raise DeadlockReferenceError(message)


def _one(items: Sequence[Mapping[str, object]], context: str) -> Mapping[str, object]:
    if len(items) != 1:
        _fail(f"{context}: expected exactly one record, found {len(items)}")
    return items[0]


def _capture(pair: reference_trace.QueryPair, oracle: Any) -> dict[str, Any]:
    capture = pair.capture
    if not isinstance(capture, Mapping):
        _fail(f"{pair.session} query {pair.sql!r}: response capture is not an object")
    raw_frames = capture.get("raw_backend_frames")
    if not isinstance(raw_frames, list) or not raw_frames:
        _fail(f"{pair.session} query {pair.sql!r}: raw backend frames are missing")
    try:
        parsed = oracle.parse_simple_query_response(oracle.decode_backend_frames(raw_frames))
    except oracle.OracleError as error:
        raise DeadlockReferenceError(
            f"{pair.session} query {pair.sql!r}: raw backend frames are invalid: {error}"
        ) from error
    if parsed != dict(capture):
        _fail(f"{pair.session} query {pair.sql!r}: parsed capture differs from raw backend frames")
    return parsed


def _event_details(event: Mapping[str, object], context: str) -> Mapping[str, object]:
    details = event.get("details")
    if not isinstance(details, Mapping):
        _fail(f"{context}: details are missing or malformed")
    return details


def _positive_pid(value: object, context: str) -> int:
    if type(value) is not int or value <= 0:
        _fail(f"{context}: PID must be a positive integer")
    return value


def _require_error_severities(fields: Mapping[str, str], context: str) -> None:
    for field in ("severity", "severity_nonlocalized"):
        if fields.get(field) != "ERROR":
            _fail(f"{context}: {field} {fields.get(field)!r}, expected 'ERROR'")


def _validate_lifecycle(events: Sequence[Mapping[str, object]]) -> int:
    if len(events) < 3 or events[0].get("event") != "server_process_spawned":
        _fail("trace must begin with server_process_spawned")
    if events[1].get("event") != "server_ready":
        _fail("server_ready must immediately follow server_process_spawned")

    spawned = _event_details(events[0], "server_process_spawned")
    ready = _event_details(events[1], "server_ready")
    process_pid = _positive_pid(spawned.get("process_pid"), "server_process_spawned")
    if ready.get("process_pid") != process_pid:
        _fail("server_ready does not identify the spawned PostgreSQL process")

    stops = [event for event in events if event.get("event") == "server_stop_requested"]
    stopped = _one(
        [event for event in events if event.get("event") == "server_stopped_verified"],
        "server_stopped_verified",
    )
    cleanup = _one(
        [event for event in events if event.get("event") == "cleanup_complete"],
        "cleanup_complete",
    )
    if not stops:
        _fail("trace has no owned PostgreSQL shutdown request")
    if events[-1] is not cleanup:
        _fail("cleanup_complete must be the final trace event")
    if any(event.get("event") in {"cleanup_error", "cleanup_rollback"} for event in events):
        _fail("trace contains a cleanup error or cleanup rollback")

    stopped_details = _event_details(stopped, "server_stopped_verified")
    if stopped_details.get("process_pid") != process_pid:
        _fail("server_stopped_verified names a different PostgreSQL process")
    returncode = stopped_details.get("process_returncode")
    if type(returncode) is not int or returncode != 0:
        _fail("server_stopped_verified does not report a successful reaped process")
    if stopped_details.get("postmaster_pid_file_absent") is not True:
        _fail("server_stopped_verified did not confirm postmaster.pid removal")

    stop_positions = []
    for event in stops:
        details = _event_details(event, "server_stop_requested")
        if details.get("process_pid") != process_pid:
            _fail("shutdown request names a different PostgreSQL process")
        if details.get("signal") not in {"SIGINT", "SIGQUIT", "SIGKILL"}:
            _fail("shutdown request has an unknown signal")
        stop_positions.append(event["sequence"])
    if max(stop_positions) >= stopped["sequence"]:
        _fail("server_stopped_verified must follow the shutdown request")
    first_stop = min(stop_positions)
    if any(
        event.get("event") in {"query_sent", "query_result"}
        and event.get("sequence", 0) >= first_stop
        for event in events
    ):
        _fail("all SQL query evidence must finish before the owned shutdown request")
    if stopped["sequence"] >= cleanup["sequence"]:
        _fail("cleanup_complete must follow verified shutdown")

    cleanup_details = _event_details(cleanup, "cleanup_complete")
    if cleanup_details.get("server_launch_attempted") is not True:
        _fail("cleanup_complete does not confirm the owned server launch")
    if cleanup_details.get("server_process_pid") != process_pid:
        _fail("cleanup_complete names a different PostgreSQL process")
    if cleanup_details.get("server_process_returncode") != returncode:
        _fail("cleanup_complete return code differs from verified shutdown")
    if cleanup_details.get("cleanup_errors") != 0:
        _fail("cleanup_complete reports cleanup errors")
    return process_pid


def _validate_pair_frames(
    pairs: Sequence[reference_trace.QueryPair], oracle: Any
) -> dict[int, dict[str, Any]]:
    captures: dict[int, dict[str, Any]] = {}
    for pair in pairs:
        captures[id(pair)] = _capture(pair, oracle)
    return captures


def _require_capture(
    captures: Mapping[int, dict[str, Any]], pair: reference_trace.QueryPair
) -> dict[str, Any]:
    capture = captures.get(id(pair))
    if capture is None:
        _fail(f"{pair.session} query {pair.sql!r}: validated response is missing")
    return capture


def _validate_activity_poll(
    pair: reference_trace.QueryPair,
    capture: Mapping[str, Any],
    *,
    waiter_pid: int,
    waiter_sql: str,
    holder_pid: int,
    harness: Any,
    context: str,
) -> list[str | None]:
    rows = capture.get("rows")
    if not isinstance(rows, list) or len(rows) != 1 or len(rows[0]) != 6:
        _fail(f"{context}: expected one six-column waiter observation")
    harness.require_select(
        capture,
        context,
        rows,
        "I",
        ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
    )
    row = rows[0]
    if row[0] != str(waiter_pid) or row[4] != waiter_sql or row[1] != "active":
        _fail(f"{context}: observation does not name the active waiter query")
    blockers = harness.parse_blocker_ids(row[5] or "")
    if row[2] == "Lock":
        harness.validate_blocked_activity(
            row,
            holder_pid=holder_pid,
            waiter_pid=waiter_pid,
            expected_sql=waiter_sql,
        )
    elif blockers:
        _fail(f"{context}: non-lock waiter poll has unexpected blockers {sorted(blockers)!r}")
    return row


def _validate_cycle_poll(
    pair: reference_trace.QueryPair,
    capture: Mapping[str, Any],
    *,
    a_pid: int,
    b_pid: int,
    sql_a: str,
    sql_b: str,
    harness: Any,
    context: str,
) -> list[list[str | None]]:
    rows = capture.get("rows")
    if not isinstance(rows, list) or len(rows) != 2:
        _fail(f"{context}: expected both deadlock backends in one observer sample")
    harness.require_select(
        capture,
        context,
        rows,
        "I",
        ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
    )
    by_pid = {str(a_pid): (b_pid, sql_a), str(b_pid): (a_pid, sql_b)}
    found: set[str] = set()
    for row in rows:
        if not isinstance(row, list) or len(row) != 6:
            _fail(f"{context}: malformed activity row {row!r}")
        pid_text, state, wait_type, _wait_event, query, blockers_text = row
        if pid_text not in by_pid or pid_text in found:
            _fail(f"{context}: unexpected or duplicate backend PID {pid_text!r}")
        found.add(pid_text)
        blocker_pid, expected_sql = by_pid[pid_text]
        if state != "active" or query != expected_sql:
            _fail(f"{context}: backend {pid_text} is not running its fixed deadlock UPDATE")
        blockers = harness.parse_blocker_ids(blockers_text or "")
        if wait_type == "Lock":
            if blockers != {blocker_pid}:
                _fail(f"{context}: backend {pid_text} has the wrong direct blocker set")
        elif blockers:
            _fail(f"{context}: non-lock backend {pid_text} has unexpected blockers")
    pid_texts = [str(row[0]) for row in rows]
    if pid_texts != sorted(pid_texts):
        _fail(f"{context}: PID text rows are not in canonical ascending order")
    if found != set(by_pid):
        _fail(f"{context}: observer sample does not contain both backends")
    return rows


def _validate_trace(trace_path: Path) -> DeadlockReference:
    try:
        events = reference_trace.read_trace_events(trace_path)
    except reference_trace.ReferenceTraceError as error:
        raise DeadlockReferenceError(str(error)) from error

    previous_monotonic_ns = 0
    for event in events:
        value = event.get("monotonic_ns")
        if type(value) is not int or value <= 0 or value < previous_monotonic_ns:
            _fail("trace monotonic_ns values must be positive and nondecreasing")
        previous_monotonic_ns = value

    allowed_events = {
        "server_process_spawned",
        "server_ready",
        "query_sent",
        "query_result",
        "backend_identity",
        "blocker_verified",
        "deadlock_cycle_verified",
        "deadlock_outcome_verified",
        "server_stop_requested",
        "server_stopped_verified",
        "cleanup_complete",
    }
    unexpected_events = sorted(
        {str(event.get("event")) for event in events if event.get("event") not in allowed_events}
    )
    if unexpected_events:
        _fail(f"trace contains unsupported event kinds: {unexpected_events!r}")

    process_pid = _validate_lifecycle(events)
    spawn = _one([event for event in events if event.get("event") == "server_process_spawned"], "server_process_spawned")
    ready = _one([event for event in events if event.get("event") == "server_ready"], "server_ready")
    if spawn.get("sequence") != events[0].get("sequence") or ready.get("sequence") != events[1].get("sequence"):
        _fail("PostgreSQL process startup evidence is out of order")
    if process_pid != _event_details(ready, "server_ready").get("process_pid"):
        _fail("server_ready process identity is inconsistent")

    harness = reference_trace._load_reference_harness()
    try:
        pairs = reference_trace.pair_query_events(events)
    except reference_trace.ReferenceTraceError as error:
        raise DeadlockReferenceError(str(error)) from error
    if not pairs:
        _fail("trace contains no query/result evidence")

    captures = _validate_pair_frames(pairs, harness.oracle)
    sessions = {name: [pair for pair in pairs if pair.session == name] for name in ("O", "A", "B")}
    if sum(len(items) for items in sessions.values()) != len(pairs):
        _fail("trace contains a query for an unknown session")

    # Backend IDs must come from the captured pg_backend_pid() responses and
    # matching backend_identity records, not from a summary event.
    backend_pids: dict[str, int] = {}
    identity_pairs: dict[str, reference_trace.QueryPair] = {}
    identity_records: dict[str, Mapping[str, object]] = {}
    identity_events = [event for event in events if event.get("event") == "backend_identity"]
    if len(identity_events) != 3:
        _fail(f"expected three backend_identity records, found {len(identity_events)}")
    for name in ("O", "A", "B"):
        identity_pair = _one(
            [pair for pair in sessions[name] if pair.sql == "SELECT pg_backend_pid()"],
            f"{name} backend identity query",
        )
        if identity_pair.pid is not None:
            _fail(f"{name} backend identity query unexpectedly has a pre-known PID")
        identity_capture = _require_capture(captures, identity_pair)
        rows = identity_capture.get("rows")
        if not isinstance(rows, list) or len(rows) != 1 or len(rows[0]) != 1:
            _fail(f"{name} pg_backend_pid() result is malformed")
        try:
            pid = int(rows[0][0] or "")
        except (TypeError, ValueError) as error:
            raise DeadlockReferenceError(f"{name} pg_backend_pid() is not an integer") from error
        _positive_pid(pid, f"{name} backend identity query")
        event = _one(
            [item for item in identity_events if item.get("session") == name],
            f"{name} backend_identity",
        )
        if event.get("pid") != pid or event.get("sequence", 0) <= identity_pair.completion_sequence:
            _fail(f"{name} backend_identity does not match the query result")
        harness.require_select(identity_capture, f"{name} backend identity", [[str(pid)]], "I", ["pg_backend_pid"])
        backend_pids[name] = pid
        identity_pairs[name] = identity_pair
        identity_records[name] = event
    if len(set(backend_pids.values())) != 3:
        _fail(f"observer and A/B must have distinct PostgreSQL PIDs: {backend_pids!r}")
    for name in ("A", "B"):
        for pair in sessions[name]:
            if pair.sql != "SELECT pg_backend_pid()" and pair.pid != backend_pids[name]:
                _fail(f"session {name} query {pair.sql!r} has the wrong backend PID")

    observer_pid = backend_pids["O"]
    a_pid = backend_pids["A"]
    b_pid = backend_pids["B"]
    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({observer_pid}, {a_pid}, {b_pid}) ORDER BY pid"
    )
    identity_rows = [
        [str(pid), f"bloodpg-m4-{name}"]
        for pid, name in sorted(
            ((pid, name) for name, pid in backend_pids.items()),
            key=lambda item: str(item[0]),
        )
    ]

    observer_pairs = sessions["O"]
    observer_prefix = (
        "SELECT pg_backend_pid()",
        identity_sql,
        "SHOW server_version",
        "SHOW server_version_num",
        "CREATE SCHEMA bloodpg_multisession",
        f"CREATE TABLE {TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)",
        f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 200)",
        VERIFY_SQL,
        RESET_SQL[0],
        RESET_SQL[1],
    )
    if len(observer_pairs) < len(observer_prefix) + 3:
        _fail("observer query sequence is missing setup, blocker, cycle, or final-row evidence")
    if tuple(pair.sql for pair in observer_pairs[: len(observer_prefix)]) != observer_prefix:
        _fail("observer setup queries do not match the fixed private fixture")
    identity_crosscheck_pair = _one(
        [pair for pair in observer_pairs if pair.sql == identity_sql],
        "observer backend identity cross-check",
    )
    identity_order = [ready["sequence"]]
    for name in ("O", "A", "B"):
        identity_order.extend(
            [
                identity_pairs[name].dispatch_sequence,
                identity_pairs[name].completion_sequence,
                identity_records[name]["sequence"],
            ]
        )
    identity_order.extend(
        [
            identity_crosscheck_pair.dispatch_sequence,
            identity_crosscheck_pair.completion_sequence,
            observer_pairs[2].dispatch_sequence,
        ]
    )
    if any(left >= right for left, right in zip(identity_order, identity_order[1:])):
        _fail("backend identity queries and records must follow O/A/B after server_ready and before observer cross-check")
    for pair in observer_pairs:
        if pair.sql == "SELECT pg_backend_pid()" and pair.pid is None:
            continue
        if pair.pid != observer_pid:
            _fail(f"observer query {pair.sql!r} has the wrong backend PID")

    for index, pair in enumerate(observer_pairs[: len(observer_prefix)]):
        capture = _require_capture(captures, pair)
        if index == 1:
            harness.require_select(capture, "observer backend identity", identity_rows, "I", ["pid", "application_name"])
        elif index == 2:
            harness.require_show(capture, "PostgreSQL version", [[harness.EXPECTED_VERSION]], "server_version")
        elif index == 3:
            harness.require_show(capture, "PostgreSQL version number", [[harness.EXPECTED_SERVER_VERSION_NUM]], "server_version_num")
        elif index == 4:
            harness.require_command(capture, "create isolated schema", "CREATE SCHEMA", "I")
        elif index == 5:
            harness.require_command(capture, "create isolated table", "CREATE TABLE", "I")
        elif index == 6:
            harness.require_command(capture, "seed isolated rows", "INSERT 0 2", "I")
        elif index == 7:
            harness.require_select(capture, "initial rows", [["1", "10"], ["2", "200"]], "I", ["id", "value"])
        elif index in {8, 9}:
            harness.require_command(capture, f"reset row {index - 7}", "UPDATE 1", "I")

    transaction_setup: dict[str, list[reference_trace.QueryPair]] = {}
    for name in ("A", "B"):
        setup = [pair for pair in sessions[name] if pair.sql != "SELECT pg_backend_pid()"][:3]
        if len(setup) != 3:
            _fail(f"session {name} is missing transaction setup or its first row update")
        harness.require_command(setup[0].capture, f"deadlock {name} begin", "BEGIN", "T")
        harness.require_command(setup[1].capture, f"deadlock {name} timeout setup", "SET", "T")
        harness.require_command(setup[2].capture, f"deadlock {name} first row update", "UPDATE 1", "T")
        transaction_setup[name] = setup

    sql_a = harness.DEADLOCK_SQL_A
    sql_b = harness.DEADLOCK_SQL_B
    activity_a_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {a_pid}"
    )
    cycle_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        "query, pg_blocking_pids(pid)::text FROM pg_stat_activity "
        f"WHERE pid IN ({a_pid}, {b_pid}) ORDER BY pid"
    )
    activity_tail = observer_pairs[len(observer_prefix) :]
    final_pair = activity_tail[-1]
    if final_pair.sql != VERIFY_SQL:
        _fail("final observer query is not the exact ordered-row verification")
    activity_pairs = activity_tail[:-1]
    block_polls = [pair for pair in activity_pairs if pair.sql == activity_a_sql]
    cycle_polls = [pair for pair in activity_pairs if pair.sql == cycle_sql]
    if len(block_polls) + len(cycle_polls) != len(activity_pairs) or not block_polls or not cycle_polls:
        _fail("observer activity polls do not contain the required block and reciprocal-cycle evidence")
    if max(pair.dispatch_sequence for pair in block_polls) >= min(pair.dispatch_sequence for pair in cycle_polls):
        _fail("reciprocal cycle polls began before the initial A-to-B blocker proof")

    a_deadlock_pair = _one([pair for pair in sessions["A"] if pair.sql == sql_a], "A deadlock UPDATE")
    b_deadlock_pair = _one([pair for pair in sessions["B"] if pair.sql == sql_b], "B deadlock UPDATE")
    a_begin, a_timeout, a_first_update = transaction_setup["A"]
    b_begin, b_timeout, b_first_update = transaction_setup["B"]
    if not (
        identity_crosscheck_pair.completion_sequence
        < observer_pairs[len(observer_prefix) - 1].completion_sequence
        < a_begin.dispatch_sequence
        < a_begin.completion_sequence
        < a_timeout.dispatch_sequence
        < a_timeout.completion_sequence
        < a_first_update.dispatch_sequence
        < a_first_update.completion_sequence
        < b_begin.dispatch_sequence
        < b_begin.completion_sequence
        < b_timeout.dispatch_sequence
        < b_timeout.completion_sequence
        < b_first_update.dispatch_sequence
        < b_first_update.completion_sequence
        < a_deadlock_pair.dispatch_sequence
    ):
        _fail("fixture resets and A/B transaction setup do not follow the required phase order")
    blocker_event = _one(
        [event for event in events if event.get("event") == "blocker_verified"],
        "blocker_verified",
    )
    if a_deadlock_pair.dispatch_sequence >= blocker_event.get("sequence", 0):
        _fail("A deadlock UPDATE must be sent before its observed blocker proof")
    blocker_details = _event_details(blocker_event, "blocker_verified")
    blocker_pair = max(
        [pair for pair in block_polls if pair.completion_sequence < blocker_event.get("sequence", 0)],
        key=lambda pair: pair.completion_sequence,
        default=None,
    )
    if blocker_pair is None:
        _fail("blocker_verified has no preceding raw observer query")
    if blocker_event.get("session") != "O" or blocker_event.get("pid") != observer_pid:
        _fail("blocker_verified was not recorded by the observer backend")
    if blocker_event.get("sql") != blocker_pair.sql:
        _fail("blocker_verified SQL differs from the preceding observer query")
    blocker_row: list[str | None] = []
    for poll_number, pair in enumerate(block_polls, 1):
        if pair.dispatch_sequence <= a_deadlock_pair.dispatch_sequence:
            _fail("every initial A-to-B blocker poll must start after A's deadlock UPDATE dispatch")
        row = _validate_activity_poll(
            pair,
            _require_capture(captures, pair),
            waiter_pid=a_pid,
            waiter_sql=sql_a,
            holder_pid=b_pid,
            harness=harness,
            context=f"initial A-to-B blocker poll {poll_number}",
        )
        if pair is blocker_pair:
            blocker_row = row
        if pair.completion_sequence >= blocker_event.get("sequence", 0):
            _fail("blocker_verified must follow all initial waiter polls")
    if blocker_row[2] != "Lock" or blocker_row[3] != "transactionid":
        _fail("initial A-to-B observation is not a transactionid Lock wait")
    if blocker_details != {
        "holder_pid": b_pid,
        "waiter_pid": a_pid,
        "blockers": [b_pid],
        "wait_event": blocker_row[3],
        "query": sql_a,
    }:
        _fail("blocker_verified does not match the raw observer row")
    if not (a_deadlock_pair.dispatch_sequence < blocker_event["sequence"] < b_deadlock_pair.dispatch_sequence):
        _fail("A-to-B blocker proof must precede B's cycle-closing UPDATE")

    cycle_event = _one(
        [event for event in events if event.get("event") == "deadlock_cycle_verified"],
        "deadlock_cycle_verified",
    )
    if any(pair.completion_sequence >= cycle_event.get("sequence", 0) for pair in cycle_polls):
        _fail("deadlock_cycle_verified must follow all reciprocal observer polls")
    cycle_pair = max(
        [pair for pair in cycle_polls if pair.completion_sequence < cycle_event.get("sequence", 0)],
        key=lambda pair: pair.completion_sequence,
        default=None,
    )
    if cycle_pair is None:
        _fail("deadlock_cycle_verified has no preceding raw observer query")
    if cycle_event.get("session") != "O" or cycle_event.get("pid") != observer_pid:
        _fail("deadlock_cycle_verified was not recorded by the observer backend")
    if cycle_event.get("sql") != cycle_pair.sql:
        _fail("deadlock_cycle_verified SQL differs from the preceding observer query")
    if b_deadlock_pair.dispatch_sequence >= cycle_pair.dispatch_sequence:
        _fail("cycle observation must follow B's cycle-closing UPDATE dispatch")
    if any(pair.dispatch_sequence <= b_deadlock_pair.dispatch_sequence for pair in cycle_polls):
        _fail("every reciprocal cycle poll must start after B's cycle-closing UPDATE dispatch")
    cycle_rows: list[list[str | None]] = []
    for poll_number, pair in enumerate(cycle_polls, 1):
        rows = _validate_cycle_poll(
            pair,
            _require_capture(captures, pair),
            a_pid=a_pid,
            b_pid=b_pid,
            sql_a=sql_a,
            sql_b=sql_b,
            harness=harness,
            context=f"reciprocal deadlock cycle poll {poll_number}",
        )
        if pair is cycle_pair:
            cycle_rows = rows
    cycle = harness.validate_deadlock_cycle_activity(
        cycle_rows,
        a_pid=a_pid,
        b_pid=b_pid,
        sql_a=sql_a,
        sql_b=sql_b,
    )
    if dict(_event_details(cycle_event, "deadlock_cycle_verified")) != cycle:
        _fail("deadlock_cycle_verified differs from the two raw reciprocal blocker rows")
    if not (
        b_deadlock_pair.dispatch_sequence < cycle_event["sequence"]
        < a_deadlock_pair.completion_sequence
        and cycle_event["sequence"] < b_deadlock_pair.completion_sequence
    ):
        _fail("both deadlock UPDATE responses must follow the verified reciprocal cycle")

    a_capture = _require_capture(captures, a_deadlock_pair)
    b_capture = _require_capture(captures, b_deadlock_pair)
    victim, expected_rows = harness.classify_deadlock_outcome(a_capture, b_capture)
    survivor = "B" if victim == "A" else "A"
    victim_pair = a_deadlock_pair if victim == "A" else b_deadlock_pair
    survivor_pair = b_deadlock_pair if victim == "A" else a_deadlock_pair
    deadlock_error_fields = harness.require_deadlock_error(
        victim_pair.capture,
        f"deadlock victim {victim}",
        a_pid=a_pid,
        b_pid=b_pid,
    )
    _require_error_severities(deadlock_error_fields, f"deadlock victim {victim}")
    harness.require_command(
        survivor_pair.capture,
        f"deadlock survivor {survivor} blocked UPDATE",
        "UPDATE 1",
        "T",
    )

    deadlock_queries = {"A": [pair for pair in sessions["A"]], "B": [pair for pair in sessions["B"]]}
    expected_a_sql = [BEGIN_SQL, f"SET LOCAL deadlock_timeout = '{harness.DEADLOCK_TIMEOUT_MS}ms'", f"UPDATE {TABLE} SET value = 11 WHERE id = 1", sql_a]
    expected_b_sql = [BEGIN_SQL, f"SET LOCAL deadlock_timeout = '{harness.DEADLOCK_TIMEOUT_MS}ms'", f"UPDATE {TABLE} SET value = 201 WHERE id = 2", sql_b]
    failed_block_sql = FAILED_BLOCK_SQL
    expected_a_sql += [failed_block_sql, "ROLLBACK", failed_block_sql] if victim == "A" else ["COMMIT"]
    expected_b_sql += [failed_block_sql, "ROLLBACK", failed_block_sql] if victim == "B" else ["COMMIT"]
    for name, expected_sql in (("A", expected_a_sql), ("B", expected_b_sql)):
        actual_sql = [pair.sql for pair in deadlock_queries[name] if pair.sql != "SELECT pg_backend_pid()"]
        if actual_sql != expected_sql:
            _fail(f"session {name} query sequence differs from the selected victim branch")

    victim_tail = [pair for pair in sessions[victim] if pair.sql != "SELECT pg_backend_pid()"][-3:]
    if [pair.sql for pair in victim_tail] != [failed_block_sql, "ROLLBACK", failed_block_sql]:
        _fail("victim failed-block, rollback, and baseline-read queries are missing or reordered")
    failed_pair, rollback_pair, recovered_read_pair = victim_tail
    if max(a_deadlock_pair.completion_sequence, b_deadlock_pair.completion_sequence) >= failed_pair.dispatch_sequence:
        _fail("both deadlock UPDATE responses must complete before victim follow-up")
    failed_capture = _require_capture(captures, failed_pair)
    failed_block_error_fields = harness.require_failed_block_error(
        failed_capture,
        f"deadlock victim {victim} failed-block query",
    )
    _require_error_severities(
        failed_block_error_fields,
        f"deadlock victim {victim} failed-block query",
    )
    harness.require_command(rollback_pair.capture, f"victim {victim} rollback", "ROLLBACK", "I")
    harness.require_select(
        recovered_read_pair.capture,
        f"victim {victim} baseline read before survivor commit",
        [["10"]],
        "I",
        ["value"],
    )
    survivor_commit = _one(
        [pair for pair in sessions[survivor] if pair.sql == "COMMIT"],
        f"survivor {survivor} commit",
    )
    harness.require_command(survivor_commit.capture, f"survivor {survivor} commit", "COMMIT", "I")
    if recovered_read_pair.completion_sequence >= survivor_commit.dispatch_sequence:
        _fail("victim baseline read must complete before survivor commit dispatch")

    final_capture = _require_capture(captures, final_pair)
    harness.require_select(final_capture, "final rows after survivor commit", expected_rows, "I", ["id", "value"])
    outcome_event = _one(
        [event for event in events if event.get("event") == "deadlock_outcome_verified"],
        "deadlock_outcome_verified",
    )
    if outcome_event.get("session") != "O" or outcome_event.get("pid") != observer_pid:
        _fail("deadlock_outcome_verified was not recorded by the observer backend")
    if outcome_event.get("sequence", 0) <= final_pair.completion_sequence:
        _fail("deadlock_outcome_verified must follow the raw final-row query")
    stop_events = [event for event in events if event.get("event") == "server_stop_requested"]
    if outcome_event["sequence"] >= min(event["sequence"] for event in stop_events):
        _fail("deadlock_outcome_verified must precede the owned shutdown request")

    expected_outcome_details = {
        "victim": victim,
        "victim_pid": backend_pids[victim],
        "survivor": survivor,
        "survivor_pid": backend_pids[survivor],
        "cycle": cycle,
        "deadlock_error_fields": dict(deadlock_error_fields),
        "deadlock_raw_backend_frames": list(victim_pair.capture["raw_backend_frames"]),
        "failed_block_error_fields": dict(failed_block_error_fields),
        "failed_block_raw_backend_frames": list(failed_capture["raw_backend_frames"]),
        "recovered_rows_before_survivor_commit": [["10"]],
        "final_rows": expected_rows,
    }
    if dict(_event_details(outcome_event, "deadlock_outcome_verified")) != expected_outcome_details:
        _fail("deadlock_outcome_verified summary differs from independently validated query evidence")
    if not (
        cycle_event["sequence"] < victim_pair.completion_sequence
        < failed_pair.dispatch_sequence
        < failed_pair.completion_sequence
        < rollback_pair.dispatch_sequence
        < rollback_pair.completion_sequence
        < recovered_read_pair.dispatch_sequence
        < recovered_read_pair.completion_sequence
        < survivor_commit.dispatch_sequence
        < survivor_commit.completion_sequence
        < final_pair.dispatch_sequence
        < final_pair.completion_sequence
        < outcome_event["sequence"]
    ):
        _fail("deadlock recovery and survivor publication evidence is out of order")

    if any(event.get("event") == "deadlock_cycle_verified" and event is not cycle_event for event in events):
        _fail("trace contains duplicate deadlock cycle evidence")

    def project(operation: str, role: str, pair: reference_trace.QueryPair) -> DeadlockResponseProjection:
        return DeadlockResponseProjection.from_capture(
            operation=operation,
            peer=pair.session,
            role=role,
            sql=pair.sql,
            capture=pair.capture,
            dispatch_sequence=pair.dispatch_sequence,
            completion_sequence=pair.completion_sequence,
        )

    response_projection = (
        project("A1", "a_begin", a_begin),
        project("A2", "a_row1_update", a_first_update),
        project("B1", "b_begin", b_begin),
        project("B2", "b_row2_update", b_first_update),
        project("A3", "deadlock_victim" if victim == "A" else "survivor_update", a_deadlock_pair),
        project("B3", "deadlock_victim" if victim == "B" else "survivor_update", b_deadlock_pair),
        project("victim_failed_block", "victim_failed_block", failed_pair),
        project("victim_rollback", "victim_rollback", rollback_pair),
        project("victim_recovery_read", "victim_recovery_read", recovered_read_pair),
        project("survivor_commit", "survivor_commit", survivor_commit),
        project("final_rows", "final_rows", final_pair),
    )

    return DeadlockReference(
        trace_path=trace_path.resolve(),
        backend_pids=backend_pids,
        victim=victim,
        survivor=survivor,
        cycle=cycle,
        deadlock_error_fields=dict(deadlock_error_fields),
        deadlock_raw_backend_frames=tuple(victim_pair.capture["raw_backend_frames"]),
        failed_block_error_fields=dict(failed_block_error_fields),
        failed_block_raw_backend_frames=tuple(failed_capture["raw_backend_frames"]),
        final_rows=tuple(tuple(row) for row in expected_rows),
        event_count=len(events),
        response_projection=response_projection,
    )


def extract_deadlock_reference(trace_path: Path) -> DeadlockReference:
    """Strictly validate a trace produced by ``pg_multisession --deadlock``.

    The extractor reads only the JSONL trace. It does not trust or require the
    adjacent summary file, and every response is reparsed from its raw backend
    frames before the outcome is accepted.
    """
    if not isinstance(trace_path, Path):
        raise TypeError("trace_path must be a pathlib.Path")
    try:
        return _validate_trace(trace_path)
    except DeadlockReferenceError:
        raise
    except (OSError, reference_trace.ReferenceTraceError) as error:
        raise DeadlockReferenceError(str(error)) from error
    except Exception as error:
        harness = reference_trace._load_reference_harness()
        if isinstance(error, (harness.HarnessError, harness.oracle.OracleError)):
            raise DeadlockReferenceError(str(error)) from error
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, required=True, help="trace.jsonl from check.py --deadlock")
    args = parser.parse_args(argv)
    try:
        report = extract_deadlock_reference(args.trace)
    except DeadlockReferenceError as error:
        print(f"deadlock reference validation failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(report.as_dict(), ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
