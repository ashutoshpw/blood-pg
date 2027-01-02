#!/usr/bin/env python3
"""Validate the separate PostgreSQL 18.6 unique-conflict JSONL reference."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

import reference_trace


TABLE = "bloodpg_multisession.unique_items"
UNCONSTRAINED_TABLE = "bloodpg_multisession.unconstrained_items"
UNIQUE_CONSTRAINT = "unique_items_value_key"
VERIFY_SQL = f"SELECT id, value FROM {TABLE} ORDER BY id"
BEGIN_SQL = "BEGIN ISOLATION LEVEL READ COMMITTED"
RESET_TRUNCATE_SQL = f"TRUNCATE TABLE {TABLE}"
RESET_SEED_SQL = f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 20)"
UNCONSTRAINED_INSERT_SQL = (
    f"INSERT INTO {UNCONSTRAINED_TABLE} (id, value) VALUES (3, 99), (4, 99)"
)
UNCONSTRAINED_VERIFY_SQL = f"SELECT id, value FROM {UNCONSTRAINED_TABLE} ORDER BY id"
CASE_ORDER = (
    ("equal-insert", "commit"),
    ("equal-insert", "rollback"),
    ("conflicting-update", "commit"),
    ("conflicting-update", "rollback"),
)
_TEXT_COLUMNS = (
    ("pid", 25, -1),
    ("application_name", 25, -1),
)
_ROWS_COLUMNS = (("id", 23, 4), ("value", 23, 4))
_ACTIVITY_COLUMNS = (
    ("pid", 25, -1),
    ("state", 25, -1),
    ("coalesce", 25, -1),
    ("coalesce", 25, -1),
    ("query", 25, -1),
    ("pg_blocking_pids", 25, -1),
)
_HOLDER_COLUMNS = (("pid", 25, -1), ("state", 25, -1), ("text", 25, -1))


class UniqueConflictReferenceError(ValueError):
    """The unique-conflict trace is incomplete, inconsistent, or unsupported."""


@dataclass(frozen=True)
class UniqueConflictQueryResult:
    """One validated SQL request and its complete raw-derived response capture."""

    case: str | None
    role: str
    session: str
    pid: int
    sql: str
    dispatch_sequence: int
    completion_sequence: int
    _capture_json: str

    @property
    def capture(self) -> dict[str, object]:
        """Return a fresh JSON-compatible copy, including raw frame hex."""

        value = json.loads(self._capture_json)
        if not isinstance(value, dict):
            raise UniqueConflictReferenceError("validated response projection is not an object")
        return value

    def as_dict(self) -> dict[str, object]:
        return {
            "case": self.case,
            "role": self.role,
            "session": self.session,
            "pid": self.pid,
            "sql": self.sql,
            "dispatch_sequence": self.dispatch_sequence,
            "completion_sequence": self.completion_sequence,
            "capture": self.capture,
        }


@dataclass(frozen=True)
class UniqueConflictCase:
    """One fixed holder-release schedule and its independently checked outcome."""

    operation: str
    holder_release: str
    final_rows: tuple[tuple[str, str], ...]
    query_roles: tuple[str, ...]
    blocker_details_json: str
    outcome_details_json: str

    @property
    def key(self) -> str:
        return f"{self.operation}.{self.holder_release}"

    @property
    def blocker_details(self) -> dict[str, object]:
        value = json.loads(self.blocker_details_json)
        if not isinstance(value, dict):
            raise UniqueConflictReferenceError("validated blocker projection is not an object")
        return value

    @property
    def outcome_details(self) -> dict[str, object]:
        value = json.loads(self.outcome_details_json)
        if not isinstance(value, dict):
            raise UniqueConflictReferenceError("validated outcome projection is not an object")
        return value

    def as_dict(self) -> dict[str, object]:
        return {
            "operation": self.operation,
            "holder_release": self.holder_release,
            "final_rows": [list(row) for row in self.final_rows],
            "query_roles": list(self.query_roles),
            "blocker_details": self.blocker_details,
            "outcome_details": self.outcome_details,
        }


@dataclass(frozen=True)
class UniqueConflictReference:
    """Verified PostgreSQL observations, preserving each query and response."""

    trace_path: Path
    backend_pids: Mapping[str, int]
    event_count: int
    query_results: tuple[UniqueConflictQueryResult, ...]
    cases: tuple[UniqueConflictCase, ...]
    unconstrained_duplicate_rows: tuple[tuple[str, str], ...]

    def queries_for_case(self, operation: str, holder_release: str) -> tuple[UniqueConflictQueryResult, ...]:
        """Return all raw-derived SQL results belonging to one named case."""

        key = f"{operation}.{holder_release}"
        return tuple(result for result in self.query_results if result.case == key)

    def as_dict(self) -> dict[str, object]:
        """Return the bounded evidence record without removing PostgreSQL fields."""

        return {
            "format_version": 1,
            "oracle": "PostgreSQL 18.6",
            "trace": str(self.trace_path),
            "event_count": self.event_count,
            "backend_pids": dict(self.backend_pids),
            "unique_constraint": UNIQUE_CONSTRAINT,
            "unconstrained_duplicate_rows": [list(row) for row in self.unconstrained_duplicate_rows],
            "case_count": len(self.cases),
            "cases": [case.as_dict() for case in self.cases],
            "query_result_count": len(self.query_results),
            "query_results": [result.as_dict() for result in self.query_results],
        }


def _fail(message: str) -> None:
    raise UniqueConflictReferenceError(message)


def _one(items: Sequence[Any], context: str) -> Any:
    if len(items) != 1:
        _fail(f"{context}: expected exactly one record, found {len(items)}")
    return items[0]


def _details(event: Mapping[str, object], context: str) -> Mapping[str, object]:
    value = event.get("details")
    if not isinstance(value, Mapping):
        _fail(f"{context}: details are missing or malformed")
    return value


def _activity_sql(waiter_pid: int) -> str:
    return (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {waiter_pid}"
    )


def _holder_open_sql(holder_pid: int) -> str:
    return (
        "SELECT pid::text, state, (xact_start IS NOT NULL)::text "
        f"FROM pg_stat_activity WHERE pid = {holder_pid}"
    )


def _operation_sql(operation: str) -> tuple[str, str, str]:
    if operation == "equal-insert":
        return (
            f"INSERT INTO {TABLE} (id, value) VALUES (3, 99)",
            f"INSERT INTO {TABLE} (id, value) VALUES (4, 99)",
            "INSERT 0 1",
        )
    if operation == "conflicting-update":
        return (
            f"UPDATE {TABLE} SET value = 99 WHERE id = 1",
            f"UPDATE {TABLE} SET value = 99 WHERE id = 2",
            "UPDATE 1",
        )
    _fail(f"unknown unique-conflict operation {operation!r}")
    raise AssertionError("unreachable")


def _expected_rows(operation: str, release: str) -> list[list[str]]:
    if operation == "equal-insert" and release == "commit":
        return [["1", "10"], ["2", "20"], ["3", "99"]]
    if operation == "equal-insert" and release == "rollback":
        return [["1", "10"], ["2", "20"], ["4", "99"]]
    if operation == "conflicting-update" and release == "commit":
        return [["1", "99"], ["2", "20"]]
    if operation == "conflicting-update" and release == "rollback":
        return [["1", "10"], ["2", "99"]]
    _fail(f"unknown unique-conflict case {(operation, release)!r}")
    raise AssertionError("unreachable")


def _raw_capture(pair: reference_trace.QueryPair, oracle: Any) -> dict[str, object]:
    capture = pair.capture
    if not isinstance(capture, Mapping):
        _fail(f"{pair.session} query {pair.sql!r}: response capture is not an object")
    frames = capture.get("raw_backend_frames")
    if not isinstance(frames, list) or not frames or any(not isinstance(frame, str) for frame in frames):
        _fail(f"{pair.session} query {pair.sql!r}: raw backend frames are missing or malformed")
    try:
        parsed = oracle.parse_simple_query_response(oracle.decode_backend_frames(frames))
    except oracle.OracleError as error:
        raise UniqueConflictReferenceError(
            f"{pair.session} query {pair.sql!r}: raw backend frames are invalid: {error}"
        ) from error
    if parsed != dict(capture):
        _fail(f"{pair.session} query {pair.sql!r}: parsed capture differs from raw backend frames")
    return parsed


def _require_monotonic(events: Sequence[Mapping[str, object]]) -> None:
    previous = 0
    for event in events:
        value = event.get("monotonic_ns")
        if type(value) is not int or value <= 0 or value < previous:
            _fail("trace monotonic_ns values must be positive and nondecreasing")
        previous = value


def _validate_identity_order(
    events: Sequence[Mapping[str, object]],
    pairs: Sequence[reference_trace.QueryPair],
    backend_pids: Mapping[str, int],
) -> tuple[reference_trace.QueryPair, ...]:
    identity_events = [event for event in events if event.get("event") == "backend_identity"]
    if [event.get("session") for event in identity_events] != ["O", "A", "B"]:
        _fail("backend identity records must follow observer O, holder A, waiter B")
    identity_pairs: list[reference_trace.QueryPair] = []
    previous_sequence = events[1]["sequence"]
    for session, event in zip(("O", "A", "B"), identity_events, strict=True):
        pair = _one(
            [pair for pair in pairs if pair.session == session and pair.sql == "SELECT pg_backend_pid()"],
            f"{session} backend PID query",
        )
        if not (previous_sequence < pair.dispatch_sequence < pair.completion_sequence < event["sequence"]):
            _fail(f"{session} identity query/result/record order is invalid")
        if event.get("pid") != backend_pids[session]:
            _fail(f"{session} backend_identity PID differs from its raw PID query")
        identity_pairs.append(pair)
        previous_sequence = event["sequence"]
    return tuple(identity_pairs)


def _expect_event_actor(
    event: Mapping[str, object], *, session: str, pid: int, context: str
) -> None:
    if event.get("session") != session or event.get("pid") != pid:
        _fail(f"{context}: event was not recorded by {session} PID {pid}")


def _validate_trace(trace_path: Path) -> UniqueConflictReference:
    try:
        events = reference_trace.read_trace_events(trace_path)
    except reference_trace.ReferenceTraceError as error:
        raise UniqueConflictReferenceError(str(error)) from error
    _require_monotonic(events)

    allowed_events = {
        "server_process_spawned",
        "server_ready",
        "query_sent",
        "query_result",
        "backend_identity",
        "unconstrained_duplicate_control_verified",
        "blocker_verified",
        "unique_conflict_case_verified",
        "server_stop_requested",
        "server_stopped_verified",
        "cleanup_complete",
    }
    unexpected = sorted({str(event.get("event")) for event in events if event.get("event") not in allowed_events})
    if unexpected:
        _fail(f"trace contains unsupported event kinds: {unexpected!r}")
    if len(events) < 2:
        _fail("trace must contain server_process_spawned and server_ready events")
    if events[0].get("event") != "server_process_spawned" or events[1].get("event") != "server_ready":
        _fail("trace must begin with server_process_spawned and server_ready")

    harness = reference_trace._load_reference_harness()
    try:
        pairs = reference_trace.pair_query_events(events)
        backend_pids = reference_trace._backend_pids(events, pairs)
        reference_trace._validate_lifecycle(events, pairs, backend_pids)
    except reference_trace.ReferenceTraceError as error:
        raise UniqueConflictReferenceError(str(error)) from error
    if not pairs:
        _fail("trace contains no query/result evidence")
    raw_captures = {pair.dispatch_sequence: _raw_capture(pair, harness.oracle) for pair in pairs}

    identity_pairs = _validate_identity_order(events, pairs, backend_pids)
    observer_pid = backend_pids["O"]
    holder_pid = backend_pids["A"]
    waiter_pid = backend_pids["B"]
    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({observer_pid}, {holder_pid}, {waiter_pid}) ORDER BY pid"
    )
    reset_truncates = [pair for pair in pairs if pair.sql == RESET_TRUNCATE_SQL]
    if len(reset_truncates) != len(CASE_ORDER):
        _fail(f"expected four unique fixture resets, found {len(reset_truncates)}")
    first_reset = min(reset_truncates, key=lambda pair: pair.dispatch_sequence)
    setup_o = [
        pair for pair in pairs if pair.session == "O" and pair.dispatch_sequence < first_reset.dispatch_sequence
    ]
    expected_o_sql = (
        "SELECT pg_backend_pid()",
        identity_sql,
        "SHOW server_version",
        "SHOW server_version_num",
        "CREATE SCHEMA bloodpg_multisession",
        "CREATE TABLE bloodpg_multisession.items (id int4 PRIMARY KEY, value int4 NOT NULL)",
        "INSERT INTO bloodpg_multisession.items (id, value) VALUES (1, 10), (2, 200)",
        "SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
        "CREATE TABLE bloodpg_multisession.unique_items (id int4 PRIMARY KEY, value int4 NOT NULL, "
        f"CONSTRAINT {UNIQUE_CONSTRAINT} UNIQUE (value))",
        "CREATE TABLE bloodpg_multisession.unconstrained_items (id int4 PRIMARY KEY, value int4 NOT NULL)",
        UNCONSTRAINED_INSERT_SQL,
        UNCONSTRAINED_VERIFY_SQL,
    )
    if tuple(pair.sql for pair in setup_o) != expected_o_sql:
        _fail("observer setup queries differ from the exact private unique-conflict fixture")
    setup_a = [pair for pair in pairs if pair.session == "A" and pair.dispatch_sequence < first_reset.dispatch_sequence]
    setup_b = [pair for pair in pairs if pair.session == "B" and pair.dispatch_sequence < first_reset.dispatch_sequence]
    if tuple(pair.sql for pair in setup_a) != ("SELECT pg_backend_pid()",):
        _fail("holder A setup must contain only its backend identity query")
    if tuple(pair.sql for pair in setup_b) != ("SELECT pg_backend_pid()",):
        _fail("waiter B setup must contain only its backend identity query")
    for pair in (*setup_o, *setup_a, *setup_b):
        if pair.completion_sequence >= first_reset.dispatch_sequence:
            _fail("fixture setup query overlaps the first case reset")

    crosscheck = setup_o[1]
    identity_rows = [
        [str(backend_pids[session]), f"bloodpg-m4-{session}"]
        for session in sorted(backend_pids, key=lambda name: str(backend_pids[name]))
    ]
    try:
        observed_identities = reference_trace._require_support_select(
            raw_captures[crosscheck.dispatch_sequence],
            "observer backend identity cross-check",
            _TEXT_COLUMNS,
            expected_rows=3,
        )
        if observed_identities != identity_rows:
            _fail("observer identity query did not verify the exact O/A/B backend names")
        harness.require_show(raw_captures[setup_o[2].dispatch_sequence], "server version", [["18.6"]], "server_version")
        harness.require_show(
            raw_captures[setup_o[3].dispatch_sequence],
            "server version number",
            [["180006"]],
            "server_version_num",
        )
        harness.require_command(raw_captures[setup_o[4].dispatch_sequence], "create schema", "CREATE SCHEMA", "I")
        harness.require_command(raw_captures[setup_o[5].dispatch_sequence], "create base table", "CREATE TABLE", "I")
        harness.require_command(raw_captures[setup_o[6].dispatch_sequence], "seed base rows", "INSERT 0 2", "I")
        initial_rows = reference_trace._require_support_select(
            raw_captures[setup_o[7].dispatch_sequence], "initial base rows", _ROWS_COLUMNS, expected_rows=2
        )
        if initial_rows != [["1", "10"], ["2", "200"]]:
            _fail("initial base table rows differ from the fixed two-row fixture")
        harness.require_command(raw_captures[setup_o[8].dispatch_sequence], "create unique relation", "CREATE TABLE", "I")
        harness.require_command(
            raw_captures[setup_o[9].dispatch_sequence], "create unconstrained relation", "CREATE TABLE", "I"
        )
        harness.require_command(
            raw_captures[setup_o[10].dispatch_sequence], "unconstrained duplicate insert", "INSERT 0 2", "I"
        )
        duplicate_rows = reference_trace._require_support_select(
            raw_captures[setup_o[11].dispatch_sequence],
            "unconstrained duplicate control rows",
            _ROWS_COLUMNS,
            expected_rows=2,
        )
        if duplicate_rows != [["3", "99"], ["4", "99"]]:
            _fail("unconstrained control did not retain both duplicate value rows")
    except harness.HarnessError as error:
        raise UniqueConflictReferenceError(str(error)) from error

    control_event = _one(
        [event for event in events if event.get("event") == "unconstrained_duplicate_control_verified"],
        "unconstrained duplicate control",
    )
    control_pair = setup_o[11]
    control_insert = setup_o[10]
    _expect_event_actor(control_event, session="O", pid=observer_pid, context="unconstrained duplicate control")
    expected_control_details = {
        "command": raw_captures[control_insert.dispatch_sequence]["command"],
        "rows": duplicate_rows,
        "value": "99",
    }
    if (
        control_event.get("sql") != UNCONSTRAINED_VERIFY_SQL
        or control_event.get("response") != raw_captures[control_pair.dispatch_sequence]
        or dict(_details(control_event, "unconstrained duplicate control")) != expected_control_details
        or control_pair.completion_sequence >= control_event["sequence"]
        or control_event["sequence"] >= first_reset.dispatch_sequence
    ):
        _fail("unconstrained duplicate-control event differs from its raw query evidence")

    case_events = [event for event in events if event.get("event") == "unique_conflict_case_verified"]
    blocker_events = [event for event in events if event.get("event") == "blocker_verified"]
    if len(case_events) != len(CASE_ORDER):
        _fail(f"expected four unique_conflict_case_verified records, found {len(case_events)}")
    if len(blocker_events) != len(CASE_ORDER):
        _fail(f"expected four blocker_verified records, found {len(blocker_events)}")

    role_by_dispatch: dict[int, tuple[str | None, str]] = {}
    for session, setup_pairs in (("O", setup_o), ("A", setup_a), ("B", setup_b)):
        roles = (
            (
                "observer_backend_pid",
                "identity_crosscheck",
                "server_version",
                "server_version_num",
                "create_schema",
                "create_base_table",
                "seed_base_rows",
                "verify_base_rows",
                "create_unique_table",
                "create_unconstrained_table",
                "unconstrained_duplicate_insert",
                "unconstrained_duplicate_rows",
            )
            if session == "O"
            else (f"session_{session.lower()}_backend_pid",)
        )
        for pair, role in zip(setup_pairs, roles, strict=True):
            role_by_dispatch[pair.dispatch_sequence] = (None, f"setup.{role}")

    reference_cases: list[UniqueConflictCase] = []
    previous_boundary = control_event["sequence"]
    for index, (operation, release) in enumerate(CASE_ORDER):
        event = case_events[index]
        blocker_event = blocker_events[index]
        case_key = f"{operation}.{release}"
        expected_holder_sql, expected_waiter_sql, write_tag = _operation_sql(operation)
        release_sql = "COMMIT" if release == "commit" else "ROLLBACK"
        case_pairs = [
            pair
            for pair in pairs
            if previous_boundary < pair.dispatch_sequence < event.get("sequence", 0)
        ]
        if any(pair.dispatch_sequence in role_by_dispatch for pair in case_pairs):
            _fail(f"{case_key}: a query was already assigned to an earlier schedule")
        if any(pair.completion_sequence >= event.get("sequence", 0) for pair in case_pairs):
            _fail(f"{case_key}: a query result completes after its outcome event")
        o_pairs = [pair for pair in case_pairs if pair.session == "O"]
        a_pairs = [pair for pair in case_pairs if pair.session == "A"]
        b_pairs = [pair for pair in case_pairs if pair.session == "B"]
        if len(o_pairs) < 6 or tuple(pair.sql for pair in o_pairs[:3]) != (
            RESET_TRUNCATE_SQL,
            RESET_SEED_SQL,
            VERIFY_SQL,
        ):
            _fail(f"{case_key}: exact observer reset and baseline query sequence is missing")
        expected_tail_sql = (_holder_open_sql(holder_pid), VERIFY_SQL)
        if tuple(pair.sql for pair in o_pairs[-2:]) != expected_tail_sql:
            _fail(f"{case_key}: holder-open and final-row query sequence is invalid")
        poll_pairs = o_pairs[3:-2]
        if not poll_pairs or any(pair.sql != _activity_sql(waiter_pid) for pair in poll_pairs):
            _fail(f"{case_key}: observer blocker polling SQL is missing or unexpected")
        if tuple(pair.sql for pair in a_pairs) != (BEGIN_SQL, expected_holder_sql, release_sql):
            _fail(f"{case_key}: holder A SQL sequence differs from the exact schedule")
        b_suffix = (VERIFY_SQL, "ROLLBACK") if release == "commit" else ("COMMIT",)
        if tuple(pair.sql for pair in b_pairs) != (BEGIN_SQL, expected_waiter_sql, *b_suffix):
            _fail(f"{case_key}: waiter B SQL sequence differs from the exact schedule")

        reset_truncate, reset_seed, reset_rows = o_pairs[:3]
        try:
            harness.require_command(
                raw_captures[reset_truncate.dispatch_sequence], f"{case_key} reset truncate", "TRUNCATE TABLE", "I"
            )
            harness.require_command(
                raw_captures[reset_seed.dispatch_sequence], f"{case_key} reset seed", "INSERT 0 2", "I"
            )
            reset_capture_rows = reference_trace._require_support_select(
                raw_captures[reset_rows.dispatch_sequence], f"{case_key} reset baseline", _ROWS_COLUMNS, expected_rows=2
            )
            if reset_capture_rows != [["1", "10"], ["2", "20"]]:
                _fail(f"{case_key}: reset rows differ from the exact unique fixture")

            a_begin, holder_write, holder_release = a_pairs
            b_begin, waiter_write = b_pairs[:2]
            harness.require_command(raw_captures[a_begin.dispatch_sequence], f"{case_key} A begin", "BEGIN", "T")
            harness.require_command(
                raw_captures[holder_write.dispatch_sequence],
                f"{case_key} A holder write",
                write_tag,
                "T",
            )
            harness.require_command(raw_captures[b_begin.dispatch_sequence], f"{case_key} B begin", "BEGIN", "T")
            if not (
                reset_rows.completion_sequence
                < a_begin.dispatch_sequence
                < a_begin.completion_sequence
                < holder_write.dispatch_sequence
                < holder_write.completion_sequence
                < b_begin.dispatch_sequence
                < b_begin.completion_sequence
                < waiter_write.dispatch_sequence
            ):
                _fail(f"{case_key}: reset and holder/waiter transaction setup are out of order")

            expected_blocker_details = {
                "sample_name": f"{operation}_{release}_before_holder_release",
                "holder_pid": holder_pid,
                "waiter_pid": waiter_pid,
                "blockers": [holder_pid],
                "wait_event": "transactionid",
                "query": expected_waiter_sql,
            }
            _expect_event_actor(blocker_event, session="O", pid=observer_pid, context=f"{case_key} blocker")
            if not (
                waiter_write.dispatch_sequence < blocker_event.get("sequence", 0)
                < holder_release.dispatch_sequence
            ):
                _fail(f"{case_key}: blocker proof must precede the holder release dispatch")
            if dict(_details(blocker_event, f"{case_key} blocker")) != expected_blocker_details:
                _fail(f"{case_key}: blocker event does not name the exact waiter and direct holder")
            last_poll = poll_pairs[-1]
            if last_poll.completion_sequence >= blocker_event["sequence"]:
                _fail(f"{case_key}: blocker event precedes its final raw observer poll")
            for poll_index, poll in enumerate(poll_pairs, 1):
                if not (waiter_write.dispatch_sequence < poll.dispatch_sequence < poll.completion_sequence):
                    _fail(f"{case_key}: blocker poll {poll_index} is outside the pending waiter interval")
                if poll.completion_sequence >= blocker_event["sequence"]:
                    _fail(f"{case_key}: blocker poll {poll_index} completed after blocker proof")
                row = reference_trace._require_support_select(
                    raw_captures[poll.dispatch_sequence],
                    f"{case_key} blocker poll {poll_index}",
                    _ACTIVITY_COLUMNS,
                )[0]
                blockers = harness.parse_blocker_ids(row[5] or "")
                if poll is last_poll:
                    harness.validate_blocked_activity(
                        row,
                        holder_pid=holder_pid,
                        waiter_pid=waiter_pid,
                        expected_sql=expected_waiter_sql,
                    )
                    if row[3] != expected_blocker_details["wait_event"]:
                        _fail(f"{case_key}: final blocker poll wait event differs from blocker proof")
                elif row[0] != str(waiter_pid) or blockers not in (set(), {holder_pid}) or not (
                    (row[1] == "active" and row[4] == expected_waiter_sql and row[2] in {"", "Lock"})
                    or (
                        row[1] == "idle in transaction"
                        and row[2] == "Client"
                        and row[3] == "ClientRead"
                        and row[4] == BEGIN_SQL
                        and not blockers
                    )
                ):
                    _fail(f"{case_key}: preliminary blocker poll is not a valid waiter state")
            if (
                blocker_event.get("sql") != last_poll.sql
                or blocker_event.get("response") != raw_captures[last_poll.dispatch_sequence]
            ):
                _fail(f"{case_key}: blocker event envelope differs from the final raw observer poll")

            holder_open = o_pairs[-2]
            holder_open_rows = reference_trace._require_support_select(
                raw_captures[holder_open.dispatch_sequence],
                f"{case_key} holder remains open",
                _HOLDER_COLUMNS,
            )
            if holder_open_rows != [[str(holder_pid), "idle in transaction", "true"]]:
                _fail(f"{case_key}: observer did not prove the holder remained open before release")
            if not (
                blocker_event["sequence"]
                < holder_open.dispatch_sequence
                < holder_open.completion_sequence
                < holder_release.dispatch_sequence
            ):
                _fail(f"{case_key}: open-holder proof does not precede the release dispatch")
            harness.require_command(
                raw_captures[holder_release.dispatch_sequence],
                f"{case_key} A release",
                release_sql,
                "I",
            )

            expected_final_rows = _expected_rows(operation, release)
            final_pair = o_pairs[-1]
            final_rows = reference_trace._require_support_select(
                raw_captures[final_pair.dispatch_sequence],
                f"{case_key} final rows",
                _ROWS_COLUMNS,
                expected_rows=len(expected_final_rows),
            )
            if final_rows != expected_final_rows:
                _fail(f"{case_key}: final rows {final_rows!r}, expected {expected_final_rows!r}")

            waiter_capture = raw_captures[waiter_write.dispatch_sequence]
            if release == "commit":
                unique_error = harness.require_unique_violation(waiter_capture, f"{case_key} waiter conflict")
                failed_block, recovery = b_pairs[2:]
                failed_capture = raw_captures[failed_block.dispatch_sequence]
                failed_error = harness.require_failed_block_error(failed_capture, f"{case_key} failed block")
                if failed_error.get("severity_nonlocalized") != "ERROR":
                    _fail(f"{case_key}: failed-block nonlocalized severity is not ERROR")
                harness.require_command(
                    raw_captures[recovery.dispatch_sequence], f"{case_key} waiter rollback", "ROLLBACK", "I"
                )
                outcome_details = {
                    "operation": operation,
                    "holder_release": release,
                    "holder_command": raw_captures[holder_release.dispatch_sequence]["command"],
                    "holder_ready_status": raw_captures[holder_release.dispatch_sequence]["protocol"]["ready_status"],
                    "waiter_sqlstate": unique_error["sqlstate"],
                    "waiter_ready_status": waiter_capture["protocol"]["ready_status"],
                    "constraint_name": unique_error["constraint_name"],
                    "failed_block_sqlstate": failed_error["sqlstate"],
                    "failed_block_ready_status": failed_capture["protocol"]["ready_status"],
                    "recovery_command": raw_captures[recovery.dispatch_sequence]["command"],
                    "recovery_ready_status": raw_captures[recovery.dispatch_sequence]["protocol"]["ready_status"],
                    "final_rows": final_rows,
                }
                if not (
                    holder_release.dispatch_sequence < holder_release.completion_sequence
                    and waiter_write.dispatch_sequence < waiter_write.completion_sequence
                    and holder_release.dispatch_sequence < waiter_write.completion_sequence
                    and holder_release.completion_sequence < failed_block.dispatch_sequence
                    < failed_block.completion_sequence < recovery.dispatch_sequence
                    < recovery.completion_sequence
                ):
                    _fail(f"{case_key}: commit conflict and failed-block recovery order is invalid")
                b_transaction_end_sequence = recovery.completion_sequence
                role_by_dispatch.update(
                    {
                        a_begin.dispatch_sequence: (case_key, f"{case_key}.a_begin"),
                        holder_write.dispatch_sequence: (case_key, f"{case_key}.a_holder_write"),
                        b_begin.dispatch_sequence: (case_key, f"{case_key}.b_begin"),
                        waiter_write.dispatch_sequence: (case_key, f"{case_key}.b_waiter_write"),
                        holder_open.dispatch_sequence: (case_key, f"{case_key}.holder_open"),
                        holder_release.dispatch_sequence: (case_key, f"{case_key}.a_release"),
                        failed_block.dispatch_sequence: (case_key, f"{case_key}.b_failed_block"),
                        recovery.dispatch_sequence: (case_key, f"{case_key}.b_recovery_rollback"),
                        final_pair.dispatch_sequence: (case_key, f"{case_key}.final_rows"),
                    }
                )
            else:
                harness.require_command(waiter_capture, f"{case_key} waiter after rollback", write_tag, "T")
                waiter_commit = b_pairs[2]
                harness.require_command(
                    raw_captures[waiter_commit.dispatch_sequence],
                    f"{case_key} waiter commit",
                    "COMMIT",
                    "I",
                )
                outcome_details = {
                    "operation": operation,
                    "holder_release": release,
                    "holder_command": raw_captures[holder_release.dispatch_sequence]["command"],
                    "holder_ready_status": raw_captures[holder_release.dispatch_sequence]["protocol"]["ready_status"],
                    "waiter_command": waiter_capture["command"],
                    "waiter_ready_status": waiter_capture["protocol"]["ready_status"],
                    "waiter_commit_command": raw_captures[waiter_commit.dispatch_sequence]["command"],
                    "waiter_commit_ready_status": raw_captures[waiter_commit.dispatch_sequence]["protocol"]["ready_status"],
                    "final_rows": final_rows,
                }
                if not (
                    holder_release.dispatch_sequence < holder_release.completion_sequence
                    and waiter_write.dispatch_sequence < waiter_write.completion_sequence
                    and holder_release.dispatch_sequence < waiter_write.completion_sequence
                    and waiter_write.completion_sequence < waiter_commit.dispatch_sequence
                    and holder_release.completion_sequence < waiter_commit.dispatch_sequence
                    < waiter_commit.completion_sequence
                ):
                    _fail(f"{case_key}: rollback release and waiter commit order is invalid")
                b_transaction_end_sequence = waiter_commit.completion_sequence
                role_by_dispatch.update(
                    {
                        a_begin.dispatch_sequence: (case_key, f"{case_key}.a_begin"),
                        holder_write.dispatch_sequence: (case_key, f"{case_key}.a_holder_write"),
                        b_begin.dispatch_sequence: (case_key, f"{case_key}.b_begin"),
                        waiter_write.dispatch_sequence: (case_key, f"{case_key}.b_waiter_write"),
                        holder_open.dispatch_sequence: (case_key, f"{case_key}.holder_open"),
                        holder_release.dispatch_sequence: (case_key, f"{case_key}.a_release"),
                        waiter_commit.dispatch_sequence: (case_key, f"{case_key}.b_commit"),
                        final_pair.dispatch_sequence: (case_key, f"{case_key}.final_rows"),
                    }
                )
            if final_pair.dispatch_sequence <= max(
                holder_release.completion_sequence,
                b_transaction_end_sequence,
            ):
                _fail(
                    f"{case_key}: final-row SELECT must be dispatched after A release and B transaction end"
                )
            for poll_index, poll in enumerate(poll_pairs, 1):
                role_by_dispatch[poll.dispatch_sequence] = (case_key, f"{case_key}.blocker_poll_{poll_index}")

            if final_pair.completion_sequence >= event.get("sequence", 0):
                _fail(f"{case_key}: final-row event precedes the raw final SELECT")
            _expect_event_actor(event, session="O", pid=observer_pid, context=f"{case_key} outcome")
            if event.get("sql") != expected_waiter_sql or dict(_details(event, f"{case_key} outcome")) != outcome_details:
                _fail(f"{case_key}: outcome event differs from independently validated raw responses")
        except harness.HarnessError as error:
            raise UniqueConflictReferenceError(str(error)) from error

        for pair in case_pairs:
            if pair.dispatch_sequence not in role_by_dispatch:
                # The three reset queries are evidence too and remain addressable.
                reset_role = {
                    reset_truncate.dispatch_sequence: "reset_truncate",
                    reset_seed.dispatch_sequence: "reset_seed",
                    reset_rows.dispatch_sequence: "reset_baseline",
                }.get(pair.dispatch_sequence)
                if reset_role is not None:
                    role_by_dispatch[pair.dispatch_sequence] = (case_key, f"{case_key}.{reset_role}")
                else:
                    _fail(f"{case_key}: unclassified query at sequence {pair.dispatch_sequence}")

        reference_cases.append(
            UniqueConflictCase(
                operation=operation,
                holder_release=release,
                final_rows=tuple(tuple(row) for row in expected_final_rows),
                query_roles=tuple(role_by_dispatch[pair.dispatch_sequence][1] for pair in case_pairs),
                blocker_details_json=json.dumps(expected_blocker_details, sort_keys=True),
                outcome_details_json=json.dumps(outcome_details, sort_keys=True),
            )
        )

        previous_boundary = event["sequence"]

    if len(role_by_dispatch) != len(pairs) or {pair.dispatch_sequence for pair in pairs} != set(role_by_dispatch):
        _fail("one or more query results were not assigned to the exact setup and four case schedules")
    if [
        (case.operation, case.holder_release) for case in reference_cases
    ] != list(CASE_ORDER):
        _fail("unique-conflict cases are not in the exact four-case order")

    projections: list[UniqueConflictQueryResult] = []
    for pair in pairs:
        case_key, role = role_by_dispatch[pair.dispatch_sequence]
        pid = pair.pid if pair.pid is not None else backend_pids[pair.session]
        projections.append(
            UniqueConflictQueryResult(
                case=case_key,
                role=role,
                session=pair.session,
                pid=pid,
                sql=pair.sql,
                dispatch_sequence=pair.dispatch_sequence,
                completion_sequence=pair.completion_sequence,
                _capture_json=json.dumps(
                    raw_captures[pair.dispatch_sequence],
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            )
        )
    return UniqueConflictReference(
        trace_path=trace_path.resolve(),
        backend_pids=dict(backend_pids),
        event_count=len(events),
        query_results=tuple(projections),
        cases=tuple(reference_cases),
        unconstrained_duplicate_rows=tuple(tuple(row) for row in duplicate_rows),
    )


def extract_unique_conflict_reference(trace_path: Path) -> UniqueConflictReference:
    """Validate only the JSONL trace; adjacent summary files are not inputs."""

    if not isinstance(trace_path, Path):
        raise TypeError("trace_path must be a pathlib.Path")
    try:
        return _validate_trace(trace_path)
    except UniqueConflictReferenceError:
        raise
    except (OSError, reference_trace.ReferenceTraceError) as error:
        raise UniqueConflictReferenceError(str(error)) from error
    except Exception as error:
        harness = reference_trace._load_reference_harness()
        if isinstance(error, (harness.HarnessError, harness.oracle.OracleError)):
            raise UniqueConflictReferenceError(str(error)) from error
        raise


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--trace",
        type=Path,
        required=True,
        help="unique-conflicts-trace.jsonl from check.py --unique-conflicts",
    )
    args = parser.parse_args(argv)
    try:
        report = extract_unique_conflict_reference(args.trace)
    except UniqueConflictReferenceError as error:
        print(f"unique-conflict reference validation failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(report.as_dict(), ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
