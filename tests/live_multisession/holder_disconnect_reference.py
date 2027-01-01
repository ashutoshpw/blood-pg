#!/usr/bin/env python3
"""Validate PostgreSQL 18.6 holder-disconnect traces without a candidate run."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import sys
from typing import Any, Literal, Mapping, Sequence

import reference_trace


TABLE = "bloodpg_multisession.items"
VERIFY_SQL = f"SELECT id, value FROM {TABLE} ORDER BY id"
BEGIN_SQL = "BEGIN ISOLATION LEVEL READ COMMITTED"
RESET_SQL = (
    f"UPDATE {TABLE} SET value = 10 WHERE id = 1",
    f"UPDATE {TABLE} SET value = 200 WHERE id = 2",
)
HOLDER_UPDATE_SQL = f"UPDATE {TABLE} SET value = 11 WHERE id = 1"
WAITER_UPDATE_SQL = f"UPDATE {TABLE} SET value = 20 WHERE id = 1 AND value = 10"
WAIT_SAMPLE_NAMES = (
    "before_disconnect_1",
    "negative_control_holder_still_connected",
)
EXPECTED_INITIAL_ROWS = (("1", "10"), ("2", "200"))
EXPECTED_PRECOMMIT_ROWS = (("1", "10"), ("2", "200"))
EXPECTED_FINAL_ROWS = (("1", "20"), ("2", "200"))
_ACTIVITY_COLUMNS = (
    ("pid", 25, -1),
    ("state", 25, -1),
    ("coalesce", 25, -1),
    ("coalesce", 25, -1),
    ("query", 25, -1),
    ("pg_blocking_pids", 25, -1),
)
_PID_TEXT_COLUMNS = (("pid", 25, -1),)


class HolderDisconnectReferenceError(ValueError):
    """The PostgreSQL holder-disconnect trace is incomplete or inconsistent."""


@dataclass(frozen=True)
class HolderDisconnectWaitSample:
    """One named lock proof plus every observer poll that led to it."""

    name: str
    event: Mapping[str, object]
    polls: tuple[reference_trace.QueryPair, ...]

    def as_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "event": dict(self.event),
            "polls": [_pair_as_dict(pair) for pair in self.polls],
        }


@dataclass(frozen=True)
class HolderDisconnectReference:
    """Validated trace evidence, retaining the actual response captures."""

    trace_path: Path
    expected_method: str
    backend_pids: Mapping[str, int]
    server_version: str
    server_version_num: str
    query_pairs: tuple[reference_trace.QueryPair, ...]
    reset_pairs: tuple[reference_trace.QueryPair, ...]
    wait_samples: tuple[HolderDisconnectWaitSample, ...]
    disconnect_intent: Mapping[str, object]
    disconnect_complete: Mapping[str, object]
    backend_absence_polls: tuple[reference_trace.QueryPair, ...]
    backend_absent_event: Mapping[str, object]
    waiter_update: reference_trace.QueryPair
    precommit_baseline: reference_trace.QueryPair
    waiter_commit: reference_trace.QueryPair
    final_rows: reference_trace.QueryPair
    cleanup_events: tuple[Mapping[str, object], ...]
    event_count: int

    def as_dict(self) -> dict[str, object]:
        """Return the validated evidence without replacing captured outcomes."""

        return {
            "format_version": 1,
            "oracle": "PostgreSQL 18.6",
            "trace": str(self.trace_path),
            "expected_method": self.expected_method,
            "backend_pids": dict(self.backend_pids),
            "server_version": self.server_version,
            "server_version_num": self.server_version_num,
            "event_count": self.event_count,
            "query_pair_count": len(self.query_pairs),
            "query_pairs": [_pair_as_dict(pair) for pair in self.query_pairs],
            "reset_queries": [_pair_as_dict(pair) for pair in self.reset_pairs],
            "wait_samples": [sample.as_dict() for sample in self.wait_samples],
            "holder_disconnect": {
                "intent": dict(self.disconnect_intent),
                "complete": dict(self.disconnect_complete),
            },
            "backend_disappearance": {
                "polls": [_pair_as_dict(pair) for pair in self.backend_absence_polls],
                "verified_event": dict(self.backend_absent_event),
            },
            "waiter_update": _pair_as_dict(self.waiter_update),
            "precommit_baseline": _pair_as_dict(self.precommit_baseline),
            "waiter_commit": _pair_as_dict(self.waiter_commit),
            "final_rows": _pair_as_dict(self.final_rows),
            "cleanup_events": [dict(event) for event in self.cleanup_events],
        }


def _pair_as_dict(pair: reference_trace.QueryPair) -> dict[str, object]:
    return {
        "session": pair.session,
        "pid": pair.pid,
        "sql": pair.sql,
        "dispatch_sequence": pair.dispatch_sequence,
        "completion_sequence": pair.completion_sequence,
        "capture": dict(pair.capture),
    }


def _fail(message: str) -> None:
    raise HolderDisconnectReferenceError(message)


def _one(items: Sequence[Any], context: str) -> Any:
    if len(items) != 1:
        _fail(f"{context}: expected exactly one record, found {len(items)}")
    return items[0]


def _event_details(event: Mapping[str, object], context: str) -> Mapping[str, object]:
    details = event.get("details")
    if not isinstance(details, Mapping):
        _fail(f"{context}: event details are malformed")
    return details


def _one_pair(
    pairs: Sequence[reference_trace.QueryPair],
    *,
    session: str,
    sql: str,
    context: str,
) -> reference_trace.QueryPair:
    return _one(
        [pair for pair in pairs if pair.session == session and pair.sql == sql],
        context,
    )


def _require_order(sequences: Sequence[int], context: str) -> None:
    if any(left >= right for left, right in zip(sequences, sequences[1:])):
        _fail(f"{context}: trace sequence is out of order: {list(sequences)!r}")


def _validate_monotonic(events: Sequence[Mapping[str, object]]) -> None:
    previous = 0
    for event in events:
        value = event.get("monotonic_ns")
        if type(value) is not int or value <= 0 or value < previous:
            _fail("trace monotonic_ns values must be positive and nondecreasing")
        previous = value


def _validate_interval(
    by_sequence: Mapping[int, Mapping[str, object]],
    start_sequence: int,
    end_sequence: int,
    timeout_seconds: float,
    context: str,
) -> None:
    start = by_sequence[start_sequence].get("monotonic_ns")
    end = by_sequence[end_sequence].get("monotonic_ns")
    if type(start) is not int or type(end) is not int or end < start:
        _fail(f"{context}: monotonic interval is malformed")
    # Leave 100 ms for event serialization and scheduler delay at a deadline.
    maximum_ns = int((timeout_seconds + 0.1) * 1_000_000_000)
    if end - start > maximum_ns:
        _fail(f"{context}: elapsed time exceeded the {timeout_seconds:g}s harness bound")


def _validate_event_capture(
    event: Mapping[str, object],
    pair: reference_trace.QueryPair,
    context: str,
) -> None:
    capture = event.get("response")
    if not isinstance(capture, Mapping):
        _fail(f"{context}: duplicated response envelope is missing")
    contract = reference_trace._load_comparator_contract()
    try:
        contract.parse_capture(capture, context)
    except Exception as error:
        raise HolderDisconnectReferenceError(
            f"{context}: duplicated raw backend frames do not validate: {error}"
        ) from error
    if capture != pair.capture:
        _fail(f"{context}: duplicated response envelope differs from its paired query result")


def _validate_identity_order(
    events: Sequence[Mapping[str, object]],
    pairs: Sequence[reference_trace.QueryPair],
    backend_pids: Mapping[str, int],
) -> tuple[reference_trace.QueryPair, ...]:
    identity_events = [event for event in events if event.get("event") == "backend_identity"]
    if [event.get("session") for event in identity_events] != ["O", "A", "B"]:
        _fail("backend_identity records must occur once each in O/A/B order")

    identity_pairs = {
        session: _one_pair(
            pairs,
            session=session,
            sql="SELECT pg_backend_pid()",
            context=f"{session} backend identity query",
        )
        for session in ("O", "A", "B")
    }
    identity_records = {
        session: _one(
            [event for event in identity_events if event.get("session") == session],
            f"{session} backend identity event",
        )
        for session in ("O", "A", "B")
    }
    harness = reference_trace._load_reference_harness()
    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({backend_pids['O']}, {backend_pids['A']}, {backend_pids['B']}) ORDER BY pid"
    )
    observer_crosscheck = _one_pair(
        pairs,
        session="O",
        sql=identity_sql,
        context="observer backend identity cross-check",
    )
    observer_version = _one_pair(
        pairs,
        session="O",
        sql="SHOW server_version",
        context="PostgreSQL server version query",
    )
    ready = _one(
        [event for event in events if event.get("event") == "server_ready"],
        "server_ready",
    )
    order = [ready["sequence"]]
    for session in ("O", "A", "B"):
        pair = identity_pairs[session]
        order.extend(
            [pair.dispatch_sequence, pair.completion_sequence, identity_records[session]["sequence"]]
        )
    order.extend(
        [
            observer_crosscheck.dispatch_sequence,
            observer_crosscheck.completion_sequence,
            observer_version.dispatch_sequence,
        ]
    )
    _require_order(order, "backend identity setup")
    if identity_events[-1].get("sequence") >= observer_crosscheck.dispatch_sequence:
        _fail("all O/A/B identity records must precede the observer identity cross-check")
    if identity_pairs["A"].pid is not None or identity_pairs["B"].pid is not None:
        _fail("A and B identity queries unexpectedly have a pre-known PID")
    if identity_pairs["O"].pid is not None:
        _fail("O identity query unexpectedly has a pre-known PID")
    if any(identity_records[session].get("pid") != backend_pids[session] for session in ("O", "A", "B")):
        _fail("backend_identity event differs from the captured backend PID")
    if harness.EXPECTED_VERSION != "18.6" or harness.EXPECTED_SERVER_VERSION_NUM != "180006":
        _fail("local PostgreSQL harness version contract is not 18.6 / 180006")
    return tuple(identity_pairs[session] for session in ("O", "A", "B"))


def _validate_wait_polls(
    events: Sequence[Mapping[str, object]],
    pairs: Sequence[reference_trace.QueryPair],
    *,
    waiter: reference_trace.QueryPair,
    backend_pids: Mapping[str, int],
    blocker_events: Sequence[Mapping[str, object]],
) -> tuple[HolderDisconnectWaitSample, ...]:
    harness = reference_trace._load_reference_harness()
    activity_pairs = [
        pair
        for pair in pairs
        if pair.session == "O" and reference_trace._activity_waiter_pid(pair.sql) == backend_pids["B"]
    ]
    consumed: set[int] = set()
    samples: list[HolderDisconnectWaitSample] = []
    previous_b = _one_pair(
        pairs,
        session="B",
        sql=BEGIN_SQL,
        context="B transaction begin before waiter UPDATE",
    )
    activity_sql = next(
        pair.sql for pair in activity_pairs
    ) if activity_pairs else ""
    if not activity_sql:
        _fail("holder disconnect trace has no observer activity polls")

    for index, (sample_name, event) in enumerate(zip(WAIT_SAMPLE_NAMES, blocker_events, strict=True)):
        details = _event_details(event, sample_name)
        if (
            event.get("session") != "O"
            or event.get("pid") != backend_pids["O"]
            or event.get("sql") != activity_sql
            or details.get("sample_name") != sample_name
            or details.get("holder_pid") != backend_pids["A"]
            or details.get("waiter_pid") != backend_pids["B"]
            or details.get("blockers") != [backend_pids["A"]]
            or details.get("query") != waiter.sql
            or not isinstance(details.get("wait_event"), str)
            or not details["wait_event"]
        ):
            _fail(f"{sample_name}: blocker event identity or direct blocker is invalid")
        start_sequence = waiter.dispatch_sequence if index == 0 else blocker_events[index - 1]["sequence"]
        polls = tuple(
            pair
            for pair in activity_pairs
            if start_sequence < pair.dispatch_sequence
            and pair.completion_sequence < event["sequence"]
            and id(pair) not in consumed
        )
        if not polls:
            _fail(f"{sample_name}: no observer poll precedes its blocker event")

        last_row: list[str] | None = None
        for poll in polls:
            consumed.add(id(poll))
            if poll.pid != backend_pids["O"]:
                _fail(f"{sample_name}: poll uses an unexpected observer PID")
            rows = reference_trace._require_support_select(
                poll.capture,
                f"{sample_name} observer poll",
                _ACTIVITY_COLUMNS,
            )
            row = rows[0]
            blockers = harness.parse_blocker_ids(row[5] or "")
            if row[0] != str(backend_pids["B"]):
                _fail(f"{sample_name}: poll does not name waiter B")
            if row[2] == "Lock":
                harness.validate_blocked_activity(
                    row,
                    holder_pid=backend_pids["A"],
                    waiter_pid=backend_pids["B"],
                    expected_sql=waiter.sql,
                )
                if row[3] != "transactionid":
                    _fail(f"{sample_name}: lock wait event must be transactionid")
                if blockers != {backend_pids["A"]}:
                    _fail(f"{sample_name}: poll has the wrong direct blocker set")
            elif (
                row[1] == "active"
                and row[2] == ""
                and row[3] == ""
                and row[4] == waiter.sql
                and blockers == {backend_pids["A"]}
            ):
                # The lock manager can expose waitLock before the wait event is published.
                # Keep this queue-visible observation preliminary; it is not a lock proof.
                pass
            elif blockers:
                _fail(f"{sample_name}: preliminary poll has an unexpected blocker")
            elif row[1] == "active" and row[4] == waiter.sql:
                pass
            elif (
                row[1] in {"idle", "idle in transaction"}
                and row[4] == previous_b.sql
                and row[2] == "Client"
                and row[3] == "ClientRead"
            ):
                pass
            else:
                _fail(f"{sample_name}: preliminary poll has an invalid waiter state: {row!r}")
            last_row = row

        if last_row is None or last_row[2] != "Lock":
            _fail(f"{sample_name}: final poll did not prove the PostgreSQL lock wait")
        if details.get("wait_event") != last_row[3]:
            _fail(f"{sample_name}: blocker event wait event differs from its final observer poll")
        _validate_event_capture(event, polls[-1], f"{sample_name} blocker response")
        samples.append(
            HolderDisconnectWaitSample(
                name=sample_name,
                event=event,
                polls=polls,
            )
        )

    if len(consumed) != len(activity_pairs):
        _fail("observer activity polls exist outside the two named wait windows")
    return tuple(samples)


def _validate_trace(
    trace_path: Path,
    expected_method: str,
) -> HolderDisconnectReference:
    if expected_method not in {"terminate", "socket-close"}:
        _fail(f"expected_method must be terminate or socket-close, got {expected_method!r}")

    try:
        events = reference_trace.read_trace_events(trace_path)
    except reference_trace.ReferenceTraceError as error:
        raise HolderDisconnectReferenceError(str(error)) from error
    _validate_monotonic(events)

    allowed_events = {
        "server_process_spawned",
        "server_ready",
        "query_sent",
        "query_result",
        "backend_identity",
        "blocker_verified",
        "holder_disconnect_intent",
        "holder_disconnect_failed",
        "holder_disconnect_complete",
        "holder_backend_absent",
        "holder_disconnect_precommit_baseline_verified",
        "holder_disconnect_final_rows_verified",
        "server_stop_requested",
        "server_stopped_verified",
        "cleanup_complete",
    }
    unexpected = sorted({str(event.get("event")) for event in events if event.get("event") not in allowed_events})
    if unexpected:
        _fail(f"trace contains unsupported event kinds: {unexpected!r}")
    if events[0].get("event") != "server_process_spawned" or events[1].get("event") != "server_ready":
        _fail("trace must begin with server_process_spawned and server_ready")

    harness = reference_trace._load_reference_harness()
    try:
        pairs = reference_trace.pair_query_events(events)
        reference_trace._validate_captured_frames(pairs)
        backend_pids = reference_trace._backend_pids(events, pairs)
        reference_trace._validate_lifecycle(events, pairs, backend_pids)
    except reference_trace.ReferenceTraceError as error:
        raise HolderDisconnectReferenceError(str(error)) from error
    if not pairs:
        _fail("trace contains no query/result evidence")
    by_sequence = {event["sequence"]: event for event in events}

    blocker_events = [event for event in events if event.get("event") == "blocker_verified"]
    if len(blocker_events) != 2:
        _fail(f"expected two blocker_verified events, found {len(blocker_events)}")
    if [
        _event_details(event, "blocker_verified").get("sample_name") for event in blocker_events
    ] != list(WAIT_SAMPLE_NAMES):
        _fail("the two named blocker samples are missing or out of order")

    intent = _one(
        [event for event in events if event.get("event") == "holder_disconnect_intent"],
        "holder_disconnect_intent",
    )
    complete = _one(
        [event for event in events if event.get("event") == "holder_disconnect_complete"],
        "holder_disconnect_complete",
    )
    if any(event.get("event") == "holder_disconnect_failed" for event in events):
        _fail("trace contains holder_disconnect_failed")
    if not blocker_events[-1]["sequence"] < intent["sequence"] < complete["sequence"]:
        _fail("both blocker proofs must precede disconnect intent, then disconnect completion")

    setup_resets = sorted(
        (pair for pair in pairs if pair.sql in RESET_SQL),
        key=lambda pair: pair.dispatch_sequence,
    )
    if len(setup_resets) != 2:
        _fail(f"expected exactly two fixture reset UPDATEs, found {len(setup_resets)}")
    if tuple(pair.sql for pair in setup_resets) != RESET_SQL or any(
        pair.session != "O" or pair.pid != backend_pids["O"] for pair in setup_resets
    ):
        _fail("fixture resets must be observer row 1 then row 2 UPDATEs")
    setup_queries = reference_trace._validate_setup(pairs, backend_pids, setup_resets[0].dispatch_sequence)
    identity_pairs = _validate_identity_order(events, pairs, backend_pids)
    if any(id(pair) not in {id(item) for item in setup_queries} for pair in identity_pairs):
        _fail("identity query fell outside the fixed setup sequence")
    for index, pair in enumerate(setup_resets, 1):
        harness.require_command(pair.capture, f"fixture reset row {index}", "UPDATE 1", "I")
    _require_order(
        [
            max(pair.completion_sequence for pair in setup_queries),
            setup_resets[0].dispatch_sequence,
            setup_resets[0].completion_sequence,
            setup_resets[1].dispatch_sequence,
            setup_resets[1].completion_sequence,
        ],
        "fixed fixture setup and row resets",
    )

    expected_observer_prefix = (
        "SELECT pg_backend_pid()",
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({backend_pids['O']}, {backend_pids['A']}, {backend_pids['B']}) ORDER BY pid",
        "SHOW server_version",
        "SHOW server_version_num",
        f"CREATE SCHEMA {harness.SCHEMA}",
        f"CREATE TABLE {TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)",
        f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 200)",
        VERIFY_SQL,
        *RESET_SQL,
    )
    observer_pairs = sorted(
        (pair for pair in pairs if pair.session == "O"),
        key=lambda pair: pair.dispatch_sequence,
    )
    if tuple(pair.sql for pair in observer_pairs[: len(expected_observer_prefix)]) != expected_observer_prefix:
        _fail("observer global setup and reset query order differs from the fixed holder fixture")

    a_pairs = sorted(
        (pair for pair in pairs if pair.session == "A" and id(pair) not in {id(item) for item in setup_queries}),
        key=lambda pair: pair.dispatch_sequence,
    )
    b_pairs = sorted(
        (pair for pair in pairs if pair.session == "B" and id(pair) not in {id(item) for item in setup_queries}),
        key=lambda pair: pair.dispatch_sequence,
    )
    if [pair.sql for pair in a_pairs] != [BEGIN_SQL, HOLDER_UPDATE_SQL]:
        _fail("A query sequence must be BEGIN followed by its uncommitted holder UPDATE")
    if [pair.sql for pair in b_pairs] != [BEGIN_SQL, WAITER_UPDATE_SQL, "COMMIT"]:
        _fail("B query sequence must be BEGIN, blocked UPDATE, then COMMIT")
    a_begin, holder_update = a_pairs
    b_begin, waiter_update, waiter_commit = b_pairs
    harness.require_command(a_begin.capture, "holder A begin", "BEGIN", "T")
    harness.require_command(holder_update.capture, "holder A uncommitted update", "UPDATE 1", "T")
    harness.require_command(b_begin.capture, "waiter B begin", "BEGIN", "T")
    harness.require_command(waiter_update.capture, "waiter B update after holder disconnect", "UPDATE 1", "T")
    harness.require_command(waiter_commit.capture, "waiter B commit", "COMMIT", "I")
    _require_order(
        [
            setup_resets[-1].completion_sequence,
            a_begin.dispatch_sequence,
            a_begin.completion_sequence,
            holder_update.dispatch_sequence,
            holder_update.completion_sequence,
            b_begin.dispatch_sequence,
            b_begin.completion_sequence,
            waiter_update.dispatch_sequence,
        ],
        "holder and waiter transaction setup",
    )

    wait_samples = _validate_wait_polls(
        events,
        pairs,
        waiter=waiter_update,
        backend_pids=backend_pids,
        blocker_events=blocker_events,
    )
    if waiter_update.completion_sequence <= intent["sequence"]:
        _fail("waiter UPDATE response arrived before holder disconnect intent")

    intent_details = _event_details(intent, "holder_disconnect_intent")
    complete_details = _event_details(complete, "holder_disconnect_complete")
    terminate_expected = expected_method == "terminate"
    if intent.get("session") != "A" or intent.get("pid") != backend_pids["A"]:
        _fail("disconnect intent does not name holder A")
    if (
        intent_details.get("method") != expected_method
        or intent_details.get("last_ready_status") != "T"
        or intent_details.get("terminate_frame_expected") is not terminate_expected
        or intent_details.get("timeout_seconds") != harness.SESSION_DISCONNECT_TIMEOUT_SECONDS
    ):
        _fail("holder disconnect intent fields do not match the requested method")
    if complete.get("session") != "A" or complete.get("pid") != backend_pids["A"]:
        _fail("disconnect completion does not name holder A")
    if (
        complete_details.get("method") != expected_method
        or complete_details.get("last_ready_status") != "T"
        or complete_details.get("local_socket_closed") is not True
        or complete_details.get("terminate_frame_sent") is not terminate_expected
        or complete_details.get("terminate_frame_hex")
        != (harness.TERMINATE_FRAME.hex() if terminate_expected else None)
    ):
        _fail("holder disconnect completion fields do not match the requested method")
    _validate_interval(
        by_sequence,
        intent["sequence"],
        complete["sequence"],
        harness.SESSION_DISCONNECT_TIMEOUT_SECONDS,
        "holder disconnect teardown",
    )

    holder_sql = f"SELECT pid::text FROM pg_stat_activity WHERE pid = {backend_pids['A']}"
    absence_polls = tuple(
        sorted(
            (pair for pair in pairs if pair.session == "O" and pair.sql == holder_sql),
            key=lambda pair: pair.dispatch_sequence,
        )
    )
    if not absence_polls:
        _fail("trace has no holder PID disappearance polls")
    absent_event = _one(
        [event for event in events if event.get("event") == "holder_backend_absent"],
        "holder_backend_absent",
    )
    if (
        absent_event.get("session") != "O"
        or absent_event.get("pid") != backend_pids["O"]
        or absent_event.get("sql") != holder_sql
        or _event_details(absent_event, "holder_backend_absent").get("disconnected_holder_pid")
        != backend_pids["A"]
    ):
        _fail("holder_backend_absent does not match the observer's exact PID query")
    for poll in absence_polls:
        if poll.pid != backend_pids["O"] or poll.dispatch_sequence <= complete["sequence"]:
            _fail("holder PID poll did not run on observer O after local holder teardown")
        rows = reference_trace._require_support_select(
            poll.capture,
            "holder PID disappearance poll",
            _PID_TEXT_COLUMNS,
            expected_rows=len(poll.capture.get("rows", []))
            if isinstance(poll.capture.get("rows"), list)
            else -1,
        )
        if len(rows) not in {0, 1} or (rows and rows != [[str(backend_pids["A"])] ]):
            _fail("holder PID disappearance poll returned an unexpected row")
        _validate_interval(
            by_sequence,
            poll.dispatch_sequence,
            poll.completion_sequence,
            harness.OBSERVER_QUERY_TIMEOUT_SECONDS,
            "holder PID observer query",
        )
    final_absence_poll = absence_polls[-1]
    if final_absence_poll.capture.get("rows") != []:
        _fail("holder PID disappearance polls never observed backend absence")
    if any(poll.capture.get("rows") != [[str(backend_pids['A'])]] for poll in absence_polls[:-1]):
        _fail("nonfinal holder PID polls must report the still-visible exact holder")
    if not final_absence_poll.completion_sequence < absent_event["sequence"]:
        _fail("holder_backend_absent must follow the empty observer PID query")
    _validate_event_capture(absent_event, final_absence_poll, "holder backend absence response")
    _validate_interval(
        by_sequence,
        complete["sequence"],
        absent_event["sequence"],
        harness.DISCONNECT_OBSERVE_TIMEOUT_SECONDS,
        "holder backend disappearance",
    )

    baseline_events = [
        event
        for event in events
        if event.get("event") == "holder_disconnect_precommit_baseline_verified"
    ]
    final_events = [
        event
        for event in events
        if event.get("event") == "holder_disconnect_final_rows_verified"
    ]
    baseline_event = _one(baseline_events, "holder_disconnect_precommit_baseline_verified")
    final_event = _one(final_events, "holder_disconnect_final_rows_verified")
    verify_pairs = sorted(
        (pair for pair in pairs if pair.session == "O" and pair.sql == VERIFY_SQL),
        key=lambda pair: pair.dispatch_sequence,
    )
    if len(verify_pairs) != 3:
        _fail(f"expected initial, precommit, and final row reads, found {len(verify_pairs)}")
    initial_pair, baseline, final_pair = verify_pairs
    initial_rows = reference_trace._require_support_select(
        initial_pair.capture,
        "initial fixed fixture rows",
        reference_trace._INITIAL_ROW_COLUMNS,
        expected_rows=2,
    )
    if tuple(tuple(row) for row in initial_rows) != EXPECTED_INITIAL_ROWS:
        _fail("initial fixed fixture rows differ from (1,10),(2,200)")
    baseline_rows = reference_trace._require_support_select(
        baseline.capture,
        "holder-disconnect precommit baseline",
        reference_trace._INITIAL_ROW_COLUMNS,
        expected_rows=2,
    )
    if tuple(tuple(row) for row in baseline_rows) != EXPECTED_PRECOMMIT_ROWS:
        _fail("precommit baseline must exclude A's uncommitted write and B's uncommitted update")
    final_rows = reference_trace._require_support_select(
        final_pair.capture,
        "holder-disconnect final rows",
        reference_trace._INITIAL_ROW_COLUMNS,
        expected_rows=2,
    )
    if tuple(tuple(row) for row in final_rows) != EXPECTED_FINAL_ROWS:
        _fail("final rows do not contain the committed B update")
    if (
        baseline_event.get("session") != "O"
        or baseline_event.get("pid") != backend_pids["O"]
        or baseline_event.get("sql") != VERIFY_SQL
        or _event_details(baseline_event, "precommit baseline").get("rows") != [list(row) for row in baseline_rows]
        or _event_details(baseline_event, "precommit baseline").get("holder_uncommitted_effect_absent") is not True
        or _event_details(baseline_event, "precommit baseline").get("waiter_update_uncommitted") is not True
    ):
        _fail("precommit baseline event does not match its observed rows or transaction state")
    if baseline_event["sequence"] <= baseline.completion_sequence:
        _fail("precommit baseline event must follow the baseline query response")
    _validate_event_capture(baseline_event, baseline, "precommit baseline response")
    if final_event.get("session") != "O" or final_event.get("pid") != backend_pids["O"]:
        _fail("final-row event does not name observer O")
    if (
        final_event.get("sql") != VERIFY_SQL
        or _event_details(final_event, "final rows").get("rows") != [list(row) for row in final_rows]
        or final_event["sequence"] <= final_pair.completion_sequence
    ):
        _fail("final-row event does not match its observed query result")
    _validate_event_capture(final_event, final_pair, "final row response")

    if not (
        waiter_update.completion_sequence < baseline.dispatch_sequence
        and absent_event["sequence"] < baseline.dispatch_sequence
        and baseline.completion_sequence < waiter_commit.dispatch_sequence
        and waiter_commit.completion_sequence < final_pair.dispatch_sequence
        and final_pair.completion_sequence < final_event["sequence"]
    ):
        _fail("waiter update, backend disappearance, baseline, commit, and final rows are out of order")

    all_setup_ids = {id(pair) for pair in setup_queries}
    all_known_ids = all_setup_ids | {id(pair) for pair in setup_resets}
    all_known_ids.update(id(pair) for pair in a_pairs)
    all_known_ids.update(id(pair) for pair in b_pairs)
    all_known_ids.update(id(pair) for sample in wait_samples for pair in sample.polls)
    all_known_ids.update(id(pair) for pair in absence_polls)
    all_known_ids.update({id(initial_pair), id(baseline), id(final_pair)})
    if len(all_known_ids) != len(pairs):
        _fail("trace contains an unexpected, duplicate, or unclassified query pair")

    cleanup_events = tuple(
        event
        for event in events
        if event.get("event") in {"server_stop_requested", "server_stopped_verified", "cleanup_complete"}
    )
    stopped = _one(
        [event for event in cleanup_events if event.get("event") == "server_stopped_verified"],
        "server_stopped_verified",
    )
    first_stop = min(
        event["sequence"] for event in cleanup_events if event.get("event") == "server_stop_requested"
    )
    _validate_interval(
        by_sequence,
        first_stop,
        stopped["sequence"],
        harness.SERVER_CLEANUP_TIMEOUT_SECONDS,
        "private PostgreSQL shutdown",
    )
    spawn = events[0]
    ready = events[1]
    _validate_interval(
        by_sequence,
        spawn["sequence"],
        ready["sequence"],
        harness.SERVER_STARTUP_TIMEOUT_SECONDS,
        "private PostgreSQL startup",
    )
    _validate_interval(
        by_sequence,
        waiter_update.dispatch_sequence,
        blocker_events[0]["sequence"],
        harness.BLOCK_WAIT_TIMEOUT_SECONDS,
        "first holder lock observation",
    )
    _validate_interval(
        by_sequence,
        blocker_events[0]["sequence"],
        blocker_events[1]["sequence"],
        harness.BLOCK_WAIT_TIMEOUT_SECONDS,
        "second holder lock observation",
    )

    setup_by_sql = {pair.sql: pair for pair in setup_queries if pair.session == "O"}
    server_version = setup_by_sql["SHOW server_version"].capture["rows"][0][0]
    server_version_num = setup_by_sql["SHOW server_version_num"].capture["rows"][0][0]
    if not isinstance(server_version, str) or not isinstance(server_version_num, str):
        _fail("captured PostgreSQL server version fields are malformed")

    return HolderDisconnectReference(
        trace_path=trace_path.resolve(),
        expected_method=expected_method,
        backend_pids=dict(backend_pids),
        server_version=server_version,
        server_version_num=server_version_num,
        query_pairs=tuple(pairs),
        reset_pairs=tuple(setup_resets),
        wait_samples=wait_samples,
        disconnect_intent=intent,
        disconnect_complete=complete,
        backend_absence_polls=absence_polls,
        backend_absent_event=absent_event,
        waiter_update=waiter_update,
        precommit_baseline=baseline,
        waiter_commit=waiter_commit,
        final_rows=final_pair,
        cleanup_events=cleanup_events,
        event_count=len(events),
    )


def extract_holder_disconnect_reference(
    trace_path: Path,
    expected_method: Literal["terminate", "socket-close"],
) -> HolderDisconnectReference:
    """Validate one trace using its raw event and response evidence only."""

    if not isinstance(trace_path, Path):
        raise TypeError("trace_path must be a pathlib.Path")
    try:
        return _validate_trace(trace_path, expected_method)
    except HolderDisconnectReferenceError:
        raise
    except (OSError, reference_trace.ReferenceTraceError) as error:
        raise HolderDisconnectReferenceError(str(error)) from error
    except Exception as error:
        harness = reference_trace._load_reference_harness()
        if isinstance(error, (harness.HarnessError, harness.oracle.OracleError)):
            raise HolderDisconnectReferenceError(str(error)) from error
        raise HolderDisconnectReferenceError(
            f"holder-disconnect trace could not be validated: {type(error).__name__}: {error}"
        ) from error


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, required=True, help="trace.jsonl from check.py --holder-disconnect")
    parser.add_argument(
        "--expected-method",
        choices=("terminate", "socket-close"),
        required=True,
        help="holder teardown method expected in the trace",
    )
    args = parser.parse_args(argv)
    try:
        result = extract_holder_disconnect_reference(args.trace, args.expected_method)
    except HolderDisconnectReferenceError as error:
        print(f"holder-disconnect reference validation failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result.as_dict(), ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
