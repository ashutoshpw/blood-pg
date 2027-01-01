"""Compare validated PostgreSQL and BloodPG holder-disconnect outcomes.

This module compares retained evidence objects. It does not read traces, launch
either server, create sockets, or infer that a scripted fixture was live.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import candidate
import holder_disconnect_candidate
import holder_disconnect_events as holder_events
import holder_disconnect_reference
import reference_trace


class HolderDisconnectComparisonError(ValueError):
    """The validated holder-disconnect runs disagree with their fixed contract."""


_METHODS = {"terminate", "socket-close"}
_TABLE = "bloodpg_multisession.items"
_BEGIN_SQL = "BEGIN ISOLATION LEVEL READ COMMITTED"
_HOLDER_UPDATE_SQL = f"UPDATE {_TABLE} SET value = 11 WHERE id = 1"
_WAITER_UPDATE_SQL = f"UPDATE {_TABLE} SET value = 20 WHERE id = 1 AND value = 10"
_VERIFY_SQL = f"SELECT id, value FROM {_TABLE} ORDER BY id"
_SQL_BY_OPERATION = {
    "A1": _BEGIN_SQL,
    "A2": _HOLDER_UPDATE_SQL,
    "B1": _BEGIN_SQL,
    "B2": _WAITER_UPDATE_SQL,
    "B3": "COMMIT",
    "B4": _VERIFY_SQL,
}
_EXPECTED_REPLY = {
    "A1": ("BEGIN", "T", (), ()),
    "A2": ("UPDATE 1", "T", (), ()),
    "B1": ("BEGIN", "T", (), ()),
    "B2": ("UPDATE 1", "T", (), ()),
    "B3": ("COMMIT", "I", (), ()),
    "B4": (
        "SELECT 2",
        "I",
        (("1", "20"), ("2", "200")),
        (
            ("id", 23, 4, -1, 0),
            ("value", 23, 4, -1, 0),
        ),
    ),
}
_EXPECTED_BASELINE = (("1", "10"), ("2", "200"))
_EXPECTED_FINAL_ROWS = (("1", "20"), ("2", "200"))
_WAIT_SAMPLE_NAMES = (
    "before_disconnect_1",
    "negative_control_holder_still_connected",
)
_ACTIVITY_COLUMNS = (
    ("pid", 25, -1),
    ("state", 25, -1),
    ("coalesce", 25, -1),
    ("coalesce", 25, -1),
    ("query", 25, -1),
    ("pg_blocking_pids", 25, -1),
)
_PID_TEXT_COLUMNS = (("pid", 25, -1),)
_TERMINATE_FRAME_HEX = "5800000004"


def _fail(message: str) -> None:
    raise HolderDisconnectComparisonError(message)


def _positive_int(value: object, context: str) -> int:
    if type(value) is not int or value <= 0:
        _fail(f"{context}: expected a positive integer, got {value!r}")
    return value


def _one(items: Sequence[Any], context: str) -> Any:
    if len(items) != 1:
        _fail(f"{context}: expected one record, found {len(items)}")
    return items[0]


def _pair_for(
    pairs: Sequence[reference_trace.QueryPair],
    *,
    session: str,
    sql: str,
    context: str,
) -> reference_trace.QueryPair:
    return _one(
        [
            pair
            for pair in pairs
            if isinstance(pair, reference_trace.QueryPair)
            and pair.session == session
            and pair.sql == sql
        ],
        context,
    )


def _pair_order(pair: reference_trace.QueryPair, context: str) -> tuple[int, int]:
    dispatch = _positive_int(pair.dispatch_sequence, f"{context} dispatch sequence")
    completion = _positive_int(pair.completion_sequence, f"{context} completion sequence")
    if completion <= dispatch:
        _fail(f"{context}: completion does not follow dispatch")
    return dispatch, completion


def _pair_as_dict(pair: reference_trace.QueryPair) -> dict[str, object]:
    return {
        "session": pair.session,
        "pid": pair.pid,
        "sql": pair.sql,
        "dispatch_sequence": pair.dispatch_sequence,
        "completion_sequence": pair.completion_sequence,
        "capture": dict(pair.capture),
    }


def _descriptor_projection(
    value: object,
    *,
    context: str,
    expected: tuple[tuple[str, int, int, int, int], ...],
) -> tuple[tuple[str, int, int, int, int], ...]:
    if not isinstance(value, list):
        _fail(f"{context}: RowDescription is missing or malformed")
    projected: list[tuple[str, int, int, int, int]] = []
    for index, field in enumerate(value):
        if not isinstance(field, Mapping):
            _fail(f"{context}: RowDescription field {index} is malformed")
        name = field.get("name")
        attribute_number = field.get("attribute_number")
        type_oid = field.get("type_oid")
        type_size = field.get("type_size")
        type_modifier = field.get("type_modifier")
        format_code = field.get("format_code")
        table_oid = field.get("table_oid")
        if (
            not isinstance(name, str)
            or any(type(item) is not int for item in (attribute_number, type_oid, type_size, type_modifier, format_code, table_oid))
            or table_oid < 0
        ):
            _fail(f"{context}: RowDescription field {index} has invalid metadata")
        projected.append((name, type_oid, type_size, type_modifier, format_code))
    result = tuple(projected)
    if result != expected:
        _fail(f"{context}: semantic RowDescription {result!r}, expected {expected!r}")
    return result


def _capture_projection(
    capture: object,
    *,
    context: str,
    operation: str,
    peer: str,
    sql: str,
    expected: tuple[
        str,
        str,
        tuple[tuple[str, ...], ...],
        tuple[tuple[str, int, int, int, int], ...],
    ],
) -> dict[str, object]:
    if not isinstance(capture, Mapping):
        _fail(f"{context}: response capture is missing or malformed")
    command, ready_status, expected_rows, expected_descriptor = expected
    protocol = capture.get("protocol")
    if not isinstance(protocol, Mapping):
        _fail(f"{context}: protocol metadata is missing or malformed")
    if capture.get("error") is not None or capture.get("notices") != []:
        _fail(f"{context}: unexpected ErrorResponse or NoticeResponse")
    if capture.get("command") != command:
        _fail(f"{context}: command tag {capture.get('command')!r}, expected {command!r}")
    if protocol.get("ready_status") != ready_status:
        _fail(
            f"{context}: ReadyForQuery {protocol.get('ready_status')!r}, "
            f"expected {ready_status!r}"
        )
    expected_kinds = (
        ["T", *(["D"] * len(expected_rows)), "C", "Z"]
        if expected_descriptor
        else ["C", "Z"]
    )
    if protocol.get("message_kinds") != expected_kinds:
        _fail(f"{context}: backend message order differs from {expected_kinds!r}")

    rows = capture.get("rows")
    if not isinstance(rows, list) or any(
        not isinstance(row, list)
        or any(not isinstance(value, str) for value in row)
        for row in rows
    ):
        _fail(f"{context}: rows are missing or malformed")
    projected_rows = tuple(tuple(row) for row in rows)
    if projected_rows != expected_rows:
        _fail(f"{context}: rows {projected_rows!r}, expected {expected_rows!r}")
    descriptor = _descriptor_projection(
        capture.get("descriptor"), context=context, expected=expected_descriptor
    )
    raw_frames = capture.get("raw_backend_frames")
    if not isinstance(raw_frames, (list, tuple)) or not raw_frames or any(
        not isinstance(frame, str) for frame in raw_frames
    ):
        _fail(f"{context}: raw backend frames are missing or malformed")
    return {
        "operation": operation,
        "peer": peer,
        "sql": sql,
        "command": command,
        "ready_status": ready_status,
        "rows": [list(row) for row in projected_rows],
        "semantic_descriptor": [list(field) for field in descriptor],
        "raw_backend_frames": list(raw_frames),
        "capture": dict(capture),
    }


def _reference_operations(
    reference: holder_disconnect_reference.HolderDisconnectReference,
) -> dict[str, reference_trace.QueryPair]:
    pairs = reference.query_pairs
    if not isinstance(pairs, (tuple, list)) or any(
        not isinstance(pair, reference_trace.QueryPair) for pair in pairs
    ):
        _fail("PostgreSQL: query_pairs is missing or malformed")
    operations = {
        "A1": _pair_for(pairs, session="A", sql=_BEGIN_SQL, context="PostgreSQL A1"),
        "A2": _pair_for(pairs, session="A", sql=_HOLDER_UPDATE_SQL, context="PostgreSQL A2"),
        "B1": _pair_for(pairs, session="B", sql=_BEGIN_SQL, context="PostgreSQL B1"),
        "B2": _pair_for(pairs, session="B", sql=_WAITER_UPDATE_SQL, context="PostgreSQL B2"),
        "B3": _pair_for(pairs, session="B", sql="COMMIT", context="PostgreSQL B3"),
    }
    verify_pairs = sorted(
        [pair for pair in pairs if pair.session == "O" and pair.sql == _VERIFY_SQL],
        key=lambda pair: pair.dispatch_sequence,
    )
    if len(verify_pairs) != 3:
        _fail(f"PostgreSQL: expected initial, precommit, and final observer SELECTs; found {len(verify_pairs)}")
    if reference.precommit_baseline != verify_pairs[1]:
        _fail("PostgreSQL: retained precommit baseline differs from query_pairs")
    if reference.final_rows != verify_pairs[2]:
        _fail("PostgreSQL: retained final rows differ from query_pairs")
    if reference.waiter_update != operations["B2"]:
        _fail("PostgreSQL: retained waiter update differs from query_pairs")
    if reference.waiter_commit != operations["B3"]:
        _fail("PostgreSQL: retained waiter commit differs from query_pairs")
    operations["B4"] = reference.final_rows
    return operations


def _validate_reference(
    reference: holder_disconnect_reference.HolderDisconnectReference,
    *,
    method: str,
) -> tuple[dict[str, reference_trace.QueryPair], dict[str, object]]:
    if reference.expected_method != method:
        _fail("PostgreSQL and candidate disconnect methods differ")
    if reference.server_version != "18.6" or reference.server_version_num != "180006":
        _fail("PostgreSQL reference must identify version 18.6 / 180006")
    pids = reference.backend_pids
    if not isinstance(pids, Mapping) or set(pids) != {"O", "A", "B"}:
        _fail("PostgreSQL backend identity map must contain O, A, and B")
    if any(type(pids[peer]) is not int or pids[peer] <= 0 for peer in ("O", "A", "B")):
        _fail("PostgreSQL backend PIDs must be positive integers")
    if len(set(pids.values())) != 3:
        _fail("PostgreSQL observer, A, and B backend PIDs must be distinct")

    operations = _reference_operations(reference)
    expected_peer = {"A1": "A", "A2": "A", "B1": "B", "B2": "B", "B3": "B", "B4": "O"}
    reference_responses: dict[str, dict[str, object]] = {}
    for operation, pair in operations.items():
        peer = expected_peer[operation]
        if pair.session != peer or pair.pid != pids[peer]:
            _fail(f"PostgreSQL {operation}: response peer or PID differs from its fixed role")
        if pair.sql != _SQL_BY_OPERATION[operation]:
            _fail(f"PostgreSQL {operation}: SQL differs from the fixed workload")
        _pair_order(pair, f"PostgreSQL {operation}")
        reference_responses[operation] = _capture_projection(
            pair.capture,
            context=f"PostgreSQL {operation}",
            operation=operation,
            peer=peer,
            sql=pair.sql,
            expected=_EXPECTED_REPLY[operation],
        )

    baseline = reference.precommit_baseline
    if baseline.session != "O" or baseline.pid != pids["O"] or baseline.sql != _VERIFY_SQL:
        _fail("PostgreSQL baseline must come from observer O's fixed SELECT")
    baseline_projection = _capture_projection(
        baseline.capture,
        context="PostgreSQL precommit baseline",
        operation="precommit_baseline",
        peer="O",
        sql=_VERIFY_SQL,
        expected=("SELECT 2", "I", _EXPECTED_BASELINE, _EXPECTED_REPLY["B4"][3]),
    )

    if not isinstance(reference.wait_samples, (tuple, list)) or any(
        not isinstance(sample, holder_disconnect_reference.HolderDisconnectWaitSample)
        for sample in reference.wait_samples
    ) or tuple(sample.name for sample in reference.wait_samples) != _WAIT_SAMPLE_NAMES:
        _fail("PostgreSQL reference must retain both named confirmed wait samples in order")
    harness = reference_trace._load_reference_harness()
    wait_reports: list[dict[str, object]] = []
    seen_wait_poll_sequences: set[int] = set()
    for sample in reference.wait_samples:
        if not isinstance(sample, holder_disconnect_reference.HolderDisconnectWaitSample):
            _fail("PostgreSQL wait sample has an unexpected type")
        event = sample.event
        details = event.get("details") if isinstance(event, Mapping) else None
        if not isinstance(event, Mapping) or not isinstance(details, Mapping):
            _fail(f"PostgreSQL {sample.name}: confirmed wait event is malformed")
        event_sequence = _positive_int(
            event.get("sequence"), f"PostgreSQL {sample.name} event sequence"
        )
        if (
            event.get("session") != "O"
            or event.get("pid") != pids["O"]
            or event.get("sql") is None
            or details.get("sample_name") != sample.name
            or details.get("holder_pid") != pids["A"]
            or details.get("waiter_pid") != pids["B"]
            or details.get("blockers") != [pids["A"]]
            or details.get("query") != _WAITER_UPDATE_SQL
            or not isinstance(details.get("wait_event"), str)
            or not details["wait_event"]
        ):
            _fail(f"PostgreSQL {sample.name}: confirmed wait identity or blocker is malformed")
        if not isinstance(sample.polls, (tuple, list)) or not sample.polls:
            _fail(f"PostgreSQL {sample.name}: observer poll evidence is missing")
        final_row: list[str] | None = None
        for poll in sample.polls:
            if (
                not isinstance(poll, reference_trace.QueryPair)
                or poll not in reference.query_pairs
                or poll.dispatch_sequence in seen_wait_poll_sequences
                or poll.session != "O"
                or poll.pid != pids["O"]
                or poll.sql != event.get("sql")
                or poll.completion_sequence >= event_sequence
            ):
                _fail(f"PostgreSQL {sample.name}: poll differs from retained query_pairs")
            seen_wait_poll_sequences.add(poll.dispatch_sequence)
            try:
                poll_rows = reference_trace._require_support_select(
                    poll.capture,
                    f"PostgreSQL {sample.name} observer wait poll",
                    _ACTIVITY_COLUMNS,
                    expected_rows=1,
                )
            except Exception as error:
                _fail(f"PostgreSQL {sample.name}: observer wait poll is invalid: {error}")
            row = poll_rows[0]
            if row[0] != str(pids["B"]):
                _fail(f"PostgreSQL {sample.name}: observer poll does not name waiter B")
            try:
                blockers = harness.parse_blocker_ids(row[5] or "")
            except Exception as error:
                _fail(f"PostgreSQL {sample.name}: blocker list is malformed: {error}")
            if row[2] == "Lock":
                if (
                    row[3] != details["wait_event"]
                    or row[4] != _WAITER_UPDATE_SQL
                    or blockers != {pids["A"]}
                ):
                    _fail(f"PostgreSQL {sample.name}: confirmed lock poll differs from its blocker event")
            elif (
                row[1] == "active"
                and row[2] == ""
                and row[3] == ""
                and row[4] == _WAITER_UPDATE_SQL
                and blockers == {pids["A"]}
            ):
                # PostgreSQL may publish the queued blocker before the Lock wait event.
                # The sample's final poll is still required to prove the wait below.
                pass
            elif blockers or not (
                (row[1] == "active" and row[4] == _WAITER_UPDATE_SQL)
                or (
                    row[1] in {"idle", "idle in transaction"}
                    and row[4] == _BEGIN_SQL
                    and row[2] == "Client"
                    and row[3] == "ClientRead"
                )
            ):
                _fail(f"PostgreSQL {sample.name}: preliminary wait poll has an invalid state")
            final_row = row
        final_poll = sample.polls[-1]
        if (
            not isinstance(final_poll, reference_trace.QueryPair)
            or final_poll.session != "O"
            or final_poll.pid != pids["O"]
            or final_poll.sql != event.get("sql")
        ):
            _fail(f"PostgreSQL {sample.name}: final confirmed poll does not belong to observer O")
        if final_row is None or final_row[2] != "Lock" or final_row[3] != details["wait_event"]:
            _fail(f"PostgreSQL {sample.name}: final observer poll does not confirm B blocked by A")
        blockers = harness.parse_blocker_ids(final_row[5] or "")
        wait_reports.append(
            {
                "name": sample.name,
                "observer_peer": "O",
                "waiter_peer": "B",
                "holder_peer": "A",
                "observer_pid": pids["O"],
                "waiter_pid": pids["B"],
                "holder_pid": pids["A"],
                "query": _WAITER_UPDATE_SQL,
                "wait_event_type": "Lock",
                "wait_event": final_row[3],
                "blocker_pids": sorted(blockers),
                "event": dict(event),
                "polls": [_pair_as_dict(pair) for pair in sample.polls],
            }
        )

    all_wait_polls = {
        pair.dispatch_sequence
        for pair in reference.query_pairs
        if pair.session == "O"
        and reference_trace._activity_waiter_pid(pair.sql) == pids["B"]
    }
    if seen_wait_poll_sequences != all_wait_polls:
        _fail("PostgreSQL observer wait polls are missing, duplicated, or outside the two named samples")

    intent = reference.disconnect_intent
    complete = reference.disconnect_complete
    absent = reference.backend_absent_event
    if not isinstance(intent, Mapping) or not isinstance(complete, Mapping) or not isinstance(absent, Mapping):
        _fail("PostgreSQL holder disconnect evidence is malformed")
    intent_details = intent.get("details")
    complete_details = complete.get("details")
    intent_sequence = _positive_int(intent.get("sequence"), "PostgreSQL disconnect intent sequence")
    complete_sequence = _positive_int(complete.get("sequence"), "PostgreSQL disconnect completion sequence")
    if (
        intent.get("session") != "A"
        or intent.get("pid") != pids["A"]
        or not isinstance(intent_details, Mapping)
        or intent_details.get("method") != method
        or intent_details.get("last_ready_status") != "T"
        or intent_details.get("terminate_frame_expected") is not (method == "terminate")
        or complete_sequence <= intent_sequence
        or complete.get("session") != "A"
        or complete.get("pid") != pids["A"]
        or not isinstance(complete_details, Mapping)
        or complete_details.get("method") != method
        or complete_details.get("last_ready_status") != "T"
        or complete_details.get("local_socket_closed") is not True
        or complete_details.get("terminate_frame_sent") is not (method == "terminate")
        or complete_details.get("terminate_frame_hex")
        != (_TERMINATE_FRAME_HEX if method == "terminate" else None)
    ):
        _fail("PostgreSQL holder disconnect intent/completion differs from selected method")
    absent_details = absent.get("details")
    absent_sequence = _positive_int(absent.get("sequence"), "PostgreSQL backend-absent sequence")
    if (
        absent.get("session") != "O"
        or absent.get("pid") != pids["O"]
        or not isinstance(absent_details, Mapping)
        or absent_details.get("disconnected_holder_pid") != pids["A"]
        or absent_sequence <= complete_sequence
    ):
        _fail("PostgreSQL observer did not report disappearance of the exact holder PID")
    if not isinstance(reference.backend_absence_polls, (tuple, list)) or not reference.backend_absence_polls or any(
        not isinstance(pair, reference_trace.QueryPair) for pair in reference.backend_absence_polls
    ):
        _fail("PostgreSQL holder-disappearance polls are missing or malformed")
    holder_pid_sql = f"SELECT pid::text FROM pg_stat_activity WHERE pid = {pids['A']}"
    for index, poll in enumerate(reference.backend_absence_polls):
        if (
            poll.session != "O"
            or poll.pid != pids["O"]
            or poll.sql != holder_pid_sql
            or poll.dispatch_sequence <= complete_sequence
            or poll.completion_sequence >= absent_sequence
        ):
            _fail("PostgreSQL holder-disappearance poll does not use observer O after teardown")
        expected_rows = 0 if index == len(reference.backend_absence_polls) - 1 else 1
        try:
            rows = reference_trace._require_support_select(
                poll.capture,
                "PostgreSQL exact holder-PID disappearance poll",
                _PID_TEXT_COLUMNS,
                expected_rows=expected_rows,
            )
        except Exception as error:
            _fail(f"PostgreSQL holder-PID disappearance poll is invalid: {error}")
        expected = [] if expected_rows == 0 else [[str(pids["A"])]]
        if rows != expected:
            _fail("PostgreSQL holder-PID disappearance poll returned an unexpected PID")
    if absent.get("sql") != holder_pid_sql or absent.get("response") != reference.backend_absence_polls[-1].capture:
        _fail("PostgreSQL backend-absent event differs from its final observer response")
    if not isinstance(reference.cleanup_events, (tuple, list)) or any(
        not isinstance(event, Mapping) for event in reference.cleanup_events
    ):
        _fail("PostgreSQL cleanup evidence is malformed")
    if any(event.get("event") == "cleanup_error" for event in reference.cleanup_events):
        _fail("PostgreSQL reference reports a cleanup error")

    a1_dispatch, a1_completion = _pair_order(operations["A1"], "PostgreSQL A1")
    a2_dispatch, a2_completion = _pair_order(operations["A2"], "PostgreSQL A2")
    b1_dispatch, b1_completion = _pair_order(operations["B1"], "PostgreSQL B1")
    b2_dispatch, b2_completion = _pair_order(operations["B2"], "PostgreSQL B2")
    baseline_dispatch, baseline_completion = _pair_order(baseline, "PostgreSQL precommit baseline")
    b3_dispatch, b3_completion = _pair_order(operations["B3"], "PostgreSQL B3")
    b4_dispatch, _b4_completion = _pair_order(operations["B4"], "PostgreSQL final rows")
    sample_sequences = [
        _positive_int(sample.event.get("sequence"), f"PostgreSQL {sample.name} event sequence")
        for sample in reference.wait_samples
    ]
    if not (
        a1_dispatch < a1_completion < a2_dispatch < a2_completion
        < b1_dispatch < b1_completion < b2_dispatch
        and sample_sequences[0] < sample_sequences[1] < intent_sequence
        and b2_completion > intent_sequence
        and b2_completion < baseline_dispatch < baseline_completion < b3_dispatch < b3_completion < b4_dispatch
    ):
        _fail("PostgreSQL query and confirmed-wait order differs from the holder-disconnect schedule")

    return operations, {
        "responses": reference_responses,
        "baseline": baseline_projection,
        "waits": wait_reports,
        "intent_sequence": intent_sequence,
        "completion_sequence": complete_sequence,
        "backend_absent_sequence": absent_sequence,
        "baseline_dispatch_sequence": baseline_dispatch,
        "baseline_completion_sequence": baseline_completion,
        "b2_completion_sequence": b2_completion,
        "b3_dispatch_sequence": b3_dispatch,
        "b3_completion_sequence": b3_completion,
        "b4_dispatch_sequence": b4_dispatch,
        "disconnect": {
            "intent": dict(intent),
            "complete": dict(complete),
            "backend_absent": dict(absent),
            "absence_polls": [_pair_as_dict(pair) for pair in reference.backend_absence_polls],
        },
    }


def _validate_candidate_events(
    run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
    *,
    method: str,
) -> dict[str, holder_events.Event]:
    if run.expected_method != method:
        _fail("candidate and PostgreSQL disconnect methods differ")
    if not isinstance(run.events, (tuple, list)) or len(run.events) != holder_events.EXPECTED_FRAME_COUNT:
        _fail("candidate must retain exactly 21 validated v3 events")
    validator = holder_events.EventValidator(expected_method=method)
    try:
        for event in run.events:
            if not isinstance(event, holder_events.Event):
                _fail("candidate v3 stream contains an unexpected event type")
            validator.accept(event)
        validator.finish()
    except holder_events.EventError as error:
        _fail(f"candidate v3 event stream failed validation: {error}")
    by_kind: dict[str, holder_events.Event] = {}
    for event in run.events:
        key = event.kind.name
        if event.kind in {
            holder_events.Kind.BLOCKED,
            holder_events.Kind.HOLDER_DISCONNECTED,
            holder_events.Kind.WAKE_PENDING_RECHECK,
            holder_events.Kind.RECHECK_RESULT,
            holder_events.Kind.COMMITTED_BASELINE,
            holder_events.Kind.PUBLICATION_COMMITTED,
            holder_events.Kind.RUN_END,
        }:
            if key in by_kind:
                _fail(f"candidate v3 stream duplicates {key}")
            by_kind[key] = event
    return by_kind


def _timeline_records(
    run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
) -> tuple[candidate.TimelineRecord, ...]:
    if not isinstance(run.timeline, (tuple, list)) or any(
        not isinstance(item, candidate.TimelineRecord) for item in run.timeline
    ):
        _fail("candidate controller timeline is missing or malformed")
    timeline = tuple(run.timeline)
    if tuple(item.sequence for item in timeline) != tuple(range(1, len(timeline) + 1)):
        _fail("candidate controller timeline sequence is not contiguous")
    return timeline


def _timeline_one(
    timeline: Sequence[candidate.TimelineRecord],
    *,
    kind: str,
    operation: str | None = None,
    peer: str | None = None,
    context: str,
) -> candidate.TimelineRecord:
    return _one(
        [
            item
            for item in timeline
            if item.kind == kind
            and (operation is None or item.operation == operation)
            and (peer is None or item.peer == peer)
        ],
        context,
    )


def _candidate_operations(
    run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
    *,
    event_by_kind: Mapping[str, holder_events.Event],
) -> tuple[dict[str, dict[str, object]], dict[str, holder_disconnect_candidate.QueryCapture], tuple[candidate.TimelineRecord, ...]]:
    expected_operations = tuple(spec.operation for spec in holder_events.EXPECTED_DISPATCHES)
    if not isinstance(run.captures, (tuple, list)) or tuple(
        item.operation for item in run.captures if isinstance(item, holder_disconnect_candidate.QueryCapture)
    ) != expected_operations or any(
        not isinstance(item, holder_disconnect_candidate.QueryCapture) for item in run.captures
    ):
        _fail("candidate must retain the exact six Query captures in fixed order")
    captures = {item.operation: item for item in run.captures}
    timeline = _timeline_records(run)
    received_events = [item for item in timeline if item.kind == "event_received"]
    accepted_events = [item for item in timeline if item.kind == "event_accepted"]
    if len(received_events) != len(run.events) or len(accepted_events) != len(run.events):
        _fail("candidate timeline does not retain one received and accepted record per v3 event")
    operation_by_identity = {
        (spec.peer, spec.ordinal): spec.operation
        for spec in holder_events.EXPECTED_DISPATCHES
    }
    expected_event_projection: list[tuple[str, int]] = []
    for event in run.events:
        received = [item for item in received_events if item.event_sequence == event.sequence]
        accepted = [item for item in accepted_events if item.event_sequence == event.sequence]
        if event.kind == holder_events.Kind.RUN_END:
            expected_peer = None
            expected_operation = None
        else:
            expected_peer = event.actor_peer.name
            expected_operation = operation_by_identity.get(
                (event.actor_peer, event.actor_query_ordinal)
            )
            if expected_operation is None:
                _fail(f"candidate event {event.sequence}: v3 event has no fixed peer/operation role")
        if (
            len(received) != 1
            or len(accepted) != 1
            or received[0].peer != expected_peer
            or received[0].operation != expected_operation
            or accepted[0].peer != expected_peer
            or accepted[0].operation != expected_operation
            or not isinstance(received[0].details, Mapping)
            or received[0].details.get("event") != event
            or not isinstance(accepted[0].details, Mapping)
            or accepted[0].details.get("kind") != event.kind.name
        ):
            _fail(f"candidate event {event.sequence}: received/accepted timeline identity or role differs")
        expected_event_projection.extend(
            (("event_received", event.sequence), ("event_accepted", event.sequence))
        )
    actual_event_projection = tuple(
        (item.kind, item.event_sequence)
        for item in timeline
        if item.kind in {"event_received", "event_accepted"}
    )
    if actual_event_projection != tuple(expected_event_projection):
        _fail("candidate v3 timeline does not preserve ordered received/accepted event pairs")
    responses: dict[str, dict[str, object]] = {}
    dispatch_events: dict[str, holder_events.Event] = {}
    reply_events: dict[str, holder_events.Event] = {}
    for event in run.events:
        for spec in holder_events.EXPECTED_DISPATCHES:
            if event.actor_peer == spec.peer and event.actor_query_ordinal == spec.ordinal:
                if event.kind == holder_events.Kind.QUERY_DISPATCH:
                    dispatch_events[spec.operation] = event
                elif event.kind == holder_events.Kind.REPLY_READY:
                    reply_events[spec.operation] = event

    previous_authorization: candidate.TimelineRecord | None = None
    for spec in holder_events.EXPECTED_DISPATCHES:
        operation = spec.operation
        capture = captures[operation]
        peer = spec.peer.name
        if (
            capture.peer != peer
            or capture.ordinal != spec.ordinal
            or capture.sql != _SQL_BY_OPERATION[operation]
        ):
            _fail(f"candidate {operation}: peer, ordinal, or SQL differs from the fixed operation")
        dispatch = dispatch_events.get(operation)
        reply = reply_events.get(operation)
        if (
            dispatch is None
            or reply is None
            or capture.dispatch_event_sequence != dispatch.sequence
            or capture.reply_ready_event_sequence != reply.sequence
        ):
            _fail(f"candidate {operation}: capture does not match its v3 dispatch/reply events")
        query_sent = _timeline_one(
            timeline, kind="query_sent", operation=operation, context=f"candidate {operation} query_sent"
        )
        query_result = _timeline_one(
            timeline, kind="query_result", operation=operation, context=f"candidate {operation} query_result"
        )
        authorized = _timeline_one(
            timeline,
            kind="capture_authorized",
            operation=operation,
            context=f"candidate {operation} capture_authorized",
        )
        dispatch_received = _one(
            [
                item
                for item in received_events
                if item.event_sequence == dispatch.sequence
                and item.operation == operation
            ],
            f"candidate {operation} QUERY_DISPATCH event_received",
        )
        dispatch_accepted = _one(
            [
                item
                for item in accepted_events
                if item.event_sequence == dispatch.sequence
                and item.operation == operation
            ],
            f"candidate {operation} QUERY_DISPATCH event_accepted",
        )
        reply_received = _one(
            [
                item
                for item in received_events
                if item.event_sequence == reply.sequence and item.operation == operation
            ],
            f"candidate {operation} REPLY_READY event_received",
        )
        reply_accepted = _one(
            [
                item
                for item in accepted_events
                if item.event_sequence == reply.sequence and item.operation == operation
            ],
            f"candidate {operation} REPLY_READY event_accepted",
        )
        if not (
            query_sent.sequence
            < dispatch_received.sequence
            < dispatch_accepted.sequence
            < reply_received.sequence
            < reply_accepted.sequence
        ):
            _fail(f"candidate {operation}: Query and accepted dispatch/reply event order is invalid")
        if (
            query_sent.peer != peer
            or query_sent.details != {"ordinal": spec.ordinal, "sql": capture.sql}
            or query_result.peer != peer
            or query_result.sequence != capture.completion_sequence
            or query_result.event_sequence not in (None, capture.dispatch_event_sequence)
            or not isinstance(query_result.details, Mapping)
            or query_result.details.get("capture") != capture.capture
            or authorized.peer != peer
            or authorized.event_sequence != capture.reply_ready_event_sequence
            or not isinstance(authorized.details, Mapping)
            or authorized.details.get("dispatch_event_sequence") != capture.dispatch_event_sequence
            or authorized.details.get("reply_ready_event_sequence") != capture.reply_ready_event_sequence
            or authorized.details.get("completion_sequence") != capture.completion_sequence
        ):
            _fail(f"candidate {operation}: controller timeline differs from retained Query capture")
        if query_result.sequence <= query_sent.sequence:
            _fail(f"candidate {operation}: SQL result does not follow its Query send")
        if authorized.sequence <= reply_accepted.sequence:
            _fail(f"candidate {operation}: capture authorization precedes accepted REPLY_READY")
        if authorized.sequence <= query_result.sequence:
            _fail(f"candidate {operation}: capture authorization precedes query_result")
        if previous_authorization is not None and query_sent.sequence <= previous_authorization.sequence:
            _fail(
                f"candidate {operation}: Query was sent before "
                f"{previous_authorization.operation} capture authorization"
            )
        previous_authorization = authorized
        responses[operation] = _capture_projection(
            capture.capture,
            context=f"candidate {operation}",
            operation=operation,
            peer=peer,
            sql=capture.sql,
            expected=_EXPECTED_REPLY[operation],
        )

    if not isinstance(run.final_rows, (tuple, list)) or any(
        not isinstance(row, (tuple, list))
        or any(not isinstance(value, str) for value in row)
        for row in run.final_rows
    ):
        _fail("candidate final_rows are missing or malformed")
    if tuple(tuple(row) for row in run.final_rows) != _EXPECTED_FINAL_ROWS:
        _fail("candidate final_rows differ from the fixed committed result")
    if tuple(tuple(row) for row in run.final_rows) != tuple(
        tuple(row) for row in responses["B4"]["rows"]
    ):
        _fail("candidate final_rows differ from its B4 SELECT capture")
    if _timeline_one(
        timeline,
        kind="query_sent",
        operation="B4",
        peer="B",
        context="candidate B4 query_sent",
    ).sequence <= _timeline_one(
        timeline,
        kind="query_result",
        operation="B3",
        peer="B",
        context="candidate B3 query_result",
    ).sequence:
        _fail("candidate B4 was dispatched before B3 completed")
    return responses, captures, timeline


def _candidate_disconnect(
    run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
    *,
    method: str,
    event_by_kind: Mapping[str, holder_events.Event],
    timeline: Sequence[candidate.TimelineRecord],
) -> dict[str, object]:
    event = event_by_kind["HOLDER_DISCONNECTED"]
    if (
        event.actor_peer != holder_events.Peer.A
        or event.actor_query_ordinal != 2
        or event.value != int(
            holder_events.DisconnectMethod.TERMINATE
            if method == "terminate"
            else holder_events.DisconnectMethod.SOCKET_CLOSE
        )
    ):
        _fail("candidate HOLDER_DISCONNECTED does not identify A2 and selected method")
    received = _one(
        [
            item
            for item in timeline
            if item.kind == "event_received"
            and item.operation == "A2"
            and item.event_sequence == event.sequence
        ],
        "candidate HOLDER_DISCONNECTED event_received",
    )
    accepted = _one(
        [
            item
            for item in timeline
            if item.kind == "event_accepted"
            and item.operation == "A2"
            and item.event_sequence == event.sequence
        ],
        "candidate HOLDER_DISCONNECTED event_accepted",
    )
    if received.event_sequence != event.sequence or accepted.event_sequence != event.sequence:
        _fail("candidate HOLDER_DISCONNECTED timeline does not match the v3 event")

    blocked = event_by_kind["BLOCKED"]
    blocked_accepted = _one(
        [
            item
            for item in timeline
            if item.kind == "event_accepted"
            and item.operation == "B2"
            and item.event_sequence == blocked.sequence
        ],
        "candidate B2 BLOCKED event_accepted",
    )
    holder_actions = [
        item
        for item in timeline
        if item.kind in {"holder_terminate_sent", "holder_socket_closed"}
    ]
    expected_action_kind = (
        "holder_terminate_sent" if method == "terminate" else "holder_socket_closed"
    )
    if (
        len(holder_actions) != 1
        or holder_actions[0].kind != expected_action_kind
        or holder_actions[0].peer != "A"
        or holder_actions[0].operation != "A2"
    ):
        _fail("candidate physical holder action records are missing, duplicated, or contradictory")
    action = holder_actions[0]

    if method == "terminate":
        if (
            action.details != {"frame": _TERMINATE_FRAME_HEX}
            or not run.holder_peer_eof_observed
            or run.holder_descriptor_closed_locally
        ):
            _fail("candidate Terminate mode lacks its sent frame or observed A EOF")
        eof = _timeline_one(
            timeline,
            kind="peer_eof",
            peer="A",
            context="candidate A EOF after Terminate",
        )
        if eof.sequence <= action.sequence:
            _fail("candidate A Terminate/EOF timeline ordering is invalid")
        physical_action = "Terminate sent; A EOF observed"
    else:
        if (
            action.details != {"terminate_sent": False, "fd": -1}
            or not run.holder_descriptor_closed_locally
            or run.holder_peer_eof_observed
            or any(item.kind == "peer_eof" and item.peer == "A" for item in timeline)
        ):
            _fail("candidate socket-close mode has inconsistent local-close or Terminate evidence")
        physical_action = "A socket closed locally; no Terminate sent"

    b2_result = _timeline_one(
        timeline,
        kind="query_result",
        operation="B2",
        peer="B",
        context="candidate B2 query_result",
    )
    if blocked_accepted.sequence >= action.sequence:
        _fail("candidate accepted B2 BLOCKED must precede the physical A action")
    if action.sequence >= received.sequence:
        _fail("candidate physical A action must precede HOLDER_DISCONNECTED receipt")
    if b2_result.sequence <= action.sequence:
        _fail("candidate B2 result must follow the physical A action")
    return {
        "method": method,
        "holder_peer": "A",
        "holder_query": "A2",
        "v3_event_sequence": event.sequence,
        "physical_action": physical_action,
        "event_received_timeline_sequence": received.sequence,
        "event_accepted_timeline_sequence": accepted.sequence,
        "physical_action_timeline_sequence": action.sequence,
    }


def _event_as_dict(event: holder_events.Event) -> dict[str, object]:
    return {
        "kind": event.kind.name,
        "sequence": event.sequence,
        "actor_peer": event.actor_peer.name,
        "other_peer": event.other_peer.name,
        "value": event.value,
        "actor_query_ordinal": event.actor_query_ordinal,
        "other_query_ordinal": event.other_query_ordinal,
        "actor_book_id": event.actor_book_id,
        "actor_xid": event.actor_xid,
        "other_book_id": event.other_book_id,
        "other_xid": event.other_xid,
        "relation_oid": event.relation_oid,
        "stable_row_id": event.stable_row_id,
        "wait_ticket": event.wait_ticket,
        "actor_transport_ticket": event.actor_transport_ticket,
        "other_transport_ticket": event.other_transport_ticket,
        "wal_transaction_id": event.wal_transaction_id,
        "terminal_lsn": event.terminal_lsn,
        "certified_end": event.certified_end,
        "baseline_certified_end": event.baseline_certified_end,
        "baseline_rows": [
            [event.baseline_row_1_id, event.baseline_row_1_value],
            [event.baseline_row_2_id, event.baseline_row_2_value],
        ],
        "final_certified_end": event.final_certified_end,
    }


def compare_holder_disconnect(
    reference: holder_disconnect_reference.HolderDisconnectReference,
    candidate_run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
) -> dict[str, object]:
    """Compare one validated PostgreSQL reference and candidate run by role."""

    if not isinstance(reference, holder_disconnect_reference.HolderDisconnectReference):
        _fail("reference must be a validated HolderDisconnectReference")
    if not isinstance(candidate_run, holder_disconnect_candidate.HolderDisconnectCandidateRun):
        _fail("candidate must be a completed HolderDisconnectCandidateRun")
    method = reference.expected_method
    if (
        not isinstance(method, str)
        or method not in _METHODS
        or not isinstance(candidate_run.expected_method, str)
        or candidate_run.expected_method not in _METHODS
    ):
        _fail("disconnect method must be 'terminate' or 'socket-close'")

    reference_operations, pg = _validate_reference(reference, method=method)
    event_by_kind = _validate_candidate_events(candidate_run, method=method)
    candidate_responses, captures, timeline = _candidate_operations(
        candidate_run, event_by_kind=event_by_kind
    )

    expected_pg_peer = {"A1": "A", "A2": "A", "B1": "B", "B2": "B", "B3": "B", "B4": "O"}
    role_checks: list[dict[str, object]] = []
    for operation in ("A1", "A2", "B1", "B2", "B3", "B4"):
        pg_response = pg["responses"][operation]
        candidate_response = candidate_responses[operation]
        if (
            pg_response["sql"] != candidate_response["sql"]
            or pg_response["command"] != candidate_response["command"]
            or pg_response["ready_status"] != candidate_response["ready_status"]
            or pg_response["rows"] != candidate_response["rows"]
            or pg_response["semantic_descriptor"] != candidate_response["semantic_descriptor"]
        ):
            _fail(f"response role {operation}: PostgreSQL and candidate semantics differ")
        role_checks.append(
            {
                "operation": operation,
                "postgresql_peer": expected_pg_peer[operation],
                "candidate_peer": captures[operation].peer,
                "command_status_rows_descriptor_match": True,
            }
        )

    # B2 may finish after disconnect intent but before teardown completion or
    # backend disappearance. Do not impose an order on those later observations.
    baseline_event = event_by_kind["COMMITTED_BASELINE"]
    publication = event_by_kind["PUBLICATION_COMMITTED"]
    run_end = event_by_kind["RUN_END"]
    b2_dispatch = next(
        event.sequence
        for event in candidate_run.events
        if event.kind == holder_events.Kind.QUERY_DISPATCH
        and event.actor_peer == holder_events.Peer.B
        and event.actor_query_ordinal == 2
    )
    b3_dispatch = next(
        event.sequence
        for event in candidate_run.events
        if event.kind == holder_events.Kind.QUERY_DISPATCH
        and event.actor_peer == holder_events.Peer.B
        and event.actor_query_ordinal == 3
    )
    b3_reply = next(
        event.sequence
        for event in candidate_run.events
        if event.kind == holder_events.Kind.REPLY_READY
        and event.actor_peer == holder_events.Peer.B
        and event.actor_query_ordinal == 3
    )
    if not (b2_dispatch < baseline_event.sequence < b3_dispatch < publication.sequence < b3_reply < run_end.sequence):
        _fail("candidate baseline, B3 receipt, reply, and RUN_END order is invalid")
    b1 = next(
        event
        for event in candidate_run.events
        if event.kind == holder_events.Kind.TXN_BEGIN and event.actor_peer == holder_events.Peer.B
    )
    if (publication.actor_book_id, publication.actor_xid) != (b1.actor_book_id, b1.actor_xid):
        _fail("candidate publication receipt does not identify B's transaction")
    certified_end = _positive_int(candidate_run.certified_end, "candidate certified end")
    if run_end.final_certified_end != publication.certified_end or certified_end != publication.certified_end:
        _fail("candidate run end differs from its B3 publication receipt")

    candidate_baseline_rows = (
        (baseline_event.baseline_row_1_id, baseline_event.baseline_row_1_value),
        (baseline_event.baseline_row_2_id, baseline_event.baseline_row_2_value),
    )
    normalized_candidate_baseline = tuple(
        tuple(str(value) for value in row) for row in candidate_baseline_rows
    )
    pg_baseline = tuple(tuple(row) for row in pg["baseline"]["rows"])
    if normalized_candidate_baseline != pg_baseline or normalized_candidate_baseline != _EXPECTED_BASELINE:
        _fail("PostgreSQL observer and candidate storage baseline rows differ")

    pg_final_rows = tuple(tuple(row) for row in pg["responses"]["B4"]["rows"])
    candidate_final_rows = tuple(tuple(row) for row in candidate_responses["B4"]["rows"])
    if pg_final_rows != candidate_final_rows or pg_final_rows != _EXPECTED_FINAL_ROWS:
        _fail("PostgreSQL observer and candidate B4 final rows differ")

    candidate_disconnect = _candidate_disconnect(
        candidate_run,
        method=method,
        event_by_kind=event_by_kind,
        timeline=timeline,
    )
    expected_timeline_end = _timeline_one(
        timeline, kind="event_eof", context="candidate event stream EOF"
    )
    b_eof = _timeline_one(timeline, kind="peer_eof", peer="B", context="candidate B EOF")
    b_terminate = _timeline_one(
        timeline, kind="terminate_sent", peer="B", context="candidate B Terminate"
    )
    run_end_received = _one(
        [
            item
            for item in timeline
            if item.kind == "event_received" and item.event_sequence == run_end.sequence
        ],
        "candidate RUN_END event_received",
    )
    baseline_accepted = _one(
        [
            item
            for item in timeline
            if item.kind == "event_accepted" and item.event_sequence == baseline_event.sequence
        ],
        "candidate COMMITTED_BASELINE event_accepted",
    )
    b3_query_sent = _timeline_one(
        timeline,
        kind="query_sent",
        operation="B3",
        peer="B",
        context="candidate B3 query_sent",
    )
    if (
        b_eof.sequence <= b_terminate.sequence
        or expected_timeline_end.sequence <= run_end_received.sequence
    ):
        _fail("candidate shutdown timeline does not follow B Terminate and v3 RUN_END")
    if b3_query_sent.sequence <= baseline_accepted.sequence:
        _fail("candidate B3 Query was sent before accepted COMMITTED_BASELINE")

    a_begin = next(
        event
        for event in candidate_run.events
        if event.kind == holder_events.Kind.TXN_BEGIN and event.actor_peer == holder_events.Peer.A
    )
    candidate_transactions = {
        "A": {"book_id": a_begin.actor_book_id, "xid": a_begin.actor_xid},
        "B": {"book_id": b1.actor_book_id, "xid": b1.actor_xid},
    }
    blocked = event_by_kind["BLOCKED"]
    wait_chain = {
        name: _event_as_dict(event_by_kind[name])
        for name in ("BLOCKED", "WAKE_PENDING_RECHECK", "RECHECK_RESULT")
    }
    return {
        "format_version": 1,
        "comparison": "matched under the fixed holder-disconnect contract",
        "method": method,
        "postgresql": {
            "oracle": "PostgreSQL 18.6",
            "trace": str(reference.trace_path),
            "backend_pids": dict(reference.backend_pids),
            "server_version": reference.server_version,
            "server_version_num": reference.server_version_num,
        },
        "candidate": {
            "capture_count": len(captures),
            "event_count": len(candidate_run.events),
            "certified_end": candidate_run.certified_end,
            "source": "candidate controller captures and v3 owner events",
        },
        "response_roles": {
            "postgresql": [pg["responses"][operation] for operation in ("A1", "A2", "B1", "B2", "B3", "B4")],
            "candidate": [candidate_responses[operation] for operation in ("A1", "A2", "B1", "B2", "B3", "B4")],
            "checks": role_checks,
        },
        "waits": {
            "postgresql_confirmed_samples": pg["waits"],
            "candidate_v3_wait_chain": wait_chain,
            "evidence_domains_are_distinct": True,
        },
        "disconnect": {
            "postgresql": pg["disconnect"],
            "candidate": candidate_disconnect,
            "b2_timing": {
                "postgresql_b2_completion_follows_disconnect_intent": True,
                "b2_may_precede_disconnect_completion_or_backend_absence": True,
                "postgresql_b2_completion_sequence": pg["b2_completion_sequence"],
                "postgresql_disconnect_intent_sequence": pg["intent_sequence"],
                "postgresql_disconnect_completion_sequence": pg["completion_sequence"],
                "postgresql_backend_absent_sequence": pg["backend_absent_sequence"],
            },
        },
        "precommit_baseline": {
            "postgresql": {
                "source": "observer O SQL SELECT",
                "peer": "O",
                "dispatch_sequence": pg["baseline_dispatch_sequence"],
                "completion_sequence": pg["baseline_completion_sequence"],
                "rows": [list(row) for row in pg_baseline],
            },
            "candidate": {
                "source": "v3 COMMITTED_BASELINE event; owner-reported committed-storage snapshot",
                "event_sequence": baseline_event.sequence,
                "certified_end": baseline_event.baseline_certified_end,
                "int4_values": [[row[0], row[1]] for row in candidate_baseline_rows],
                "rows": [list(row) for row in normalized_candidate_baseline],
            },
            "rows_match": True,
            "provenance_limit": "event values are validated; live storage provenance is supplied by server integration",
        },
        "publication": {
            "candidate_v3_receipt": _event_as_dict(publication),
            "candidate_run_end": _event_as_dict(run_end),
            "postgresql_counterpart": None,
            "cross_engine_wal_identifier_comparison": False,
        },
        "final_rows": {
            "postgresql": {"source": "observer O final SELECT", "peer": "O", "rows": [list(row) for row in pg_final_rows]},
            "candidate": {"source": "B4 SQL SELECT capture", "peer": "B", "rows": [list(row) for row in candidate_final_rows]},
            "rows_match": True,
        },
        "identities": {
            "postgresql_backend_pids": dict(reference.backend_pids),
            "candidate_transactions": candidate_transactions,
            "cross_engine_identifier_matching": False,
            "candidate_blocked_row": {
                "relation_oid": blocked.relation_oid,
                "stable_row_id": blocked.stable_row_id,
                "wait_ticket": blocked.wait_ticket,
            },
        },
        "cleanup": {
            "postgresql_events": [dict(event) for event in reference.cleanup_events],
            "candidate_b_eof_observed": True,
            "candidate_event_eof_observed": True,
        },
    }


__all__ = ["HolderDisconnectComparisonError", "compare_holder_disconnect"]
