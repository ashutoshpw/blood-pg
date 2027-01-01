"""Compare validated PostgreSQL and BloodPG deadlock outcome evidence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import deadlock_candidate
import deadlock_events
import deadlock_reference


class DeadlockComparisonError(ValueError):
    """The validated deadlock runs disagree with their predeclared contracts."""


_ROLES = (
    "a_begin",
    "a_row1_update",
    "b_begin",
    "b_row2_update",
    "deadlock_victim",
    "survivor_update",
    "victim_failed_block",
    "victim_rollback",
    "victim_recovery_read",
    "survivor_commit",
    "final_rows",
)
_FINAL_ROWS_BY_VICTIM = {
    "A": (("1", "222"), ("2", "201")),
    "B": (("1", "11"), ("2", "111")),
}
_STABLE_ERROR_FIELDS = ("severity", "severity_nonlocalized", "sqlstate", "message")
_EXPECTED_STABLE_ERRORS = {
    "deadlock": {
        "severity": "ERROR",
        "severity_nonlocalized": "ERROR",
        "sqlstate": "40P01",
        "message": "deadlock detected",
    },
    "failed_block": {
        "severity": "ERROR",
        "severity_nonlocalized": "ERROR",
        "sqlstate": "25P02",
        "message": (
            "current transaction is aborted, commands ignored until end of transaction block"
        ),
    },
}
_CANDIDATE_OPERATION_ROLES = {
    "A1": "a_begin",
    "A2": "a_row1_update",
    "B1": "b_begin",
    "B2": "b_row2_update",
    "A3": "survivor_update",
    "B3": "deadlock_victim",
    "B4": "victim_failed_block",
    "B5": "victim_rollback",
    "B6": "victim_recovery_read",
    "A4": "survivor_commit",
    "B7": "final_rows",
}


def _fail(message: str) -> None:
    raise DeadlockComparisonError(message)


def _projection_by_role(
    projections: Sequence[deadlock_reference.DeadlockResponseProjection],
    context: str,
) -> dict[str, deadlock_reference.DeadlockResponseProjection]:
    by_role: dict[str, deadlock_reference.DeadlockResponseProjection] = {}
    for projection in projections:
        if not isinstance(projection, deadlock_reference.DeadlockResponseProjection):
            _fail(f"{context}: response projection has an unexpected type")
        if projection.role in by_role:
            _fail(f"{context}: duplicate response role {projection.role!r}")
        by_role[projection.role] = projection
    if set(by_role) != set(_ROLES):
        _fail(
            f"{context}: response roles are {sorted(by_role)!r}, "
            f"expected {sorted(_ROLES)!r}"
        )
    return by_role


def _candidate_projections(
    run: deadlock_candidate.DeadlockCandidateRun,
) -> tuple[deadlock_reference.DeadlockResponseProjection, ...]:
    captures: dict[str, deadlock_candidate.QueryCapture] = {}
    for capture in run.captures:
        if not isinstance(capture, deadlock_candidate.QueryCapture):
            _fail("candidate: query capture has an unexpected type")
        if capture.operation in captures:
            _fail(f"candidate: duplicate query capture {capture.operation}")
        captures[capture.operation] = capture
    if set(captures) != set(_CANDIDATE_OPERATION_ROLES):
        _fail(
            f"candidate: query captures are {sorted(captures)!r}, "
            f"expected {sorted(_CANDIDATE_OPERATION_ROLES)!r}"
        )

    projections: list[deadlock_reference.DeadlockResponseProjection] = []
    for capture in run.captures:
        role = _CANDIDATE_OPERATION_ROLES[capture.operation]
        try:
            projections.append(
                deadlock_reference.DeadlockResponseProjection.from_capture(
                    operation=capture.operation,
                    peer=capture.peer,
                    role=role,
                    sql=capture.sql,
                    capture=capture.capture,
                )
            )
        except deadlock_reference.DeadlockReferenceError as error:
            _fail(f"candidate {capture.operation}: cannot project parsed response: {error}")
    return tuple(projections)


def _expected_result(
    role: str,
    *,
    victim: str,
) -> tuple[str | None, str, tuple[tuple[str | None, ...], ...], str | None]:
    if role in {"a_begin", "b_begin"}:
        return "BEGIN", "T", (), None
    if role in {"a_row1_update", "b_row2_update", "survivor_update"}:
        return "UPDATE 1", "T", (), None
    if role == "deadlock_victim":
        return None, "E", (), "40P01"
    if role == "victim_failed_block":
        return None, "E", (), "25P02"
    if role == "victim_rollback":
        return "ROLLBACK", "I", (), None
    if role == "victim_recovery_read":
        return "SELECT 1", "I", (("10",),), None
    if role == "survivor_commit":
        return "COMMIT", "I", (), None
    if role == "final_rows":
        return "SELECT 2", "I", _FINAL_ROWS_BY_VICTIM[victim], None
    _fail(f"unknown deadlock response role {role!r}")


def _validate_projection(
    projection: deadlock_reference.DeadlockResponseProjection,
    *,
    context: str,
    victim: str,
) -> None:
    expected = _expected_result(projection.role, victim=victim)
    actual = (projection.command, projection.ready_status, projection.rows, projection.sqlstate)
    if actual != expected:
        _fail(
            f"{context} {projection.role}: command/status/rows/SQLSTATE "
            f"{actual!r}, expected {expected!r} for victim {victim}"
        )


def _error_fields(value: object, context: str) -> dict[str, str]:
    if not isinstance(value, Mapping) or any(
        not isinstance(name, str) or not isinstance(field, str)
        for name, field in value.items()
    ):
        _fail(f"{context}: ErrorResponse fields are missing or malformed")
    return dict(value)


def _require_stable_error(
    fields: Mapping[str, str],
    *,
    kind: str,
    context: str,
) -> dict[str, str]:
    expected = _EXPECTED_STABLE_ERRORS[kind]
    stable = {name: fields.get(name, "") for name in _STABLE_ERROR_FIELDS}
    if stable != expected:
        _fail(f"{context}: stable ErrorResponse fields {stable!r}, expected {expected!r}")
    return stable


def _single_capture_error(
    captures: Mapping[str, deadlock_candidate.QueryCapture],
    operation: str,
) -> tuple[dict[str, str], list[str]]:
    capture = captures[operation].capture
    fields = _error_fields(capture.get("error"), f"candidate {operation}")
    raw_frames = capture.get("raw_backend_frames")
    if not isinstance(raw_frames, (list, tuple)) or not raw_frames or any(
        not isinstance(frame, str) for frame in raw_frames
    ):
        _fail(f"candidate {operation}: raw backend frames are missing or malformed")
    return fields, list(raw_frames)


def _pg_waits(
    reference: deadlock_reference.DeadlockReference,
    reference_by_operation: Mapping[str, deadlock_reference.DeadlockResponseProjection],
) -> dict[str, dict[str, object]]:
    if not isinstance(reference.cycle, Mapping) or set(reference.cycle) != {"a", "b"}:
        _fail("PostgreSQL: validated cycle summary is malformed")
    backend_pids = reference.backend_pids
    if set(backend_pids) != {"O", "A", "B"} or any(
        type(backend_pids[peer]) is not int or backend_pids[peer] <= 0
        for peer in ("O", "A", "B")
    ) or len(set(backend_pids.values())) != 3:
        _fail("PostgreSQL: observer and A/B backend identities are incomplete or aliased")
    expected = {
        "A": ("a", "B", "A3"),
        "B": ("b", "A", "B3"),
    }
    result: dict[str, dict[str, object]] = {}
    for peer, (cycle_key, blocker_peer, operation) in expected.items():
        edge = reference.cycle.get(cycle_key)
        if not isinstance(edge, Mapping):
            _fail(f"PostgreSQL: cycle edge for peer {peer} is malformed")
        expected_pid = backend_pids[peer]
        expected_blocker = backend_pids[blocker_peer]
        if edge.get("pid") != expected_pid or edge.get("blockers") != [expected_blocker]:
            _fail(f"PostgreSQL: cycle edge for peer {peer} does not name its reciprocal blocker")
        if edge.get("query") != reference_by_operation[operation].sql:
            _fail(f"PostgreSQL: cycle edge for peer {peer} differs from its captured query")
        if edge.get("wait_event_type") != "Lock" or edge.get("wait_event") != "transactionid":
            _fail(f"PostgreSQL: peer {peer} did not retain the expected transactionid lock wait")
        result[peer] = {
            "peer": peer,
            "pid": expected_pid,
            "blocker_peer": blocker_peer,
            "blocker_pid": expected_blocker,
            "query": edge["query"],
            "wait_event_type": edge["wait_event_type"],
            "wait_event": edge["wait_event"],
        }
    return result


def _event_operation(event: deadlock_events.Event) -> str:
    if event.actor_peer == deadlock_events.Peer.A and event.actor_query_ordinal == 3:
        return "A3"
    if event.actor_peer == deadlock_events.Peer.B and event.actor_query_ordinal == 3:
        return "B3"
    _fail(f"candidate: {event.kind.name} has no fixed deadlock operation identity")


def _wait_event_dict(event: deadlock_events.Event) -> dict[str, object]:
    return {
        "kind": event.kind.name,
        "sequence": event.sequence,
        "actor_peer": event.actor_peer.name,
        "other_peer": event.other_peer.name,
        "actor_query_ordinal": event.actor_query_ordinal,
        "other_query_ordinal": event.other_query_ordinal,
        "actor_book_id": event.actor_book_id,
        "actor_xid": event.actor_xid,
        "other_book_id": event.other_book_id,
        "other_xid": event.other_xid,
        "relation_oid": event.relation_oid,
        "stable_row_id": event.stable_row_id,
        "wait_ticket": event.wait_ticket,
        "victim_book_id": event.victim_book_id,
        "victim_xid": event.victim_xid,
        "survivor_book_id": event.survivor_book_id,
        "survivor_xid": event.survivor_xid,
        "victim_wait_ticket": event.victim_wait_ticket,
        "survivor_wait_ticket": event.survivor_wait_ticket,
    }


def _blood_waits(
    run: deadlock_candidate.DeadlockCandidateRun,
) -> dict[str, object]:
    events = run.events
    blocked = [event for event in events if event.kind == deadlock_events.Kind.BLOCKED]
    wakes = [event for event in events if event.kind == deadlock_events.Kind.WAKE]
    rechecks = [event for event in events if event.kind == deadlock_events.Kind.RECHECK]
    victims = [event for event in events if event.kind == deadlock_events.Kind.DEADLOCK_VICTIM]
    if (len(blocked), len(wakes), len(rechecks), len(victims)) != (2, 1, 1, 1):
        _fail("candidate: owner stream is missing or duplicating a deadlock wait event")

    edge_by_operation: dict[str, deadlock_events.Event] = {}
    expected_edges = {
        "A3": (deadlock_events.Peer.A, 3, deadlock_events.Peer.B, 2, 2),
        "B3": (deadlock_events.Peer.B, 3, deadlock_events.Peer.A, 2, 1),
    }
    for event in blocked:
        operation = _event_operation(event)
        if operation in edge_by_operation:
            _fail(f"candidate: duplicate BLOCKED evidence for {operation}")
        actor_peer, actor_ordinal, other_peer, other_ordinal, row_id = expected_edges[operation]
        if (
            event.actor_peer != actor_peer
            or event.actor_query_ordinal != actor_ordinal
            or event.other_peer != other_peer
            or event.other_query_ordinal != other_ordinal
            or event.relation_oid != deadlock_events.EXPECTED_RELATION_OID
            or event.stable_row_id != row_id
            or event.wait_ticket <= 0
            or event.actor_book_id != event.other_book_id
            or event.actor_xid <= 0
            or event.other_xid <= 0
            or event.actor_xid == event.other_xid
        ):
            _fail(f"candidate: {operation} BLOCKED evidence does not preserve the fixed row edge")
        edge_by_operation[operation] = event
    if set(edge_by_operation) != set(expected_edges):
        _fail("candidate: owner stream does not contain both fixed reciprocal wait edges")

    a3 = edge_by_operation["A3"]
    b3 = edge_by_operation["B3"]
    for event, kind in ((wakes[0], "WAKE"), (rechecks[0], "RECHECK")):
        if (
            event.actor_peer != a3.actor_peer
            or event.other_peer != a3.other_peer
            or event.actor_query_ordinal != a3.actor_query_ordinal
            or event.other_query_ordinal != a3.other_query_ordinal
            or event.actor_book_id != a3.actor_book_id
            or event.actor_xid != a3.actor_xid
            or event.other_book_id != a3.other_book_id
            or event.other_xid != a3.other_xid
            or event.relation_oid != a3.relation_oid
            or event.stable_row_id != a3.stable_row_id
            or event.wait_ticket != a3.wait_ticket
        ):
            _fail(f"candidate: {kind} does not preserve the A3/B2 row-2 wait identity")
    if rechecks[0].value != 1:
        _fail("candidate: A3 wake did not finish with a successful predicate recheck")

    begin_events = [event for event in events if event.kind == deadlock_events.Kind.TXN_BEGIN]
    begin_by_peer = {event.actor_peer: event for event in begin_events}
    expected_peers = {deadlock_events.Peer.A, deadlock_events.Peer.B}
    if len(begin_events) != 2 or set(begin_by_peer) != expected_peers:
        _fail("candidate: owner stream does not preserve both transaction identities")
    victim_event = victims[0]
    a_begin = begin_by_peer[deadlock_events.Peer.A]
    b_begin = begin_by_peer[deadlock_events.Peer.B]
    a_transaction = (a_begin.actor_book_id, a_begin.actor_xid)
    b_transaction = (b_begin.actor_book_id, b_begin.actor_xid)
    if (
        (a3.actor_book_id, a3.actor_xid) != a_transaction
        or (a3.other_book_id, a3.other_xid) != b_transaction
        or (b3.actor_book_id, b3.actor_xid) != b_transaction
        or (b3.other_book_id, b3.other_xid) != a_transaction
    ):
        _fail("candidate: BLOCKED edges do not preserve the A/B transaction identities")
    if a3.wait_ticket == b3.wait_ticket:
        _fail("candidate: reciprocal BLOCKED edges reuse a wait ticket")
    if (
        victim_event.actor_peer != deadlock_events.Peer.B
        or victim_event.other_peer != deadlock_events.Peer.A
        or (victim_event.victim_book_id, victim_event.victim_xid)
        != (b_begin.actor_book_id, b_begin.actor_xid)
        or (victim_event.survivor_book_id, victim_event.survivor_xid)
        != (a_begin.actor_book_id, a_begin.actor_xid)
        or victim_event.victim_wait_ticket != b3.wait_ticket
        or victim_event.survivor_wait_ticket != a3.wait_ticket
    ):
        _fail("candidate: DEADLOCK_VICTIM does not preserve B as victim and A as survivor")

    return {
        "transactions": {
            "A": {
                "peer": "A",
                "book_id": a_begin.actor_book_id,
                "xid": a_begin.actor_xid,
            },
            "B": {
                "peer": "B",
                "book_id": b_begin.actor_book_id,
                "xid": b_begin.actor_xid,
            },
        },
        "blocked": [
            {"operation": operation, **_wait_event_dict(edge_by_operation[operation])}
            for operation in ("A3", "B3")
        ],
        "wake": _wait_event_dict(wakes[0]),
        "recheck": _wait_event_dict(rechecks[0]),
        "deadlock_victim": _wait_event_dict(victim_event),
    }


def _one_timeline_sequence(
    run: deadlock_candidate.DeadlockCandidateRun,
    *,
    kind: str,
    operation: str,
) -> int:
    matches = [
        item.sequence
        for item in run.timeline
        if item.kind == kind and item.operation == operation
    ]
    if len(matches) != 1:
        _fail(
            f"candidate: expected one {kind} timeline record for {operation}, "
            f"found {len(matches)}"
        )
    return matches[0]


def _projection_order(
    projection: deadlock_reference.DeadlockResponseProjection,
    *,
    context: str,
) -> tuple[int, int]:
    dispatch = projection.dispatch_sequence
    completion = projection.completion_sequence
    if type(dispatch) is not int or type(completion) is not int:
        _fail(f"{context}: PostgreSQL query order was not retained")
    if dispatch <= 0 or completion <= dispatch:
        _fail(f"{context}: PostgreSQL query order is invalid")
    return dispatch, completion


def compare_deadlock(
    reference: deadlock_reference.DeadlockReference,
    candidate: deadlock_candidate.DeadlockCandidateRun,
) -> dict[str, object]:
    """Compare validated PG and candidate outcomes by operation role.

    PostgreSQL can choose either victim. The Blood candidate contract fixes B
    as victim, so each run is checked against its own concrete branch and the
    final rows are not compared byte-for-byte when the victim identities differ.
    """

    if not isinstance(reference, deadlock_reference.DeadlockReference):
        _fail("reference must be a validated DeadlockReference")
    if not isinstance(candidate, deadlock_candidate.DeadlockCandidateRun):
        _fail("candidate must be a validated DeadlockCandidateRun")
    expected_reference_survivor = "B" if reference.victim == "A" else "A"
    if reference.victim not in {"A", "B"} or reference.survivor != expected_reference_survivor:
        _fail("PostgreSQL reference victim/survivor identities are inconsistent")
    if candidate.victim != "B" or candidate.survivor != "A":
        _fail("candidate must preserve the fixed B-victim/A-survivor branch")

    reference_by_role = _projection_by_role(reference.response_projection, "PostgreSQL")
    candidate_projection = _candidate_projections(candidate)
    candidate_by_role = _projection_by_role(candidate_projection, "candidate")
    reference_by_operation = {item.operation: item for item in reference.response_projection}
    candidate_by_operation = {item.operation: item for item in candidate_projection}
    if set(reference_by_operation) != {
        "A1",
        "A2",
        "B1",
        "B2",
        "A3",
        "B3",
        "victim_failed_block",
        "victim_rollback",
        "victim_recovery_read",
        "survivor_commit",
        "final_rows",
    }:
        _fail("PostgreSQL: response projection operation identities are incomplete")

    expected_reference_peers = {
        "a_begin": "A",
        "a_row1_update": "A",
        "b_begin": "B",
        "b_row2_update": "B",
        "deadlock_victim": reference.victim,
        "survivor_update": reference.survivor,
        "victim_failed_block": reference.victim,
        "victim_rollback": reference.victim,
        "victim_recovery_read": reference.victim,
        "survivor_commit": reference.survivor,
        "final_rows": "O",
    }
    expected_candidate_peers = {
        "a_begin": "A",
        "a_row1_update": "A",
        "b_begin": "B",
        "b_row2_update": "B",
        "deadlock_victim": "B",
        "survivor_update": "A",
        "victim_failed_block": "B",
        "victim_rollback": "B",
        "victim_recovery_read": "B",
        "survivor_commit": "A",
        "final_rows": "B",
    }
    same_victim = reference.victim == candidate.victim
    role_checks: list[dict[str, object]] = []
    for role in _ROLES:
        pg_response = reference_by_role[role]
        blood_response = candidate_by_role[role]
        if pg_response.peer != expected_reference_peers[role]:
            _fail(
                f"PostgreSQL {role}: peer {pg_response.peer!r} "
                "does not match the selected branch"
            )
        if blood_response.peer != expected_candidate_peers[role]:
            _fail(
                f"candidate {role}: peer {blood_response.peer!r} "
                "differs from the fixed peer mapping"
            )
        _validate_projection(pg_response, context="PostgreSQL", victim=reference.victim)
        _validate_projection(blood_response, context="candidate", victim=candidate.victim)
        if role != "final_rows":
            pg_result = (
                pg_response.command,
                pg_response.ready_status,
                pg_response.rows,
                pg_response.sqlstate,
            )
            blood_result = (
                blood_response.command,
                blood_response.ready_status,
                blood_response.rows,
                blood_response.sqlstate,
            )
            if pg_result != blood_result:
                _fail(f"response role {role}: PostgreSQL {pg_result!r}, candidate {blood_result!r}")
        role_checks.append(
            {
                "role": role,
                "postgresql_peer": pg_response.peer,
                "candidate_peer": blood_response.peer,
                "contract_valid": True,
                **(
                    {
                        "rows_equal_across_engines": pg_response.rows == blood_response.rows,
                        "difference_explained_by_victim_selection": not same_victim,
                    }
                    if role == "final_rows"
                    else {}
                ),
            }
        )

    for operation in ("A1", "A2", "B1", "B2", "A3", "B3"):
        pg_response = reference_by_operation[operation]
        blood_response = candidate_by_operation[operation]
        if pg_response.sql != blood_response.sql:
            _fail(
                f"query operation {operation}: PostgreSQL SQL {pg_response.sql!r}, "
                f"candidate SQL {blood_response.sql!r}"
            )
    for role in (
        "victim_failed_block",
        "victim_rollback",
        "victim_recovery_read",
        "survivor_commit",
        "final_rows",
    ):
        if reference_by_role[role].sql != candidate_by_role[role].sql:
            _fail(f"response role {role}: PostgreSQL and candidate SQL differ")

    if reference.final_rows != reference_by_role["final_rows"].rows:
        _fail("PostgreSQL final rows differ from its retained observer response")
    if reference.final_rows != _FINAL_ROWS_BY_VICTIM[reference.victim]:
        _fail(f"PostgreSQL final rows do not match the {reference.victim}-victim branch")
    if candidate.final_rows != candidate_by_role["final_rows"].rows:
        _fail("candidate final rows differ from its retained final response")
    if candidate.final_rows != _FINAL_ROWS_BY_VICTIM["B"]:
        _fail("candidate final rows do not match the fixed B-victim branch")

    pg_recovery_dispatch, pg_recovery_completion = _projection_order(
        reference_by_role["victim_recovery_read"], context="PostgreSQL recovery read"
    )
    pg_commit_dispatch, _pg_commit_completion = _projection_order(
        reference_by_role["survivor_commit"], context="PostgreSQL survivor commit"
    )
    if pg_recovery_completion >= pg_commit_dispatch:
        _fail("PostgreSQL recovery read did not complete before survivor commit dispatch")
    blood_recovery_completion = _one_timeline_sequence(
        candidate, kind="query_result", operation="B6"
    )
    blood_commit_dispatch = _one_timeline_sequence(candidate, kind="query_sent", operation="A4")
    if blood_recovery_completion >= blood_commit_dispatch:
        _fail("candidate recovery read did not complete before survivor commit dispatch")

    postgresql_waits = _pg_waits(reference, reference_by_operation)
    blood_waits = _blood_waits(candidate)

    candidate_captures = {item.operation: item for item in candidate.captures}
    pg_deadlock_fields = _error_fields(
        reference.deadlock_error_fields, "PostgreSQL deadlock victim"
    )
    pg_failed_fields = _error_fields(
        reference.failed_block_error_fields, "PostgreSQL failed-block query"
    )
    blood_deadlock_fields, blood_deadlock_frames = _single_capture_error(candidate_captures, "B3")
    blood_failed_fields, blood_failed_frames = _single_capture_error(candidate_captures, "B4")
    stable_errors = {
        "deadlock": {
            "postgresql": _require_stable_error(
                pg_deadlock_fields, kind="deadlock", context="PostgreSQL deadlock victim"
            ),
            "candidate": _require_stable_error(
                blood_deadlock_fields, kind="deadlock", context="candidate B3"
            ),
        },
        "failed_block": {
            "postgresql": _require_stable_error(
                pg_failed_fields, kind="failed_block", context="PostgreSQL failed-block query"
            ),
            "candidate": _require_stable_error(
                blood_failed_fields, kind="failed_block", context="candidate B4"
            ),
        },
    }
    if pg_deadlock_fields.get("sqlstate") != reference_by_role["deadlock_victim"].sqlstate:
        _fail("PostgreSQL deadlock SQLSTATE differs between projection and diagnostics")
    if pg_failed_fields.get("sqlstate") != reference_by_role["victim_failed_block"].sqlstate:
        _fail("PostgreSQL failed-block SQLSTATE differs between projection and diagnostics")
    if blood_deadlock_fields.get("sqlstate") != candidate_by_role["deadlock_victim"].sqlstate:
        _fail("candidate deadlock SQLSTATE differs between projection and diagnostics")
    if blood_failed_fields.get("sqlstate") != candidate_by_role["victim_failed_block"].sqlstate:
        _fail("candidate failed-block SQLSTATE differs between projection and diagnostics")

    same_final_rows = reference.final_rows == candidate.final_rows
    if same_final_rows != same_victim:
        _fail("final-row equality does not agree with the predeclared victim branches")

    return {
        "format_version": 1,
        "comparison": "matched under role and branch contracts",
        "reference_trace": str(reference.trace_path),
        "victim_selection": {
            "postgresql": {"victim": reference.victim, "survivor": reference.survivor},
            "candidate": {"victim": candidate.victim, "survivor": candidate.survivor},
            "same_victim": same_victim,
            "different_victims_allowed": True,
        },
        "identities": {
            "postgresql_backend_pids": dict(reference.backend_pids),
            "candidate_transactions": blood_waits["transactions"],
        },
        "response_roles": {
            "postgresql": [item.as_dict() for item in reference.response_projection],
            "candidate": [item.as_dict() for item in candidate_projection],
            "checks": role_checks,
        },
        "waits": {
            "postgresql": postgresql_waits,
            "candidate_owner_events": blood_waits,
            "evidence_domains_are_distinct": True,
        },
        "ordering": {
            "postgresql_recovery_before_commit": {
                "verified": True,
                "recovery_completion_sequence": pg_recovery_completion,
                "survivor_commit_dispatch_sequence": pg_commit_dispatch,
            },
            "candidate_recovery_before_commit": {
                "verified": True,
                "recovery_timeline_sequence": blood_recovery_completion,
                "survivor_commit_timeline_sequence": blood_commit_dispatch,
            },
        },
        "stable_error_fields": stable_errors,
        "diagnostics": {
            "postgresql": {
                "deadlock": pg_deadlock_fields,
                "failed_block": pg_failed_fields,
            },
            "candidate": {
                "deadlock": blood_deadlock_fields,
                "failed_block": blood_failed_fields,
            },
            "raw_backend_frames": {
                "postgresql": {
                    "deadlock": list(reference.deadlock_raw_backend_frames),
                    "failed_block": list(reference.failed_block_raw_backend_frames),
                },
                "candidate": {
                    "deadlock": blood_deadlock_frames,
                    "failed_block": blood_failed_frames,
                },
            },
            "postgresql_only_fields_are_preserved_not_compared": [
                "detail",
                "hint",
                "where",
                "file",
                "line",
                "routine",
            ],
        },
        "final_rows": {
            "postgresql": {"peer": "O", "rows": [list(row) for row in reference.final_rows]},
            "candidate": {"peer": "B", "rows": [list(row) for row in candidate.final_rows]},
            "same_rows": same_final_rows,
            "difference_allowed_for_opposite_victims": not same_victim,
        },
        "blood_publication": {
            "certified_end": candidate.certified_end,
            "evidence": "validated Blood owner-event receipt; no PostgreSQL WAL comparison",
        },
    }


__all__ = ["DeadlockComparisonError", "compare_deadlock"]
