"""Offline controls for the PostgreSQL reference trace adapter."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import struct
import tempfile
import unittest

import reference_trace as reference


_PIDS = {"O": 4100, "A": 4101, "B": 4102}
_TABLE = "bloodpg_multisession.items"
_VERIFY = f"SELECT id, value FROM {_TABLE} ORDER BY id"
_RESET = (
    f"UPDATE {_TABLE} SET value = 10 WHERE id = 1",
    f"UPDATE {_TABLE} SET value = 200 WHERE id = 2",
)
_RESET_BEFORE = {next_name for _previous_name, next_name in reference._RESET_BOUNDARIES}
_RELEASE_TO_WAITER = {
    release: waiter for waiter, release in reference._RC_BLOCKER_PAIRS
}


def _frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _diagnostic(fields: dict[str, str]) -> bytes:
    field_codes = {
        "severity": b"S",
        "severity_nonlocalized": b"V",
        "sqlstate": b"C",
        "message": b"M",
        "file": b"F",
        "line": b"L",
        "routine": b"R",
    }
    output = bytearray()
    for name, value in fields.items():
        output.extend(field_codes[name])
        output.extend(value.encode("utf-8"))
        output.append(0)
    output.append(0)
    return bytes(output)


def _encode_capture(capture: dict[str, object]) -> list[str]:
    frames: list[bytes] = []
    descriptor = capture["descriptor"]
    rows = capture["rows"]
    for kind in capture["protocol"]["message_kinds"]:
        if kind == "T":
            payload = bytearray(struct.pack("!H", len(descriptor)))
            for field in descriptor:
                payload.extend(field["name"].encode("utf-8"))
                payload.append(0)
                payload.extend(
                    struct.pack(
                        "!IhIhih",
                        field["table_oid"],
                        field["attribute_number"],
                        field["type_oid"],
                        field["type_size"],
                        field["type_modifier"],
                        field["format_code"],
                    )
                )
            frames.append(_frame(b"T", payload))
        elif kind == "D":
            row_index = sum(frame[:1] == b"D" for frame in frames)
            payload = bytearray(struct.pack("!H", len(rows[row_index])))
            for value in rows[row_index]:
                if value is None:
                    payload.extend(struct.pack("!i", -1))
                else:
                    raw = value.encode("utf-8")
                    payload.extend(struct.pack("!i", len(raw)))
                    payload.extend(raw)
            frames.append(_frame(b"D", payload))
        elif kind == "C":
            frames.append(_frame(b"C", capture["command"].encode("utf-8") + b"\0"))
        elif kind == "E":
            frames.append(_frame(b"E", _diagnostic(capture["error"])))
        elif kind == "N":
            notice_index = sum(frame[:1] == b"N" for frame in frames)
            frames.append(_frame(b"N", _diagnostic(capture["notices"][notice_index])))
        elif kind == "Z":
            frames.append(_frame(b"Z", capture["protocol"]["ready_status"].encode("ascii")))
        else:
            raise AssertionError(f"unsupported frame kind {kind!r}")
    return [frame.hex() for frame in frames]


def _workload_capture(spec: object) -> dict[str, object]:
    capture = deepcopy(spec.expected)
    for field in capture["descriptor"]:
        if field["table_oid"] == 0:
            field["table_oid"] = 16385
    capture["raw_backend_frames"] = _encode_capture(capture)
    return capture


def _select_capture(rows: list[list[str]], names: list[str], status: str = "I") -> dict[str, object]:
    capture = {
        "command": f"SELECT {len(rows)}",
        "descriptor": [
            {
                "name": name,
                "table_oid": 0,
                "attribute_number": 0,
                "type_oid": 23 if name in {"pg_backend_pid", "id", "value"} else 25,
                "type_size": 4 if name in {"pg_backend_pid", "id", "value"} else -1,
                "type_modifier": -1,
                "format_code": 0,
            }
            for name in names
        ],
        "rows": rows,
        "error": None,
        "notices": [],
        "protocol": {
            "message_kinds": ["T", *("D" for _ in rows), "C", "Z"],
            "ready_status": status,
        },
    }
    capture["raw_backend_frames"] = _encode_capture(capture)
    return capture


def _command_capture(tag: str, status: str = "I") -> dict[str, object]:
    capture = {
        "command": tag,
        "descriptor": [],
        "rows": [],
        "error": None,
        "notices": [],
        "protocol": {"message_kinds": ["C", "Z"], "ready_status": status},
    }
    capture["raw_backend_frames"] = _encode_capture(capture)
    return capture


def _show_capture(value: str, name: str) -> dict[str, object]:
    capture = _select_capture([[value]], [name])
    capture["command"] = "SHOW"
    capture["raw_backend_frames"] = _encode_capture(capture)
    return capture


def _append_workload_query(
    events: list[dict[str, object]],
    *,
    session: str,
    sql: str,
    capture: dict[str, object],
    pids: dict[str, int] | None = None,
) -> tuple[int, int]:
    active_pids = _PIDS if pids is None else pids
    dispatch = len(events) + 1
    events.append(
        {"sequence": dispatch, "event": "query_sent", "session": session, "pid": active_pids[session], "sql": sql}
    )
    completion = len(events) + 1
    events.append(
        {
            "sequence": completion,
            "event": "query_result",
            "session": session,
            "pid": active_pids[session],
            "sql": sql,
            "response": capture,
        }
    )
    return dispatch, completion


def _synthetic_trace(
    *,
    release_response_first: bool = True,
    observer_polls: int = 1,
    blocker_after_release_dispatch: bool = False,
    pids: dict[str, int] | None = None,
) -> list[dict[str, object]]:
    if observer_polls < 1:
        raise ValueError("a blocker requires at least one observer poll")
    active_pids = _PIDS if pids is None else pids
    events: list[dict[str, object]] = []

    def record(event: str, **fields: object) -> int:
        sequence = len(events) + 1
        events.append({"sequence": sequence, "event": event, **fields})
        return sequence

    def query_send(session: str, sql: str, pid: int | None = None) -> int:
        return record("query_sent", session=session, sql=sql, **({} if pid is None else {"pid": pid}))

    def query_result(session: str, sql: str, capture: dict[str, object], pid: int | None = None) -> int:
        return record(
            "query_result",
            session=session,
            sql=sql,
            response=capture,
            **({} if pid is None else {"pid": pid}),
        )

    record("server_process_spawned", details={"process_pid": 4000})
    record("server_ready", details={"process_pid": 4000})
    for session in ("O", "A", "B"):
        sql = "SELECT pg_backend_pid()"
        query_send(session, sql)
        query_result(
            session,
            sql,
            _select_capture([[str(active_pids[session])]], ["pg_backend_pid"]),
        )
        record("backend_identity", session=session, pid=active_pids[session])

    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({active_pids['O']}, {active_pids['A']}, {active_pids['B']}) ORDER BY pid"
    )
    identity_rows = [
        [str(pid), f"bloodpg-m4-{session}"]
        for session, pid in sorted(active_pids.items(), key=lambda item: str(item[1]))
    ]
    setup_queries = (
        (identity_sql, _select_capture(identity_rows, ["pid", "application_name"])),
        ("SHOW server_version", _show_capture("18.6", "server_version")),
        ("SHOW server_version_num", _show_capture("180006", "server_version_num")),
        ("CREATE SCHEMA bloodpg_multisession", _command_capture("CREATE SCHEMA")),
        (f"CREATE TABLE {_TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)", _command_capture("CREATE TABLE")),
        (f"INSERT INTO {_TABLE} (id, value) VALUES (1, 10), (2, 200)", _command_capture("INSERT 0 2")),
        (_VERIFY, _select_capture([["1", "10"], ["2", "200"]], ["id", "value"])),
    )
    for sql, capture in setup_queries:
        query_send("O", sql, active_pids["O"])
        query_result("O", sql, capture, active_pids["O"])

    contract = reference._load_comparator_contract()
    specs = contract.operation_specs
    index = 0
    reset_number = 0
    while index < len(specs):
        spec = specs[index]
        if spec.operation in _RESET_BEFORE:
            for sql in _RESET:
                query_send("O", sql, active_pids["O"])
                query_result("O", sql, _command_capture("UPDATE 1"), active_pids["O"])
            reset_number += 1

        if spec.operation == "disjoint.verify_during_a":
            holder_sql = (
                "SELECT pid::text, state, (xact_start IS NOT NULL)::text "
                f"FROM pg_stat_activity WHERE pid = {active_pids['A']}"
            )
            query_send("O", holder_sql, active_pids["O"])
            query_result(
                "O",
                holder_sql,
                _select_capture([[
                    str(active_pids["A"]), "idle in transaction", "true"
                ]], ["pid", "state", "text"]),
                active_pids["O"],
            )

        waiter_name = _RELEASE_TO_WAITER.get(spec.operation)
        if waiter_name is None:
            _append_workload_query(
                events,
                session=spec.session,
                sql=spec.sql,
                capture=_workload_capture(spec),
                pids=active_pids,
            )
            index += 1
            continue

        waiter = specs[index + 1]
        if waiter.operation != waiter_name:
            raise AssertionError("the fixed comparator release and waiter operations are not adjacent")
        previous_b_sql = next(prior.sql for prior in reversed(specs[:index]) if prior.session == "B")
        waiter_dispatch = query_send("B", waiter.sql, active_pids["B"])
        activity_sql = (
            "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
            f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {active_pids['B']}"
        )
        for poll_index in range(observer_polls):
            query_send("O", activity_sql, active_pids["O"])
            if poll_index + 1 == observer_polls:
                row = [str(active_pids["B"]), "active", "Lock", "transactionid", waiter.sql, f"{{{active_pids['A']}}}"]
            else:
                row = [
                    str(active_pids["B"]),
                    "idle in transaction",
                    "Client",
                    "ClientRead",
                    previous_b_sql,
                    "{}",
                ]
            query_result("O", activity_sql, _select_capture([row], ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"]), active_pids["O"])
        blocker_fields = {
            "session": "O",
            "pid": active_pids["O"],
            "sql": activity_sql,
            "details": {
                "holder_pid": active_pids["A"],
                "waiter_pid": active_pids["B"],
                "blockers": [active_pids["A"]],
                "wait_event": "transactionid",
                "query": waiter.sql,
            },
        }
        if blocker_after_release_dispatch:
            query_send("A", spec.sql, active_pids["A"])
            record("blocker_verified", **blocker_fields)
        else:
            record("blocker_verified", **blocker_fields)
            query_send("A", spec.sql, active_pids["A"])

        if release_response_first:
            query_result("A", spec.sql, _workload_capture(spec), active_pids["A"])
            query_result("B", waiter.sql, _workload_capture(waiter), active_pids["B"])
        else:
            query_result("B", waiter.sql, _workload_capture(waiter), active_pids["B"])
            query_result("A", spec.sql, _workload_capture(spec), active_pids["A"])
        index += 2

    if reset_number != 6:
        raise AssertionError(f"synthetic trace emitted {reset_number} reset pairs")
    record("server_stop_requested", details={"signal": "SIGINT", "process_pid": 4000})
    record(
        "server_stopped_verified",
        details={
            "process_pid": 4000,
            "process_returncode": 0,
            "postmaster_pid_file_absent": True,
        },
    )
    record(
        "cleanup_complete",
        details={
            "server_launch_attempted": True,
            "server_process_pid": 4000,
            "server_process_returncode": 0,
            "cleanup_errors": 0,
        },
    )
    return events


def _write_trace(path: Path, events: list[dict[str, object]]) -> None:
    path.write_text("".join(json.dumps(event, sort_keys=True) + "\n" for event in events), encoding="utf-8")


def _renumber(events: list[dict[str, object]]) -> list[dict[str, object]]:
    changed = deepcopy(events)
    for sequence, event in enumerate(changed, 1):
        event["sequence"] = sequence
    return changed


def _event_by_name(events: list[dict[str, object]], name: str) -> dict[str, object]:
    return next(event for event in events if event.get("event") == name)


def _is_lock_poll(event: dict[str, object]) -> bool:
    response = event.get("response")
    if not isinstance(response, dict):
        return False
    rows = response.get("rows")
    return (
        isinstance(rows, list)
        and bool(rows)
        and isinstance(rows[0], list)
        and len(rows[0]) > 2
        and rows[0][2] == "Lock"
    )


def _swap_ready_and_cleanup(events: list[dict[str, object]]) -> None:
    ready = _event_by_name(events, "server_ready")
    cleanup = _event_by_name(events, "cleanup_complete")
    ready["event"], cleanup["event"] = cleanup["event"], ready["event"]
    ready["details"], cleanup["details"] = cleanup["details"], ready["details"]


class ReferenceTraceTests(unittest.TestCase):
    def extract(self, events: list[dict[str, object]]) -> reference.ReferenceTrace:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            _write_trace(path, events)
            return reference.extract_reference_trace(path)

    def test_extracts_exact_workload_resets_and_keeps_setup_and_observer_separate(self) -> None:
        trace = self.extract(_synthetic_trace(observer_polls=3))
        self.assertEqual(len(trace.operations), 47)
        self.assertEqual(len(trace.resets), 12)
        self.assertEqual([reset.reset_index for reset in trace.resets], [index for index in range(1, 7) for _ in (1, 2)])
        self.assertEqual([reset.row_id for reset in trace.resets], [1, 2] * 6)
        self.assertEqual(len(trace.setup_queries), 10)
        self.assertEqual(len(trace.observer_queries), 7)
        self.assertEqual(trace.backend_pids, _PIDS)
        self.assertEqual(len(trace.workload_responses), 47)

    def test_accepts_mixed_width_identity_rows_in_text_order(self) -> None:
        pids = {"O": 98, "A": 99, "B": 100}
        trace = self.extract(_synthetic_trace(pids=pids))
        identity = next(pair for pair in trace.setup_queries if "application_name" in pair.sql)
        self.assertEqual(trace.backend_pids, pids)
        self.assertEqual(
            identity.capture["rows"],
            [["100", "bloodpg-m4-B"], ["98", "bloodpg-m4-O"], ["99", "bloodpg-m4-A"]],
        )

    def test_rejects_numeric_identity_rows_for_mixed_width_pids(self) -> None:
        pids = {"O": 98, "A": 99, "B": 100}
        events = _synthetic_trace(pids=pids)
        identity_result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and isinstance(event.get("sql"), str)
            and "application_name" in event["sql"]
        )
        capture = identity_result["response"]
        capture["rows"] = [
            [str(pid), f"bloodpg-m4-{session}"]
            for session, pid in sorted(pids.items(), key=lambda item: item[1])
        ]
        capture["raw_backend_frames"] = _encode_capture(capture)
        with self.assertRaisesRegex(reference.ReferenceTraceError, "observer identity query"):
            self.extract(events)

    def test_preserves_both_read_committed_response_completion_orders(self) -> None:
        for release_first in (True, False):
            with self.subTest(release_first=release_first):
                trace = self.extract(_synthetic_trace(release_response_first=release_first))
                by_name = {entry.operation: entry for entry in trace.operations}
                for waiter_name, release_name in reference._RC_BLOCKER_PAIRS:
                    release = by_name[release_name]
                    waiter = by_name[waiter_name]
                    self.assertLess(waiter.dispatch_sequence, release.dispatch_sequence)
                    if release_first:
                        self.assertLess(release.completion_sequence, waiter.completion_sequence)
                    else:
                        self.assertLess(waiter.completion_sequence, release.completion_sequence)
                self.assertEqual(trace.operations[0].operation, "disjoint.a_begin")
                self.assertEqual(trace.operations[-1].operation, "repeatable_read_conflict.verify_final")

    def test_accepts_preliminary_idle_polls_with_the_prior_b_query(self) -> None:
        trace = self.extract(_synthetic_trace(observer_polls=2))
        preliminary = [
            pair
            for pair in trace.observer_queries
            if "pg_blocking_pids" in pair.sql and pair.capture["rows"][0][1] == "idle in transaction"
        ]
        self.assertEqual(len(preliminary), 2)
        self.assertTrue(
            all(pair.capture["rows"][0][4] == "BEGIN ISOLATION LEVEL READ COMMITTED" for pair in preliminary)
        )

    def test_rejects_query_result_paired_with_different_sql(self) -> None:
        events = _synthetic_trace()
        result = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("sql") == "BEGIN ISOLATION LEVEL READ COMMITTED"
        )
        result["sql"] = "ROLLBACK"
        with self.assertRaisesRegex(reference.ReferenceTraceError, "does not match sent SQL"):
            self.extract(events)

    def test_rejects_extra_workload_query(self) -> None:
        events = _synthetic_trace()
        stop_index = next(index for index, event in enumerate(events) if event["event"] == "server_stop_requested")
        extra = [
            {"sequence": 0, "event": "query_sent", "session": "A", "pid": _PIDS["A"], "sql": "SELECT 42"},
            {
                "sequence": 0,
                "event": "query_result",
                "session": "A",
                "pid": _PIDS["A"],
                "sql": "SELECT 42",
                "response": _select_capture([["42"]], ["?column?"]),
            },
        ]
        events[stop_index:stop_index] = extra
        with self.assertRaisesRegex(reference.ReferenceTraceError, "scheduled operations"):
            self.extract(_renumber(events))

    def test_rejects_missing_reset(self) -> None:
        events = _synthetic_trace()
        reset = next(
            event
            for event in events
            if event.get("event") == "query_sent" and event.get("sql") == _RESET[0]
        )
        result = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("sequence") == reset["sequence"] + 1
        )
        reset["sql"] = "SELECT 1"
        result["sql"] = "SELECT 1"
        with self.assertRaisesRegex(reference.ReferenceTraceError, "expected 12 reset UPDATEs"):
            self.extract(events)

    def test_rejects_missing_or_empty_raw_frames_on_reset_and_blocker_poll(self) -> None:
        for target in ("reset", "blocker"):
            for frame_state in ("missing", "empty"):
                with self.subTest(target=target, frame_state=frame_state):
                    events = _synthetic_trace()
                    if target == "reset":
                        result = next(
                            event
                            for event in events
                            if event.get("event") == "query_result" and event.get("sql") == _RESET[0]
                        )
                    else:
                        result = next(
                            event
                            for event in events
                            if event.get("event") == "query_result" and _is_lock_poll(event)
                        )
                    if frame_state == "missing":
                        result["response"].pop("raw_backend_frames")
                    else:
                        result["response"]["raw_backend_frames"] = []
                    with self.assertRaisesRegex(reference.ReferenceTraceError, "raw backend frames"):
                        self.extract(events)

    def test_rejects_parsed_capture_that_disagrees_with_raw_frames(self) -> None:
        events = _synthetic_trace()
        result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and _is_lock_poll(event)
        )
        result["response"]["rows"][0][5] = "{}"
        with self.assertRaisesRegex(reference.ReferenceTraceError, "parsed response fields do not match preserved raw frames"):
            self.extract(events)

    def test_rejects_update_command_tag_for_all_support_selects(self) -> None:
        cases = (
            ("backend identity", lambda event: event.get("sql") == "SELECT pg_backend_pid()"),
            (
                "observer identity list",
                lambda event: isinstance(event.get("sql"), str)
                and "application_name FROM pg_stat_activity" in event["sql"],
            ),
            (
                "holder query",
                lambda event: isinstance(event.get("sql"), str)
                and reference._HOLDER_QUERY.fullmatch(event["sql"]) is not None,
            ),
            (
                "activity poll",
                lambda event: isinstance(event.get("sql"), str)
                and reference._ACTIVITY_QUERY.fullmatch(event["sql"]) is not None,
            ),
        )
        for target, matches in cases:
            baseline = _synthetic_trace(observer_polls=2)
            indices = [
                index
                for index, event in enumerate(baseline)
                if event.get("event") == "query_result" and matches(event)
            ]
            self.assertTrue(indices, target)
            for index in indices:
                with self.subTest(target=target, sequence=baseline[index]["sequence"]):
                    events = _synthetic_trace(observer_polls=2)
                    capture = events[index]["response"]
                    capture["command"] = "UPDATE 1"
                    capture["raw_backend_frames"] = _encode_capture(capture)
                    with self.assertRaisesRegex(reference.ReferenceTraceError, "command tag 'UPDATE 1'"):
                        self.extract(events)

    def test_rejects_wrong_descriptor_for_all_support_selects(self) -> None:
        cases = (
            ("backend identity", lambda event: event.get("sql") == "SELECT pg_backend_pid()"),
            (
                "observer identity list",
                lambda event: isinstance(event.get("sql"), str)
                and "application_name FROM pg_stat_activity" in event["sql"],
            ),
            (
                "holder query",
                lambda event: isinstance(event.get("sql"), str)
                and reference._HOLDER_QUERY.fullmatch(event["sql"]) is not None,
            ),
            (
                "activity poll",
                lambda event: isinstance(event.get("sql"), str)
                and reference._ACTIVITY_QUERY.fullmatch(event["sql"]) is not None,
            ),
        )
        for target, matches in cases:
            baseline = _synthetic_trace(observer_polls=2)
            indices = [
                index
                for index, event in enumerate(baseline)
                if event.get("event") == "query_result" and matches(event)
            ]
            self.assertTrue(indices, target)
            for index in indices:
                with self.subTest(target=target, sequence=baseline[index]["sequence"]):
                    events = _synthetic_trace(observer_polls=2)
                    capture = events[index]["response"]
                    capture["descriptor"][0]["name"] = "wrong_name"
                    capture["raw_backend_frames"] = _encode_capture(capture)
                    with self.assertRaisesRegex(reference.ReferenceTraceError, "descriptor field 0 differs"):
                        self.extract(events)

    def test_rejects_support_select_errors_notices_and_non_idle_status(self) -> None:
        mutations = (
            (
                "error",
                lambda capture: capture.update(
                    command=None,
                    descriptor=[],
                    rows=[],
                    error={
                        "severity": "ERROR",
                        "severity_nonlocalized": "ERROR",
                        "sqlstate": "XX000",
                        "message": "synthetic support query error",
                    },
                    notices=[],
                    protocol={"message_kinds": ["E", "Z"], "ready_status": "I"},
                ),
                "SELECT returned an error",
            ),
            (
                "notice",
                lambda capture: (
                    capture["notices"].append(
                        {
                            "severity": "NOTICE",
                            "severity_nonlocalized": "NOTICE",
                            "message": "synthetic support query notice",
                        }
                    ),
                    capture["protocol"].update(message_kinds=["N", "T", "D", "C", "Z"]),
                ),
                "SELECT returned notices",
            ),
            (
                "non-idle status",
                lambda capture: capture["protocol"].update(ready_status="T"),
                "expected .*'I'",
            ),
        )
        for name, mutate, message in mutations:
            with self.subTest(case=name):
                events = _synthetic_trace()
                result = next(
                    event
                    for event in events
                    if event.get("event") == "query_result"
                    and event.get("sql") == "SELECT pg_backend_pid()"
                )
                capture = result["response"]
                mutate(capture)
                capture["raw_backend_frames"] = _encode_capture(capture)
                with self.assertRaisesRegex(reference.ReferenceTraceError, message):
                    self.extract(events)

    def test_rejects_final_lock_poll_with_wrong_blocker_even_when_frames_match(self) -> None:
        events = _synthetic_trace()
        result = next(
            event
            for event in events
            if event.get("event") == "query_result" and _is_lock_poll(event)
        )
        capture = result["response"]
        capture["rows"][0][5] = "{9999}"
        capture["raw_backend_frames"] = _encode_capture(capture)
        with self.assertRaisesRegex(reference.ReferenceTraceError, "direct blocker set"):
            self.extract(events)

    def test_rejects_reset_while_another_session_query_is_in_flight(self) -> None:
        events = _synthetic_trace()
        trace = self.extract(events)
        pairs = reference.pair_query_events(events)
        reset_pairs = [pair for pair in pairs if pair.sql in _RESET]
        first_reset = min(reset_pairs, key=lambda pair: pair.dispatch_sequence)
        in_flight = reference.QueryPair(
            session="A",
            pid=_PIDS["A"],
            sql="SELECT 123",
            dispatch_sequence=first_reset.dispatch_sequence - 1,
            completion_sequence=first_reset.dispatch_sequence + 1,
            capture=_command_capture("SELECT 1"),
        )
        with self.assertRaisesRegex(reference.ReferenceTraceError, "queries were still in flight"):
            reference._validate_resets(
                reset_pairs,
                trace.operations,
                trace.setup_queries,
                (*pairs, in_flight),
                trace.backend_pids,
            )

    def test_rejects_wrong_direct_blocker(self) -> None:
        events = _synthetic_trace()
        marker = next(event for event in events if event.get("event") == "blocker_verified")
        marker["details"]["blockers"] = [9999]
        with self.assertRaisesRegex(reference.ReferenceTraceError, "exact direct blocker"):
            self.extract(events)

    def test_rejects_blocker_event_that_disagrees_with_observer_row(self) -> None:
        for field, value in (("wait_event", "tuple"), ("sql", "SELECT 1")):
            with self.subTest(field=field):
                events = _synthetic_trace()
                marker = next(event for event in events if event.get("event") == "blocker_verified")
                if field == "wait_event":
                    marker["details"][field] = value
                else:
                    marker[field] = value
                expected_message = "wait event does not match" if field == "wait_event" else "SQL does not match"
                with self.assertRaisesRegex(reference.ReferenceTraceError, expected_message):
                    self.extract(events)

    def test_rejects_blocker_proof_after_holder_release_dispatch(self) -> None:
        with self.assertRaisesRegex(reference.ReferenceTraceError, "before holder release"):
            self.extract(_synthetic_trace(blocker_after_release_dispatch=True))

    def test_rejects_missing_or_inconsistent_lifecycle_evidence(self) -> None:
        cases = (
            (
                "missing ready",
                lambda events: events.pop(next(i for i, e in enumerate(events) if e["event"] == "server_ready")),
                "expected one server_ready event",
            ),
            (
                "swapped ready and cleanup",
                lambda events: _swap_ready_and_cleanup(events),
                "startup, stop, and cleanup events are out of order",
            ),
            (
                "different stopped process",
                lambda events: _event_by_name(events, "server_stopped_verified")["details"].__setitem__("process_pid", 4001),
                "differs from the spawned process",
            ),
            (
                "unsuccessful stop",
                lambda events: _event_by_name(events, "server_stopped_verified")["details"].__setitem__("process_returncode", 1),
                "did not stop successfully",
            ),
            (
                "pid file remains",
                lambda events: _event_by_name(events, "server_stopped_verified")["details"].__setitem__("postmaster_pid_file_absent", False),
                "absence was not verified",
            ),
            (
                "unclean final event",
                lambda events: _event_by_name(events, "cleanup_complete")["details"].__setitem__("cleanup_errors", 1),
                "cleanup was not verified clean",
            ),
        )
        for name, mutate, message in cases:
            with self.subTest(case=name):
                events = _synthetic_trace()
                mutate(events)
                with self.assertRaisesRegex(reference.ReferenceTraceError, message):
                    self.extract(_renumber(events) if name == "missing ready" else events)

    def test_rejects_incomplete_query_and_trace_sequence_gap(self) -> None:
        events = _synthetic_trace()
        result = next(event for event in reversed(events) if event.get("event") == "query_result")
        result["event"] = "unrelated_event"
        with self.assertRaisesRegex(reference.ReferenceTraceError, "incomplete queries"):
            self.extract(events)

        events = _synthetic_trace()
        events[5]["sequence"] += 1
        with self.assertRaisesRegex(reference.ReferenceTraceError, "must follow"):
            self.extract(events)


if __name__ == "__main__":
    unittest.main()
