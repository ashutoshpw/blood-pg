"""Offline mutation controls for the separate deadlock trace adapter."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import struct
import tempfile
import unittest

import deadlock_reference as deadlock
import reference_trace


_PIDS = {"O": 4100, "A": 4101, "B": 4102}
_TABLE = deadlock.TABLE


def _frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _cstring(value: str) -> bytes:
    return value.encode("utf-8") + b"\0"


def _capture(messages: list[tuple[bytes, bytes]]) -> dict[str, object]:
    oracle = reference_trace._load_reference_harness().oracle
    raw = [_frame(kind, payload).hex() for kind, payload in messages]
    return oracle.parse_simple_query_response(oracle.decode_backend_frames(raw))


def _command_capture(tag: str, status: str = "I") -> dict[str, object]:
    return _capture([(b"C", _cstring(tag)), (b"Z", status.encode("ascii"))])


def _select_capture(
    rows: list[list[str]],
    names: list[str],
    status: str = "I",
    command_tag: str | None = None,
) -> dict[str, object]:
    descriptor = bytearray(struct.pack("!H", len(names)))
    types = {"id": (23, 4), "value": (23, 4), "pg_backend_pid": (23, 4)}
    for name in names:
        type_oid, type_size = types.get(name, (25, -1))
        descriptor.extend(_cstring(name))
        descriptor.extend(struct.pack("!IhIhih", 0, 0, type_oid, type_size, -1, 0))
    messages = [(b"T", bytes(descriptor))]
    for row in rows:
        payload = bytearray(struct.pack("!H", len(row)))
        for value in row:
            encoded = value.encode("utf-8")
            payload.extend(struct.pack("!i", len(encoded)))
            payload.extend(encoded)
        messages.append((b"D", bytes(payload)))
    messages.extend(
        [
            (b"C", _cstring(command_tag or f"SELECT {len(rows)}")),
            (b"Z", status.encode("ascii")),
        ]
    )
    return _capture(messages)


def _error_capture(
    fields: list[tuple[str, str]],
) -> dict[str, object]:
    codes = {
        "severity": b"S",
        "severity_nonlocalized": b"V",
        "sqlstate": b"C",
        "message": b"M",
        "detail": b"D",
        "hint": b"H",
        "where": b"W",
        "file": b"F",
        "line": b"L",
        "routine": b"R",
    }
    payload = bytearray()
    for name, value in fields:
        payload.extend(codes[name])
        payload.extend(_cstring(value))
    payload.append(0)
    return _capture([(b"E", bytes(payload)), (b"Z", b"E")])


def _write_trace(path: Path, events: list[dict[str, object]]) -> Path:
    for index, event in enumerate(events, 1):
        event["sequence"] = index
        event["monotonic_ns"] = index * 1000
    path.write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in events),
        encoding="utf-8",
    )
    return path


def _move_query_pair_before(
    events: list[dict[str, object]],
    session: str,
    sql: str,
    target_session: str,
    target_sql: str,
    occurrence: int = 0,
) -> None:
    sent = [
        event
        for event in events
        if event.get("session") == session
        and event.get("sql") == sql
        and event.get("event") == "query_sent"
    ]
    try:
        query_sent = sent[occurrence]
    except IndexError as error:
        raise AssertionError(f"missing query occurrence {occurrence} for {session} {sql!r}") from error
    query_sent_index = events.index(query_sent)
    query_result = next(
        (
            event
            for event in events[query_sent_index + 1 :]
            if event.get("event") == "query_result"
            and event.get("session") == session
            and event.get("sql") == sql
        ),
        None,
    )
    if query_result is None:
        raise AssertionError(f"expected a complete query pair for {session} {sql!r}")
    pair = [query_sent, query_result]
    for event in pair:
        events.remove(event)
    target_index = next(
        index
        for index, event in enumerate(events)
        if event.get("event") == "query_sent"
        and event.get("session") == target_session
        and event.get("sql") == target_sql
    )
    events[target_index:target_index] = pair


def _move_query_result_before(
    events: list[dict[str, object]],
    session: str,
    sql: str,
    target_session: str,
    target_sql: str,
) -> None:
    result = next(
        event
        for event in events
        if event.get("event") == "query_result"
        and event.get("session") == session
        and event.get("sql") == sql
    )
    events.remove(result)
    target_index = next(
        index
        for index, event in enumerate(events)
        if event.get("event") == "query_sent"
        and event.get("session") == target_session
        and event.get("sql") == target_sql
    )
    events.insert(target_index, result)


def _move_identity_triples_before(
    events: list[dict[str, object]],
    sessions: tuple[str, ...],
    target_event: dict[str, object],
) -> None:
    triples: list[dict[str, object]] = []
    for session in sessions:
        sent = next(
            event
            for event in events
            if event.get("event") == "query_sent"
            and event.get("session") == session
            and event.get("sql") == "SELECT pg_backend_pid()"
        )
        sent_index = events.index(sent)
        result = next(
            event
            for event in events[sent_index + 1 :]
            if event.get("event") == "query_result"
            and event.get("session") == session
            and event.get("sql") == "SELECT pg_backend_pid()"
        )
        identity = next(
            event
            for event in events
            if event.get("event") == "backend_identity" and event.get("session") == session
        )
        triple = [sent, result, identity]
        for event in triple:
            events.remove(event)
        triples.extend(triple)
    target_index = events.index(target_event)
    events[target_index:target_index] = triples


def _rewrite_error_evidence(
    events: list[dict[str, object]],
    session: str,
    sql: str,
    field: str,
    value: str | None,
) -> None:
    result_event = next(
        event
        for event in events
        if event.get("event") == "query_result"
        and event.get("session") == session
        and event.get("sql") == sql
    )
    response = result_event["response"]
    if not isinstance(response, dict) or not isinstance(response.get("error"), dict):
        raise AssertionError(f"missing original error capture for {session} {sql!r}")
    original_fields = response["error"]
    fields: list[tuple[str, str]] = []
    for name, field_value in original_fields.items():
        if name == field:
            if value is not None:
                fields.append((name, value))
        else:
            fields.append((name, field_value))
    if field not in original_fields and value is not None:
        fields.append((field, value))
    capture = _error_capture(fields)
    result_event["response"] = capture

    outcome_event = next(event for event in events if event.get("event") == "deadlock_outcome_verified")
    outcome_details = outcome_event["details"]
    if not isinstance(outcome_details, dict):
        raise AssertionError("missing outcome summary details")
    prefix = "deadlock" if capture["error"]["sqlstate"] == "40P01" else "failed_block"
    outcome_details[f"{prefix}_error_fields"] = capture["error"]
    outcome_details[f"{prefix}_raw_backend_frames"] = capture["raw_backend_frames"]


def _rewrite_select_result(
    events: list[dict[str, object]],
    session: str,
    sql: str,
    rows: list[list[str]],
    names: list[str],
    occurrence: int = 0,
    status: str = "I",
    command_tag: str | None = None,
) -> None:
    results = [
        event
        for event in events
        if event.get("event") == "query_result"
        and event.get("session") == session
        and event.get("sql") == sql
    ]
    results[occurrence]["response"] = _select_capture(
        rows,
        names,
        status=status,
        command_tag=command_tag,
    )


def _synthetic_trace(victim: str, pids: dict[str, int] | None = None) -> list[dict[str, object]]:
    if victim not in {"A", "B"}:
        raise ValueError("victim must be A or B")
    pids = _PIDS if pids is None else pids
    harness = reference_trace._load_reference_harness()
    sql_a = harness.DEADLOCK_SQL_A
    sql_b = harness.DEADLOCK_SQL_B
    pid_o, pid_a, pid_b = (pids[name] for name in ("O", "A", "B"))
    cycle = {
        "a": {
            "pid": pid_a,
            "query": sql_a,
            "wait_event_type": "Lock",
            "wait_event": "transactionid",
            "blockers": [pid_b],
        },
        "b": {
            "pid": pid_b,
            "query": sql_b,
            "wait_event_type": "Lock",
            "wait_event": "transactionid",
            "blockers": [pid_a],
        },
    }
    deadlock_fields = [
        ("severity", "ERROR"),
        ("severity_nonlocalized", "ERROR"),
        ("sqlstate", "40P01"),
        ("message", "deadlock detected"),
        (
            "detail",
            f"Process {pid_a} waits for ShareLock on transaction 757; blocked by process {pid_b}.\n"
            f"Process {pid_b} waits for ShareLock on transaction 758; blocked by process {pid_a}.",
        ),
        ("hint", "See server log for query details."),
        ("where", 'while updating tuple (0,1) in relation "items"'),
        ("file", "deadlock.c"),
        ("line", "1133"),
        ("routine", "DeadLockReport"),
    ]
    failed_fields = [
        ("severity", "ERROR"),
        ("severity_nonlocalized", "ERROR"),
        ("sqlstate", "25P02"),
        (
            "message",
            "current transaction is aborted, commands ignored until end of transaction block",
        ),
        ("file", "postgres.c"),
        ("line", "1136"),
        ("routine", "exec_simple_query"),
    ]
    deadlock_error = _error_capture(deadlock_fields)
    failed_error = _error_capture(failed_fields)
    deadlock_rows = [["1", "222"], ["2", "201"]] if victim == "A" else [["1", "11"], ["2", "111"]]
    events: list[dict[str, object]] = []

    def record(event: str, **fields: object) -> dict[str, object]:
        item: dict[str, object] = {"event": event, **fields}
        events.append(item)
        return item

    def query(session: str, sql: str, capture: dict[str, object], pid: int | None = None) -> None:
        record("query_sent", session=session, sql=sql, **({} if pid is None else {"pid": pid}))
        record("query_result", session=session, sql=sql, response=capture, **({} if pid is None else {"pid": pid}))

    def send(session: str, sql: str, pid: int) -> None:
        record("query_sent", session=session, pid=pid, sql=sql)

    def result(session: str, sql: str, capture: dict[str, object], pid: int) -> None:
        record("query_result", session=session, pid=pid, sql=sql, response=capture)

    record("server_process_spawned", details={"process_pid": 4000})
    record("server_ready", details={"process_pid": 4000})
    for name, pid in (("O", pid_o), ("A", pid_a), ("B", pid_b)):
        query(name, "SELECT pg_backend_pid()", _select_capture([[str(pid)]], ["pg_backend_pid"]))
        record("backend_identity", session=name, pid=pid)

    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({pid_o}, {pid_a}, {pid_b}) ORDER BY pid"
    )
    identity_rows = [
        [str(pid), f"bloodpg-m4-{name}"]
        for name, pid in sorted(pids.items(), key=lambda item: str(item[1]))
    ]
    query("O", identity_sql, _select_capture(identity_rows, ["pid", "application_name"]), pid_o)
    query(
        "O",
        "SHOW server_version",
        _select_capture([["18.6"]], ["server_version"], command_tag="SHOW"),
        pid_o,
    )
    query(
        "O",
        "SHOW server_version_num",
        _select_capture([["180006"]], ["server_version_num"], command_tag="SHOW"),
        pid_o,
    )
    query("O", "CREATE SCHEMA bloodpg_multisession", _command_capture("CREATE SCHEMA"), pid_o)
    query(
        "O",
        f"CREATE TABLE {_TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)",
        _command_capture("CREATE TABLE"),
        pid_o,
    )
    query(
        "O",
        f"INSERT INTO {_TABLE} (id, value) VALUES (1, 10), (2, 200)",
        _command_capture("INSERT 0 2"),
        pid_o,
    )
    query("O", deadlock.VERIFY_SQL, _select_capture([["1", "10"], ["2", "200"]], ["id", "value"]), pid_o)
    for sql in deadlock.RESET_SQL:
        query("O", sql, _command_capture("UPDATE 1"), pid_o)

    begin = deadlock.BEGIN_SQL
    timeout = f"SET LOCAL deadlock_timeout = '{harness.DEADLOCK_TIMEOUT_MS}ms'"
    query("A", begin, _command_capture("BEGIN", "T"), pid_a)
    query("A", timeout, _command_capture("SET", "T"), pid_a)
    query("A", f"UPDATE {_TABLE} SET value = 11 WHERE id = 1", _command_capture("UPDATE 1", "T"), pid_a)
    query("B", begin, _command_capture("BEGIN", "T"), pid_b)
    query("B", timeout, _command_capture("SET", "T"), pid_b)
    query("B", f"UPDATE {_TABLE} SET value = 201 WHERE id = 2", _command_capture("UPDATE 1", "T"), pid_b)

    activity_a_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {pid_a}"
    )
    cycle_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        "query, pg_blocking_pids(pid)::text FROM pg_stat_activity "
        f"WHERE pid IN ({pid_a}, {pid_b}) ORDER BY pid"
    )
    send("A", sql_a, pid_a)
    for _ in range(2):
        query(
            "O",
            activity_a_sql,
            _select_capture(
                [[str(pid_a), "active", "Lock", "transactionid", sql_a, f"{{{pid_b}}}"]],
                ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
            ),
            pid_o,
        )
    record(
        "blocker_verified",
        session="O",
        pid=pid_o,
        sql=activity_a_sql,
        details={
            "holder_pid": pid_b,
            "waiter_pid": pid_a,
            "blockers": [pid_b],
            "wait_event": "transactionid",
            "query": sql_a,
        },
    )
    send("B", sql_b, pid_b)
    cycle_rows = [
        [str(pid_a), "active", "Lock", "transactionid", sql_a, f"{{{pid_b}}}"],
        [str(pid_b), "active", "Lock", "transactionid", sql_b, f"{{{pid_a}}}"],
    ]
    cycle_rows.sort(key=lambda row: row[0])
    for _ in range(2):
        query(
            "O",
            cycle_sql,
            _select_capture(
                cycle_rows,
                ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
            ),
            pid_o,
        )
    record("deadlock_cycle_verified", session="O", pid=pid_o, sql=cycle_sql, details=cycle)

    a_capture = deadlock_error if victim == "A" else _command_capture("UPDATE 1", "T")
    b_capture = deadlock_error if victim == "B" else _command_capture("UPDATE 1", "T")
    result("A", sql_a, a_capture, pid_a)
    result("B", sql_b, b_capture, pid_b)

    victim_pid = pids[victim]
    survivor = "B" if victim == "A" else "A"
    survivor_pid = pids[survivor]
    query(victim, deadlock.FAILED_BLOCK_SQL, failed_error, victim_pid)
    query(victim, "ROLLBACK", _command_capture("ROLLBACK", "I"), victim_pid)
    query(victim, deadlock.FAILED_BLOCK_SQL, _select_capture([["10"]], ["value"]), victim_pid)
    query(survivor, "COMMIT", _command_capture("COMMIT", "I"), survivor_pid)
    query("O", deadlock.VERIFY_SQL, _select_capture(deadlock_rows, ["id", "value"]), pid_o)

    error_fields = deadlock_error["error"]
    failed_fields_capture = failed_error["error"]
    outcome_details = {
        "victim": victim,
        "victim_pid": victim_pid,
        "survivor": survivor,
        "survivor_pid": survivor_pid,
        "cycle": cycle,
        "deadlock_error_fields": error_fields,
        "deadlock_raw_backend_frames": deadlock_error["raw_backend_frames"],
        "failed_block_error_fields": failed_fields_capture,
        "failed_block_raw_backend_frames": failed_error["raw_backend_frames"],
        "recovered_rows_before_survivor_commit": [["10"]],
        "final_rows": deadlock_rows,
    }
    record("deadlock_outcome_verified", session="O", pid=pid_o, details=outcome_details)
    record("server_stop_requested", details={"signal": "SIGINT", "process_pid": 4000})
    record(
        "server_stopped_verified",
        details={"process_pid": 4000, "process_returncode": 0, "postmaster_pid_file_absent": True},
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


class DeadlockReferenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-deadlock-reference-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def write(self, name: str, events: list[dict[str, object]]) -> Path:
        return _write_trace(self.root / name, deepcopy(events))

    def test_accepts_each_victim_branch_with_observer_retries(self) -> None:
        for victim in ("A", "B"):
            with self.subTest(victim=victim):
                result = deadlock.extract_deadlock_reference(
                    self.write(f"victim-{victim}.jsonl", _synthetic_trace(victim))
                )
                self.assertEqual(result.victim, victim)
                self.assertEqual(result.survivor, "B" if victim == "A" else "A")
                self.assertEqual(result.backend_pids, _PIDS)
                self.assertEqual(
                    result.final_rows,
                    (("1", "222"), ("2", "201"))
                    if victim == "A"
                    else (("1", "11"), ("2", "111")),
                )
                for field in ("detail", "hint", "where", "file", "line", "routine"):
                    self.assertIn(field, result.deadlock_error_fields)
                self.assertEqual(result.deadlock_error_fields["sqlstate"], "40P01")
                self.assertEqual(result.failed_block_error_fields["sqlstate"], "25P02")

    def test_projects_actual_fields_for_all_eleven_comparison_outcomes(self) -> None:
        expected_roles = {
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
        }
        legacy_keys = {
            "format_version",
            "oracle",
            "trace",
            "event_count",
            "backend_pids",
            "victim",
            "survivor",
            "cycle",
            "deadlock_error_fields",
            "deadlock_raw_backend_frames",
            "failed_block_error_fields",
            "failed_block_raw_backend_frames",
            "final_rows",
        }

        for victim in ("A", "B"):
            with self.subTest(victim=victim):
                result = deadlock.extract_deadlock_reference(
                    self.write(f"projection-victim-{victim}.jsonl", _synthetic_trace(victim))
                )
                by_role = {item.role: item for item in result.response_projection}
                self.assertEqual(len(result.response_projection), 11)
                self.assertEqual(set(by_role), expected_roles)
                self.assertEqual(
                    (by_role["a_begin"].peer, by_role["a_begin"].command, by_role["a_begin"].ready_status),
                    ("A", "BEGIN", "T"),
                )
                self.assertEqual(
                    (by_role["a_row1_update"].peer, by_role["a_row1_update"].command),
                    ("A", "UPDATE 1"),
                )
                self.assertEqual(
                    (by_role["b_begin"].peer, by_role["b_begin"].command, by_role["b_begin"].ready_status),
                    ("B", "BEGIN", "T"),
                )
                self.assertEqual(
                    (by_role["b_row2_update"].peer, by_role["b_row2_update"].command),
                    ("B", "UPDATE 1"),
                )
                self.assertEqual(by_role["deadlock_victim"].peer, victim)
                self.assertEqual(by_role["deadlock_victim"].sqlstate, "40P01")
                self.assertEqual(by_role["deadlock_victim"].ready_status, "E")
                self.assertEqual(by_role["survivor_update"].peer, result.survivor)
                self.assertEqual(by_role["survivor_update"].command, "UPDATE 1")
                self.assertEqual(by_role["survivor_update"].ready_status, "T")
                self.assertEqual(by_role["victim_failed_block"].peer, victim)
                self.assertEqual(by_role["victim_failed_block"].sqlstate, "25P02")
                self.assertEqual(by_role["victim_failed_block"].ready_status, "E")
                self.assertEqual(
                    (
                        by_role["victim_rollback"].peer,
                        by_role["victim_rollback"].command,
                        by_role["victim_rollback"].ready_status,
                    ),
                    (victim, "ROLLBACK", "I"),
                )
                self.assertEqual(
                    (
                        by_role["victim_recovery_read"].peer,
                        by_role["victim_recovery_read"].command,
                        by_role["victim_recovery_read"].ready_status,
                        by_role["victim_recovery_read"].rows,
                    ),
                    (victim, "SELECT 1", "I", (("10",),)),
                )
                self.assertLess(
                    by_role["victim_recovery_read"].completion_sequence or 0,
                    by_role["survivor_commit"].dispatch_sequence or 0,
                )
                self.assertEqual(
                    (by_role["survivor_commit"].peer, by_role["survivor_commit"].command),
                    (result.survivor, "COMMIT"),
                )
                self.assertEqual(by_role["final_rows"].peer, "O")
                self.assertEqual(by_role["final_rows"].rows, result.final_rows)
                self.assertEqual(set(result.as_dict()), legacy_keys)
                json.dumps([item.as_dict() for item in result.response_projection])

    def test_accepts_mixed_width_pid_text_order_for_identity_and_cycle_polls(self) -> None:
        pids = {"O": 98, "A": 99, "B": 100}
        result = deadlock.extract_deadlock_reference(
            self.write("mixed-width-pids.jsonl", _synthetic_trace("A", pids))
        )
        self.assertEqual(result.backend_pids, pids)

    def test_rejects_invalid_initial_waiter_poll_envelopes(self) -> None:
        harness = reference_trace._load_reference_harness()
        activity_sql = next(
            str(event["sql"])
            for event in _synthetic_trace("A")
            if event.get("event") == "query_sent"
            and event.get("session") == "O"
            and "pg_stat_activity" in str(event.get("sql"))
            and f"WHERE pid = {_PIDS['A']}" in str(event.get("sql"))
        )
        rows = [
            [
                str(_PIDS["A"]),
                "active",
                "Lock",
                "transactionid",
                harness.DEADLOCK_SQL_A,
                f"{{{_PIDS['B']}}}",
            ]
        ]
        names = ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"]
        cases = (
            ("command-tag", names, "I", "SELECT 0", "command tag"),
            ("ready-status", names, "T", None, "ReadyForQuery status"),
            (
                "descriptor",
                ["pid", "state", "coalesce", "coalesce", "query", "blockers"],
                "I",
                None,
                "descriptor names",
            ),
        )
        for label, poll_names, status, command_tag, expected_error in cases:
            with self.subTest(envelope=label):
                events = _synthetic_trace("A")
                _rewrite_select_result(
                    events,
                    "O",
                    activity_sql,
                    rows,
                    poll_names,
                    occurrence=0,
                    status=status,
                    command_tag=command_tag,
                )
                with self.assertRaisesRegex(deadlock.DeadlockReferenceError, expected_error):
                    deadlock.extract_deadlock_reference(
                        self.write(f"invalid-waiter-envelope-{label}.jsonl", events)
                    )

    def test_rejects_invalid_early_cycle_poll_envelopes(self) -> None:
        harness = reference_trace._load_reference_harness()
        trace = _synthetic_trace("A")
        cycle_sql = next(
            str(event["sql"])
            for event in trace
            if event.get("event") == "deadlock_cycle_verified"
        )
        rows = [
            [
                str(_PIDS["A"]),
                "active",
                "Lock",
                "transactionid",
                harness.DEADLOCK_SQL_A,
                f"{{{_PIDS['B']}}}",
            ],
            [
                str(_PIDS["B"]),
                "active",
                "Lock",
                "transactionid",
                harness.DEADLOCK_SQL_B,
                f"{{{_PIDS['A']}}}",
            ],
        ]
        rows.sort(key=lambda row: row[0])
        names = ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"]
        cases = (
            ("command-tag", names, "I", "SELECT 0", "command tag"),
            ("ready-status", names, "T", None, "ReadyForQuery status"),
            (
                "descriptor",
                ["pid", "state", "coalesce", "coalesce", "query", "blockers"],
                "I",
                None,
                "descriptor names",
            ),
        )
        for label, poll_names, status, command_tag, expected_error in cases:
            with self.subTest(envelope=label):
                events = deepcopy(trace)
                _rewrite_select_result(
                    events,
                    "O",
                    cycle_sql,
                    rows,
                    poll_names,
                    occurrence=0,
                    status=status,
                    command_tag=command_tag,
                )
                with self.assertRaisesRegex(deadlock.DeadlockReferenceError, expected_error):
                    deadlock.extract_deadlock_reference(
                        self.write(f"invalid-early-cycle-envelope-{label}.jsonl", events)
                    )

    def test_rejects_numeric_order_for_mixed_width_identity_crosscheck(self) -> None:
        pids = {"O": 98, "A": 99, "B": 100}
        events = _synthetic_trace("A", pids)
        identity_sql = next(
            str(event["sql"])
            for event in events
            if event.get("event") == "query_sent"
            and event.get("session") == "O"
            and "application_name" in str(event.get("sql"))
        )
        numeric_rows = [
            [str(pid), f"bloodpg-m4-{name}"]
            for name, pid in sorted(pids.items(), key=lambda item: item[1])
        ]
        _rewrite_select_result(events, "O", identity_sql, numeric_rows, ["pid", "application_name"])
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "observer backend identity"):
            deadlock.extract_deadlock_reference(self.write("numeric-identity-pid-order.jsonl", events))

    def test_rejects_numeric_order_in_every_mixed_width_cycle_poll(self) -> None:
        pids = {"O": 98, "A": 99, "B": 100}
        events = _synthetic_trace("A", pids)
        harness = reference_trace._load_reference_harness()
        cycle_sql = next(
            str(event["sql"])
            for event in events
            if event.get("event") == "deadlock_cycle_verified"
        )
        numeric_rows = [
            [str(pids["A"]), "active", "Lock", "transactionid", harness.DEADLOCK_SQL_A, f"{{{pids['B']}}}"],
            [str(pids["B"]), "active", "Lock", "transactionid", harness.DEADLOCK_SQL_B, f"{{{pids['A']}}}"],
        ]
        _rewrite_select_result(
            events,
            "O",
            cycle_sql,
            numeric_rows,
            ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
            occurrence=0,
        )
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "PID text rows are not in canonical ascending order"):
            deadlock.extract_deadlock_reference(self.write("numeric-cycle-pid-order.jsonl", events))

    def test_rejects_identity_triples_after_outcome(self) -> None:
        events = _synthetic_trace("A")
        stop = next(event for event in events if event.get("event") == "server_stop_requested")
        _move_identity_triples_before(events, ("A", "B"), stop)
        with self.assertRaisesRegex(
            deadlock.DeadlockReferenceError,
            "identity queries and records must follow O/A/B",
        ):
            deadlock.extract_deadlock_reference(self.write("identity-after-outcome.jsonl", events))

    def test_rejects_identity_triples_out_of_order_before_observer_crosscheck(self) -> None:
        events = _synthetic_trace("A")
        crosscheck = next(
            event
            for event in events
            if event.get("event") == "query_sent"
            and event.get("session") == "O"
            and "pg_stat_activity" in str(event.get("sql"))
            and "application_name" in str(event.get("sql"))
        )
        _move_identity_triples_before(events, ("B", "A"), crosscheck)
        with self.assertRaisesRegex(
            deadlock.DeadlockReferenceError,
            "identity queries and records must follow O/A/B",
        ):
            deadlock.extract_deadlock_reference(self.write("identity-b-before-a.jsonl", events))

    def test_requires_error_severity_fields_on_both_postgres_errors(self) -> None:
        harness = reference_trace._load_reference_harness()
        cases = (
            ("A", harness.DEADLOCK_SQL_A),
            ("A", deadlock.FAILED_BLOCK_SQL),
        )
        for session, sql in cases:
            for field in ("severity", "severity_nonlocalized"):
                with self.subTest(sql=sql, field=field):
                    events = _synthetic_trace("A")
                    _rewrite_error_evidence(events, session, sql, field, "FATAL")
                    with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "expected 'ERROR'"):
                        deadlock.extract_deadlock_reference(
                            self.write(f"fatal-{field}-{sql[-8:]}.jsonl", events)
                        )

    def test_rejects_missing_nonlocalized_severity_on_both_postgres_errors(self) -> None:
        harness = reference_trace._load_reference_harness()
        for sql in (harness.DEADLOCK_SQL_A, deadlock.FAILED_BLOCK_SQL):
            with self.subTest(sql=sql):
                events = _synthetic_trace("A")
                _rewrite_error_evidence(events, "A", sql, "severity_nonlocalized", None)
                with self.assertRaisesRegex(
                    deadlock.DeadlockReferenceError,
                    "severity_nonlocalized|nonlocalized severity",
                ):
                    deadlock.extract_deadlock_reference(
                        self.write(f"missing-nonlocalized-severity-{sql[-8:]}.jsonl", events)
                    )

    def test_rejects_blocker_poll_before_a_wait_dispatch(self) -> None:
        events = _synthetic_trace("A")
        harness = reference_trace._load_reference_harness()
        blocker_event = next(event for event in events if event.get("event") == "blocker_verified")
        _move_query_pair_before(
            events,
            "O",
            str(blocker_event["sql"]),
            "A",
            harness.DEADLOCK_SQL_A,
        )
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "poll must start after A's deadlock UPDATE"):
            deadlock.extract_deadlock_reference(self.write("blocker-before-dispatch.jsonl", events))

    def test_rejects_fixture_reset_after_a_transaction_begins(self) -> None:
        events = _synthetic_trace("A")
        harness = reference_trace._load_reference_harness()
        _move_query_pair_before(
            events,
            "O",
            deadlock.RESET_SQL[1],
            "B",
            deadlock.BEGIN_SQL,
        )
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "fixture resets and A/B transaction setup"):
            deadlock.extract_deadlock_reference(self.write("reset-after-begin.jsonl", events))

    def test_rejects_b_transaction_setup_before_a_first_row_update(self) -> None:
        events = _synthetic_trace("A")
        harness = reference_trace._load_reference_harness()
        _move_query_pair_before(events, "B", deadlock.BEGIN_SQL, "A", deadlock.BEGIN_SQL)
        _move_query_pair_before(
            events,
            "B",
            f"SET LOCAL deadlock_timeout = '{harness.DEADLOCK_TIMEOUT_MS}ms'",
            "A",
            deadlock.BEGIN_SQL,
        )
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "fixture resets and A/B transaction setup"):
            deadlock.extract_deadlock_reference(self.write("b-begins-first.jsonl", events))

    def test_rejects_survivor_update_completion_after_victim_recovery_starts(self) -> None:
        events = _synthetic_trace("A")
        harness = reference_trace._load_reference_harness()
        _move_query_result_before(events, "B", harness.DEADLOCK_SQL_B, "B", "COMMIT")
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "both deadlock UPDATE responses"):
            deadlock.extract_deadlock_reference(self.write("late-survivor-update.jsonl", events))

    def test_rejects_summary_only_proof_without_deadlock_query_frame(self) -> None:
        events = _synthetic_trace("A")
        victim_result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and event.get("session") == "A"
            and event.get("sql") == reference_trace._load_reference_harness().DEADLOCK_SQL_A
        )
        events.remove(victim_result)
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "overlapping query|incomplete queries"):
            deadlock.extract_deadlock_reference(self.write("summary-only.jsonl", events))

    def test_rejects_parsed_error_fields_that_disagree_with_raw_frame(self) -> None:
        events = _synthetic_trace("A")
        result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and event.get("session") == "A"
            and event.get("sql") == reference_trace._load_reference_harness().DEADLOCK_SQL_A
        )
        result["response"]["error"]["sqlstate"] = "25P02"  # type: ignore[index]
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "differs from raw backend frames"):
            deadlock.extract_deadlock_reference(self.write("mismatched-error.jsonl", events))

    def test_rejects_missing_blocker_evidence(self) -> None:
        events = [event for event in _synthetic_trace("A") if event.get("event") != "blocker_verified"]
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "blocker_verified"):
            deadlock.extract_deadlock_reference(self.write("missing-blocker.jsonl", events))

    def test_rejects_cycle_summary_that_disagrees_with_observer_frames(self) -> None:
        events = _synthetic_trace("A")
        cycle_event = next(event for event in events if event.get("event") == "deadlock_cycle_verified")
        cycle_event["details"]["b"]["blockers"] = [_PIDS["B"]]  # type: ignore[index]
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "differs from the two raw reciprocal"):
            deadlock.extract_deadlock_reference(self.write("forged-cycle.jsonl", events))

    def test_rejects_cycle_evidence_after_deadlock_responses(self) -> None:
        events = _synthetic_trace("A")
        cycle_event = next(event for event in events if event.get("event") == "deadlock_cycle_verified")
        events.remove(cycle_event)
        first_result_index = next(
            index
            for index, event in enumerate(events)
            if event.get("event") == "query_result"
            and event.get("sql") == reference_trace._load_reference_harness().DEADLOCK_SQL_A
        )
        events.insert(first_result_index + 1, cycle_event)
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "must follow the verified reciprocal cycle"):
            deadlock.extract_deadlock_reference(self.write("late-cycle.jsonl", events))

    def test_rejects_unverified_shutdown(self) -> None:
        events = [event for event in _synthetic_trace("A") if event.get("event") != "server_stopped_verified"]
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "server_stopped_verified"):
            deadlock.extract_deadlock_reference(self.write("no-shutdown.jsonl", events))

    def test_rejects_unsuccessful_shutdown(self) -> None:
        events = _synthetic_trace("A")
        stopped = next(event for event in events if event.get("event") == "server_stopped_verified")
        stopped["details"]["process_returncode"] = 1  # type: ignore[index]
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "successful reaped process"):
            deadlock.extract_deadlock_reference(self.write("failed-shutdown.jsonl", events))

    def test_rejects_query_evidence_after_shutdown_starts(self) -> None:
        events = _synthetic_trace("A")
        stop = next(event for event in events if event.get("event") == "server_stop_requested")
        events.remove(stop)
        final_query = next(
            index
            for index, event in enumerate(events)
            if event.get("event") == "query_sent" and event.get("sql") == deadlock.VERIFY_SQL
        )
        events.insert(final_query, stop)
        with self.assertRaisesRegex(deadlock.DeadlockReferenceError, "before the owned shutdown request"):
            deadlock.extract_deadlock_reference(self.write("query-after-shutdown.jsonl", events))


if __name__ == "__main__":
    unittest.main()
