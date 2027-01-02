"""Offline mutation controls and optional live PostgreSQL unique-conflict check."""

from __future__ import annotations

from copy import deepcopy
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
from typing import Any, Sequence

import reference_trace
import unique_conflict_reference as unique_reference


PG_BIN_TEXT = os.environ.get("PG_BIN")
PIDS = {"O": 98, "A": 99, "B": 100}
PROCESS_PID = 4000
TABLE = unique_reference.TABLE
UNCONSTRAINED_TABLE = unique_reference.UNCONSTRAINED_TABLE
VERIFY_SQL = unique_reference.VERIFY_SQL
BEGIN_SQL = unique_reference.BEGIN_SQL
CASE_ORDER = unique_reference.CASE_ORDER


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
    columns: Sequence[tuple[str, int, int]],
    status: str = "I",
    command_tag: str | None = None,
) -> dict[str, object]:
    descriptor = bytearray(struct.pack("!H", len(columns)))
    for name, type_oid, type_size in columns:
        descriptor.extend(_cstring(name))
        descriptor.extend(struct.pack("!IhIhih", 0, 0, type_oid, type_size, -1, 0))
    messages: list[tuple[bytes, bytes]] = [(b"T", bytes(descriptor))]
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


def _error_capture(fields: dict[str, str], status: str = "E") -> dict[str, object]:
    codes = {
        "severity": "S",
        "severity_nonlocalized": "V",
        "sqlstate": "C",
        "message": "M",
        "detail": "D",
        "schema_name": "s",
        "table_name": "t",
        "constraint_name": "n",
        "file": "F",
        "line": "L",
        "routine": "R",
    }
    payload = b"".join(codes[key].encode("ascii") + _cstring(value) for key, value in fields.items()) + b"\0"
    return _capture([(b"E", payload), (b"Z", status.encode("ascii"))])


def _show_capture(value: str, name: str) -> dict[str, object]:
    return _select_capture([[value]], ((name, 25, -1),), command_tag="SHOW")


def _insert_error(status: str = "E") -> dict[str, object]:
    return _error_capture(
        {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": "23505",
            "message": 'duplicate key value violates unique constraint "unique_items_value_key"',
            "detail": "Key (value)=(99) already exists.",
            "schema_name": "bloodpg_multisession",
            "table_name": "unique_items",
            "constraint_name": unique_reference.UNIQUE_CONSTRAINT,
            "file": "nbtinsert.c",
            "line": "673",
            "routine": "_bt_check_unique",
        },
        status,
    )


def _failed_block_error() -> dict[str, object]:
    return _error_capture(
        {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": "25P02",
            "message": "current transaction is aborted, commands ignored until end of transaction block",
            "file": "postgres.c",
            "line": "1520",
            "routine": "exec_simple_query",
        }
    )


def _operation_sql(operation: str) -> tuple[str, str, str]:
    return unique_reference._operation_sql(operation)


def _final_rows(operation: str, release: str) -> list[list[str]]:
    return unique_reference._expected_rows(operation, release)


def _synthetic_trace() -> list[dict[str, object]]:
    events: list[dict[str, object]] = []

    def record(event: str, **fields: object) -> dict[str, object]:
        sequence = len(events) + 1
        item = {"sequence": sequence, "monotonic_ns": sequence * 1_000, "event": event, **fields}
        events.append(item)
        return item

    def send(session: str, sql: str, pid: int | None = None) -> int:
        return record("query_sent", session=session, sql=sql, **({} if pid is None else {"pid": pid}))["sequence"]

    def result(session: str, sql: str, capture: dict[str, object], pid: int | None = None) -> int:
        return record(
            "query_result",
            session=session,
            sql=sql,
            response=capture,
            **({} if pid is None else {"pid": pid}),
        )["sequence"]

    def query(session: str, sql: str, capture: dict[str, object], pid: int | None = None) -> None:
        send(session, sql, pid)
        result(session, sql, capture, pid)

    record("server_process_spawned", details={"process_pid": PROCESS_PID})
    record("server_ready", pid=PIDS["O"], details={"process_pid": PROCESS_PID})
    pid_columns = (("pg_backend_pid", 23, 4),)
    for session in ("O", "A", "B"):
        sql = "SELECT pg_backend_pid()"
        query(session, sql, _select_capture([[str(PIDS[session])]], pid_columns), None)
        record("backend_identity", session=session, pid=PIDS[session])

    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({PIDS['O']}, {PIDS['A']}, {PIDS['B']}) ORDER BY pid"
    )
    identity_rows = [
        [str(PIDS[session]), f"bloodpg-m4-{session}"]
        for session in sorted(PIDS, key=lambda name: str(PIDS[name]))
    ]
    setup: list[tuple[str, dict[str, object]]] = [
        (identity_sql, _select_capture(identity_rows, (("pid", 25, -1), ("application_name", 25, -1)))),
        ("SHOW server_version", _show_capture("18.6", "server_version")),
        ("SHOW server_version_num", _show_capture("180006", "server_version_num")),
        ("CREATE SCHEMA bloodpg_multisession", _command_capture("CREATE SCHEMA")),
        (
            "CREATE TABLE bloodpg_multisession.items (id int4 PRIMARY KEY, value int4 NOT NULL)",
            _command_capture("CREATE TABLE"),
        ),
        (
            "INSERT INTO bloodpg_multisession.items (id, value) VALUES (1, 10), (2, 200)",
            _command_capture("INSERT 0 2"),
        ),
        (
            "SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
            _select_capture([["1", "10"], ["2", "200"]], (("id", 23, 4), ("value", 23, 4))),
        ),
        (
            "CREATE TABLE bloodpg_multisession.unique_items (id int4 PRIMARY KEY, value int4 NOT NULL, "
            "CONSTRAINT unique_items_value_key UNIQUE (value))",
            _command_capture("CREATE TABLE"),
        ),
        (
            "CREATE TABLE bloodpg_multisession.unconstrained_items (id int4 PRIMARY KEY, value int4 NOT NULL)",
            _command_capture("CREATE TABLE"),
        ),
        (
            f"INSERT INTO {UNCONSTRAINED_TABLE} (id, value) VALUES (3, 99), (4, 99)",
            _command_capture("INSERT 0 2"),
        ),
        (
            f"SELECT id, value FROM {UNCONSTRAINED_TABLE} ORDER BY id",
            _select_capture([["3", "99"], ["4", "99"]], (("id", 23, 4), ("value", 23, 4))),
        ),
    ]
    for sql, capture in setup:
        query("O", sql, capture, PIDS["O"])
    duplicate_event = record(
        "unconstrained_duplicate_control_verified",
        session="O",
        pid=PIDS["O"],
        sql=f"SELECT id, value FROM {UNCONSTRAINED_TABLE} ORDER BY id",
        response=setup[-1][1],
        details={"command": "INSERT 0 2", "rows": [["3", "99"], ["4", "99"]], "value": "99"},
    )

    for case_index, (operation, release) in enumerate(CASE_ORDER):
        holder_sql, waiter_sql, write_tag = _operation_sql(operation)
        rows = _final_rows(operation, release)
        query("O", f"TRUNCATE TABLE {TABLE}", _command_capture("TRUNCATE TABLE"), PIDS["O"])
        query(
            "O",
            f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 20)",
            _command_capture("INSERT 0 2"),
            PIDS["O"],
        )
        query(
            "O",
            VERIFY_SQL,
            _select_capture([["1", "10"], ["2", "20"]], (("id", 23, 4), ("value", 23, 4))),
            PIDS["O"],
        )
        query("A", BEGIN_SQL, _command_capture("BEGIN", "T"), PIDS["A"])
        query("A", holder_sql, _command_capture(write_tag, "T"), PIDS["A"])
        query("B", BEGIN_SQL, _command_capture("BEGIN", "T"), PIDS["B"])
        send("B", waiter_sql, PIDS["B"])

        activity_sql = unique_reference._activity_sql(PIDS["B"])
        activity_capture = _select_capture(
            [[str(PIDS["B"]), "active", "Lock", "transactionid", waiter_sql, f"{{{PIDS['A']}}}"]],
            unique_reference._ACTIVITY_COLUMNS,
        )
        query("O", activity_sql, activity_capture, PIDS["O"])
        blocker_event = record(
            "blocker_verified",
            session="O",
            pid=PIDS["O"],
            sql=activity_sql,
            response=activity_capture,
            details={
                "sample_name": f"{operation}_{release}_before_holder_release",
                "holder_pid": PIDS["A"],
                "waiter_pid": PIDS["B"],
                "blockers": [PIDS["A"]],
                "wait_event": "transactionid",
                "query": waiter_sql,
            },
        )
        query(
            "O",
            unique_reference._holder_open_sql(PIDS["A"]),
            _select_capture(
                [[str(PIDS["A"]), "idle in transaction", "true"]],
                unique_reference._HOLDER_COLUMNS,
            ),
            PIDS["O"],
        )
        release_sql = "COMMIT" if release == "commit" else "ROLLBACK"
        send("A", release_sql, PIDS["A"])
        waiter_first = case_index == 0
        if release == "commit":
            waiter_capture = _insert_error()
            release_capture = _command_capture(release_sql)
            if waiter_first:
                result("B", waiter_sql, waiter_capture, PIDS["B"])
                result("A", release_sql, release_capture, PIDS["A"])
            else:
                result("A", release_sql, release_capture, PIDS["A"])
                result("B", waiter_sql, waiter_capture, PIDS["B"])
            failed_sql = VERIFY_SQL
            query("B", failed_sql, _failed_block_error(), PIDS["B"])
            query("B", "ROLLBACK", _command_capture("ROLLBACK"), PIDS["B"])
            outcome = {
                "operation": operation,
                "holder_release": release,
                "holder_command": release_capture["command"],
                "holder_ready_status": release_capture["protocol"]["ready_status"],
                "waiter_sqlstate": "23505",
                "waiter_ready_status": "E",
                "constraint_name": unique_reference.UNIQUE_CONSTRAINT,
                "failed_block_sqlstate": "25P02",
                "failed_block_ready_status": "E",
                "recovery_command": "ROLLBACK",
                "recovery_ready_status": "I",
                "final_rows": rows,
            }
        else:
            waiter_capture = _command_capture(write_tag, "T")
            release_capture = _command_capture(release_sql)
            if waiter_first:
                result("B", waiter_sql, waiter_capture, PIDS["B"])
                result("A", release_sql, release_capture, PIDS["A"])
            else:
                result("A", release_sql, release_capture, PIDS["A"])
                result("B", waiter_sql, waiter_capture, PIDS["B"])
            query("B", "COMMIT", _command_capture("COMMIT"), PIDS["B"])
            outcome = {
                "operation": operation,
                "holder_release": release,
                "holder_command": release_capture["command"],
                "holder_ready_status": release_capture["protocol"]["ready_status"],
                "waiter_command": waiter_capture["command"],
                "waiter_ready_status": waiter_capture["protocol"]["ready_status"],
                "waiter_commit_command": "COMMIT",
                "waiter_commit_ready_status": "I",
                "final_rows": rows,
            }
        final_capture = _select_capture(rows, (("id", 23, 4), ("value", 23, 4)))
        query("O", VERIFY_SQL, final_capture, PIDS["O"])
        record(
            "unique_conflict_case_verified",
            session="O",
            pid=PIDS["O"],
            sql=waiter_sql,
            details=outcome,
        )

    record("server_stop_requested", details={"process_pid": PROCESS_PID, "signal": "SIGINT"})
    record(
        "server_stopped_verified",
        details={"process_pid": PROCESS_PID, "process_returncode": 0, "postmaster_pid_file_absent": True},
    )
    record(
        "cleanup_complete",
        details={
            "server_launch_attempted": True,
            "server_process_pid": PROCESS_PID,
            "server_process_returncode": 0,
            "cleanup_errors": 0,
        },
    )
    return events


def _renumber(events: list[dict[str, object]]) -> list[dict[str, object]]:
    changed = deepcopy(events)
    for sequence, event in enumerate(changed, 1):
        event["sequence"] = sequence
        event["monotonic_ns"] = sequence * 1_000
    return changed


def _write_trace(path: Path, events: list[dict[str, object]]) -> Path:
    path.write_text("".join(json.dumps(event, sort_keys=True) + "\n" for event in events), encoding="utf-8")
    return path


def _move_final_select_before(
    events: list[dict[str, object]],
    *,
    operation: str,
    holder_release: str,
    target_session: str,
    target_sql: str,
) -> list[dict[str, object]]:
    changed = deepcopy(events)
    sample_name = f"{operation}_{holder_release}_before_holder_release"
    blocker = next(
        event
        for event in changed
        if event.get("event") == "blocker_verified"
        and event.get("details", {}).get("sample_name") == sample_name
    )
    outcome = next(
        event
        for event in changed
        if event.get("event") == "unique_conflict_case_verified"
        and event.get("details", {}).get("operation") == operation
        and event.get("details", {}).get("holder_release") == holder_release
    )
    final_send = next(
        event
        for event in changed
        if blocker["sequence"] < event["sequence"] < outcome["sequence"]
        and event.get("event") == "query_sent"
        and event.get("session") == "O"
        and event.get("sql") == VERIFY_SQL
    )
    final_result = next(
        event
        for event in changed
        if event.get("event") == "query_result"
        and event.get("session") == "O"
        and event.get("sql") == VERIFY_SQL
        and event["sequence"] > final_send["sequence"]
        and event["sequence"] < outcome["sequence"]
    )
    target = next(
        event
        for event in changed
        if blocker["sequence"] < event["sequence"] < outcome["sequence"]
        and event.get("event") == "query_sent"
        and event.get("session") == target_session
        and event.get("sql") == target_sql
    )
    changed.remove(final_send)
    changed.remove(final_result)
    insertion_index = changed.index(target)
    changed[insertion_index:insertion_index] = [final_send, final_result]
    return _renumber(changed)


class UniqueConflictReferenceTests(unittest.TestCase):
    def extract(self, events: list[dict[str, object]]) -> unique_reference.UniqueConflictReference:
        with tempfile.TemporaryDirectory() as temporary:
            trace = _write_trace(Path(temporary) / "trace.jsonl", events)
            return unique_reference.extract_unique_conflict_reference(trace)

    def test_extracts_trace_without_adjacent_summary_and_preserves_responses(self) -> None:
        events = _synthetic_trace()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            trace_path = _write_trace(directory / "unique-conflicts-trace.jsonl", events)
            result = unique_reference.extract_unique_conflict_reference(trace_path)
            self.assertEqual(sorted(path.name for path in directory.iterdir()), ["unique-conflicts-trace.jsonl"])
        self.assertEqual(result.backend_pids, PIDS)
        self.assertEqual(len(result.cases), 4)
        self.assertEqual(len(result.query_results), 64)
        self.assertEqual(result.unconstrained_duplicate_rows, (("3", "99"), ("4", "99")))
        equal_commit = result.queries_for_case("equal-insert", "commit")
        waiter = next(query for query in equal_commit if query.role.endswith("b_waiter_write"))
        holder_release = next(query for query in equal_commit if query.role.endswith("a_release"))
        self.assertLess(waiter.completion_sequence, holder_release.completion_sequence)
        self.assertEqual(waiter.capture["error"]["sqlstate"], "23505")
        self.assertIn("constraint_name", waiter.capture["error"])
        failed_block = next(query for query in equal_commit if query.role.endswith("b_failed_block"))
        self.assertEqual(failed_block.capture["error"]["sqlstate"], "25P02")
        self.assertTrue(waiter.capture["raw_backend_frames"])
        json.dumps(result.as_dict())

    def test_rejects_single_startup_event_without_cli_traceback(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            trace_path = _write_trace(Path(temporary) / "one-event.jsonl", _synthetic_trace()[:1])
            with self.assertRaisesRegex(
                unique_reference.UniqueConflictReferenceError,
                "server_process_spawned and server_ready",
            ):
                unique_reference.extract_unique_conflict_reference(trace_path)

            environment = os.environ.copy()
            environment["PYTHONDONTWRITEBYTECODE"] = "1"
            completed = subprocess.run(
                [sys.executable, str(Path(unique_reference.__file__).resolve()), "--trace", str(trace_path)],
                cwd=Path(__file__).resolve().parents[2],
                env=environment,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=10,
            )
        self.assertEqual(completed.returncode, 1, completed.stdout)
        self.assertIn("unique-conflict reference validation failed", completed.stdout)
        self.assertNotIn("Traceback", completed.stdout)

    def test_rejects_non_unique_setup_or_seed_rows(self) -> None:
        events = _synthetic_trace()
        seed_result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and event.get("sql") == f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 20)"
        )
        seed_result["response"] = _command_capture("INSERT 0 1")
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "reset seed"):
            self.extract(events)

    def test_rejects_duplicate_control_summary_mismatch(self) -> None:
        events = _synthetic_trace()
        control = next(event for event in events if event.get("event") == "unconstrained_duplicate_control_verified")
        control["details"]["rows"] = [["3", "99"]]
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "duplicate-control event"):
            self.extract(events)

    def test_rejects_wrong_direct_blocker(self) -> None:
        events = _synthetic_trace()
        blocker = next(event for event in events if event.get("event") == "blocker_verified")
        blocker["details"]["blockers"] = [PIDS["B"]]
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "exact waiter and direct holder"):
            self.extract(events)

    def test_rejects_final_blocker_wait_event_mismatch_for_every_case(self) -> None:
        for operation, release in CASE_ORDER:
            with self.subTest(operation=operation, release=release):
                events = _synthetic_trace()
                sample_name = f"{operation}_{release}_before_holder_release"
                blocker_event = next(
                    event
                    for event in events
                    if event.get("event") == "blocker_verified"
                    and event.get("details", {}).get("sample_name") == sample_name
                )
                blocker_details = blocker_event["details"]
                self.assertEqual(blocker_details["wait_event"], "transactionid")
                poll_sql = blocker_event["sql"]
                waiter_sql = blocker_details["query"]
                final_poll_result = max(
                    (
                        event
                        for event in events
                        if event.get("event") == "query_result"
                        and event.get("session") == "O"
                        and event.get("sql") == poll_sql
                        and event["sequence"] < blocker_event["sequence"]
                    ),
                    key=lambda event: event["sequence"],
                )
                changed_capture = _select_capture(
                    [[str(PIDS["B"]), "active", "Lock", "tuple", waiter_sql, f"{{{PIDS['A']}}}"]],
                    unique_reference._ACTIVITY_COLUMNS,
                )
                final_poll_result["response"] = deepcopy(changed_capture)
                blocker_event["response"] = deepcopy(changed_capture)
                self.assertEqual(blocker_event["details"]["wait_event"], "transactionid")

                with self.assertRaisesRegex(
                    unique_reference.UniqueConflictReferenceError,
                    "final blocker poll wait event",
                ):
                    self.extract(events)

    def test_rejects_holder_release_before_blocker_evidence(self) -> None:
        events = _synthetic_trace()
        blocker_index = next(i for i, event in enumerate(events) if event.get("event") == "blocker_verified")
        release_send_index = next(
            i
            for i, event in enumerate(events)
            if event.get("event") == "query_sent" and event.get("session") == "A" and event.get("sql") == "COMMIT"
        )
        events[blocker_index], events[release_send_index] = events[release_send_index], events[blocker_index]
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "blocker proof must precede"):
            self.extract(_renumber(events))

    def test_rejects_final_select_before_holder_release_dispatch(self) -> None:
        events = _move_final_select_before(
            _synthetic_trace(),
            operation="equal-insert",
            holder_release="commit",
            target_session="A",
            target_sql="COMMIT",
        )
        with self.assertRaisesRegex(
            unique_reference.UniqueConflictReferenceError,
            "final-row SELECT must be dispatched after A release and B transaction end",
        ):
            self.extract(events)

    def test_rejects_commit_final_select_before_waiter_rollback(self) -> None:
        events = _move_final_select_before(
            _synthetic_trace(),
            operation="equal-insert",
            holder_release="commit",
            target_session="B",
            target_sql="ROLLBACK",
        )
        with self.assertRaisesRegex(
            unique_reference.UniqueConflictReferenceError,
            "final-row SELECT must be dispatched after A release and B transaction end",
        ):
            self.extract(events)

    def test_rejects_rollback_final_select_before_waiter_commit(self) -> None:
        events = _move_final_select_before(
            _synthetic_trace(),
            operation="conflicting-update",
            holder_release="rollback",
            target_session="B",
            target_sql="COMMIT",
        )
        with self.assertRaisesRegex(
            unique_reference.UniqueConflictReferenceError,
            "final-row SELECT must be dispatched after A release and B transaction end",
        ):
            self.extract(events)

    def test_rejects_changed_waiter_sql_even_when_send_and_result_match(self) -> None:
        events = _synthetic_trace()
        waiter_sql = _operation_sql("equal-insert")[1]
        for event in events:
            if event.get("session") == "B" and event.get("sql") == waiter_sql and event.get("event") in {
                "query_sent",
                "query_result",
            }:
                event["sql"] = waiter_sql + " "
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "waiter B SQL sequence"):
            self.extract(events)

    def test_rejects_wrong_ready_for_query_after_unique_violation(self) -> None:
        events = _synthetic_trace()
        waiter_sql = _operation_sql("equal-insert")[1]
        waiter = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("session") == "B" and event.get("sql") == waiter_sql
        )
        waiter["response"] = _insert_error(status="T")
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "ReadyForQuery status 'T'"):
            self.extract(events)

    def test_rejects_holder_not_open_before_release(self) -> None:
        events = _synthetic_trace()
        open_result = next(
            event
            for event in events
            if event.get("event") == "query_result" and isinstance(event.get("sql"), str) and "xact_start" in event["sql"]
        )
        open_result["response"] = _select_capture(
            [[str(PIDS["A"]), "idle", "true"]],
            unique_reference._HOLDER_COLUMNS,
        )
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "holder remained open"):
            self.extract(events)

    def test_rejects_mismatched_parsed_error_diagnostics_and_raw_frame(self) -> None:
        events = _synthetic_trace()
        waiter = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("session") == "B" and event.get("sql") == _operation_sql("equal-insert")[1]
        )
        waiter["response"]["error"]["constraint_name"] = "wrong_constraint"
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "differs from raw backend frames"):
            self.extract(events)

    def test_rejects_consistent_wrong_constraint_name(self) -> None:
        events = _synthetic_trace()
        waiter = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("session") == "B" and event.get("sql") == _operation_sql("equal-insert")[1]
        )
        waiter["response"] = _error_capture(
            {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "23505",
                "message": 'duplicate key value violates unique constraint "other_constraint"',
                "constraint_name": "other_constraint",
            }
        )
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "constraint 'other_constraint'"):
            self.extract(events)

    def test_rejects_consistent_failed_block_sqlstate_mutation(self) -> None:
        events = _synthetic_trace()
        failed = next(
            event
            for event in events
            if event.get("event") == "query_result" and event.get("session") == "B" and event.get("sql") == VERIFY_SQL
        )
        failed["response"] = _error_capture(
            {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "23505",
                "message": "current transaction is aborted, commands ignored until end of transaction block",
            }
        )
        with self.assertRaisesRegex(unique_reference.UniqueConflictReferenceError, "SQLSTATE '23505'"):
            self.extract(events)

    @unittest.skipUnless(PG_BIN_TEXT, "PG_BIN is not configured")
    def test_extracts_fresh_private_postgresql_18_6_trace(self) -> None:
        repository = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory(prefix="bloodpg-unique-reference-test-") as temporary:
            evidence_dir = Path(temporary) / "evidence"
            environment = os.environ.copy()
            environment["PG_BIN"] = str(Path(PG_BIN_TEXT).resolve())
            environment["PYTHONDONTWRITEBYTECODE"] = "1"
            completed = subprocess.run(
                [
                    "python3",
                    str(repository / "tests/pg_multisession/check.py"),
                    "--unique-conflicts",
                    "--evidence-dir",
                    str(evidence_dir),
                ],
                cwd=repository,
                env=environment,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=90,
            )
            self.assertEqual(completed.returncode, 0, completed.stdout)
            trace_path = evidence_dir / "unique-conflicts-trace.jsonl"
            self.assertTrue((evidence_dir / "summary.json").is_file())
            reference = unique_reference.extract_unique_conflict_reference(trace_path)
            self.assertEqual(len(reference.cases), 4)
            self.assertGreaterEqual(reference.event_count, 145)
            self.assertEqual(reference.backend_pids.keys(), {"O", "A", "B"})


if __name__ == "__main__":
    unittest.main()
