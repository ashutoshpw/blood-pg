from __future__ import annotations

import json
import socket
import struct
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import check


def send_fragments(peer: socket.socket, frame: bytes, interval: float) -> None:
    for offset in range(len(frame)):
        try:
            peer.sendall(frame[offset : offset + 1])
        except OSError:
            return
        if offset + 1 < len(frame):
            time.sleep(interval)


class ManualClock:
    def __init__(self, start: float) -> None:
        self.now = start
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class RunningProcess:
    @staticmethod
    def poll() -> None:
        return None


class BlockerValidationTests(unittest.TestCase):
    def test_parses_empty_and_nonempty_blocker_sets(self) -> None:
        self.assertEqual(check.parse_blocker_ids("{}"), set())
        self.assertEqual(check.parse_blocker_ids("{41}"), {41})
        self.assertEqual(check.parse_blocker_ids("{41,73}"), {41, 73})

    def test_rejects_malformed_and_duplicate_blockers(self) -> None:
        for value in ("", "41", "{x}", "{0}", "{-1}", "{41,41}", "{41"):
            with self.subTest(value=value), self.assertRaises(check.HarnessError):
                check.parse_blocker_ids(value)

    def test_accepts_exact_active_waiter_and_holder(self) -> None:
        row = ["73", "active", "Lock", "transactionid", "UPDATE items SET value = 2", "{41}"]
        self.assertEqual(
            check.validate_blocked_activity(
                row,
                holder_pid=41,
                waiter_pid=73,
                expected_sql="UPDATE items SET value = 2",
            ),
            {41},
        )

    def test_accepts_exact_blocked_unique_insert_and_rejects_changed_query(self) -> None:
        sql = "INSERT INTO bloodpg_multisession.unique_items (id, value) VALUES (4, 99)"
        row = ["73", "active", "Lock", "transactionid", sql, "{41}"]
        self.assertEqual(
            check.validate_blocked_activity(
                row,
                holder_pid=41,
                waiter_pid=73,
                expected_sql=sql,
            ),
            {41},
        )
        row[4] = "INSERT INTO bloodpg_multisession.unique_items (id, value) VALUES (4, 100)"
        with self.assertRaises(check.HarnessError):
            check.validate_blocked_activity(
                row,
                holder_pid=41,
                waiter_pid=73,
                expected_sql=sql,
            )

    def test_rejects_wrong_pid_state_wait_query_or_blocker_set(self) -> None:
        valid = ["73", "active", "Lock", "transactionid", "UPDATE items SET value = 2", "{41}"]
        mutations = (
            (0, "74"),
            (1, "idle in transaction"),
            (2, "IO"),
            (3, ""),
            (4, "SELECT 1"),
            (5, "{}"),
            (5, "{41,99}"),
        )
        for index, value in mutations:
            changed = list(valid)
            changed[index] = value
            with self.subTest(index=index, value=value), self.assertRaises(check.HarnessError):
                check.validate_blocked_activity(
                    changed,
                    holder_pid=41,
                    waiter_pid=73,
                    expected_sql="UPDATE items SET value = 2",
                )

    def test_rejects_aliased_session_ids(self) -> None:
        row = ["41", "active", "Lock", "transactionid", "UPDATE items SET value = 2", "{41}"]
        with self.assertRaises(check.HarnessError):
            check.validate_blocked_activity(
                row,
                holder_pid=41,
                waiter_pid=41,
                expected_sql="UPDATE items SET value = 2",
            )


class DeadlockValidationTests(unittest.TestCase):
    a_pid = 41
    b_pid = 73
    sql_a = "UPDATE bloodpg_multisession.items SET value = 111 WHERE id = 2"
    sql_b = "UPDATE bloodpg_multisession.items SET value = 222 WHERE id = 1"

    @classmethod
    def cycle_rows(cls) -> list[list[str | None]]:
        return [
            [str(cls.a_pid), "active", "Lock", "transactionid", cls.sql_a, f"{{{cls.b_pid}}}"],
            [str(cls.b_pid), "active", "Lock", "transactionid", cls.sql_b, f"{{{cls.a_pid}}}"],
        ]

    @classmethod
    def error_result(cls, fields: dict[str, str], status: str = "E") -> dict[str, object]:
        messages = [
            check.oracle.backend_message(b"E", check.oracle.error_response_payload(fields)),
            check.oracle.backend_message(b"Z", status.encode("ascii")),
        ]
        return check.oracle.parse_simple_query_response(messages)

    @classmethod
    def deadlock_fields(cls) -> dict[str, str]:
        return {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": "40P01",
            "message": "deadlock detected",
            "detail": (
                f"Process {cls.a_pid} waits for ShareLock on transaction 101; blocked by process {cls.b_pid}. "
                f"Process {cls.b_pid} waits for ShareLock on transaction 102; blocked by process {cls.a_pid}."
            ),
            "file": "deadlock.c",
            "line": "1234",
            "routine": "DeadLockReport",
        }

    def test_requires_exact_reciprocal_active_lock_edges(self) -> None:
        self.assertEqual(
            check.validate_deadlock_cycle_activity(
                self.cycle_rows(),
                a_pid=self.a_pid,
                b_pid=self.b_pid,
                sql_a=self.sql_a,
                sql_b=self.sql_b,
            ),
            {
                "a": {
                    "pid": self.a_pid,
                    "query": self.sql_a,
                    "wait_event_type": "Lock",
                    "wait_event": "transactionid",
                    "blockers": [self.b_pid],
                },
                "b": {
                    "pid": self.b_pid,
                    "query": self.sql_b,
                    "wait_event_type": "Lock",
                    "wait_event": "transactionid",
                    "blockers": [self.a_pid],
                },
            },
        )

    def test_predeclares_both_deadlock_victims_and_rejects_ambiguous_results(self) -> None:
        deadlock = self.error_result(self.deadlock_fields())
        success = {"error": None, "command": "UPDATE 1"}
        self.assertEqual(
            check.classify_deadlock_outcome(deadlock, success),
            ("A", [["1", "222"], ["2", "201"]]),
        )
        self.assertEqual(
            check.classify_deadlock_outcome(success, deadlock),
            ("B", [["1", "11"], ["2", "111"]]),
        )
        with self.assertRaises(check.HarnessError):
            check.classify_deadlock_outcome(success, success)
        with self.assertRaises(check.HarnessError):
            check.classify_deadlock_outcome(deadlock, deadlock)

    def test_cycle_observation_deadline_must_precede_deadlock_timeout(self) -> None:
        with self.assertRaisesRegex(check.HarnessError, "shorter than deadlock_timeout"):
            check.observe_deadlock_cycle(
                None,
                None,
                None,
                a_pid=self.a_pid,
                b_pid=self.b_pid,
                sql_a=self.sql_a,
                sql_b=self.sql_b,
                timeout=check.DEADLOCK_TIMEOUT_MS / 1000,
            )

    def test_rejects_broken_reciprocal_edge_identity_or_activity(self) -> None:
        mutations = (
            (0, 0, str(self.b_pid)),
            (0, 1, "idle in transaction"),
            (0, 2, "IO"),
            (0, 3, ""),
            (0, 4, self.sql_b),
            (0, 5, "{}"),
            (1, 5, f"{{{self.b_pid}}}"),
        )
        for row_index, column_index, value in mutations:
            rows = self.cycle_rows()
            rows[row_index][column_index] = value
            with self.subTest(row=row_index, column=column_index, value=value):
                with self.assertRaises(check.HarnessError):
                    check.validate_deadlock_cycle_activity(
                        rows,
                        a_pid=self.a_pid,
                        b_pid=self.b_pid,
                        sql_a=self.sql_a,
                        sql_b=self.sql_b,
                    )

        with self.assertRaises(check.HarnessError):
            check.validate_deadlock_cycle_activity(
                self.cycle_rows()[:1],
                a_pid=self.a_pid,
                b_pid=self.b_pid,
                sql_a=self.sql_a,
                sql_b=self.sql_b,
            )

    def test_deadlock_error_requires_raw_reciprocal_diagnostics_and_failed_status(self) -> None:
        good = self.error_result(self.deadlock_fields())
        error = check.require_deadlock_error(
            good,
            "synthetic deadlock",
            a_pid=self.a_pid,
            b_pid=self.b_pid,
        )
        self.assertEqual(error, self.deadlock_fields())
        mutations = (
            ("sqlstate", "40001"),
            ("severity_nonlocalized", "FATAL"),
            ("message", "could not serialize access"),
            ("detail", f"Process {self.a_pid} waits for ShareLock; blocked by process {self.b_pid}."),
            ("file", ""),
            ("line", "not-a-line"),
            ("routine", ""),
        )
        for field, value in mutations:
            changed_fields = self.deadlock_fields()
            changed_fields[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(check.HarnessError):
                check.require_deadlock_error(
                    self.error_result(changed_fields),
                    "synthetic deadlock mutation",
                    a_pid=self.a_pid,
                    b_pid=self.b_pid,
                )

        with self.assertRaises(check.HarnessError):
            check.require_deadlock_error(
                self.error_result(self.deadlock_fields(), status="T"),
                "synthetic deadlock wrong ReadyForQuery",
                a_pid=self.a_pid,
                b_pid=self.b_pid,
            )

        bad_raw = dict(good)
        bad_raw["raw_backend_frames"] = ["4500000000", good["raw_backend_frames"][1]]
        with self.assertRaises(check.HarnessError):
            check.require_deadlock_error(
                bad_raw,
                "synthetic deadlock mismatched raw frame",
                a_pid=self.a_pid,
                b_pid=self.b_pid,
            )

    def test_failed_block_error_requires_25p02_message_raw_frame_and_failed_status(self) -> None:
        fields = {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": "25P02",
            "message": "current transaction is aborted, commands ignored until end of transaction block",
        }
        good = self.error_result(fields)
        self.assertEqual(check.require_failed_block_error(good, "failed-block query"), fields)
        for bad_fields in (
            {**fields, "sqlstate": "40P01"},
            {**fields, "message": "current transaction is aborted"},
        ):
            with self.subTest(fields=bad_fields), self.assertRaises(check.HarnessError):
                check.require_failed_block_error(
                    self.error_result(bad_fields),
                    "failed-block mutation",
                )
        with self.assertRaises(check.HarnessError):
            check.require_failed_block_error(
                self.error_result(fields, status="I"),
                "failed-block status mutation",
            )


class UniqueConflictValidationTests(unittest.TestCase):
    @staticmethod
    def error_result(
        *,
        sqlstate: str = "23505",
        status: str = "E",
        constraint_name: str = check.UNIQUE_CONSTRAINT,
    ) -> dict[str, object]:
        fields = {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": sqlstate,
            "message": 'duplicate key value violates unique constraint "unique_items_value_key"',
            "constraint_name": constraint_name,
        }
        messages = [
            check.oracle.backend_message(b"E", check.oracle.error_response_payload(fields)),
            check.oracle.backend_message(b"Z", status.encode("ascii")),
        ]
        return check.oracle.parse_simple_query_response(messages)

    def test_unique_violation_requires_raw_23505_and_failed_transaction(self) -> None:
        good = self.error_result()
        self.assertEqual(
            check.require_unique_violation(good, "unique conflict"),
            {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "23505",
                "message": 'duplicate key value violates unique constraint "unique_items_value_key"',
                "constraint_name": check.UNIQUE_CONSTRAINT,
            },
        )
        mutations = (
            self.error_result(sqlstate="40001"),
            self.error_result(status="T"),
            self.error_result(constraint_name="other_constraint"),
        )
        for changed in mutations:
            with self.subTest(error=changed.get("error"), protocol=changed.get("protocol")):
                with self.assertRaises(check.HarnessError):
                    check.require_unique_violation(changed, "unique conflict mutation")

        broken_raw = dict(good)
        broken_raw["raw_backend_frames"] = ["4500000000", good["raw_backend_frames"][1]]
        with self.assertRaises(check.HarnessError):
            check.require_unique_violation(broken_raw, "unique conflict raw-frame mutation")


class EvidenceDisconnectTests(unittest.TestCase):
    class FakeConnection:
        def __init__(self, *, fail_send: bool = False) -> None:
            self.fail_send = fail_send
            self.sent: list[bytes] = []
            self.closed = False
            self.timeout: float | None = None

        def settimeout(self, timeout: float) -> None:
            self.timeout = timeout

        def sendall(self, frame: bytes) -> None:
            if self.fail_send:
                raise OSError("injected Terminate send failure")
            self.sent.append(frame)

        def close(self) -> None:
            self.closed = True

    @staticmethod
    def session(trace: check.Trace, connection: "EvidenceDisconnectTests.FakeConnection") -> check.Session:
        session = object.__new__(check.Session)
        session.name = "A"
        session.trace = trace
        session.connection = connection
        session.backend_pid = 41
        session.ready_status = "T"
        session.closed = False
        session.active_worker = None
        return session

    @staticmethod
    def read_events(trace_path: Path) -> list[dict[str, object]]:
        return [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]

    def test_evidence_terminate_records_intent_then_successful_frame_and_close(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-ms-disconnect-test-") as temporary:
            trace_path = Path(temporary) / "trace.jsonl"
            trace = check.Trace(trace_path)
            connection = self.FakeConnection()
            session = self.session(trace, connection)
            try:
                session.disconnect_for_evidence("terminate")
            finally:
                trace.close()

            events = self.read_events(trace_path)
            self.assertEqual([event["event"] for event in events], [
                "holder_disconnect_intent",
                "holder_disconnect_complete",
            ])
            self.assertEqual(connection.sent, [check.TERMINATE_FRAME])
            self.assertEqual(connection.timeout, check.SESSION_DISCONNECT_TIMEOUT_SECONDS)
            self.assertTrue(connection.closed)
            self.assertTrue(session.closed)
            complete_details = events[1]["details"]
            self.assertIsInstance(complete_details, dict)
            self.assertTrue(complete_details["terminate_frame_sent"])
            self.assertEqual(complete_details["terminate_frame_hex"], check.TERMINATE_FRAME.hex())
            self.assertTrue(complete_details["local_socket_closed"])

    def test_evidence_socket_close_sends_no_terminate_frame(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-ms-disconnect-test-") as temporary:
            trace_path = Path(temporary) / "trace.jsonl"
            trace = check.Trace(trace_path)
            connection = self.FakeConnection()
            session = self.session(trace, connection)
            try:
                session.disconnect_for_evidence("socket-close")
            finally:
                trace.close()

            events = self.read_events(trace_path)
            self.assertEqual([event["event"] for event in events], [
                "holder_disconnect_intent",
                "holder_disconnect_complete",
            ])
            self.assertEqual(connection.sent, [])
            self.assertTrue(connection.closed)
            complete_details = events[1]["details"]
            self.assertIsInstance(complete_details, dict)
            self.assertFalse(complete_details["terminate_frame_sent"])
            self.assertIsNone(complete_details["terminate_frame_hex"])

    def test_failed_terminate_send_never_records_disconnect_complete(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-ms-disconnect-test-") as temporary:
            trace_path = Path(temporary) / "trace.jsonl"
            trace = check.Trace(trace_path)
            connection = self.FakeConnection(fail_send=True)
            session = self.session(trace, connection)
            try:
                with self.assertRaisesRegex(check.HarnessError, "injected Terminate send failure"):
                    session.disconnect_for_evidence("terminate")
            finally:
                trace.close()

            events = self.read_events(trace_path)
            self.assertEqual([event["event"] for event in events], [
                "holder_disconnect_intent",
                "holder_disconnect_failed",
            ])
            self.assertTrue(connection.closed)
            self.assertTrue(session.closed)
            failed_details = events[1]["details"]
            self.assertIsInstance(failed_details, dict)
            self.assertFalse(failed_details["terminate_frame_sent"])


class ResponseValidationTests(unittest.TestCase):
    @staticmethod
    def update_result() -> dict[str, object]:
        return {
            "command": "UPDATE 1",
            "error": None,
            "notices": [],
            "protocol": {"message_kinds": ["C", "Z"], "ready_status": "T"},
            "raw_backend_frames": ["430000000a555044415445203100", "5a0000000554"],
        }

    @staticmethod
    def error_result() -> dict[str, object]:
        return {
            "command": None,
            "error": {
                "sqlstate": "40001",
                "severity": "ERROR",
                "message": "could not serialize access due to concurrent update",
            },
            "notices": [],
            "protocol": {"message_kinds": ["E", "Z"], "ready_status": "E"},
            "raw_backend_frames": ["4500000000", "5a0000000545"],
        }

    def test_command_tag_status_and_frame_order_are_required(self) -> None:
        good = self.update_result()
        check.require_command(good, "update", "UPDATE 1", "T")
        for field, value in (
            ("command", "UPDATE 0"),
            ("protocol", {"message_kinds": ["C", "Z"], "ready_status": "I"}),
            ("protocol", {"message_kinds": ["Z", "C"], "ready_status": "T"}),
        ):
            changed = dict(good)
            changed[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(check.HarnessError):
                check.require_command(changed, "update", "UPDATE 1", "T")

    def test_serialization_error_sqlstate_message_and_failed_status_are_required(self) -> None:
        good = self.error_result()
        check.require_error(good, "RR conflict", "40001", "E")
        mutations = (
            ("error", {"sqlstate": "40P01", "severity": "ERROR", "message": "deadlock"}),
            (
                "error",
                {
                    "sqlstate": "40001",
                    "severity": "ERROR",
                    "message": "different serialization message",
                },
            ),
            ("protocol", {"message_kinds": ["E", "Z"], "ready_status": "T"}),
            ("protocol", {"message_kinds": ["Z", "E"], "ready_status": "E"}),
        )
        for field, value in mutations:
            changed = dict(good)
            changed[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(check.HarnessError):
                check.require_error(changed, "RR conflict", "40001", "E")

    def test_select_rows_command_and_descriptor_are_required(self) -> None:
        good = {
            "command": "SELECT 1",
            "descriptor": [{"name": "value"}],
            "rows": [["10"]],
            "error": None,
            "notices": [],
            "protocol": {"message_kinds": ["T", "D", "C", "Z"], "ready_status": "T"},
        }
        check.require_select(good, "read", [["10"]], "T", ["value"])
        changed = dict(good)
        changed["rows"] = [["77"]]
        with self.assertRaises(check.HarnessError):
            check.require_select(changed, "read", [["10"]], "T", ["value"])

    def test_show_uses_its_own_command_tag(self) -> None:
        good = {
            "command": "SHOW",
            "descriptor": [{"name": "server_version"}],
            "rows": [["18.6"]],
            "error": None,
            "protocol": {"message_kinds": ["T", "D", "C", "Z"], "ready_status": "I"},
        }
        check.require_show(good, "server version", [["18.6"]], "server_version")
        changed = dict(good)
        changed["command"] = "SELECT 1"
        with self.assertRaises(check.HarnessError):
            check.require_show(changed, "server version", [["18.6"]], "server_version")


class DeadlineAndCleanupTests(unittest.TestCase):
    def test_slow_fragments_cannot_extend_the_absolute_message_deadline(self) -> None:
        client, peer = socket.socketpair()
        frame = b"Z\x00\x00\x00\x05I"
        sender = threading.Thread(target=send_fragments, args=(peer, frame, 0.025))
        started = time.monotonic()
        sender.start()
        try:
            with self.assertRaisesRegex(check.HarnessError, "deadline expired"):
                check._receive_message(client, started + 0.06, "offline slow-fragment control")
            self.assertLess(time.monotonic() - started, 0.5)
        finally:
            client.close()
            sender.join(timeout=1.0)
            peer.close()
        self.assertFalse(sender.is_alive(), "slow-fragment sender did not exit")

    def test_timely_fragments_complete_a_message_before_its_deadline(self) -> None:
        client, peer = socket.socketpair()
        frame = b"Z\x00\x00\x00\x05I"
        sender = threading.Thread(target=send_fragments, args=(peer, frame, 0.005))
        deadline = time.monotonic() + 1.0
        sender.start()
        try:
            self.assertEqual(
                check._receive_message(client, deadline, "offline timely-fragment control"),
                (b"Z", b"I", frame),
            )
        finally:
            client.close()
            sender.join(timeout=1.0)
            peer.close()
        self.assertFalse(sender.is_alive(), "timely-fragment sender did not exit")

    def test_startup_messages_share_one_absolute_deadline(self) -> None:
        client, peer = socket.socketpair()
        startup_frames = b"R\x00\x00\x00\x08\x00\x00\x00\x00Z\x00\x00\x00\x05I"
        sender = threading.Thread(target=send_fragments, args=(peer, startup_frames, 0.005))
        session = object.__new__(check.Session)
        session.name = "startup-timeout-control"
        session.connection = client
        session.ready_status = "?"
        started = time.monotonic()
        sender.start()
        try:
            with self.assertRaisesRegex(check.HarnessError, "deadline expired"):
                session._read_startup(started + 0.055)
            self.assertLess(time.monotonic() - started, 0.5)
        finally:
            client.close()
            sender.join(timeout=1.0)
            peer.close()
        self.assertFalse(sender.is_alive(), "startup-fragment sender did not exit")

    def test_startup_error_response_preserves_sqlstate(self) -> None:
        client, peer = socket.socketpair()
        fields = b"SERROR\0C57P03\0Mdatabase system is starting up\0"
        payload = fields + b"\0"
        peer.sendall(b"E" + struct.pack("!I", len(payload) + 4) + payload)
        session = object.__new__(check.Session)
        session.name = "startup-sqlstate-control"
        session.connection = client
        try:
            with self.assertRaises(check.PostgresStartupError) as raised:
                session._read_startup(time.monotonic() + 1.0)
            self.assertEqual(raised.exception.sqlstate, "57P03")
            self.assertEqual(raised.exception.fields["message"], "database system is starting up")
        finally:
            client.close()
            peer.close()

    def test_readiness_retries_only_startup_in_progress_and_returns_when_ready(self) -> None:
        clock = ManualClock(100.0)
        ready_session = object()
        startup_in_progress = check.PostgresStartupError(
            "O", {"sqlstate": "57P03", "message": "database system is starting up"}
        )
        with (
            mock.patch.object(check, "time", clock),
            mock.patch.object(check, "SERVER_STARTUP_TIMEOUT_SECONDS", 1.0),
            mock.patch.object(check, "SERVER_STARTUP_RETRY_SECONDS", 0.05),
            mock.patch.object(
                check, "Session", side_effect=[startup_in_progress, ready_session]
            ) as session_factory,
        ):
            result = check.wait_for_postgres_ready(
                Path("/private/socket"), "user", None, RunningProcess(), Path("/private/postgres.log")
            )

        self.assertIs(result, ready_session)
        self.assertEqual(session_factory.call_count, 2)
        self.assertEqual(clock.sleeps, [0.05])

    def test_readiness_retry_stops_at_absolute_deadline(self) -> None:
        clock = ManualClock(200.0)
        startup_in_progress = check.PostgresStartupError(
            "O", {"sqlstate": "57P03", "message": "database system is starting up"}
        )
        with (
            mock.patch.object(check, "time", clock),
            mock.patch.object(check, "SERVER_STARTUP_TIMEOUT_SECONDS", 0.12),
            mock.patch.object(check, "SERVER_STARTUP_RETRY_SECONDS", 0.05),
            mock.patch.object(check, "Session", side_effect=startup_in_progress) as session_factory,
        ):
            with self.assertRaisesRegex(check.HarnessError, "did not become ready"):
                check.wait_for_postgres_ready(
                    Path("/private/socket"), "user", None, RunningProcess(), Path("/private/postgres.log")
                )

        self.assertEqual(session_factory.call_count, 3)
        self.assertAlmostEqual(clock.now, 200.12)
        self.assertAlmostEqual(sum(clock.sleeps), 0.12)

    def test_readiness_does_not_retry_other_fatal_startup_errors(self) -> None:
        clock = ManualClock(300.0)
        fatal_error = check.PostgresStartupError(
            "O", {"sqlstate": "28P01", "message": "password authentication failed"}
        )
        with (
            mock.patch.object(check, "time", clock),
            mock.patch.object(check, "SERVER_STARTUP_TIMEOUT_SECONDS", 1.0),
            mock.patch.object(check, "Session", side_effect=fatal_error) as session_factory,
        ):
            with self.assertRaises(check.PostgresStartupError) as raised:
                check.wait_for_postgres_ready(
                    Path("/private/socket"), "user", None, RunningProcess(), Path("/private/postgres.log")
                )

        self.assertIs(raised.exception, fatal_error)
        self.assertEqual(raised.exception.sqlstate, "28P01")
        self.assertEqual(session_factory.call_count, 1)
        self.assertEqual(clock.sleeps, [])

    def test_socket_read_expires_at_its_deadline(self) -> None:
        client, peer = socket.socketpair()
        try:
            started = time.monotonic()
            with self.assertRaisesRegex(check.HarnessError, "deadline expired"):
                check._receive_message(client, started + 0.03, "offline timeout control")
            self.assertLess(time.monotonic() - started, 1.0)
        finally:
            client.close()
            peer.close()

    def test_session_close_sends_terminate_and_closes_owned_socket(self) -> None:
        client, peer = socket.socketpair()
        session = object.__new__(check.Session)
        session.connection = client
        session.closed = False
        try:
            session.close()
            self.assertTrue(session.closed)
            self.assertEqual(session.connection.fileno(), -1)
            self.assertEqual(peer.recv(5), b"X\0\0\0\4")
        finally:
            peer.close()

    def test_query_deadline_returns_and_cleanup_terminates_the_owned_socket(self) -> None:
        client, peer = socket.socketpair()
        with tempfile.TemporaryDirectory(prefix="bloodpg-ms-timeout-test-") as temporary:
            trace = check.Trace(Path(temporary) / "trace.jsonl")
            session = object.__new__(check.Session)
            session.name = "timeout-control"
            session.trace = trace
            session.connection = client
            session.backend_pid = 7
            session.ready_status = "I"
            session.closed = False
            session.active_worker = None
            try:
                started = time.monotonic()
                with self.assertRaisesRegex(check.HarnessError, "deadline expired"):
                    session.query("SELECT 1", timeout=0.03)
                self.assertLess(time.monotonic() - started, 1.0)
                session.close()
                received = bytearray()
                while True:
                    chunk = peer.recv(4096)
                    if not chunk:
                        break
                    received.extend(chunk)
                self.assertEqual(received[:1], b"Q")
                query_size = struct.unpack_from("!I", received, 1)[0]
                self.assertEqual(received[1 + query_size :], b"X\0\0\0\4")
            finally:
                session.close()
                peer.close()
                trace.close()


if __name__ == "__main__":
    unittest.main()
