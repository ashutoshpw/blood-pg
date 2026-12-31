from __future__ import annotations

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
