"""Synthetic AF_UNIX controls for the fixed unique-conflict candidate driver."""

from __future__ import annotations

from dataclasses import replace
import select
import socket
import struct
import threading
import time
import unittest

import candidate
import test_unique_conflict_events
import unique_conflict_candidate as controller
import unique_conflict_events as events


TABLE = "bloodpg_multisession.unique_items"
FINAL_SELECT = f"SELECT id, value FROM {TABLE} ORDER BY id"
SQL = {
    "A1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A2": f"UPDATE {TABLE} SET value = 99 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": f"UPDATE {TABLE} SET value = 99 WHERE id = 2",
    "A3_commit": "COMMIT",
    "A3_rollback": "ROLLBACK",
    "B_failed_select": FINAL_SELECT,
    "B_rollback": "ROLLBACK",
    "B_commit": "COMMIT",
    "B_final_select": FINAL_SELECT,
}
ROWS_DESCRIPTOR = (
    {
        "name": "id",
        "table_oid": events.EXPECTED_RELATION_OID,
        "attribute_number": 1,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    },
    {
        "name": "value",
        "table_oid": events.EXPECTED_RELATION_OID,
        "attribute_number": 2,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    },
)


class FakeUniqueConflictOwner:
    """Tiny scripted owner with a gated A3 and independent event chronology."""

    def __init__(
        self,
        release: str,
        *,
        response_order: tuple[str, str] = ("A3", "B2"),
        fragmented: bool = True,
        close_events: str = "after_tail",
        bad_event_sequence: bool = False,
        bad_waiter_sqlstate: bool = False,
        bad_run_end_header: bool = False,
    ) -> None:
        self.a_client, self.a_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, self.b_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.events_client, self.events_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        for sock in (self.a_server, self.b_server, self.events_server):
            sock.settimeout(3.0)
        self.client_sockets = (self.a_client, self.b_client, self.events_client)
        self.server_sockets = (self.a_server, self.b_server, self.events_server)
        self.peers = {"A": self.a_server, "B": self.b_server}
        self.release = release
        self.response_order = response_order
        self.fragmented = fragmented
        self.close_events = close_events
        self.bad_waiter_sqlstate = bad_waiter_sqlstate
        self.bad_run_end_header = bad_run_end_header
        self.trace = list(
            test_unique_conflict_events.build_trace(
                events.ReleaseOutcome.COMMITTED if release == "commit" else events.ReleaseOutcome.ABORTED
            )
        )
        if bad_event_sequence:
            self.trace[1] = replace(self.trace[1], sequence=99)
        self.received_operations: list[str] = []
        self.grants: list[bytes] = []
        self.errors: list[BaseException] = []
        self._closed = False
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    @staticmethod
    def _read_exact(sock: socket.socket, count: int) -> bytes:
        received = bytearray()
        while len(received) < count:
            part = sock.recv(count - len(received))
            if not part:
                raise EOFError(f"peer closed after {len(received)} of {count} expected bytes")
            received.extend(part)
        return bytes(received)

    def _send(self, sock: socket.socket, data: bytes) -> None:
        if not self.fragmented:
            sock.sendall(data)
            return
        widths = (1, 3, 2, 5)
        offset = 0
        index = 0
        while offset < len(data):
            width = widths[index % len(widths)]
            sock.sendall(data[offset : offset + width])
            offset += width
            index += 1
            time.sleep(0)

    @staticmethod
    def _frame(kind: bytes, payload: bytes) -> bytes:
        return candidate._ORACLE.encode_backend_frame(kind, payload)

    def _command(self, command: str, status: bytes) -> bytes:
        return self._frame(b"C", command.encode("ascii") + b"\0") + self._frame(b"Z", status)

    def _error(self, sqlstate: str, message: str, *, constraint: str | None = None) -> bytes:
        fields = {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": sqlstate,
            "message": message,
        }
        if constraint is not None:
            fields["schema_name"] = "bloodpg_multisession"
            fields["table_name"] = "unique_items"
            fields["constraint_name"] = constraint
            fields["detail"] = "Key (value)=(99) already exists."
        return self._frame(b"E", candidate._ORACLE.error_response_payload(fields)) + self._frame(b"Z", b"E")

    def _select(self, rows: tuple[tuple[str, str], ...]) -> bytes:
        parts = [self._frame(b"T", candidate._ORACLE.row_description_payload(list(ROWS_DESCRIPTOR)))]
        parts.extend(self._frame(b"D", candidate._ORACLE.data_row_payload(list(row))) for row in rows)
        parts.extend((self._frame(b"C", f"SELECT {len(rows)}\0".encode("ascii")), self._frame(b"Z", b"I")))
        return b"".join(parts)

    def _response(self, operation: str, *, bad_sqlstate: bool = False) -> bytes:
        if operation == "A1" or operation == "B1":
            return self._command("BEGIN", b"T")
        if operation == "A2":
            return self._command("UPDATE 1", b"T")
        if operation == "A3":
            return self._command("COMMIT" if self.release == "commit" else "ROLLBACK", b"I")
        if operation == "B2" and self.release == "commit":
            if bad_sqlstate:
                return self._error("23503", "foreign key violation")
            return self._error(
                "23505",
                'duplicate key value violates unique constraint "unique_items_value_key"',
                constraint="unique_items_value_key",
            )
        if operation == "B2":
            return self._command("UPDATE 1", b"T")
        if operation == "B_failed_select":
            return self._error(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            )
        if operation == "B_rollback":
            return self._command("ROLLBACK", b"I")
        if operation == "B_commit":
            return self._command("COMMIT", b"I")
        if operation == "B_final_select":
            rows = (("1", "99"), ("2", "20")) if self.release == "commit" else (("1", "10"), ("2", "99"))
            return self._select(rows)
        raise AssertionError(f"unknown fake operation {operation}")

    def _read_startup(self, peer: str) -> None:
        sock = self.peers[peer]
        prefix = self._read_exact(sock, 4)
        (length,) = struct.unpack("!I", prefix)
        packet = prefix + self._read_exact(sock, length - 4)
        if packet != candidate._SOCKET_HELPERS.startup():
            raise AssertionError(f"{peer}: startup packet differs from the local socket helper")
        response = b"".join(self._frame(kind, payload) for kind, payload in candidate._SOCKET_HELPERS.startup_response())
        self._send(sock, response)

    def _read_query(self, peer: str, operation: str) -> None:
        sock = self.peers[peer]
        kind = self._read_exact(sock, 1)
        (length,) = struct.unpack("!I", self._read_exact(sock, 4))
        payload = self._read_exact(sock, length - 4)
        if kind != b"Q" or not payload.endswith(b"\0"):
            raise AssertionError(f"{peer}: expected Query for {operation}")
        sql = payload[:-1].decode("utf-8")
        sql_key = f"A3_{self.release}" if operation == "A3" else operation
        if sql != SQL[sql_key]:
            raise AssertionError(f"{operation}: SQL {sql!r}, expected {SQL[sql_key]!r}")
        self.received_operations.append(operation)

    def _send_events(self, start: int, end: int) -> None:
        for event in self.trace[start:end]:
            frame = bytearray(events.encode_event(event))
            if self.bad_run_end_header and event.kind == events.Kind.RUN_END:
                # The common-header value is byte 5 of the body after the
                # four-byte prefix. The v3 decoder currently reconstructs the
                # event outcome from the payload, so this mutation catches a
                # header/payload mismatch that semantic validation alone misses.
                frame[9] = (
                    int(events.ReleaseOutcome.ABORTED)
                    if event.value == int(events.ReleaseOutcome.COMMITTED)
                    else int(events.ReleaseOutcome.COMMITTED)
                )
            self._send(self.events_server, bytes(frame))

    def _close_event_write(self) -> None:
        try:
            self.events_server.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def _serve_prefix(self) -> None:
        self._read_startup("A")
        self._read_startup("B")
        for peer, operation, start, end in (
            ("A", "A1", 0, 3),
            ("A", "A2", 3, 5),
            ("B", "B1", 5, 8),
            ("B", "B2", 8, 10),
        ):
            self._read_query(peer, operation)
            self._send_events(start, end)
            if operation != "B2":
                self._send(self.peers[peer], self._response(operation))

    def _read_grant(self) -> None:
        grant = self._read_exact(self.events_server, 1)
        self.grants.append(grant)
        if grant != b"R":
            raise AssertionError(f"reverse grant was {grant!r}, expected b'R'")

    def _serve_after_grant(self) -> None:
        self._send_events(10, len(self.trace))
        if self.close_events == "after_tail":
            self._close_event_write()

        pair = {"A3": "A", "B2": "B"}
        if set(self.response_order) != {"A3", "B2"}:
            raise AssertionError("response_order must contain A3 and B2 once each")
        for operation in self.response_order:
            self._send(
                self.peers[pair[operation]],
                self._response(operation, bad_sqlstate=self.bad_waiter_sqlstate and operation == "B2"),
            )
            time.sleep(0.01)

        if self.release == "commit":
            self._read_query("B", "B_failed_select")
            self._send(self.b_server, self._response("B_failed_select"))
            self._read_query("B", "B_rollback")
            self._send(self.b_server, self._response("B_rollback"))
        else:
            self._read_query("B", "B_commit")
            self._send(self.b_server, self._response("B_commit"))
        self._read_query("B", "B_final_select")
        self._send(self.b_server, self._response("B_final_select"))
        if self.close_events == "after_final":
            self._close_event_write()

        for peer in ("A", "B"):
            kind = self._read_exact(self.peers[peer], 1)
            length = struct.unpack("!I", self._read_exact(self.peers[peer], 4))[0]
            payload = self._read_exact(self.peers[peer], length - 4)
            if kind != b"X" or payload:
                raise AssertionError(f"{peer}: expected empty Terminate")

    def _serve(self) -> None:
        try:
            self._serve_prefix()
            self._read_query("A", "A3")
            self._read_grant()
            self._serve_after_grant()
        except BaseException as error:
            self.errors.append(error)
        finally:
            for sock in self.server_sockets:
                try:
                    sock.close()
                except OSError:
                    pass

    def finish(self, *, allow_owner_error: bool = False) -> None:
        self.thread.join(timeout=3.0)
        if self.thread.is_alive():
            raise AssertionError("fake unique-conflict owner did not exit")
        if self.errors and not allow_owner_error:
            raise AssertionError(f"fake unique-conflict owner failed: {self.errors!r}")
        if not allow_owner_error and self.grants != [b"R"]:
            raise AssertionError(f"controller sent reverse grants {self.grants!r}")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for sock in (*self.client_sockets, *self.server_sockets):
            try:
                sock.close()
            except OSError:
                pass
        self.thread.join(timeout=3.0)


class UniqueConflictCandidateTests(unittest.TestCase):
    def _run_owner(self, owner: FakeUniqueConflictOwner) -> controller.UniqueConflictCandidateRun:
        return controller.run_unique_conflict_candidate(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            release=owner.release,  # type: ignore[arg-type]
            startup_timeout=1.0,
            query_timeout=1.5,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )

    def test_commit_and_rollback_accept_both_release_response_orders(self) -> None:
        for release in ("commit", "rollback"):
            for order in (("A3", "B2"), ("B2", "A3")):
                owner = FakeUniqueConflictOwner(release, response_order=order)
                try:
                    result = self._run_owner(owner)
                    owner.finish()
                    self.assertEqual(result.release, release)
                    expected_rows = (
                        (("1", "99"), ("2", "20"))
                        if release == "commit"
                        else (("1", "10"), ("2", "99"))
                    )
                    self.assertEqual(result.final_rows, expected_rows)
                    self.assertEqual(result.sent_bytes["events"], 1)
                    self.assertEqual(result.events[-1].kind, events.Kind.RUN_END)
                    self.assertEqual([capture.operation for capture in result.captures][-1], "B_final_select")
                    self.assertTrue(all("raw_backend_frames" in capture.capture for capture in result.captures))
                    a3_sent = next(
                        index for index, record in enumerate(result.timeline)
                        if record.kind == "query_sent" and record.operation == "A3"
                    )
                    grant_sent = next(
                        index for index, record in enumerate(result.timeline)
                        if record.kind == "release_grant_sent"
                    )
                    a3_dispatch = next(
                        index for index, record in enumerate(result.timeline)
                        if record.kind == "event_accepted"
                        and record.operation == "A3"
                        and record.details is not None
                        and record.details["event"].kind == events.Kind.QUERY_DISPATCH
                    )
                    self.assertLess(a3_sent, grant_sent)
                    self.assertLess(grant_sent, a3_dispatch)
                finally:
                    owner.close()

    def test_event_eof_may_follow_run_end_before_or_after_remaining_sql(self) -> None:
        for close_events in ("after_tail", "after_final"):
            owner = FakeUniqueConflictOwner("commit", close_events=close_events, fragmented=False)
            try:
                result = self._run_owner(owner)
                owner.finish()
                self.assertEqual(result.final_rows, (("1", "99"), ("2", "20")))
                self.assertEqual(result.received_bytes["events"], events.EXPECTED_COMMIT_BYTES)
            finally:
                owner.close()

    def test_run_end_header_outcome_mismatch_is_rejected(self) -> None:
        owner = FakeUniqueConflictOwner("commit", bad_run_end_header=True)
        try:
            with self.assertRaisesRegex(
                controller.UniqueConflictCandidateError,
                "(?:RUN_END: raw owner event frame does not round-trip canonically|"
                "invalid unique-conflict owner event stream: RUN_END common-header "
                "and payload release outcomes differ)",
            ):
                self._run_owner(owner)
        finally:
            owner.close()

    def test_invalid_event_sequence_is_terminal_and_sends_no_a3_or_grant(self) -> None:
        owner = FakeUniqueConflictOwner("rollback", bad_event_sequence=True)
        try:
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "invalid unique-conflict owner event") as raised:
                self._run_owner(owner)
            self.assertNotIn("A3", owner.received_operations)
            self.assertEqual(owner.grants, [])
            self.assertTrue(raised.exception.timeline)
        finally:
            owner.close()

    def test_wrong_unique_sqlstate_is_rejected_after_grant(self) -> None:
        owner = FakeUniqueConflictOwner("commit", bad_waiter_sqlstate=True)
        try:
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "ErrorResponse sqlstate"):
                self._run_owner(owner)
        finally:
            owner.close()

    def test_premature_b2_reply_is_rejected_before_reverse_grant(self) -> None:
        driver, sockets = self._barrier_driver(release="rollback")
        try:
            sockets[3].sendall(
                candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
            )
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "before reverse release grant R"):
                driver._read_peer("B")
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()

    def _barrier_driver(self, *, release: str = "commit") -> tuple[controller.UniqueConflictCandidateDriver, tuple[socket.socket, ...]]:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        events_client, events_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        driver = controller.UniqueConflictCandidateDriver(
            a_client,
            b_client,
            events_client,
            release=release,  # type: ignore[arg-type]
            query_timeout=1.0,
            run_timeout=3.0,
        )
        driver._prepare_sockets()
        driver._scheduled_sent.extend(("A1", "A2", "B1", "B2"))
        for event in test_unique_conflict_events.build_trace(
            events.ReleaseOutcome.COMMITTED if release == "commit" else events.ReleaseOutcome.ABORTED
        )[:10]:
            raw = events.encode_event(event)
            driver._received_bytes["events"] += len(raw)
            for decoded in driver.decoder.feed(raw):
                driver._event_frame_bytes_consumed += len(raw)
                driver._accept_event(decoded)
        b2 = candidate._QueryContext("B2", "B", SQL["B2"], "unique-conflict")
        b2.sent = True
        driver._frames["B"].begin(b2)
        driver._pending_by_peer["B"] = b2
        return driver, (a_client, a_peer, b_client, b_peer, events_client, events_peer)

    @staticmethod
    def _error_bytes() -> bytes:
        payload = candidate._ORACLE.error_response_payload(
            {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "23505",
                "message": 'duplicate key value violates unique constraint "unique_items_value_key"',
                "constraint_name": "unique_items_value_key",
            }
        )
        return candidate._ORACLE.encode_backend_frame(b"E", payload) + candidate._ORACLE.encode_backend_frame(b"Z", b"E")

    def test_partial_event_bytes_after_blocked_fail_raw_accounting(self) -> None:
        driver, sockets = self._barrier_driver()
        events_peer = sockets[-1]
        try:
            events_peer.sendall(events.encode_event(test_unique_conflict_events.build_trace(events.ReleaseOutcome.COMMITTED)[10])[:1])
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "unconsumed bytes after BLOCKED"):
                driver._read_events()
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()

    def test_event_eof_before_run_end_invalidates_the_blocked_gate(self) -> None:
        driver, sockets = self._barrier_driver()
        events_peer = sockets[-1]
        try:
            events_peer.shutdown(socket.SHUT_WR)
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "EOF failed decoder/validator finish"):
                driver._read_events()
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()

    def test_unsolicited_a3_dispatch_after_blocked_fails_before_grant(self) -> None:
        driver, sockets = self._barrier_driver()
        events_peer = sockets[-1]
        try:
            raw = events.encode_event(test_unique_conflict_events.build_trace(events.ReleaseOutcome.COMMITTED)[10])
            events_peer.sendall(raw)
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "after BLOCKED and before reverse grant"):
                driver._read_events()
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()

    def test_a3_partial_write_eagain_race_checks_b_before_query_suffix(self) -> None:
        calls = 0

        def send_fn(sock: socket.socket, data: bytes) -> int:
            nonlocal calls
            calls += 1
            if calls == 1:
                return sock.send(data[: max(1, len(data) // 2)])
            if calls == 2:
                sockets[3].sendall(self._error_bytes())
                raise BlockingIOError
            raise AssertionError("write retried without observing B's readable response")

        driver, sockets = self._barrier_driver()
        driver.send_fn = send_fn
        a3 = candidate._QueryContext("A3", "A", "COMMIT", "unique-conflict")
        driver._frames["A"].begin(a3)
        driver._pending_by_peer["A"] = a3
        try:
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "before reverse release grant R"):
                driver._send_bytes(
                    "A",
                    controller._query_packet("COMMIT", "A3"),
                    time.monotonic() + 1.0,
                    "A3 Query",
                    query=a3,
                    release=True,
                )
            self.assertEqual(calls, 2)
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()

    def test_r_send_eagain_race_rejects_partial_post_blocked_event(self) -> None:
        calls = 0
        next_event = events.encode_event(
            test_unique_conflict_events.build_trace(events.ReleaseOutcome.COMMITTED)[10]
        )

        def send_fn(sock: socket.socket, data: bytes) -> int:
            nonlocal calls
            calls += 1
            if calls == 1:
                sockets[-1].sendall(next_event[:1])
                raise BlockingIOError
            raise AssertionError("R retried after a post-BLOCKED event race")

        driver, sockets = self._barrier_driver()
        driver.send_fn = send_fn
        try:
            with self.assertRaisesRegex(controller.UniqueConflictCandidateError, "unconsumed bytes after BLOCKED"):
                driver._send_bytes(
                    "events",
                    b"R",
                    time.monotonic() + 1.0,
                    "reverse release grant R",
                    grant=True,
                )
            self.assertEqual(calls, 1)
            self.assertEqual(driver._sent_bytes["events"], 0)
        finally:
            for sock in sockets:
                sock.close()


if __name__ == "__main__":
    unittest.main()
