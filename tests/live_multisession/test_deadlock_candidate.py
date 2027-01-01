"""Offline socketpair controls for the fixed v2 deadlock candidate driver."""

from __future__ import annotations

from dataclasses import replace
import select
import socket
import struct
import threading
import time
import unittest

import candidate
import deadlock_candidate
import deadlock_events
import test_deadlock_events


_SQL = {
    "A1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A2": "UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": "UPDATE bloodpg_multisession.items SET value = 201 WHERE id = 2",
    "A3": "UPDATE bloodpg_multisession.items SET value = 111 WHERE id = 2",
    "B3": "UPDATE bloodpg_multisession.items SET value = 222 WHERE id = 1",
    "B4": "SELECT value FROM bloodpg_multisession.items WHERE id = 1",
    "B5": "ROLLBACK",
    "B6": "SELECT value FROM bloodpg_multisession.items WHERE id = 1",
    "A4": "COMMIT",
    "B7": "SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
}
_VALUE_DESCRIPTOR = (
    {
        "name": "value",
        "table_oid": 16400,
        "attribute_number": 2,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    },
)
_ROWS_DESCRIPTOR = (
    {
        "name": "id",
        "table_oid": 16400,
        "attribute_number": 1,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    },
    _VALUE_DESCRIPTOR[0],
)
_EVENT_SLICES = {
    "A1": (0, 3),
    "A2": (3, 5),
    "B1": (5, 8),
    "B2": (8, 10),
    "A3": (10, 12),
    "B3": (12, 19),
    "B4": (19, 21),
    "B5": (21, 23),
    "B6": (23, 25),
    "A4": (25, 28),
    "B7": (28, 30),
}


class FakeDeadlockOwner:
    """A deterministic two-peer owner that emits the merged v2 fixture."""

    def __init__(
        self,
        *,
        response_order: tuple[str, str] = ("B3", "A3"),
        fragmented: bool = True,
        premature_a3_reply: bool = False,
        error_override: tuple[str, str, str] | None = None,
        bad_event_sequence: bool = False,
        stall_deadlock_pair: bool = False,
        pair_hold_seconds: float = 0.08,
        delayed_event_operations: tuple[str, ...] = (),
        pair_events_after_replies: bool = False,
        missing_event_operation: str | None = None,
        event_delay_seconds: float = 0.04,
    ) -> None:
        self.a_client, self.a_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, self.b_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.events_client, self.events_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        for sock in (self.a_server, self.b_server, self.events_server):
            sock.settimeout(3.0)
        self.client_sockets = (self.a_client, self.b_client, self.events_client)
        self.server_sockets = (self.a_server, self.b_server, self.events_server)
        self.peer_sockets = {"A": self.a_server, "B": self.b_server}
        self.response_order = response_order
        self.fragmented = fragmented
        self.premature_a3_reply = premature_a3_reply
        self.error_override = error_override
        self.stall_deadlock_pair = stall_deadlock_pair
        self.pair_hold_seconds = pair_hold_seconds
        self.delayed_event_operations = frozenset(delayed_event_operations)
        self.pair_events_after_replies = pair_events_after_replies
        self.missing_event_operation = missing_event_operation
        self.event_delay_seconds = event_delay_seconds
        self.events = list(test_deadlock_events.build_trace())
        if bad_event_sequence:
            self.events[1] = replace(self.events[1], sequence=99)
        self.received_operations: list[str] = []
        self.early_b4 = False
        self.pair_responses_complete = False
        self.premature_reply_sent = threading.Event()
        self.errors: list[BaseException] = []
        self._closed = False
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    @staticmethod
    def _read_exact(sock: socket.socket, count: int) -> bytes:
        result = bytearray()
        while len(result) < count:
            part = sock.recv(count - len(result))
            if not part:
                raise EOFError(f"peer closed after {len(result)} of {count} expected bytes")
            result.extend(part)
        return bytes(result)

    def _send(self, sock: socket.socket, data: bytes) -> None:
        if not self.fragmented:
            sock.sendall(data)
            return
        for offset in range(0, len(data), 2):
            sock.sendall(data[offset : offset + 2])
            time.sleep(0)

    def _read_startup(self, peer: str) -> None:
        sock = self.peer_sockets[peer]
        prefix = self._read_exact(sock, 4)
        (length,) = struct.unpack("!I", prefix)
        if length < 8 or length > candidate.MAX_QUERY_RESPONSE_BYTES:
            raise AssertionError(f"{peer}: invalid startup packet length {length}")
        packet = prefix + self._read_exact(sock, length - 4)
        if packet != candidate._SOCKET_HELPERS.startup():
            raise AssertionError(f"{peer}: startup packet differs from the existing transport fixture")
        response = b"".join(
            candidate._ORACLE.encode_backend_frame(kind, payload)
            for kind, payload in candidate._SOCKET_HELPERS.startup_response()
        )
        self._send(sock, response)

    def _read_message(self, peer: str) -> tuple[bytes, bytes]:
        sock = self.peer_sockets[peer]
        kind = self._read_exact(sock, 1)
        (length,) = struct.unpack("!I", self._read_exact(sock, 4))
        if length < 4 or length > candidate.MAX_BACKEND_FRAME_BYTES:
            raise AssertionError(f"{peer}: invalid frontend message length {length}")
        return kind, self._read_exact(sock, length - 4)

    def _read_query(self, peer: str, operation: str) -> bool:
        kind, payload = self._read_message(peer)
        if kind == b"X":
            if payload:
                raise AssertionError("Terminate carried a payload")
            return False
        if kind != b"Q" or not payload.endswith(b"\0"):
            raise AssertionError(f"{peer}: expected one simple Query for {operation}")
        sql = payload[:-1].decode("utf-8")
        expected = _SQL[operation]
        if sql != expected:
            raise AssertionError(f"{operation}: SQL {sql!r}, expected {expected!r}")
        self.received_operations.append(operation)
        if operation == "B4" and not self.pair_responses_complete:
            self.early_b4 = True
        return True

    def _send_events(self, start: int, end: int) -> None:
        for event in self.events[start:end]:
            self._send(self.events_server, deadlock_events.encode_event(event))

    def _frame(self, kind: bytes, payload: bytes) -> bytes:
        return candidate._ORACLE.encode_backend_frame(kind, payload)

    def _command_response(self, command: str, status: bytes = b"T") -> bytes:
        return self._frame(b"C", command.encode("ascii") + b"\0") + self._frame(b"Z", status)

    def _select_response(
        self,
        descriptor: tuple[dict[str, object], ...],
        rows: tuple[tuple[str | None, ...], ...],
    ) -> bytes:
        frames = [self._frame(b"T", candidate._ORACLE.row_description_payload(list(descriptor)))]
        frames.extend(
            self._frame(b"D", candidate._ORACLE.data_row_payload(list(row))) for row in rows
        )
        frames.append(self._frame(b"C", f"SELECT {len(rows)}".encode("ascii") + b"\0"))
        frames.append(self._frame(b"Z", b"I"))
        return b"".join(frames)

    def _error_response(self, operation: str) -> bytes:
        if operation == "B3":
            fields = {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "40P01",
                "message": "deadlock detected",
                "detail": "synthetic deadlock detail retained in the capture",
            }
        else:
            fields = {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": "25P02",
                "message": "current transaction is aborted, commands ignored until end of transaction block",
            }
        if self.error_override is not None and self.error_override[0] == operation:
            _operation, field, value = self.error_override
            fields[field] = value
        payload = candidate._ORACLE.error_response_payload(fields)
        return self._frame(b"E", payload) + self._frame(b"Z", b"E")

    def _response(self, operation: str) -> bytes:
        if operation in ("B3", "B4"):
            return self._error_response(operation)
        if operation == "B6":
            return self._select_response(_VALUE_DESCRIPTOR, (("10",),))
        if operation == "B7":
            return self._select_response(_ROWS_DESCRIPTOR, (("1", "11"), ("2", "111")))
        command = {
            "A1": "BEGIN",
            "A2": "UPDATE 1",
            "B1": "BEGIN",
            "B2": "UPDATE 1",
            "A3": "UPDATE 1",
            "B5": "ROLLBACK",
            "A4": "COMMIT",
        }[operation]
        return self._command_response(command, b"I" if operation in ("B5", "A4") else b"T")

    def _process_query(self, peer: str, operation: str, *, received: bool = False) -> None:
        if not received and not self._read_query(peer, operation):
            raise AssertionError(f"{peer}: received Terminate instead of {operation}")
        start, end = _EVENT_SLICES[operation]
        if operation == self.missing_event_operation:
            self._send(self.peer_sockets[peer], self._response(operation))
            return
        if operation in self.delayed_event_operations:
            self._send(self.peer_sockets[peer], self._response(operation))
            time.sleep(self.event_delay_seconds)
            self._send_events(start, end)
            return
        self._send_events(start, end)
        self._send(self.peer_sockets[peer], self._response(operation))

    def _process_deadlock_pair(self, queued_b4: bool) -> None:
        if not self.pair_events_after_replies:
            self._send_events(*_EVENT_SLICES["B3"])
        first_operation, second_operation = self.response_order
        if set(self.response_order) != {"A3", "B3"}:
            raise AssertionError("response_order must contain A3 and B3 exactly once")
        peer_for = {"A3": "A", "B3": "B"}
        self._send(self.peer_sockets[peer_for[first_operation]], self._response(first_operation))

        readable, _writable, _exceptional = select.select(
            [self.b_server], [], [], self.pair_hold_seconds
        )
        if readable:
            kind, payload = self._read_message("B")
            if kind != b"Q" or not payload.endswith(b"\0"):
                raise AssertionError("unexpected frontend message while the second deadlock reply was held")
            sql = payload[:-1].decode("utf-8")
            if sql != _SQL["B4"]:
                raise AssertionError(f"early B query while deadlock reply was held: {sql!r}")
            self.received_operations.append("B4")
            queued_b4 = True
            self.early_b4 = True

        time.sleep(0.02)
        self._send(self.peer_sockets[peer_for[second_operation]], self._response(second_operation))
        self.pair_responses_complete = True
        if self.pair_events_after_replies:
            time.sleep(self.event_delay_seconds)
            self._send_events(*_EVENT_SLICES["B3"])
        if queued_b4:
            self._process_query("B", "B4", received=True)
        else:
            self._process_query("B", "B4")

    def _read_terminates(self) -> None:
        for peer in ("A", "B"):
            kind, payload = self._read_message(peer)
            if kind != b"X" or payload:
                raise AssertionError(f"{peer}: expected an empty Terminate after the full schedule")

    def _serve(self) -> None:
        try:
            self._read_startup("A")
            self._read_startup("B")
            self._process_query("A", "A1")
            self._process_query("A", "A2")
            self._process_query("B", "B1")
            self._process_query("B", "B2")

            if not self._read_query("A", "A3"):
                raise AssertionError("A: expected A3 before Terminate")
            if self.premature_a3_reply:
                # The early response follows A3 dispatch but precedes the
                # BLOCKED record, so the controller must reject it without
                # waiting for a peer close to expose the violation.
                a3_start, _a3_end = _EVENT_SLICES["A3"]
                self._send_events(a3_start, a3_start + 1)
                self._send(self.a_server, self._response("A3"))
                self.premature_reply_sent.set()
                time.sleep(0.25)
                return
            self._send_events(*_EVENT_SLICES["A3"])

            if not self._read_query("B", "B3"):
                raise AssertionError("B: expected B3 before Terminate")
            if self.stall_deadlock_pair:
                self._send_events(*_EVENT_SLICES["B3"])
                time.sleep(0.35)
                return
            self._process_deadlock_pair(queued_b4=False)
            self._process_query("B", "B5")
            self._process_query("B", "B6")
            self._process_query("A", "A4")
            self._process_query("B", "B7")

            self._read_terminates()
            self._send_events(30, 31)
        except BaseException as error:
            self.errors.append(error)
        finally:
            for sock in self.server_sockets:
                try:
                    sock.close()
                except OSError:
                    pass

    def finish(self, *, allow_owner_error: bool = False) -> None:
        self.thread.join(timeout=3.5)
        if self.thread.is_alive():
            raise AssertionError("fake deadlock owner did not exit")
        if self.errors and not allow_owner_error:
            raise AssertionError(f"fake deadlock owner failed: {self.errors!r}")
        self._assert_no_reverse_event_bytes()

    def _assert_no_reverse_event_bytes(self) -> None:
        try:
            data = self.events_server.recv(1)
        except OSError:
            return
        if data not in (b"",):
            raise AssertionError(f"controller sent unexpected event-stream bytes: {data!r}")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for sock in (*self.client_sockets, *self.server_sockets):
            try:
                sock.close()
            except OSError:
                pass
        self.thread.join(timeout=3.5)


class DeadlockCandidateDriverTests(unittest.TestCase):
    def _run_owner(
        self,
        owner: FakeDeadlockOwner,
        *,
        query_timeout: float = 1.5,
    ) -> deadlock_candidate.DeadlockCandidateRun:
        return deadlock_candidate.run_deadlock_candidate(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            startup_timeout=1.0,
            query_timeout=query_timeout,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )

    def _new_b3_write_driver(
        self,
        select_fn: object,
        *,
        accept_a3_prefix: bool = False,
    ) -> tuple[deadlock_candidate.DeadlockCandidateDriver, tuple[socket.socket, ...]]:
        a_client, a_peer = socket.socketpair()
        b_client, b_peer = socket.socketpair()
        events_client, events_peer = socket.socketpair()
        driver = deadlock_candidate.DeadlockCandidateDriver(
            a_client, b_client, events_client, select_fn=select_fn
        )
        driver._sent_operations.update({"A1", "A2", "B1", "B2", "A3"})
        a3_context = candidate._QueryContext("A3", "A", _SQL["A3"], "deadlock")
        a3_context.sent = True
        b3_context = candidate._QueryContext("B3", "B", _SQL["B3"], "deadlock")
        driver._frames["A"].begin(a3_context)
        driver._frames["B"].begin(b3_context)
        driver._pending_by_peer.update({"A": a3_context, "B": b3_context})
        if accept_a3_prefix:
            for event in test_deadlock_events.build_trace()[:12]:
                for decoded in driver.decoder.feed(deadlock_events.encode_event(event)):
                    driver._accept_event(decoded)
        return driver, (a_client, a_peer, b_client, b_peer, events_client, events_peer)

    def _new_a2_write_driver(
        self,
        select_fn: object,
    ) -> tuple[deadlock_candidate.DeadlockCandidateDriver, tuple[socket.socket, ...]]:
        a_client, a_peer = socket.socketpair()
        b_client, b_peer = socket.socketpair()
        events_client, events_peer = socket.socketpair()
        driver = deadlock_candidate.DeadlockCandidateDriver(
            a_client, b_client, events_client, select_fn=select_fn
        )
        driver._sent_operations.add("A1")
        a2_context = candidate._QueryContext("A2", "A", _SQL["A2"], "deadlock")
        driver._frames["A"].begin(a2_context)
        driver._pending_by_peer["A"] = a2_context
        return driver, (a_client, a_peer, b_client, b_peer, events_client, events_peer)

    def test_query_write_poll_rejects_a2_reply_for_unsent_query_before_write(self) -> None:
        sockets: tuple[socket.socket, ...] = ()
        calls = 0

        def simultaneous_select(readers, writers, _exceptional, _timeout):
            nonlocal calls
            calls += 1
            a_client, _a_peer, _b_client, _b_peer, events_client, _events_peer = sockets
            self.assertEqual(set(readers), {events_client, a_client, sockets[2]})
            self.assertEqual(writers, [a_client])
            return [a_client], [a_client], []

        driver, sockets = self._new_a2_write_driver(simultaneous_select)
        a_client, a_peer, _b_client, _b_peer, _events_client, _events_peer = sockets
        a_peer.sendall(
            candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
            + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
        )
        context = driver._pending_by_peer["A"]
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "A2: backend bytes arrived before its request was fully sent",
            ):
                driver._send_bytes(
                    "A",
                    driver._query_packet(_SQL["A2"], "A2"),
                    time.monotonic() + 1.0,
                    "A2 Query",
                    pending_context=context,
                )
            self.assertEqual(calls, 1)
            a_peer.setblocking(False)
            with self.assertRaises(BlockingIOError):
                a_peer.recv(1)
        finally:
            for sock in sockets:
                sock.close()

    def test_partial_query_write_rechecks_before_suffix_and_rejects_early_reply(self) -> None:
        sockets: tuple[socket.socket, ...] = ()
        poll_count = 0

        class PartialWriter:
            def __init__(self, sock: socket.socket, peer: socket.socket) -> None:
                self.sock = sock
                self.peer = peer
                self.send_attempts = 0
                self.sent: list[bytes] = []

            def send(self, data: bytes) -> int:
                self.send_attempts += 1
                if self.send_attempts == 1:
                    prefix = data[:-1]
                    count = self.sock.send(prefix)
                    self.sent.append(prefix[:count])
                    return count
                if self.send_attempts == 2:
                    response = (
                        candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                        + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
                    )
                    self.peer.sendall(response)
                    raise BlockingIOError
                raise AssertionError("partial writer retried without a fresh readiness poll")

            def recv(self, count: int) -> bytes:
                return self.sock.recv(count)

            def fileno(self) -> int:
                return self.sock.fileno()

        writer_holder: dict[str, PartialWriter] = {}
        sockets_holder: dict[str, tuple[socket.socket, ...]] = {}

        def partial_select(readers, writers, _exceptional, _timeout):
            nonlocal poll_count
            poll_count += 1
            current = sockets_holder["sockets"]
            _a_client, _a_peer, _b_client, _b_peer, events_client, _events_peer = current
            writer = writer_holder["writer"]
            self.assertEqual(set(readers), {events_client, writer, current[2]})
            self.assertEqual(writers, [writer])
            if poll_count in (1, 2):
                return [], [writer], []
            if poll_count == 3:
                return [writer], [writer], []
            self.fail("A2 write polled more than three times")

        driver, sockets = self._new_a2_write_driver(partial_select)
        sockets_holder["sockets"] = sockets
        a_client, a_peer, _b_client, _b_peer, _events_client, _events_peer = sockets
        writer = PartialWriter(a_client, a_peer)
        writer_holder["writer"] = writer
        driver.sockets["A"] = writer  # type: ignore[assignment]
        context = driver._pending_by_peer["A"]
        packet = driver._query_packet(_SQL["A2"], "A2")
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "A2: backend bytes arrived before its request was fully sent",
            ):
                driver._send_bytes(
                    "A",
                    packet,
                    time.monotonic() + 1.0,
                    "A2 Query",
                    pending_context=context,
                )
            self.assertEqual(writer.sent, [packet[:-1]])
            self.assertEqual(writer.send_attempts, 2)
            self.assertEqual(poll_count, 3)
            self.assertEqual(a_peer.recv(len(packet)), packet[:-1])
        finally:
            for sock in sockets:
                sock.close()

    def test_query_write_poll_rejects_dispatch_event_for_unsent_a2(self) -> None:
        sockets: tuple[socket.socket, ...] = ()

        def sideband_select(readers, writers, _exceptional, _timeout):
            a_client, _a_peer, b_client, _b_peer, events_client, _events_peer = sockets
            self.assertEqual(set(readers), {events_client, a_client, b_client})
            self.assertEqual(writers, [a_client])
            return [events_client], [a_client], []

        driver, sockets = self._new_a2_write_driver(sideband_select)
        a_client, _a_peer, _b_client, _b_peer, _events_client, events_peer = sockets
        trace = test_deadlock_events.build_trace()
        for event in trace[:3]:
            for decoded in driver.decoder.feed(deadlock_events.encode_event(event)):
                driver._accept_event(decoded)
        events_peer.sendall(deadlock_events.encode_event(trace[3]))
        context = driver._pending_by_peer["A"]
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "QUERY_DISPATCH: owner reported A2 before its Query was sent",
            ):
                driver._send_bytes(
                    "A",
                    driver._query_packet(_SQL["A2"], "A2"),
                    time.monotonic() + 1.0,
                    "A2 Query",
                    pending_context=context,
                )
            a_client.setblocking(False)
            with self.assertRaises(BlockingIOError):
                a_client.recv(1)
        finally:
            for sock in sockets:
                sock.close()

    def test_b_startup_write_drains_a_response_after_a_startup_is_fully_sent(self) -> None:
        sockets: tuple[socket.socket, ...] = ()

        def startup_select(readers, writers, _exceptional, _timeout):
            a_client, _a_peer, b_client, _b_peer, events_client, _events_peer = sockets
            self.assertEqual(set(readers), {events_client, a_client, b_client})
            if writers == [a_client]:
                return [], [a_client], []
            self.assertEqual(writers, [b_client])
            return [a_client], [b_client], []

        a_client, a_peer = socket.socketpair()
        b_client, b_peer = socket.socketpair()
        events_client, events_peer = socket.socketpair()
        sockets = (a_client, a_peer, b_client, b_peer, events_client, events_peer)
        driver = deadlock_candidate.DeadlockCandidateDriver(
            a_client, b_client, events_client, select_fn=startup_select
        )
        driver._prepare_sockets()
        startup_response = b"".join(
            candidate._ORACLE.encode_backend_frame(kind, payload)
            for kind, payload in candidate._SOCKET_HELPERS.startup_response()
        )
        try:
            deadline = time.monotonic() + 1.0
            driver._send_startup("A", deadline)
            a_peer.sendall(startup_response)
            driver._send_startup("B", deadline)
            self.assertFalse(any(item.kind == "startup_ready" and item.peer == "B" for item in driver.timeline))
            self.assertTrue(any(item.kind == "startup_ready" and item.peer == "A" for item in driver.timeline))
            self.assertTrue(driver._pending_by_peer["B"].sent)
        finally:
            driver._restore_sockets()
            for sock in sockets:
                sock.close()

    def test_fragmented_v2_run_captures_fixed_branch_and_reaches_all_eofs(self) -> None:
        owner = FakeDeadlockOwner(fragmented=True)
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        self.assertEqual(result.victim, "B")
        self.assertEqual(result.survivor, "A")
        self.assertEqual(result.final_rows, (("1", "11"), ("2", "111")))
        self.assertEqual(result.certified_end, deadlock_events.EXPECTED_CERTIFIED_END)
        self.assertEqual(len(result.captures), 11)
        self.assertEqual(len(result.events), deadlock_events.EXPECTED_FRAME_COUNT)
        self.assertEqual(result.events[-1].kind, deadlock_events.Kind.RUN_END)
        self.assertEqual(result.sent_bytes["events"], 0)
        self.assertEqual(result.received_bytes["events"], sum(
            len(deadlock_events.encode_event(event)) for event in test_deadlock_events.build_trace()
        ))
        self.assertIn("synthetic deadlock detail retained in the capture", result.captures[5].capture["error"]["detail"])
        self.assertFalse(owner.early_b4)
        self.assertEqual(owner.received_operations, [spec.operation for spec in deadlock_events.EXPECTED_DISPATCHES])
        result_by_operation = {capture.operation: capture for capture in result.captures}
        blocked_a3_sequence = next(
            item.sequence
            for item in result.timeline
            if item.kind == "event_accepted"
            and item.operation == "A3"
            and item.details["kind"] == "BLOCKED"
        )
        b3_query_sequence = next(
            item.sequence
            for item in result.timeline
            if item.kind == "query_sent" and item.operation == "B3"
        )
        self.assertLess(blocked_a3_sequence, b3_query_sequence)
        self.assertGreater(
            next(item.sequence for item in result.timeline if item.kind == "query_sent" and item.operation == "B4"),
            max(
                next(item.sequence for item in result.timeline if item.kind == "query_result" and item.operation == operation)
                for operation in ("A3", "B3")
            ),
        )
        self.assertEqual(result_by_operation["B6"].capture["rows"], [["10"]])
        self.assertEqual(result_by_operation["B7"].capture["rows"], [["1", "11"], ["2", "111"]])

    def test_accepts_both_physical_waiter_reply_orders_without_reordering_events(self) -> None:
        for response_order in (("A3", "B3"), ("B3", "A3")):
            with self.subTest(response_order=response_order):
                owner = FakeDeadlockOwner(response_order=response_order, fragmented=False)
                try:
                    result = self._run_owner(owner)
                    owner.finish()
                finally:
                    owner.close()
                pair_completion_order = tuple(
                    capture.operation
                    for capture in sorted(
                        (item for item in result.captures if item.operation in {"A3", "B3"}),
                        key=lambda item: item.completion_sequence,
                    )
                )
                self.assertEqual(pair_completion_order, response_order)
                event_operations = tuple(
                    event.actor_peer.name + str(event.actor_query_ordinal)
                    for event in result.events
                    if event.kind == deadlock_events.Kind.REPLY_READY
                    and event.actor_peer != deadlock_events.Peer.NONE
                )
                self.assertEqual(event_operations, ("A1", "A2", "B1", "B2", "B3", "A3", "B4", "B5", "B6", "A4", "B7"))
                self.assertFalse(owner.early_b4)

    def test_buffers_regular_reply_until_delayed_fragmented_sideband_authorizes_it(self) -> None:
        owner = FakeDeadlockOwner(
            fragmented=True,
            delayed_event_operations=("A1",),
            event_delay_seconds=0.04,
        )
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        query_result = next(
            item for item in result.timeline if item.kind == "query_result" and item.operation == "A1"
        )
        dispatch_received = next(
            item
            for item in result.timeline
            if item.kind == "event_received"
            and item.operation == "A1"
            and item.details["event"].kind == deadlock_events.Kind.QUERY_DISPATCH
        )
        ready_received = next(
            item
            for item in result.timeline
            if item.kind == "event_received"
            and item.operation == "A1"
            and item.details["event"].kind == deadlock_events.Kind.REPLY_READY
        )
        authorized = next(
            item
            for item in result.timeline
            if item.kind == "capture_authorized" and item.operation == "A1"
        )
        capture = next(item for item in result.captures if item.operation == "A1")
        self.assertLess(query_result.sequence, dispatch_received.sequence)
        self.assertGreater(authorized.sequence, ready_received.sequence)
        self.assertEqual(capture.completion_sequence, query_result.sequence)
        self.assertEqual(capture.dispatch_event_sequence, dispatch_received.event_sequence)

    def test_buffers_both_deadlock_replies_until_delayed_fragmented_pair_events(self) -> None:
        owner = FakeDeadlockOwner(
            response_order=("A3", "B3"),
            fragmented=True,
            pair_events_after_replies=True,
            event_delay_seconds=0.04,
        )
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        pair_results = {
            operation: next(
                item
                for item in result.timeline
                if item.kind == "query_result" and item.operation == operation
            )
            for operation in ("A3", "B3")
        }
        pair_ready = {
            operation: next(
                item
                for item in result.timeline
                if item.kind == "event_received"
                and item.operation == operation
                and item.details["event"].kind == deadlock_events.Kind.REPLY_READY
            )
            for operation in ("A3", "B3")
        }
        self.assertLess(
            max(item.sequence for item in pair_results.values()),
            min(item.sequence for item in pair_ready.values()),
        )
        authorized_pair = [
            item
            for item in result.timeline
            if item.kind == "capture_authorized" and item.operation in {"A3", "B3"}
        ]
        b4_dispatch = next(
            item for item in result.timeline if item.kind == "query_sent" and item.operation == "B4"
        )
        self.assertEqual(len(authorized_pair), 2)
        self.assertGreater(b4_dispatch.sequence, max(item.sequence for item in authorized_pair))
        self.assertFalse(owner.early_b4)

    def test_missing_dispatch_event_times_out_with_buffered_response_evidence(self) -> None:
        owner = FakeDeadlockOwner(missing_event_operation="A1", fragmented=True)
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "A1 QUERY_DISPATCH event: timed out|A1 QUERY_DISPATCH event: deadline expired",
            ) as raised:
                self._run_owner(owner, query_timeout=0.15)
            query_result = next(
                item
                for item in raised.exception.timeline
                if item.kind == "query_result" and item.operation == "A1"
            )
            self.assertIn("raw_backend_frames", query_result.details["capture"])
            self.assertFalse(
                any(
                    item.kind == "capture_authorized" and item.operation == "A1"
                    for item in raised.exception.timeline
                )
            )
        finally:
            owner.close()

    def test_rejects_a3_reply_before_b3_and_keeps_partial_timeline(self) -> None:
        owner = FakeDeadlockOwner(premature_a3_reply=True)
        try:
            with self.assertRaisesRegex(deadlock_candidate.DeadlockCandidateError, "before B3 was sent") as raised:
                self._run_owner(owner)
            self.assertTrue(raised.exception.timeline)
            self.assertFalse(any(item.kind == "query_sent" and item.operation == "B3" for item in raised.exception.timeline))
        finally:
            owner.close()

    def test_b3_write_poll_rejects_a3_bytes_with_simultaneous_readable_and_writable(self) -> None:
        sockets: tuple[socket.socket, ...] = ()
        calls = 0

        def simultaneous_select(readers, writers, _exceptional, _timeout):
            nonlocal calls
            calls += 1
            a_client = sockets[0]
            b_client = sockets[2]
            events_client = sockets[4]
            self.assertEqual(set(readers), {events_client, a_client, b_client})
            self.assertEqual(writers, [b_client])
            return [a_client], [b_client], []

        driver, sockets = self._new_b3_write_driver(simultaneous_select)
        _a_client, a_peer, _b_client, b_peer, _events_client, _events_peer = sockets
        a_peer.sendall(
            candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
            + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
        )
        packet = driver._query_packet(_SQL["B3"], "B3")
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "A3: reply bytes arrived before B3 was sent",
            ):
                driver._send_bytes(
                    "B",
                    packet,
                    time.monotonic() + 1.0,
                    "B3 Query",
                    pending_context=driver._pending_by_peer["B"],
                )
            self.assertEqual(calls, 1)
            b_peer.setblocking(False)
            with self.assertRaises(BlockingIOError):
                b_peer.recv(1)
        finally:
            for sock in sockets:
                sock.close()

    def test_b3_short_write_rechecks_readers_before_final_nul(self) -> None:
        sockets: tuple[socket.socket, ...] = ()
        poll_count = 0

        class PartialWriter:
            def __init__(self, sock: socket.socket) -> None:
                self.sock = sock
                self.sent: list[bytes] = []
                self.send_attempts = 0

            def send(self, data: bytes) -> int:
                self.send_attempts += 1
                if self.send_attempts == 2:
                    raise BlockingIOError
                if self.send_attempts > 2:
                    raise AssertionError("B3 writer retried without another readiness poll")
                chunk = data[:-1]
                count = self.sock.send(chunk)
                self.sent.append(chunk[:count])
                return count

        writer_holder: dict[str, PartialWriter] = {}
        sockets_holder: dict[str, tuple[socket.socket, ...]] = {}

        def partial_select(readers, writers, _exceptional, _timeout):
            nonlocal poll_count
            poll_count += 1
            current_sockets = sockets_holder["sockets"]
            a_client, _a_peer, _b_client, _b_peer, events_client, _events_peer = current_sockets
            writer = writer_holder["writer"]
            self.assertEqual(set(readers), {events_client, a_client, writer})
            self.assertEqual(writers, [writer])
            if poll_count in (1, 2):
                return [], [writer], []
            if poll_count == 3:
                return [a_client], [writer], []
            self.fail("B3 write polled more than three times")

        driver, sockets = self._new_b3_write_driver(partial_select)
        sockets_holder["sockets"] = sockets
        a_client, a_peer, b_client, b_peer, _events_client, _events_peer = sockets
        writer = PartialWriter(b_client)
        writer_holder["writer"] = writer
        driver.sockets["B"] = writer  # type: ignore[assignment]
        a_peer.sendall(
            candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
            + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
        )
        packet = driver._query_packet(_SQL["B3"], "B3")
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "A3: reply bytes arrived before B3 was sent",
            ):
                driver._send_bytes(
                    "B",
                    packet,
                    time.monotonic() + 1.0,
                    "B3 Query",
                    pending_context=driver._pending_by_peer["B"],
                )
            self.assertEqual(writer.sent, [packet[:-1]])
            self.assertEqual(writer.send_attempts, 2)
            self.assertEqual(poll_count, 3)
            self.assertEqual(b_peer.recv(len(packet)), packet[:-1])
        finally:
            for sock in sockets:
                sock.close()

    def test_b3_write_poll_rejects_premature_b3_dispatch_sideband(self) -> None:
        sockets: tuple[socket.socket, ...] = ()

        def sideband_select(readers, writers, _exceptional, _timeout):
            a_client, _a_peer, b_client, _b_peer, events_client, _events_peer = sockets
            self.assertEqual(set(readers), {events_client, a_client, b_client})
            self.assertEqual(writers, [b_client])
            return [events_client], [b_client], []

        driver, sockets = self._new_b3_write_driver(
            sideband_select, accept_a3_prefix=True
        )
        _a_client, _a_peer, _b_client, b_peer, _events_client, events_peer = sockets
        b3_dispatch = test_deadlock_events.build_trace()[12]
        events_peer.sendall(deadlock_events.encode_event(b3_dispatch))
        packet = driver._query_packet(_SQL["B3"], "B3")
        try:
            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError,
                "QUERY_DISPATCH: owner reported B3 before its Query was sent",
            ):
                driver._send_bytes(
                    "B",
                    packet,
                    time.monotonic() + 1.0,
                    "B3 Query",
                    pending_context=driver._pending_by_peer["B"],
                )
            b_peer.setblocking(False)
            with self.assertRaises(BlockingIOError):
                b_peer.recv(1)
        finally:
            for sock in sockets:
                sock.close()

    def test_rejects_each_unstable_error_field_and_keeps_raw_capture(self) -> None:
        mutations = (
            ("B3", "severity", "FATAL"),
            ("B3", "severity_nonlocalized", "FATAL"),
            ("B3", "sqlstate", "XX000"),
            ("B3", "message", "deadlock detected unexpectedly"),
            ("B4", "severity", "FATAL"),
            ("B4", "severity_nonlocalized", "FATAL"),
            ("B4", "sqlstate", "XX000"),
            ("B4", "message", "transaction is aborted"),
        )
        for operation, field, value in mutations:
            with self.subTest(operation=operation, field=field):
                owner = FakeDeadlockOwner(
                    error_override=(operation, field, value), fragmented=False
                )
                try:
                    with self.assertRaisesRegex(
                        deadlock_candidate.DeadlockCandidateError,
                        f"{field} differs",
                    ) as raised:
                        self._run_owner(owner)
                    captures = [
                        item
                        for item in raised.exception.timeline
                        if item.kind == "query_result" and item.operation == operation
                    ]
                    self.assertEqual(len(captures), 1)
                    self.assertIn("raw_backend_frames", captures[0].details["capture"])
                finally:
                    owner.close()

    def test_deadlock_pair_uses_query_deadline_and_retains_partial_timeline(self) -> None:
        owner = FakeDeadlockOwner(stall_deadlock_pair=True, fragmented=False)
        try:
            with self.assertRaisesRegex(deadlock_candidate.DeadlockCandidateError, "timed out|deadline expired") as raised:
                self._run_owner(owner, query_timeout=0.15)
            self.assertTrue(raised.exception.timeline)
            self.assertFalse(any(item.kind == "query_sent" and item.operation == "B4" for item in raised.exception.timeline))
        finally:
            owner.close()

    def test_rejects_event_sequence_gap_and_keeps_decoded_event_timeline(self) -> None:
        owner = FakeDeadlockOwner(bad_event_sequence=True)
        try:
            with self.assertRaisesRegex(deadlock_candidate.DeadlockCandidateError, "event sequence") as raised:
                self._run_owner(owner)
            received = [item for item in raised.exception.timeline if item.kind == "event_received"]
            accepted = [item for item in raised.exception.timeline if item.kind == "event_accepted"]
            self.assertEqual(len(received), 1)
            self.assertEqual(received[0].event_sequence, 1)
            self.assertEqual(received[0].details["event"].kind, deadlock_events.Kind.QUERY_DISPATCH)
            self.assertEqual(len(accepted), 1)
            self.assertEqual(accepted[0].event_sequence, 1)
            self.assertEqual(accepted[0].details["kind"], "QUERY_DISPATCH")
        finally:
            owner.close()

    def test_coalesced_read_keeps_valid_prefix_before_invalid_event(self) -> None:
        a_client, a_peer = socket.socketpair()
        b_client, b_peer = socket.socketpair()
        events_client, events_peer = socket.socketpair()
        try:
            events_client.setblocking(False)
            driver = deadlock_candidate.DeadlockCandidateDriver(
                a_client, b_client, events_client
            )
            driver._sent_operations.add("A1")
            first, second = test_deadlock_events.build_trace()[:2]
            invalid_second = replace(second, sequence=99)
            coalesced = deadlock_events.encode_event(first) + deadlock_events.encode_event(invalid_second)
            events_peer.sendall(coalesced)

            with self.assertRaisesRegex(
                deadlock_candidate.DeadlockCandidateError, "event sequence 99 received, expected 2"
            ):
                driver._read_events()

            chunks = [item for item in driver.timeline if item.kind == "event_chunk_received"]
            received = [item for item in driver.timeline if item.kind == "event_received"]
            accepted = [item for item in driver.timeline if item.kind == "event_accepted"]
            self.assertEqual(len(chunks), 1)
            self.assertEqual(chunks[0].details["byte_count"], len(coalesced))
            self.assertEqual(
                [(item.event_sequence, item.details["event"].kind) for item in received],
                [(1, deadlock_events.Kind.QUERY_DISPATCH)],
            )
            self.assertEqual(
                [(item.event_sequence, item.details["kind"]) for item in accepted],
                [(1, "QUERY_DISPATCH")],
            )
        finally:
            for sock in (a_client, a_peer, b_client, b_peer, events_client, events_peer):
                sock.close()

    def test_rejects_nonpositive_or_nonfinite_deadlines(self) -> None:
        for timeout in (0, -1, float("nan"), float("inf"), True):
            with self.subTest(timeout=timeout):
                owner = FakeDeadlockOwner()
                try:
                    with self.assertRaises(ValueError):
                        deadlock_candidate.DeadlockCandidateDriver(
                            owner.a_client,
                            owner.b_client,
                            owner.events_client,
                            query_timeout=timeout,
                        )
                finally:
                    owner.close()


if __name__ == "__main__":
    unittest.main()
