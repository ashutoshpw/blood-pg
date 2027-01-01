"""Scripted socketpair controls for the fixed v3 holder-disconnect driver."""

from __future__ import annotations

from dataclasses import replace
import socket
import struct
import threading
import time
import unittest

import candidate
import holder_disconnect_candidate as holder_candidate
import holder_disconnect_events as holder_events
import test_holder_disconnect_events


_SQL = {
    "A1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A2": "UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": "UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10",
    "B3": "COMMIT",
    "B4": "SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
}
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
_EVENT_SLICES = {
    "A1": (0, 3),
    "A2": (3, 5),
    "B1": (5, 8),
    "B2": (8, 10),
    "B2_AFTER_DISCONNECT": (10, 15),
    "B3": (15, 18),
    "B4": (18, 21),
}


class FakeHolderOwner:
    """Script a fixed owner trace and PostgreSQL wire responses over socketpairs."""

    def __init__(
        self,
        expected_method: str,
        *,
        event_method: str | None = None,
        fragmented: bool = True,
        delayed_event_operations: tuple[str, ...] = (),
        event_delay_seconds: float = 0.04,
        early_startup_event: bool = False,
        hold_holder_eof_until_b_terminate: bool = True,
    ) -> None:
        self.a_client, self.a_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, self.b_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.events_client, self.events_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        for sock in (self.a_server, self.b_server, self.events_server):
            sock.settimeout(3.0)
        self.peer_sockets = {"A": self.a_server, "B": self.b_server}
        self.client_sockets = (self.a_client, self.b_client, self.events_client)
        self.server_sockets = (self.a_server, self.b_server, self.events_server)
        self.expected_method = expected_method
        self.event_method = event_method or expected_method
        self.fragmented = fragmented
        self.delayed_event_operations = frozenset(delayed_event_operations)
        self.event_delay_seconds = event_delay_seconds
        self.early_startup_event = early_startup_event
        self.hold_holder_eof_until_b_terminate = hold_holder_eof_until_b_terminate
        self.events = list(test_holder_disconnect_events.build_trace(self.event_method))
        self.received_operations: list[str] = []
        self.holder_action: str | None = None
        self.reverse_event_bytes = bytearray()
        self.errors: list[BaseException] = []
        self._stop = threading.Event()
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
        for offset in range(0, len(data), 7):
            sock.sendall(data[offset : offset + 7])
            time.sleep(0)

    def _frame(self, kind: bytes, payload: bytes) -> bytes:
        return candidate._ORACLE.encode_backend_frame(kind, payload)

    def _command_response(self, command: str, status: bytes = b"T") -> bytes:
        return self._frame(b"C", command.encode("ascii") + b"\0") + self._frame(b"Z", status)

    def _select_response(self) -> bytes:
        frames = [self._frame(b"T", candidate._ORACLE.row_description_payload(list(_ROWS_DESCRIPTOR)))]
        for row in (("1", "20"), ("2", "200")):
            frames.append(self._frame(b"D", candidate._ORACLE.data_row_payload(list(row))))
        frames.append(self._frame(b"C", b"SELECT 2\0"))
        frames.append(self._frame(b"Z", b"I"))
        return b"".join(frames)

    def _response(self, operation: str) -> bytes:
        if operation == "B4":
            return self._select_response()
        if operation == "B3":
            return self._command_response("COMMIT", b"I")
        if operation in {"A1", "B1"}:
            return self._command_response("BEGIN", b"T")
        return self._command_response("UPDATE 1", b"T")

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
            self._frame(kind, payload)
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

    def _read_query(self, peer: str, operation: str) -> None:
        kind, payload = self._read_message(peer)
        if kind != b"Q" or not payload.endswith(b"\0"):
            raise AssertionError(f"{peer}: expected one simple Query for {operation}")
        sql = payload[:-1].decode("utf-8")
        if sql != _SQL[operation]:
            raise AssertionError(f"{operation}: SQL {sql!r}, expected {_SQL[operation]!r}")
        self.received_operations.append(operation)

    def _send_events(self, start: int, end: int) -> None:
        for event in self.events[start:end]:
            self._send(self.events_server, holder_events.encode_event(event))

    def _send_query(self, operation: str, *, response_first: bool = False) -> None:
        peer = "A" if operation.startswith("A") else "B"
        self._read_query(peer, operation)
        event_start, event_end = _EVENT_SLICES[operation]
        if response_first or operation in self.delayed_event_operations:
            self._send(self.peer_sockets[peer], self._response(operation))
            if operation in self.delayed_event_operations:
                time.sleep(self.event_delay_seconds)
            self._send_events(event_start, event_end)
        else:
            self._send_events(event_start, event_end)
            self._send(self.peer_sockets[peer], self._response(operation))

    def _read_holder_action(self) -> None:
        if self.expected_method == "terminate":
            kind, payload = self._read_message("A")
            if kind != b"X" or payload:
                raise AssertionError(f"A holder disconnect sent unexpected frame {kind!r}/{payload!r}")
            self.holder_action = "terminate"
            if not self.hold_holder_eof_until_b_terminate:
                self.a_server.close()
            return

        data = self.a_server.recv(1)
        if data != b"":
            raise AssertionError(f"socket-close holder action sent bytes instead of EOF: {data!r}")
        self.holder_action = "socket-close"

    def _drain_reverse_event_bytes(self) -> None:
        self.events_server.setblocking(False)
        while True:
            try:
                data = self.events_server.recv(4096)
            except BlockingIOError:
                return
            except OSError:
                return
            if not data:
                return
            self.reverse_event_bytes.extend(data)

    def _serve(self) -> None:
        try:
            self._read_startup("A")
            if self.early_startup_event:
                self._send_events(0, 1)
                self._stop.wait(2.0)
                return
            self._read_startup("B")

            self._send_query("A1")
            self._send_query("A2")
            self._send_query("B1")
            self._read_query("B", "B2")
            self._send_events(*_EVENT_SLICES["B2"])
            self._read_holder_action()
            self._send(self.b_server, self._response("B2"))
            if "B2" in self.delayed_event_operations:
                time.sleep(self.event_delay_seconds)
            self._send_events(*_EVENT_SLICES["B2_AFTER_DISCONNECT"])

            self._send_query("B3")
            self._send_query("B4", response_first=True)
            kind, payload = self._read_message("B")
            if kind != b"X" or payload:
                raise AssertionError(f"B: expected empty Terminate after B4, got {kind!r}/{payload!r}")
            if self.hold_holder_eof_until_b_terminate and self.expected_method == "terminate":
                self.a_server.close()
            self.b_server.close()
            self._send_events(21, 21)
            self._drain_reverse_event_bytes()
            self.events_server.close()
        except BaseException as error:
            self.errors.append(error)
        finally:
            for sock in self.server_sockets:
                try:
                    sock.close()
                except OSError:
                    pass

    def finish(self) -> None:
        self.thread.join(timeout=3.5)
        if self.thread.is_alive():
            raise AssertionError("fake holder-disconnect owner did not exit")
        if self.errors:
            raise AssertionError(f"fake holder-disconnect owner failed: {self.errors!r}")
        if self.reverse_event_bytes:
            raise AssertionError(f"controller sent reverse v3 bytes: {bytes(self.reverse_event_bytes)!r}")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stop.set()
        for sock in (*self.client_sockets, *self.server_sockets):
            try:
                sock.close()
            except OSError:
                pass
        self.thread.join(timeout=3.5)


class AdvancingClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class InterruptingSocket:
    """Wrap one socket and inject a finite number of timed recv interrupts."""

    def __init__(
        self,
        sock: socket.socket,
        clock: AdvancingClock,
        *,
        interrupts: int,
        advance_seconds: float,
    ) -> None:
        self.sock = sock
        self.clock = clock
        self.interrupts_left = interrupts
        self.advance_seconds = advance_seconds
        self.interruptions = 0

    def fileno(self) -> int:
        return self.sock.fileno()

    def recv(self, count: int) -> bytes:
        if self.interrupts_left:
            self.interrupts_left -= 1
            self.interruptions += 1
            self.clock.advance(self.advance_seconds)
            raise InterruptedError
        return self.sock.recv(count)


class HolderDisconnectCandidateTests(unittest.TestCase):
    def _run_owner(
        self,
        owner: FakeHolderOwner,
        *,
        expected_method: str | None = None,
        query_timeout: float = 1.5,
    ) -> holder_candidate.HolderDisconnectCandidateRun:
        return holder_candidate.run_holder_disconnect_candidate(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            expected_method=expected_method or owner.expected_method,
            startup_timeout=1.0,
            query_timeout=query_timeout,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )

    def test_exact_six_query_run_and_b_progress_does_not_wait_for_a_eof(self) -> None:
        owner = FakeHolderOwner("terminate", fragmented=True)
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        self.assertEqual(owner.received_operations, ["A1", "A2", "B1", "B2", "B3", "B4"])
        self.assertEqual(result.final_rows, (("1", "20"), ("2", "200")))
        self.assertEqual(result.certified_end, holder_events.EXPECTED_FINAL_END)
        self.assertEqual(len(result.captures), 6)
        self.assertEqual(len(result.events), holder_events.EXPECTED_FRAME_COUNT)
        self.assertEqual(result.sent_bytes["events"], 0)
        self.assertTrue(result.holder_peer_eof_observed)
        self.assertFalse(result.holder_descriptor_closed_locally)
        b3_query = next(item for item in result.timeline if item.kind == "query_sent" and item.operation == "B3")
        b4_query = next(item for item in result.timeline if item.kind == "query_sent" and item.operation == "B4")
        a_eof = next(item for item in result.timeline if item.kind == "peer_eof" and item.peer == "A")
        self.assertLess(b3_query.sequence, a_eof.sequence)
        self.assertLess(b4_query.sequence, a_eof.sequence)

    def test_socket_close_consumes_a_without_sending_terminate(self) -> None:
        owner = FakeHolderOwner("socket-close", fragmented=False)
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        self.assertEqual(owner.holder_action, "socket-close")
        self.assertTrue(result.holder_descriptor_closed_locally)
        self.assertFalse(result.holder_peer_eof_observed)
        expected_a_bytes = len(candidate._SOCKET_HELPERS.startup()) + sum(
            len(_SQL[operation].encode("utf-8")) + 6 for operation in ("A1", "A2")
        )
        self.assertEqual(result.sent_bytes["A"], expected_a_bytes)
        self.assertLess(owner.a_client.fileno(), 0)
        self.assertEqual(owner.received_operations, ["A1", "A2", "B1", "B2", "B3", "B4"])

    def test_startup_a_reply_is_drained_while_b_startup_is_being_sent(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)

        def startup_select(readers, writers, _exceptional, _timeout):
            if writers == [a_client]:
                return [], [a_client], []
            if writers == [b_client]:
                return [a_client], [b_client], []
            return [], [], []

        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="terminate",
            select_fn=startup_select,
        )
        driver._prepare_sockets()
        try:
            deadline = time.monotonic() + 1.0
            driver._start_startup("A", deadline)
            a_peer.sendall(
                b"".join(
                    candidate._ORACLE.encode_backend_frame(kind, payload)
                    for kind, payload in candidate._SOCKET_HELPERS.startup_response()
                )
            )
            driver._start_startup("B", deadline)
            a_ready = next(
                item for item in driver.timeline if item.kind == "startup_ready" and item.peer == "A"
            )
            b_fully_sent = next(
                item
                for item in driver.timeline
                if item.kind == "startup_fully_sent" and item.peer == "B"
            )
            self.assertLess(a_ready.sequence, b_fully_sent.sequence)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_rejects_query_dispatch_event_during_startup(self) -> None:
        owner = FakeHolderOwner("terminate", early_startup_event=True)
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "QUERY_DISPATCH: owner reported A1 before its Query was sent",
            ):
                self._run_owner(owner)
        finally:
            owner.close()

    def test_rejects_b2_reply_before_physical_holder_action(self) -> None:
        owner = FakeHolderOwner("terminate", fragmented=False)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            expected_method="terminate",
            startup_timeout=1.0,
            query_timeout=1.5,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )
        original_disconnect = driver._disconnect_holder

        def inject_before_terminate(deadline: float) -> None:
            owner.b_server.sendall(
                candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
            )
            original_disconnect(deadline)

        driver._disconnect_holder = inject_before_terminate  # type: ignore[method-assign]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "B2 reply bytes arrived before the physical holder action completed",
            ):
                driver.run()
            self.assertIsNone(owner.holder_action)
        finally:
            owner.close()

    def test_event_reader_retries_finite_interrupts_before_deadline(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        clock = AdvancingClock()
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client, b_client, event_client, expected_method="terminate", clock=clock
        )
        driver._prepare_sockets()
        driver._sent_operations.append("A1")
        trace = test_holder_disconnect_events.build_trace("terminate")
        event_peer.sendall(holder_events.encode_event(trace[0]))
        interrupting_events = InterruptingSocket(
            event_client, clock, interrupts=2, advance_seconds=0.1
        )
        driver.event_stream = interrupting_events  # type: ignore[assignment]
        try:
            driver._read_events(deadline=1.0, operation_context="finite event read")
            self.assertEqual(interrupting_events.interruptions, 2)
            self.assertEqual(driver.events, [trace[0]])
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_peer_reader_retries_finite_interrupts_before_deadline(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        clock = AdvancingClock()
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client, b_client, event_client, expected_method="terminate", clock=clock
        )
        driver._prepare_sockets()
        startup = candidate._QueryContext("startup", "A", "", "startup")
        startup.sent = True
        driver._frames["A"].begin(startup)
        driver._pending_by_peer["A"] = startup
        a_peer.sendall(
            b"".join(
                candidate._ORACLE.encode_backend_frame(kind, payload)
                for kind, payload in candidate._SOCKET_HELPERS.startup_response()
            )
        )
        interrupting_a = InterruptingSocket(
            a_client, clock, interrupts=2, advance_seconds=0.1
        )
        driver.sockets["A"] = interrupting_a  # type: ignore[assignment]
        try:
            driver._read_peer("A", deadline=1.0, operation_context="finite startup read")
            self.assertEqual(interrupting_a.interruptions, 2)
            self.assertNotIn("A", driver._pending_by_peer)
            self.assertTrue(
                any(item.kind == "startup_ready" and item.peer == "A" for item in driver.timeline)
            )
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_event_reader_interrupts_stop_at_original_operation_deadline(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        clock = AdvancingClock()
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client, b_client, event_client, expected_method="terminate", clock=clock
        )
        driver._prepare_sockets()
        event_peer.sendall(
            holder_events.encode_event(test_holder_disconnect_events.build_trace("terminate")[0])
        )
        interrupting_events = InterruptingSocket(
            event_client, clock, interrupts=4, advance_seconds=0.5
        )
        driver.event_stream = interrupting_events  # type: ignore[assignment]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "event timeout: event stream read: timed out",
            ):
                driver._read_events(deadline=1.0, operation_context="event timeout")
            self.assertEqual(interrupting_events.interruptions, 2)
            self.assertEqual(driver.events, [])
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_peer_reader_interrupts_stop_at_original_operation_deadline(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        clock = AdvancingClock()
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client, b_client, event_client, expected_method="terminate", clock=clock
        )
        driver._prepare_sockets()
        startup = candidate._QueryContext("startup", "A", "", "startup")
        startup.sent = True
        driver._frames["A"].begin(startup)
        driver._pending_by_peer["A"] = startup
        a_peer.sendall(
            b"".join(
                candidate._ORACLE.encode_backend_frame(kind, payload)
                for kind, payload in candidate._SOCKET_HELPERS.startup_response()
            )
        )
        interrupting_a = InterruptingSocket(
            a_client, clock, interrupts=4, advance_seconds=0.5
        )
        driver.sockets["A"] = interrupting_a  # type: ignore[assignment]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "peer timeout: A backend read: timed out",
            ):
                driver._read_peer("A", deadline=1.0, operation_context="peer timeout")
            self.assertEqual(interrupting_a.interruptions, 2)
            self.assertIn("A", driver._pending_by_peer)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_socket_close_does_not_follow_interrupted_pre_action_event_read(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        clock = AdvancingClock()
        event_reader: InterruptingSocket | None = None

        def ready_event_reader(readers, _writers, _exceptional, _timeout):
            self.assertIn(event_reader, readers)
            return [event_reader], [], []

        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="socket-close",
            clock=clock,
            select_fn=ready_event_reader,
        )
        driver._prepare_sockets()
        driver._sent_operations.append("A1")
        event_peer.sendall(
            holder_events.encode_event(test_holder_disconnect_events.build_trace("socket-close")[0])
        )
        event_reader = InterruptingSocket(
            event_client, clock, interrupts=4, advance_seconds=0.5
        )
        driver.event_stream = event_reader  # type: ignore[assignment]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "immediately before A socket close: event stream read: timed out",
            ):
                driver._disconnect_holder(deadline=1.0)
            self.assertEqual(event_reader.interruptions, 2)
            self.assertGreaterEqual(a_client.fileno(), 0)
            self.assertFalse(driver._disconnect_action_complete)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_socket_close_rechecks_deadline_after_ready_input_drain(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)

        class SelectClock:
            now = 0.0

            def __call__(self) -> float:
                return self.now

        clock = SelectClock()

        def expire_during_zero_poll(_readers, _writers, _exceptional, _timeout):
            clock.now = 1.0
            return [], [], []

        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="socket-close",
            clock=clock,
            select_fn=expire_during_zero_poll,
        )
        driver._prepare_sockets()
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "immediately before A socket close: timed out",
            ):
                driver._disconnect_holder(deadline=1.0)
            self.assertGreaterEqual(a_client.fileno(), 0)
            self.assertFalse(driver._disconnect_action_complete)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_socket_close_reader_check_bounds_repeated_interrupts_by_operation_deadline(self) -> None:
        class TickClock:
            def __init__(self) -> None:
                self.now = 0.0

            def __call__(self) -> float:
                value = self.now
                self.now += 0.25
                return value

        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        calls = 0

        def interrupted_select(_readers, _writers, _exceptional, _timeout):
            nonlocal calls
            calls += 1
            raise InterruptedError

        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="socket-close",
            clock=TickClock(),
            select_fn=interrupted_select,
        )
        driver._prepare_sockets()
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "immediately before A socket close: timed out",
            ):
                driver._disconnect_holder(deadline=1.0)
            self.assertEqual(calls, 3)
            self.assertGreaterEqual(a_client.fileno(), 0)
            self.assertFalse(driver._disconnect_action_complete)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_rejects_disconnect_event_before_physical_holder_action(self) -> None:
        owner = FakeHolderOwner("socket-close", fragmented=False)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            expected_method="socket-close",
            startup_timeout=1.0,
            query_timeout=1.5,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )
        original_disconnect = driver._disconnect_holder

        def inject_before_close(deadline: float) -> None:
            owner.events_server.sendall(
                holder_events.encode_event(owner.events[10])
            )
            original_disconnect(deadline)

        driver._disconnect_holder = inject_before_close  # type: ignore[method-assign]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "HOLDER_DISCONNECTED arrived before the physical holder action completed",
            ):
                driver.run()
            self.assertIsNone(owner.holder_action)
        finally:
            owner.close()

    def test_buffers_legal_delayed_sideband_after_response_and_keeps_raw_capture(self) -> None:
        owner = FakeHolderOwner(
            "terminate",
            fragmented=True,
            delayed_event_operations=("A1", "B2"),
            event_delay_seconds=0.05,
        )
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        b2_result = next(
            item for item in result.timeline if item.kind == "query_result" and item.operation == "B2"
        )
        b2_ready = next(
            item
            for item in result.timeline
            if item.kind == "event_accepted"
            and item.operation == "B2"
            and item.details["kind"] == "REPLY_READY"
        )
        b3_query = next(item for item in result.timeline if item.kind == "query_sent" and item.operation == "B3")
        baseline = next(
            item
            for item in result.timeline
            if item.kind == "event_accepted" and item.details["kind"] == "COMMITTED_BASELINE"
        )
        self.assertLess(b2_result.sequence, b2_ready.sequence)
        self.assertGreater(b3_query.sequence, baseline.sequence)
        self.assertIn("raw_backend_frames", result.captures[3].capture)

    def test_b4_response_can_precede_its_delayed_dispatch_and_ready_events(self) -> None:
        owner = FakeHolderOwner("terminate", fragmented=False)
        try:
            result = self._run_owner(owner)
            owner.finish()
        finally:
            owner.close()

        b4_result = next(
            item for item in result.timeline if item.kind == "query_result" and item.operation == "B4"
        )
        b4_dispatch = next(
            item
            for item in result.timeline
            if item.kind == "event_accepted"
            and item.operation == "B4"
            and item.details["kind"] == "QUERY_DISPATCH"
        )
        b4_capture = next(item for item in result.timeline if item.kind == "capture_authorized" and item.operation == "B4")
        self.assertLess(b4_result.sequence, b4_dispatch.sequence)
        self.assertGreater(b4_capture.sequence, b4_dispatch.sequence)

    def test_a2_bytes_queued_before_b1_are_rejected_before_b1_write(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="terminate",
        )
        driver._prepare_sockets()
        driver._sent_operations[:] = ["A1", "A2"]
        for event in test_holder_disconnect_events.build_trace("terminate")[:5]:
            driver.validator.accept(event)
        a_peer.sendall(candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0"))
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "A: unsolicited backend bytes",
            ):
                driver._send_query(holder_events.EXPECTED_DISPATCHES[2], time.monotonic() + 1.0)
            b_client.setblocking(False)
            with self.assertRaises(BlockingIOError):
                b_client.recv(1)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_rejects_b2_reply_during_eagain_after_partial_query_write(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="terminate",
        )
        driver._prepare_sockets()
        context = candidate._QueryContext("B2", "B", _SQL["B2"], "holder-disconnect")
        driver._frames["B"].begin(context)
        driver._pending_by_peer["B"] = context

        class PartialWriter:
            def __init__(self) -> None:
                self.attempts = 0
                self.bytes_sent = bytearray()

            def fileno(self) -> int:
                return b_client.fileno()

            def recv(self, count: int) -> bytes:
                return b_client.recv(count)

            def send(self, data: bytes) -> int:
                self.attempts += 1
                if self.attempts == 1:
                    prefix = data[:-1]
                    count = b_client.send(prefix)
                    self.bytes_sent.extend(prefix[:count])
                    return count
                if self.attempts == 2:
                    b_peer.sendall(
                        candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                        + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
                    )
                    raise BlockingIOError
                raise AssertionError("partial writer retried without a fresh readiness poll")

        writer = PartialWriter()
        driver.sockets["B"] = writer  # type: ignore[assignment]
        writer_polls = 0

        def partial_select(readers, writers, _exceptional, _timeout):
            nonlocal writer_polls
            if not writers:
                return [], [], []
            writer_polls += 1
            if writer_polls in (1, 2):
                return [], [writer], []
            if writer_polls == 3:
                return [writer], [writer], []
            self.fail("B2 Query write polled more than three times")

        driver.select_fn = partial_select
        packet = driver._query_packet(_SQL["B2"], "B2")
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "B2: backend bytes arrived before its request was fully sent",
            ):
                driver._send_bytes("B", packet, time.monotonic() + 1.0, "B2 Query")
            self.assertEqual(writer.bytes_sent, packet[:-1])
            self.assertEqual(writer.attempts, 2)
            self.assertEqual(writer_polls, 3)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_a_terminate_partial_write_drains_b_before_action_completion(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="terminate",
        )
        driver._prepare_sockets()
        driver._sent_operations[:] = ["A1", "A2", "B1", "B2"]
        for event in test_holder_disconnect_events.build_trace("terminate")[:10]:
            driver._accept_event(event)
        b2_context = candidate._QueryContext("B2", "B", _SQL["B2"], "holder-disconnect")
        b2_context.sent = True
        driver._frames["B"].begin(b2_context)
        driver._pending_by_peer["B"] = b2_context

        class PartialWriter:
            def __init__(self) -> None:
                self.attempts = 0
                self.bytes_sent = bytearray()

            def fileno(self) -> int:
                return a_client.fileno()

            def recv(self, count: int) -> bytes:
                return a_client.recv(count)

            def send(self, data: bytes) -> int:
                self.attempts += 1
                if self.attempts == 1:
                    prefix = data[:2]
                    count = a_client.send(prefix)
                    self.bytes_sent.extend(prefix[:count])
                    return count
                if self.attempts == 2:
                    b_peer.sendall(
                        candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                        + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
                    )
                    raise BlockingIOError
                raise AssertionError("A Terminate writer retried without polling all readers")

        writer = PartialWriter()
        driver.sockets["A"] = writer  # type: ignore[assignment]
        writer_polls = 0

        def partial_select(readers, writers, _exceptional, _timeout):
            nonlocal writer_polls
            if not writers:
                return [], [], []
            writer_polls += 1
            if writer_polls in (1, 2):
                return [], [writer], []
            if writer_polls == 3:
                return [b_client], [writer], []
            self.fail("A Terminate write polled more than three times")

        driver.select_fn = partial_select
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "B2 reply bytes arrived before the physical holder action completed",
            ):
                driver._disconnect_holder(time.monotonic() + 1.0)
            self.assertEqual(writer.bytes_sent, b"X\0")
            self.assertFalse(driver._disconnect_action_complete)
            self.assertFalse(any(item.kind == "holder_terminate_sent" for item in driver.timeline))
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_socket_close_does_immediate_reader_check_before_closing_a(self) -> None:
        owner = FakeHolderOwner("socket-close", fragmented=False)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            expected_method="socket-close",
            startup_timeout=1.0,
            query_timeout=1.5,
            run_timeout=5.0,
            shutdown_timeout=1.0,
        )
        original_disconnect = driver._disconnect_holder

        def inject_before_close(deadline: float) -> None:
            owner.b_server.sendall(
                candidate._ORACLE.encode_backend_frame(b"C", b"UPDATE 1\0")
                + candidate._ORACLE.encode_backend_frame(b"Z", b"T")
            )
            original_disconnect(deadline)

        driver._disconnect_holder = inject_before_close  # type: ignore[method-assign]
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "B2 reply bytes arrived before the physical holder action completed",
            ):
                driver.run()
            self.assertGreaterEqual(owner.a_client.fileno(), 0)
        finally:
            owner.close()

    def test_valid_event_prefix_is_kept_before_malformed_coalesced_frame(self) -> None:
        a_client, a_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        b_client, b_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        event_client, event_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        driver = holder_candidate.HolderDisconnectCandidateDriver(
            a_client,
            b_client,
            event_client,
            expected_method="terminate",
        )
        driver._prepare_sockets()
        driver._sent_operations.append("A1")
        trace = test_holder_disconnect_events.build_trace("terminate")
        invalid_second = replace(trace[1], sequence=99)
        event_peer.sendall(
            holder_events.encode_event(trace[0]) + holder_events.encode_event(invalid_second)
        )
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "event sequence 99 received, expected 2",
            ):
                driver._read_events(time.monotonic() + 1.0, "malformed coalesced event test")
            accepted = [item for item in driver.timeline if item.kind == "event_accepted"]
            self.assertEqual(len(accepted), 1)
            self.assertEqual(accepted[0].details["kind"], "QUERY_DISPATCH")
            self.assertEqual(accepted[0].event_sequence, 1)
        finally:
            driver._restore_sockets()
            for sock in (a_client, a_peer, b_client, b_peer, event_client, event_peer):
                sock.close()

    def test_query_deadline_keeps_early_capture_in_partial_timeline(self) -> None:
        owner = FakeHolderOwner(
            "terminate",
            fragmented=False,
            delayed_event_operations=("A1",),
            event_delay_seconds=0.12,
        )
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "A1 response and QUERY_DISPATCH/REPLY_READY events: timed out",
            ) as raised:
                self._run_owner(owner, query_timeout=0.05)
            self.assertTrue(
                any(
                    item.kind == "query_result" and item.operation == "A1"
                    for item in raised.exception.timeline
                )
            )
            self.assertFalse(
                any(
                    item.kind == "capture_authorized" and item.operation == "A1"
                    for item in raised.exception.timeline
                )
            )
        finally:
            owner.close()

    def test_rejects_reference_method_mismatch_in_live_event_sequence(self) -> None:
        owner = FakeHolderOwner("terminate", event_method="socket-close", fragmented=False)
        try:
            with self.assertRaisesRegex(
                holder_candidate.HolderDisconnectCandidateError,
                "HOLDER_DISCONNECTED must match A2, its transaction, and expected_method",
            ):
                self._run_owner(owner, expected_method="terminate")
        finally:
            owner.close()

    def test_rejects_invalid_timeout_values(self) -> None:
        for timeout in (0, -1, float("nan"), float("inf"), True):
            with self.subTest(timeout=timeout):
                owner = FakeHolderOwner("terminate", fragmented=False)
                try:
                    with self.assertRaises(ValueError):
                        holder_candidate.HolderDisconnectCandidateDriver(
                            owner.a_client,
                            owner.b_client,
                            owner.events_client,
                            expected_method="terminate",
                            query_timeout=timeout,
                        )
                finally:
                    owner.close()


if __name__ == "__main__":
    unittest.main()
