"""Bounded controller for the fixed two-client BloodPG holder-disconnect run.

The caller supplies already-connected private Unix streams for SQL peers A and
B and the v3 owner-event stream. This module does not launch a server, create a
database root, start PostgreSQL, or claim that scripted controls prove live
BloodPG behavior.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from pathlib import Path
import select
import socket
import struct
import sys
import time
from typing import Callable, Literal, Mapping, Sequence


HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import candidate  # noqa: E402
import candidate_transport  # noqa: E402
import holder_disconnect_events as holder_events  # noqa: E402


STARTUP_TIMEOUT_SECONDS = 10.0
QUERY_TIMEOUT_SECONDS = 20.0
RUN_TIMEOUT_SECONDS = 180.0
SHUTDOWN_TIMEOUT_SECONDS = 10.0
MAX_RECV_BYTES = 4096
MAX_QUERY_SQL_BYTES = 4096
MAX_BACKEND_FRAME_BYTES = candidate.MAX_BACKEND_FRAME_BYTES
MAX_QUERY_RESPONSE_BYTES = candidate.MAX_QUERY_RESPONSE_BYTES
MAX_PEER_STREAM_BYTES = candidate.MAX_PEER_STREAM_BYTES
_QUERY_FRAME = b"Q"
_TERMINATE_FRAME = b"X\x00\x00\x00\x04"
_TABLE = "bloodpg_multisession.items"


class HolderDisconnectCandidateError(RuntimeError):
    """The holder-disconnect stream, schedule, or completion contract failed."""

    def __init__(
        self,
        message: str,
        timeline: Sequence[candidate.TimelineRecord] = (),
    ) -> None:
        self.timeline = tuple(timeline)
        super().__init__(message)


@dataclass(frozen=True)
class QueryCapture:
    """One fixed Query and its complete raw and parsed backend response."""

    operation: str
    peer: str
    ordinal: int
    sql: str
    dispatch_event_sequence: int
    reply_ready_event_sequence: int
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class _PendingCapture:
    operation: str
    peer: str
    ordinal: int
    sql: str
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class _ExpectedReply:
    ready_status: str
    command: str
    rows: tuple[tuple[str, ...], ...] = ()
    descriptor: tuple[Mapping[str, object], ...] = ()


@dataclass(frozen=True)
class HolderDisconnectCandidateRun:
    """Complete evidence returned by one already-connected candidate run."""

    expected_method: Literal["terminate", "socket-close"]
    final_rows: tuple[tuple[str, str], ...]
    certified_end: int
    captures: tuple[QueryCapture, ...]
    events: tuple[holder_events.Event, ...]
    timeline: tuple[candidate.TimelineRecord, ...]
    received_bytes: Mapping[str, int]
    sent_bytes: Mapping[str, int]
    holder_peer_eof_observed: bool
    holder_descriptor_closed_locally: bool


def _column_descriptor(name: str, attribute_number: int) -> Mapping[str, object]:
    return {
        "name": name,
        "table_oid": holder_events.EXPECTED_RELATION_OID,
        "attribute_number": attribute_number,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    }


_ROWS_DESCRIPTOR = (
    _column_descriptor("id", 1),
    _column_descriptor("value", 2),
)
_SQL_BY_OPERATION: Mapping[str, str] = {
    "A1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A2": f"UPDATE {_TABLE} SET value = 11 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": f"UPDATE {_TABLE} SET value = 20 WHERE id = 1 AND value = 10",
    "B3": "COMMIT",
    "B4": f"SELECT id, value FROM {_TABLE} ORDER BY id",
}
_EXPECTED_REPLIES: Mapping[str, _ExpectedReply] = {
    "A1": _ExpectedReply("T", "BEGIN"),
    "A2": _ExpectedReply("T", "UPDATE 1"),
    "B1": _ExpectedReply("T", "BEGIN"),
    "B2": _ExpectedReply("T", "UPDATE 1"),
    "B3": _ExpectedReply("I", "COMMIT"),
    "B4": _ExpectedReply(
        "I",
        "SELECT 2",
        rows=(("1", "20"), ("2", "200")),
        descriptor=_ROWS_DESCRIPTOR,
    ),
}
_DISPATCH_BY_ID = {
    (spec.peer, spec.ordinal): spec.operation
    for spec in holder_events.EXPECTED_DISPATCHES
}
_DISPATCH_BY_OPERATION = {
    spec.operation: spec for spec in holder_events.EXPECTED_DISPATCHES
}
_READY_VALUE = {
    "I": holder_events.ReadyStatus.IDLE,
    "T": holder_events.ReadyStatus.IN_TRANSACTION,
}


class HolderDisconnectCandidateDriver:
    """Drive six Queries and one physical holder disconnect over three streams."""

    def __init__(
        self,
        session_a: socket.socket,
        session_b: socket.socket,
        event_stream: socket.socket,
        *,
        expected_method: Literal["terminate", "socket-close"],
        startup_timeout: float = STARTUP_TIMEOUT_SECONDS,
        query_timeout: float = QUERY_TIMEOUT_SECONDS,
        run_timeout: float = RUN_TIMEOUT_SECONDS,
        shutdown_timeout: float = SHUTDOWN_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        select_fn: Callable[..., tuple[list[object], list[object], list[object]]] = select.select,
    ) -> None:
        sockets = (session_a, session_b, event_stream)
        if any(not isinstance(sock, socket.socket) for sock in sockets):
            raise TypeError("session_a, session_b, and event_stream must be sockets")
        if len({sock.fileno() for sock in sockets}) != 3 or any(sock.fileno() < 0 for sock in sockets):
            raise ValueError("A, B, and event streams must be three distinct open descriptors")
        for sock in sockets:
            if sock.family != socket.AF_UNIX or sock.type & 0xF != socket.SOCK_STREAM:
                raise ValueError("all candidate streams must be AF_UNIX SOCK_STREAM sockets")

        self.sockets = {"A": session_a, "B": session_b}
        self.event_stream = event_stream
        self.expected_method = expected_method
        self.startup_timeout = self._positive_timeout(startup_timeout, "startup timeout")
        self.query_timeout = self._positive_timeout(query_timeout, "query timeout")
        self.run_timeout = self._positive_timeout(run_timeout, "run timeout")
        self.shutdown_timeout = self._positive_timeout(shutdown_timeout, "shutdown timeout")
        self.clock = clock
        self.select_fn = select_fn

        self.validator = holder_events.EventValidator(expected_method=expected_method)
        self.decoder = holder_events.EventDecoder()
        self.timeline: list[candidate.TimelineRecord] = []
        self.events: list[holder_events.Event] = []
        self.captures: dict[str, QueryCapture] = {}
        self._pending_captures: dict[str, _PendingCapture] = {}
        self._dispatch_sequences: dict[str, int] = {}
        self._reply_ready: dict[str, holder_events.Event] = {}
        self._pending_by_peer: dict[str, candidate._QueryContext] = {}
        self._frames = {peer: candidate._BackendFrames(peer) for peer in ("A", "B")}
        self._sent_operations: list[str] = []
        self._received_bytes = {"A": 0, "B": 0, "events": 0}
        self._sent_bytes = {"A": 0, "B": 0, "events": 0}
        self._peer_eof: set[str] = set()
        self._terminated: set[str] = set()
        self._closed_by_controller: set[str] = set()
        self._event_eof = False
        self._disconnect_action_complete = False
        self._original_timeouts: dict[socket.socket, float | None] = {}
        self._started_at = self.clock()
        self._run_deadline = self._started_at + self.run_timeout
        self._started = False

    @staticmethod
    def _positive_timeout(value: float, name: str) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be a finite positive number")
        number = float(value)
        if not math.isfinite(number) or number <= 0:
            raise ValueError(f"{name} must be a finite positive number")
        return number

    def _deadline(self, timeout: float, context: str) -> float:
        deadline = min(self._run_deadline, self.clock() + timeout)
        if deadline <= self.clock():
            self._fail(f"{context}: deadline expired")
        return deadline

    def _check_deadline(self, deadline: float, context: str) -> None:
        if deadline - self.clock() <= 0:
            self._fail(f"{context}: timed out")

    def _record(
        self,
        kind: str,
        *,
        peer: str | None = None,
        operation: str | None = None,
        event_sequence: int | None = None,
        details: Mapping[str, object] | None = None,
    ) -> int:
        sequence = len(self.timeline) + 1
        self.timeline.append(
            candidate.TimelineRecord(
                sequence,
                kind,
                peer=peer,
                operation=operation,
                event_sequence=event_sequence,
                details=details,
            )
        )
        return sequence

    def _fail(self, message: str) -> None:
        raise HolderDisconnectCandidateError(message, self.timeline)

    def _prepare_sockets(self) -> None:
        sockets = (self.sockets["A"], self.sockets["B"], self.event_stream)
        try:
            original_timeouts = {sock: sock.gettimeout() for sock in sockets}
        except OSError as error:
            self._fail(f"cannot inspect candidate stream mode: {error}")
        changed: list[socket.socket] = []
        try:
            for sock in sockets:
                changed.append(sock)
                sock.setblocking(False)
        except (OSError, ValueError) as error:
            restore_errors: list[str] = []
            for sock in reversed(changed):
                try:
                    sock.settimeout(original_timeouts[sock])
                except (OSError, ValueError) as restore_error:
                    restore_errors.append(f"fd {sock.fileno()}: {restore_error}")
            detail = f"cannot set candidate stream nonblocking: {error}"
            if restore_errors:
                detail += "; rollback failed for " + ", ".join(restore_errors)
            self._fail(detail)
        self._original_timeouts = original_timeouts

    def _restore_sockets(self) -> tuple[str, ...]:
        errors: list[str] = []
        for sock, timeout in self._original_timeouts.items():
            if sock in self.sockets.values() and self.sockets.get("A") is sock and "A" in self._closed_by_controller:
                continue
            try:
                sock.settimeout(timeout)
            except (OSError, ValueError) as error:
                errors.append(f"socket timeout restore failed: {error}")
        return tuple(errors)

    def _active_readers(self) -> tuple[socket.socket, ...]:
        readers: list[socket.socket] = []
        for peer in ("A", "B"):
            sock = self.sockets[peer]
            if peer in self._closed_by_controller or peer in self._peer_eof:
                continue
            if sock.fileno() < 0:
                self._fail(f"{peer}: socket descriptor closed outside the scheduled disconnect")
            readers.append(sock)
        if not self._event_eof:
            if self.event_stream.fileno() < 0:
                self._fail("event stream descriptor closed before valid RUN_END and EOF")
            readers.append(self.event_stream)
        return tuple(readers)

    def _peer_for_socket(self, sock: object) -> str | None:
        for peer, peer_sock in self.sockets.items():
            if sock is peer_sock:
                return peer
        return None

    def _handle_readable(self, stream: object, deadline: float, context: str) -> None:
        if stream is self.event_stream:
            self._read_events(deadline, context)
            return
        peer = self._peer_for_socket(stream)
        if peer is None:
            self._fail("poll returned an unknown candidate stream")
        self._read_peer(peer, deadline, context)

    def _check_inputs_now(self, context: str, deadline: float) -> None:
        readers = self._active_readers()
        try:
            readable = candidate_transport.readable_now(
                readers,
                deadline,
                context=context,
                clock=self.clock,
                select_fn=self.select_fn,
            )
        except candidate_transport.TransportError as error:
            self._fail(str(error))
        for reader in readers:
            if reader in readable:
                self._handle_readable(reader, deadline, context)

    def _send_bytes(
        self,
        peer: str,
        data: bytes,
        deadline: float,
        context: str,
    ) -> None:
        sock = self.sockets[peer]
        readers = self._active_readers()

        sent_so_far = 0

        def on_sent(count: int) -> None:
            nonlocal sent_so_far
            previous = sent_so_far
            sent_so_far += count
            self._sent_bytes[peer] += count
            if self._sent_bytes[peer] > MAX_PEER_STREAM_BYTES:
                self._fail(f"{peer}: stream exceeded {MAX_PEER_STREAM_BYTES} sent bytes")
            self._record(
                "transport_write",
                peer=peer,
                operation=None if context.endswith("startup") else context.split()[0],
                details={"context": context, "offset": previous, "count": count},
            )

        try:
            candidate_transport.send_all(
                sock,
                data,
                deadline,
                context=context,
                readers=readers,
                on_readable=lambda stream: self._handle_readable(
                    stream, deadline, context
                ),
                clock=self.clock,
                select_fn=self.select_fn,
                on_sent=on_sent,
                before_send=lambda: self._check_inputs_now(
                    f"{context}: pre-send input check", deadline
                ),
            )
        except candidate_transport.TransportError as error:
            self._fail(str(error))

    def _query_packet(self, sql: str, operation: str) -> bytes:
        if not isinstance(sql, str) or "\0" in sql:
            self._fail(f"{operation}: SQL must be a NUL-free string")
        encoded = sql.encode("utf-8")
        if not encoded or len(encoded) > MAX_QUERY_SQL_BYTES:
            self._fail(f"{operation}: SQL size outside 1..{MAX_QUERY_SQL_BYTES} bytes")
        return _QUERY_FRAME + struct.pack("!I", len(encoded) + 5) + encoded + b"\0"

    def _start_startup(self, peer: str, deadline: float) -> None:
        context = candidate._QueryContext("startup", peer, "", "startup")
        self._frames[peer].begin(context)
        self._pending_by_peer[peer] = context
        self._record("startup_sent", peer=peer)
        self._send_bytes(
            peer,
            candidate._SOCKET_HELPERS.startup(),
            deadline,
            f"{peer} startup",
        )
        context.sent = True
        self._record("startup_fully_sent", peer=peer)

    def _send_query(
        self,
        spec: holder_events.DispatchSpec,
        deadline: float,
    ) -> candidate._QueryContext:
        if self.validator.progress.next_dispatch_operation != spec.operation:
            self._fail(f"{spec.operation}: Query is not authorized by the v3 event sequence")
        expected = holder_events.EXPECTED_DISPATCHES[len(self._sent_operations)]
        if spec != expected:
            self._fail(f"fixed holder-disconnect Query order drifted at {len(self._sent_operations) + 1}")
        if spec.operation in self._sent_operations:
            self._fail(f"{spec.operation}: Query was sent more than once")
        peer = spec.peer.name
        if peer in self._pending_by_peer:
            self._fail(f"{peer}: a second Query was attempted before its prior response completed")
        if any(item.peer == peer for item in self._pending_captures.values()):
            self._fail(f"{peer}: a second Query was attempted before its prior response was event-authorized")
        if self._pending_captures:
            self._fail("a new Query was attempted while a prior response awaited owner-event authorization")
        if spec.operation == "B3" and (
            "B2" not in self.captures or not self.validator.progress.baseline_verified
        ):
            self._fail("B3 COMMIT requires validated B2 UPDATE 1/T and the committed baseline")
        sql = _SQL_BY_OPERATION[spec.operation]
        context = candidate._QueryContext(spec.operation, peer, sql, "holder-disconnect")
        self._frames[peer].begin(context)
        self._pending_by_peer[peer] = context
        self._send_bytes(
            peer,
            self._query_packet(sql, spec.operation),
            deadline,
            f"{spec.operation} Query",
        )
        context.sent = True
        self._sent_operations.append(spec.operation)
        self._record(
            "query_sent",
            peer=peer,
            operation=spec.operation,
            details={"ordinal": spec.ordinal, "sql": sql},
        )
        return context

    def _event_operation(self, event: holder_events.Event) -> str | None:
        if event.kind == holder_events.Kind.RUN_END:
            return None
        operation = _DISPATCH_BY_ID.get((event.actor_peer, event.actor_query_ordinal))
        if operation is None:
            self._fail(f"{event.kind.name}: owner event has no fixed physical query identity")
        return operation

    def _accept_event(self, event: holder_events.Event) -> None:
        operation = self._event_operation(event)
        self._record(
            "event_received",
            peer=event.actor_peer.name if event.actor_peer != holder_events.Peer.NONE else None,
            operation=operation,
            event_sequence=event.sequence,
            details={"event": event},
        )
        if operation is not None and operation not in self._sent_operations:
            self._fail(f"{event.kind.name}: owner reported {operation} before its Query was sent")
        if (
            event.kind == holder_events.Kind.HOLDER_DISCONNECTED
            and not self._disconnect_action_complete
        ):
            self._fail("HOLDER_DISCONNECTED arrived before the physical holder action completed")

        try:
            progress = self.validator.accept(event)
        except holder_events.EventError as error:
            self._fail(f"invalid v3 owner event: {error}")
        self.events.append(event)
        if event.kind == holder_events.Kind.QUERY_DISPATCH:
            assert operation is not None
            self._dispatch_sequences[operation] = event.sequence
        elif event.kind == holder_events.Kind.REPLY_READY:
            assert operation is not None
            self._reply_ready[operation] = event
        self._record(
            "event_accepted",
            peer=event.actor_peer.name if event.actor_peer != holder_events.Peer.NONE else None,
            operation=operation,
            event_sequence=event.sequence,
            details={
                "kind": event.kind.name,
                "next_dispatch_operation": progress.next_dispatch_operation,
                "blocked_operations": progress.blocked_operations,
                "ready_operations": progress.ready_operations,
                "baseline_verified": progress.baseline_verified,
                "complete": progress.complete,
            },
        )
        if operation is not None:
            self._authorize_pending_capture(operation)

    def _read_events(self, deadline: float, operation_context: str) -> None:
        read_context = f"{operation_context}: event stream read"
        while not self._event_eof:
            self._check_deadline(deadline, read_context)
            try:
                chunk = self.event_stream.recv(MAX_RECV_BYTES)
            except BlockingIOError:
                return
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"event stream read failed: {error}")
            if not chunk:
                try:
                    self.decoder.finish()
                    self.validator.finish()
                except holder_events.EventError as error:
                    self._fail(f"event stream ended invalidly: {error}")
                self._event_eof = True
                self._record("event_eof")
                return
            self._received_bytes["events"] += len(chunk)
            if self._received_bytes["events"] > holder_events.MAX_STREAM_BYTES:
                self._fail("event stream exceeded its fixed byte budget")
            self._record("event_chunk_received", details={"byte_count": len(chunk)})
            try:
                for event in self.decoder.feed(chunk):
                    self._accept_event(event)
            except holder_events.EventError as error:
                self._fail(f"invalid v3 owner event stream: {error}")

    def _read_peer(self, peer: str, deadline: float, operation_context: str) -> None:
        sock = self.sockets[peer]
        reader = self._frames[peer]
        read_context = f"{operation_context}: {peer} backend read"
        while peer not in self._peer_eof:
            self._check_deadline(deadline, read_context)
            try:
                chunk = sock.recv(MAX_RECV_BYTES)
            except BlockingIOError:
                return
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"{peer}: backend read failed: {error}")
            if not chunk:
                if peer not in self._terminated:
                    self._fail(f"{peer}: backend EOF before Terminate")
                try:
                    reader.eof()
                except candidate.CandidateError as error:
                    self._fail(str(error))
                self._peer_eof.add(peer)
                self._record("peer_eof", peer=peer)
                return

            self._received_bytes[peer] += len(chunk)
            if self._received_bytes[peer] > MAX_PEER_STREAM_BYTES:
                self._fail(f"{peer}: stream exceeded {MAX_PEER_STREAM_BYTES} received bytes")
            context = reader.pending
            if context is None:
                self._fail(f"{peer}: unsolicited backend bytes: {chunk[:32].hex()}")
            if not context.sent:
                self._fail(f"{context.operation}: backend bytes arrived before its request was fully sent")
            if context.operation == "B2" and not self._disconnect_action_complete:
                self._fail("B2 reply bytes arrived before the physical holder action completed")
            if context.operation == "A2" and self._disconnect_action_complete:
                self._fail("A2 reply bytes arrived after the holder disconnect action")
            try:
                completed = reader.feed(chunk)
            except candidate.CandidateError as error:
                self._fail(str(error))
            if completed is None:
                continue
            self._pending_by_peer.pop(peer, None)
            if completed.context.kind == "startup":
                self._record("startup_ready", peer=peer)
                continue
            if completed.capture is None:
                self._fail(f"{completed.context.operation}: response has no parsed capture")
            self._complete_response(completed.context, completed.capture)

    def _check_capture(self, operation: str, capture: Mapping[str, object]) -> None:
        expected = _EXPECTED_REPLIES[operation]
        protocol = capture.get("protocol")
        if not isinstance(protocol, Mapping):
            self._fail(f"{operation}: response lacks protocol metadata")
        if protocol.get("ready_status") != expected.ready_status:
            self._fail(
                f"{operation}: ReadyForQuery {protocol.get('ready_status')!r}, "
                f"expected {expected.ready_status!r}"
            )
        if capture.get("notices") != []:
            self._fail(f"{operation}: unexpected NoticeResponse in fixed workload")
        if capture.get("error") is not None:
            self._fail(f"{operation}: unexpected ErrorResponse")
        if capture.get("command") != expected.command:
            self._fail(
                f"{operation}: command tag {capture.get('command')!r}, expected {expected.command!r}"
            )
        expected_descriptor = [dict(column) for column in expected.descriptor]
        if capture.get("descriptor") != expected_descriptor:
            self._fail(f"{operation}: exact RowDescription differs from the fixed int4 descriptor")
        expected_rows = [list(row) for row in expected.rows]
        if capture.get("rows") != expected_rows:
            self._fail(f"{operation}: rows {capture.get('rows')!r}, expected {expected_rows!r}")
        if expected.descriptor:
            expected_kinds = ["T", *("D" for _ in expected.rows), "C", "Z"]
        else:
            expected_kinds = ["C", "Z"]
        if protocol.get("message_kinds") != expected_kinds:
            self._fail(f"{operation}: backend frame sequence differs from {expected_kinds!r}")

    def _complete_response(
        self,
        context: candidate._QueryContext,
        capture: Mapping[str, object],
    ) -> None:
        operation = context.operation
        if operation in self.captures or operation in self._pending_captures:
            self._fail(f"{operation}: duplicate completed response")
        if self._pending_captures:
            self._fail("completed responses exceeded the one-capture event wait bound")
        self._check_capture(operation, capture)
        completion_sequence = self._record(
            "query_result",
            peer=context.peer,
            operation=operation,
            event_sequence=self._dispatch_sequences.get(operation),
            details={"capture": capture},
        )
        spec = _DISPATCH_BY_OPERATION[operation]
        self._pending_captures[operation] = _PendingCapture(
            operation=operation,
            peer=context.peer,
            ordinal=spec.ordinal,
            sql=context.sql,
            completion_sequence=completion_sequence,
            capture=capture,
        )
        self._authorize_pending_capture(operation)

    def _authorize_pending_capture(self, operation: str) -> None:
        pending = self._pending_captures.get(operation)
        dispatch_sequence = self._dispatch_sequences.get(operation)
        ready_event = self._reply_ready.get(operation)
        if pending is None or dispatch_sequence is None or ready_event is None:
            return
        capture = pending.capture
        ready_status = capture["protocol"]["ready_status"]  # type: ignore[index]
        expected_class = (
            holder_events.BackendClass.ROW_DESCRIPTION
            if capture.get("descriptor")
            else holder_events.BackendClass.COMMAND_COMPLETE
        )
        if (
            ready_event.backend_class != expected_class
            or ready_event.sqlstate is not None
            or ready_event.value != int(_READY_VALUE[ready_status])
        ):
            self._fail(f"{operation}: SQL response differs from its REPLY_READY owner event")
        if operation in self.captures:
            self._fail(f"{operation}: duplicate authorized response")
        self.captures[operation] = QueryCapture(
            operation=operation,
            peer=pending.peer,
            ordinal=pending.ordinal,
            sql=pending.sql,
            dispatch_event_sequence=dispatch_sequence,
            reply_ready_event_sequence=ready_event.sequence,
            completion_sequence=pending.completion_sequence,
            capture=capture,
        )
        del self._pending_captures[operation]
        self._record(
            "capture_authorized",
            peer=pending.peer,
            operation=operation,
            event_sequence=ready_event.sequence,
            details={
                "dispatch_event_sequence": dispatch_sequence,
                "reply_ready_event_sequence": ready_event.sequence,
                "completion_sequence": pending.completion_sequence,
            },
        )

    def _poll(self, deadline: float, context: str) -> None:
        readers = self._active_readers()
        if not readers:
            self._fail(f"{context}: no open streams remain before completion")
        try:
            readable, _writable = candidate_transport.wait_ready(
                readers,
                (),
                deadline,
                context=context,
                clock=self.clock,
                select_fn=self.select_fn,
            )
        except candidate_transport.TransportError as error:
            self._fail(str(error))
        for stream in readers:
            if stream in readable:
                self._handle_readable(stream, deadline, context)

    def _wait_until(self, predicate: Callable[[], bool], deadline: float, context: str) -> None:
        while not predicate():
            self._poll(deadline, context)

    def _await_startup(self, deadline: float) -> None:
        self._wait_until(
            lambda: all(peer not in self._pending_by_peer for peer in ("A", "B")),
            deadline,
            "A and B startup responses",
        )

    def _await_capture(self, operation: str, deadline: float) -> None:
        self._wait_until(
            lambda: operation in self.captures,
            deadline,
            f"{operation} response and QUERY_DISPATCH/REPLY_READY events",
        )

    def _await_blocked(self, deadline: float) -> None:
        self._wait_until(
            lambda: self.validator.progress.blocked_operations == ("B2",),
            deadline,
            "validated B2 BLOCKED event",
        )

    def _disconnect_holder(self, deadline: float) -> None:
        if self._disconnect_action_complete:
            self._fail("holder disconnect action was attempted more than once")
        if self.expected_method == "terminate":
            self._send_bytes("A", _TERMINATE_FRAME, deadline, "A Terminate")
            self._terminated.add("A")
            self._disconnect_action_complete = True
            self._record(
                "holder_terminate_sent",
                peer="A",
                operation="A2",
                details={"frame": _TERMINATE_FRAME.hex()},
            )
            return

        close_context = "immediately before A socket close"
        self._check_inputs_now(close_context, deadline)
        self._check_deadline(deadline, close_context)
        try:
            self.sockets["A"].close()
        except OSError as error:
            self._fail(f"A socket close failed: {error}")
        self._closed_by_controller.add("A")
        self._disconnect_action_complete = True
        self._record(
            "holder_socket_closed",
            peer="A",
            operation="A2",
            details={"terminate_sent": False, "fd": -1},
        )

    def _await_b2_and_baseline(self, deadline: float) -> None:
        self._wait_until(
            lambda: "B2" in self.captures and self.validator.progress.baseline_verified,
            deadline,
            "validated B2 UPDATE 1/T and committed baseline",
        )

    def _send_terminate(self, peer: str, deadline: float) -> None:
        if peer in self._pending_by_peer:
            self._fail(f"cannot send {peer} Terminate while a SQL response is outstanding")
        if any(item.peer == peer for item in self._pending_captures.values()):
            self._fail(f"cannot send {peer} Terminate while a response lacks event authorization")
        self._send_bytes(peer, _TERMINATE_FRAME, deadline, f"{peer} Terminate")
        self._terminated.add(peer)
        self._record("terminate_sent", peer=peer)

    def _await_shutdown(self, deadline: float) -> None:
        def holder_transport_complete() -> bool:
            return (
                "A" in self._peer_eof
                if self.expected_method == "terminate"
                else "A" in self._closed_by_controller
            )

        self._wait_until(
            lambda: (
                self.validator.progress.complete
                and self._event_eof
                and "B" in self._peer_eof
                and holder_transport_complete()
            ),
            deadline,
            "RUN_END, event EOF, B EOF, and holder disconnect completion",
        )
        if len(self.events) != holder_events.EXPECTED_FRAME_COUNT:
            self._fail(
                f"received {len(self.events)} owner records, expected "
                f"{holder_events.EXPECTED_FRAME_COUNT}"
            )
        if len(self.captures) != len(holder_events.EXPECTED_DISPATCHES):
            self._fail("candidate did not capture all six scheduled Query responses")
        if self._pending_captures:
            self._fail("candidate ended with a response lacking owner-event authorization")
        if self._sent_operations != [spec.operation for spec in holder_events.EXPECTED_DISPATCHES]:
            self._fail("candidate did not send exactly the six fixed Query operations")
        if self._sent_bytes["events"] != 0:
            self._fail("v3 owner-event stream must not receive reverse control bytes")

    def _run_schedule(self) -> HolderDisconnectCandidateRun:
        self._prepare_sockets()
        startup_deadline = self._deadline(self.startup_timeout, "A and B startup")
        self._start_startup("A", startup_deadline)
        self._start_startup("B", startup_deadline)
        self._await_startup(startup_deadline)

        for spec in holder_events.EXPECTED_DISPATCHES:
            deadline = self._deadline(self.query_timeout, f"{spec.operation} query")
            self._send_query(spec, deadline)
            if spec.operation == "B2":
                self._await_blocked(deadline)
                self._disconnect_holder(deadline)
                self._await_b2_and_baseline(deadline)
            else:
                self._await_capture(spec.operation, deadline)

        self._send_terminate(
            "B", self._deadline(self.shutdown_timeout, "B Terminate")
        )
        self._await_shutdown(self._deadline(self.shutdown_timeout, "candidate shutdown"))
        self.validator.finish()
        if self.events[-1].kind != holder_events.Kind.RUN_END:
            self._fail("validated event stream has no terminal RUN_END record")
        return HolderDisconnectCandidateRun(
            expected_method=self.expected_method,
            final_rows=(("1", "20"), ("2", "200")),
            certified_end=self.events[-1].final_certified_end,
            captures=tuple(
                self.captures[spec.operation]
                for spec in holder_events.EXPECTED_DISPATCHES
            ),
            events=tuple(self.events),
            timeline=tuple(self.timeline),
            received_bytes=dict(self._received_bytes),
            sent_bytes=dict(self._sent_bytes),
            holder_peer_eof_observed="A" in self._peer_eof,
            holder_descriptor_closed_locally="A" in self._closed_by_controller,
        )

    def run(self) -> HolderDisconnectCandidateRun:
        if self._started:
            raise RuntimeError("HolderDisconnectCandidateDriver instances can run only once")
        self._started = True
        result: HolderDisconnectCandidateRun | None = None
        failure: Exception | None = None
        try:
            result = self._run_schedule()
        except HolderDisconnectCandidateError as error:
            failure = error
        except (candidate.CandidateError, holder_events.EventError, candidate_transport.TransportError, OSError) as error:
            failure = HolderDisconnectCandidateError(
                f"holder-disconnect candidate stream failed: {error}", self.timeline
            )

        restore_errors = self._restore_sockets()
        if failure is not None:
            if restore_errors:
                raise HolderDisconnectCandidateError(
                    f"{failure}; cleanup: {'; '.join(restore_errors)}",
                    getattr(failure, "timeline", self.timeline),
                ) from failure
            raise failure
        if restore_errors:
            self._fail("; ".join(restore_errors))
        if result is None:
            self._fail("candidate controller returned without a result or failure")
        return result


def run_holder_disconnect_candidate(
    session_a: socket.socket,
    session_b: socket.socket,
    event_stream: socket.socket,
    *,
    expected_method: Literal["terminate", "socket-close"],
    **options: object,
) -> HolderDisconnectCandidateRun:
    """Drive one fixed holder-disconnect run over caller-provided sockets.

    For ``socket-close``, the driver closes the supplied A socket itself to
    enact the disconnect and does not restore, poll, or otherwise use that
    descriptor afterward. In ``terminate`` mode A remains open for its caller
    after the driver observes the server's EOF.
    """

    return HolderDisconnectCandidateDriver(
        session_a,
        session_b,
        event_stream,
        expected_method=expected_method,
        **options,
    ).run()


__all__ = [
    "HolderDisconnectCandidateDriver",
    "HolderDisconnectCandidateError",
    "HolderDisconnectCandidateRun",
    "QueryCapture",
    "run_holder_disconnect_candidate",
]
