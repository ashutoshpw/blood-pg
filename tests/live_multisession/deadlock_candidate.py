"""Bounded controller for the fixed two-client BloodPG deadlock schedule.

The caller supplies already-connected A, B, and owner-event sockets. This
module neither starts PostgreSQL nor launches a Blood process. It validates
the candidate's fixed B-victim branch and keeps event chronology separate
from the order in which the two SQL sockets become readable.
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
from typing import Callable, Mapping, Sequence


HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import candidate  # noqa: E402
import deadlock_events  # noqa: E402


STARTUP_TIMEOUT_SECONDS = 10.0
QUERY_TIMEOUT_SECONDS = 20.0
RUN_TIMEOUT_SECONDS = 180.0
SHUTDOWN_TIMEOUT_SECONDS = 10.0
MAX_RECV_BYTES = 4096
MAX_QUERY_SQL_BYTES = 4096
MAX_PENDING_QUERY_CAPTURES = 2
_QUERY_FRAME = b"Q"
_TERMINATE_FRAME = b"X\x00\x00\x00\x04"
_TABLE = "bloodpg_multisession.items"
_FAILED_BLOCK_SQL = f"SELECT value FROM {_TABLE} WHERE id = 1"


class DeadlockCandidateError(RuntimeError):
    """The candidate stream, schedule, response, or completion contract failed."""

    def __init__(self, message: str, timeline: Sequence[candidate.TimelineRecord] = ()) -> None:
        self.timeline = tuple(timeline)
        super().__init__(message)


@dataclass(frozen=True)
class QueryCapture:
    """One fixed Query and its complete parsed backend response."""

    operation: str
    peer: str
    ordinal: int
    sql: str
    dispatch_event_sequence: int
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class _PendingQueryCapture:
    """A completed socket response awaiting its matching owner events."""

    operation: str
    peer: str
    ordinal: int
    sql: str
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class DeadlockCandidateRun:
    """Complete evidence returned by one already-connected candidate run."""

    victim: str
    survivor: str
    final_rows: tuple[tuple[str, str], ...]
    certified_end: int
    captures: tuple[QueryCapture, ...]
    events: tuple[deadlock_events.Event, ...]
    timeline: tuple[candidate.TimelineRecord, ...]
    received_bytes: Mapping[str, int]
    sent_bytes: Mapping[str, int]


@dataclass(frozen=True)
class _ExpectedReply:
    ready_status: str
    command: str | None = None
    rows: tuple[tuple[str | None, ...], ...] = ()
    descriptor: tuple[Mapping[str, object], ...] = ()
    error: Mapping[str, str] | None = None


_SQL_BY_OPERATION: Mapping[str, str] = {
    "A1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A2": f"UPDATE {_TABLE} SET value = 11 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": f"UPDATE {_TABLE} SET value = 201 WHERE id = 2",
    "A3": f"UPDATE {_TABLE} SET value = 111 WHERE id = 2",
    "B3": f"UPDATE {_TABLE} SET value = 222 WHERE id = 1",
    "B4": _FAILED_BLOCK_SQL,
    "B5": "ROLLBACK",
    "B6": _FAILED_BLOCK_SQL,
    "A4": "COMMIT",
    "B7": f"SELECT id, value FROM {_TABLE} ORDER BY id",
}


def _column_descriptor(name: str, attribute_number: int) -> Mapping[str, object]:
    return {
        "name": name,
        "table_oid": deadlock_events.EXPECTED_RELATION_OID,
        "attribute_number": attribute_number,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    }


_VALUE_DESCRIPTOR = (_column_descriptor("value", 2),)
_ROWS_DESCRIPTOR = (_column_descriptor("id", 1), _column_descriptor("value", 2))
_ERROR_DEADLOCK = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "40P01",
    "message": "deadlock detected",
}
_ERROR_FAILED_BLOCK = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "25P02",
    "message": "current transaction is aborted, commands ignored until end of transaction block",
}
_EXPECTED_REPLIES: Mapping[str, _ExpectedReply] = {
    "A1": _ExpectedReply("T", command="BEGIN"),
    "A2": _ExpectedReply("T", command="UPDATE 1"),
    "B1": _ExpectedReply("T", command="BEGIN"),
    "B2": _ExpectedReply("T", command="UPDATE 1"),
    "A3": _ExpectedReply("T", command="UPDATE 1"),
    "B3": _ExpectedReply("E", error=_ERROR_DEADLOCK),
    "B4": _ExpectedReply("E", error=_ERROR_FAILED_BLOCK),
    "B5": _ExpectedReply("I", command="ROLLBACK"),
    "B6": _ExpectedReply("I", command="SELECT 1", rows=(("10",),), descriptor=_VALUE_DESCRIPTOR),
    "A4": _ExpectedReply("I", command="COMMIT"),
    "B7": _ExpectedReply(
        "I",
        command="SELECT 2",
        rows=(("1", "11"), ("2", "111")),
        descriptor=_ROWS_DESCRIPTOR,
    ),
}
_READY_VALUE = {
    "I": deadlock_events.ReadyStatus.IDLE,
    "T": deadlock_events.ReadyStatus.IN_TRANSACTION,
    "E": deadlock_events.ReadyStatus.FAILED,
}
_DISPATCH_BY_ID = {
    (spec.peer, spec.ordinal): spec.operation
    for spec in deadlock_events.EXPECTED_DISPATCHES
}
_DISPATCH_BY_OPERATION = {
    spec.operation: spec for spec in deadlock_events.EXPECTED_DISPATCHES
}


def _operation_for_event(event: deadlock_events.Event) -> str | None:
    if event.kind == deadlock_events.Kind.RUN_END:
        return None
    if event.kind == deadlock_events.Kind.DEADLOCK_VICTIM:
        return "B3"
    try:
        return _DISPATCH_BY_ID[(event.actor_peer, event.actor_query_ordinal)]
    except KeyError as error:
        raise DeadlockCandidateError(
            "owner event has no fixed physical query identity"
        ) from error


class DeadlockCandidateDriver:
    """Drive the exact 11-query schedule over two SQL sockets and one v2 stream."""

    def __init__(
        self,
        session_a: socket.socket,
        session_b: socket.socket,
        event_stream: socket.socket,
        *,
        startup_timeout: float = STARTUP_TIMEOUT_SECONDS,
        query_timeout: float = QUERY_TIMEOUT_SECONDS,
        run_timeout: float = RUN_TIMEOUT_SECONDS,
        shutdown_timeout: float = SHUTDOWN_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        select_fn: Callable[..., tuple[list[socket.socket], list[socket.socket], list[socket.socket]]] = select.select,
    ) -> None:
        sockets = (session_a, session_b, event_stream)
        if any(not isinstance(sock, socket.socket) for sock in sockets):
            raise TypeError("session_a, session_b, and event_stream must be sockets")
        if len({id(sock) for sock in sockets}) != 3:
            raise ValueError("A, B, and event_stream must be three distinct sockets")
        self.sockets = {"A": session_a, "B": session_b}
        self.event_stream = event_stream
        self.startup_timeout = self._positive_timeout(startup_timeout, "startup timeout")
        self.query_timeout = self._positive_timeout(query_timeout, "query timeout")
        self.run_timeout = self._positive_timeout(run_timeout, "run timeout")
        self.shutdown_timeout = self._positive_timeout(shutdown_timeout, "shutdown timeout")
        self.clock = clock
        self.select_fn = select_fn

        self.validator = deadlock_events.EventValidator()
        self.decoder = deadlock_events.EventDecoder()
        self.timeline: list[candidate.TimelineRecord] = []
        self.event_records: list[deadlock_events.Event] = []
        self.captures: dict[str, QueryCapture] = {}
        self._pending_captures: dict[str, _PendingQueryCapture] = {}
        self._reply_ready: dict[str, deadlock_events.Event] = {}
        self._dispatch_sequences: dict[str, int] = {}
        self._query_contexts: dict[str, candidate._QueryContext] = {}
        self._pending_by_peer: dict[str, candidate._QueryContext] = {}
        self._query_deadlines: dict[str, float] = {}
        self._sent_operations: set[str] = set()
        self._terminated: set[str] = set()
        self._peer_eof: set[str] = set()
        self._event_eof = False
        self._b3_sent = False
        self._received_bytes = {"A": 0, "B": 0, "events": 0}
        self._sent_bytes = {"A": 0, "B": 0, "events": 0}
        self._frames = {peer: candidate._BackendFrames(peer) for peer in ("A", "B")}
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
        return min(self._run_deadline, self.clock() + timeout)

    def _remaining(self, deadline: float, context: str) -> float:
        remaining = deadline - self.clock()
        if remaining <= 0:
            self._fail(f"{context}: deadline expired")
        return remaining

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
        raise DeadlockCandidateError(message, self.timeline)

    def _prepare_sockets(self) -> None:
        for sock in (*self.sockets.values(), self.event_stream):
            self._original_timeouts[sock] = sock.gettimeout()
            sock.setblocking(False)

    def _restore_sockets(self) -> tuple[str, ...]:
        errors: list[str] = []
        for sock, timeout in self._original_timeouts.items():
            try:
                sock.settimeout(timeout)
            except OSError as error:
                errors.append(f"socket timeout restore failed: {error}")
        return tuple(errors)

    def _send_bytes(
        self,
        peer: str,
        data: bytes,
        deadline: float,
        label: str,
        *,
        pending_context: candidate._QueryContext | None = None,
    ) -> None:
        sock = self.sockets[peer]
        offset = 0
        while offset < len(data):
            remaining = self._remaining(deadline, label)
            # Startup and every SQL Query use an explicit pending context.
            # Drain all three streams before each write attempt so a response
            # cannot be accepted while its packet is still being written.
            guarded_write = pending_context is not None
            readers = [self.event_stream, *self.sockets.values()] if guarded_write else []
            try:
                readable, writable, _exceptional = self.select_fn(
                    readers, [sock], [], remaining
                )
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"{label}: write poll failed: {error}")
            if guarded_write:
                # The event stream is the owner's ordered chronology. Process
                # it before SQL readiness from the same poll batch.
                if self.event_stream in readable:
                    self._read_events()
                for sql_peer, sql_sock in self.sockets.items():
                    if sql_sock in readable:
                        self._read_peer(sql_peer)
                if not writable:
                    if readable:
                        continue
                    self._fail(f"{label}: write timed out")
            elif not writable:
                self._fail(f"{label}: write timed out")
            self._remaining(deadline, label)
            try:
                count = sock.send(data[offset:])
            except BlockingIOError:
                continue
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"{label}: socket write failed: {error}")
            if count <= 0:
                self._fail(f"{label}: socket write made no progress")
            self._sent_bytes[peer] += count
            offset += count

    def _send_startup(self, peer: str, deadline: float) -> None:
        context = candidate._QueryContext("startup", peer, "", "startup")
        self._frames[peer].begin(context)
        self._pending_by_peer[peer] = context
        self._record("startup_sent", peer=peer)
        self._send_bytes(
            peer,
            candidate._SOCKET_HELPERS.startup(),
            deadline,
            f"{peer} startup",
            pending_context=context,
        )
        context.sent = True
        self._record("startup_fully_sent", peer=peer)

    def _query_packet(self, sql: str, operation: str) -> bytes:
        if not isinstance(sql, str) or "\0" in sql:
            self._fail(f"{operation}: SQL must be a NUL-free string")
        encoded = sql.encode("utf-8")
        if not encoded or len(encoded) > MAX_QUERY_SQL_BYTES:
            self._fail(f"{operation}: SQL size outside 1..{MAX_QUERY_SQL_BYTES} bytes")
        return _QUERY_FRAME + struct.pack("!I", len(encoded) + 5) + encoded + b"\0"

    def _send_query(self, spec: deadlock_events.DispatchSpec) -> candidate._QueryContext:
        progress = self.validator.progress
        if progress.next_dispatch_operation != spec.operation:
            self._fail(
                f"{spec.operation}: dispatch is not authorized by the accepted v2 event sequence"
            )
        expected = deadlock_events.EXPECTED_DISPATCHES[len(self._sent_operations)]
        if spec != expected:
            self._fail(f"fixed deadlock Query order drifted at {len(self._sent_operations) + 1}")
        if spec.operation in self._sent_operations:
            self._fail(f"{spec.operation}: duplicate Query dispatch")
        peer = spec.peer.name
        if peer not in self.sockets:
            self._fail(f"{spec.operation}: Query has no physical SQL peer")
        if spec.operation == "B3":
            self._check_no_peer_input("A3 BLOCKED before B3 dispatch")
        if peer in self._pending_by_peer:
            self._fail(f"{peer}: a second Query was attempted before its prior response completed")
        if any(item.peer == peer for item in self._pending_captures.values()):
            self._fail(f"{peer}: a second Query was attempted before its prior response was event-authorized")
        sql = _SQL_BY_OPERATION[spec.operation]
        context = candidate._QueryContext(spec.operation, peer, sql, "deadlock")
        self._frames[peer].begin(context)
        self._pending_by_peer[peer] = context
        deadline = self._deadline(self.query_timeout, f"{spec.operation} Query")
        self._query_contexts[spec.operation] = context
        self._query_deadlines[spec.operation] = deadline
        self._send_bytes(
            peer,
            self._query_packet(sql, spec.operation),
            deadline,
            f"{spec.operation} Query",
            pending_context=context,
        )
        context.sent = True
        self._sent_operations.add(spec.operation)
        if spec.operation == "B3":
            self._b3_sent = True
        self._record(
            "query_sent",
            peer=peer,
            operation=spec.operation,
            details={"ordinal": spec.ordinal, "sql": sql},
        )
        return context

    def _decode_event_operation(self, event: deadlock_events.Event) -> str | None:
        try:
            return _operation_for_event(event)
        except DeadlockCandidateError as error:
            self._fail(str(error))

    def _accept_event(self, event: deadlock_events.Event) -> None:
        operation = self._decode_event_operation(event)
        self._record(
            "event_received",
            peer=event.actor_peer.name if event.actor_peer != deadlock_events.Peer.NONE else None,
            operation=operation,
            event_sequence=event.sequence,
            details={"event": event},
        )
        if operation is not None and operation not in self._sent_operations:
            self._fail(f"{event.kind.name}: owner reported {operation} before its Query was sent")
        try:
            progress = self.validator.accept(event)
        except deadlock_events.EventError as error:
            self._fail(f"invalid v2 owner event: {error}")
        self.event_records.append(event)
        if event.kind == deadlock_events.Kind.QUERY_DISPATCH:
            assert operation is not None
            self._dispatch_sequences[operation] = event.sequence
        elif event.kind == deadlock_events.Kind.REPLY_READY:
            assert operation is not None
            self._reply_ready[operation] = event
        self._record(
            "event_accepted",
            peer=event.actor_peer.name if event.actor_peer != deadlock_events.Peer.NONE else None,
            operation=operation,
            event_sequence=event.sequence,
            details={
                "kind": event.kind.name,
                "next_dispatch_operation": progress.next_dispatch_operation,
                "blocked_operations": progress.blocked_operations,
                "ready_operations": progress.ready_operations,
                "complete": progress.complete,
            },
        )
        if operation is not None:
            self._authorize_pending_capture(operation)

    def _authorize_pending_capture(self, operation: str) -> None:
        pending = self._pending_captures.get(operation)
        dispatch_sequence = self._dispatch_sequences.get(operation)
        ready_event = self._reply_ready.get(operation)
        if pending is None or dispatch_sequence is None or ready_event is None:
            return

        self._check_capture(operation, pending.capture)
        if operation in self.captures:
            self._fail(f"{operation}: duplicate completed response")
        self.captures[operation] = QueryCapture(
            operation=pending.operation,
            peer=pending.peer,
            ordinal=pending.ordinal,
            sql=pending.sql,
            dispatch_event_sequence=dispatch_sequence,
            completion_sequence=pending.completion_sequence,
            capture=pending.capture,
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
        self._validate_reply_against_event(operation)

    def _read_events(self) -> None:
        if self._event_eof:
            return
        try:
            data = self.event_stream.recv(MAX_RECV_BYTES)
        except BlockingIOError:
            return
        except OSError as error:
            self._fail(f"owner event read failed: {error}")
        if not data:
            try:
                self.decoder.finish()
                self.validator.finish()
            except deadlock_events.EventError as error:
                self._fail(f"owner event EOF before a valid RUN_END: {error}")
            self._event_eof = True
            self._received_bytes["events"] += 0
            self._record("event_eof")
            return
        self._received_bytes["events"] += len(data)
        self._record("event_chunk_received", details={"byte_count": len(data)})
        # Feed bounded one-byte slices so an invalid later frame in this same
        # recv cannot hide an earlier valid event from the evidence timeline.
        for offset in range(len(data)):
            try:
                decoded = self.decoder.feed(data[offset : offset + 1])
            except deadlock_events.EventError as error:
                self._fail(f"invalid v2 owner event stream: {error}")
            for event in decoded:
                self._accept_event(event)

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

        message_kinds = protocol.get("message_kinds")
        if expected.error is not None:
            if message_kinds != ["E", "Z"]:
                self._fail(f"{operation}: ErrorResponse must be followed directly by ReadyForQuery")
            error = capture.get("error")
            if not isinstance(error, Mapping):
                self._fail(f"{operation}: expected an ErrorResponse")
            for name, value in expected.error.items():
                if error.get(name) != value:
                    self._fail(f"{operation}: ErrorResponse {name} differs from the fixed contract")
            if capture.get("command") is not None or capture.get("descriptor") != [] or capture.get("rows") != []:
                self._fail(f"{operation}: ErrorResponse contains success fields")
            return

        if capture.get("error") is not None:
            self._fail(f"{operation}: unexpected ErrorResponse")
        if capture.get("command") != expected.command:
            self._fail(
                f"{operation}: command tag {capture.get('command')!r}, expected {expected.command!r}"
            )
        expected_descriptor = [dict(item) for item in expected.descriptor]
        if capture.get("descriptor") != expected_descriptor:
            self._fail(f"{operation}: exact RowDescription differs from the fixed int4 descriptor")
        expected_rows = [list(row) for row in expected.rows]
        if capture.get("rows") != expected_rows:
            self._fail(f"{operation}: rows {capture.get('rows')!r}, expected {expected_rows!r}")
        if expected.descriptor:
            expected_kinds = ["T", *(["D"] * len(expected.rows)), "C", "Z"]
        else:
            expected_kinds = ["C", "Z"]
        if message_kinds != expected_kinds:
            self._fail(f"{operation}: backend frame sequence differs from {expected_kinds!r}")

    def _validate_reply_against_event(self, operation: str) -> None:
        ready_event = self._reply_ready.get(operation)
        query_capture = self.captures.get(operation)
        if ready_event is None or query_capture is None:
            return
        capture = query_capture.capture
        error = capture.get("error")
        if isinstance(error, Mapping):
            backend_class = deadlock_events.BackendClass.ERROR
            sqlstate = error.get("sqlstate")
        elif capture.get("descriptor"):
            backend_class = deadlock_events.BackendClass.ROW_DESCRIPTION
            sqlstate = None
        else:
            backend_class = deadlock_events.BackendClass.COMMAND_COMPLETE
            sqlstate = None
        ready_status = capture["protocol"]["ready_status"]  # type: ignore[index]
        if (
            ready_event.backend_class != backend_class
            or ready_event.sqlstate != sqlstate
            or ready_event.value != int(_READY_VALUE[ready_status])
        ):
            self._fail(f"{operation}: SQL response differs from its REPLY_READY owner event")

    def _read_peer(self, peer: str) -> None:
        try:
            data = self.sockets[peer].recv(MAX_RECV_BYTES)
        except BlockingIOError:
            return
        except OSError as error:
            self._fail(f"{peer}: backend read failed: {error}")
        if not data:
            self._peer_eof.add(peer)
            if peer not in self._terminated:
                self._fail(f"{peer}: backend EOF before Terminate")
            try:
                self._frames[peer].eof()
            except candidate.CandidateError as error:
                self._fail(str(error))
            self._record("peer_eof", peer=peer)
            return

        self._received_bytes[peer] += len(data)
        pending = self._pending_by_peer.get(peer)
        if pending is None:
            self._fail(f"{peer}: unsolicited backend bytes: {data[:32].hex()}")
        if not pending.sent:
            self._fail(
                f"{pending.operation}: backend bytes arrived before its request was fully sent"
            )
        if pending.operation in {"A3", "B3"} and not self._b3_sent:
            self._fail(f"{pending.operation}: reply bytes arrived before B3 was sent")
        try:
            completed = self._frames[peer].feed(data)
        except candidate.CandidateError as error:
            self._fail(str(error))
        if completed is None:
            return
        context = completed.context
        if context.kind == "startup":
            self._pending_by_peer.pop(peer, None)
            self._record("startup_ready", peer=peer)
            return
        capture = completed.capture
        if capture is None:
            self._fail(f"{context.operation}: response has no parsed capture")
        completion_sequence = self._record(
            "query_result",
            peer=peer,
            operation=context.operation,
            event_sequence=self._dispatch_sequences.get(context.operation),
            details={"capture": capture},
        )
        if context.operation in self.captures or context.operation in self._pending_captures:
            self._fail(f"{context.operation}: duplicate completed response")
        if any(item.peer == peer for item in self._pending_captures.values()):
            self._fail(f"{peer}: response capture limit exceeded for one physical peer")
        if len(self._pending_captures) >= MAX_PENDING_QUERY_CAPTURES:
            self._fail(
                f"completed responses exceeded the {MAX_PENDING_QUERY_CAPTURES}-capture event wait bound"
            )
        spec = _DISPATCH_BY_OPERATION[context.operation]
        self._pending_captures[context.operation] = _PendingQueryCapture(
            operation=context.operation,
            peer=peer,
            ordinal=spec.ordinal,
            sql=context.sql,
            completion_sequence=completion_sequence,
            capture=capture,
        )
        self._pending_by_peer.pop(peer, None)
        self._authorize_pending_capture(context.operation)

    def _poll(self, deadline: float, context: str) -> None:
        remaining = self._remaining(deadline, context)
        readers = ([] if self._event_eof else [self.event_stream]) + [
            sock for peer, sock in self.sockets.items() if peer not in self._peer_eof
        ]
        if not readers:
            self._fail(f"{context}: no open streams remain before completion")
        try:
            readable, _writable, _exceptional = self.select_fn(readers, [], [], remaining)
        except OSError as error:
            self._fail(f"{context}: read poll failed: {error}")
        if not readable:
            self._fail(f"{context}: timed out")
        # Process the single ordered owner stream first. Cross-socket receive
        # order is intentionally never used as owner event chronology.
        if self.event_stream in readable:
            self._read_events()
        for peer, sock in self.sockets.items():
            if sock in readable:
                self._read_peer(peer)

    def _wait_until(self, predicate: Callable[[], bool], deadline: float, context: str) -> None:
        while not predicate():
            self._poll(deadline, context)

    def _await_startup(self) -> None:
        deadline = self._deadline(self.startup_timeout, "A and B startup responses")
        self._wait_until(
            lambda: all(self._pending_by_peer.get(peer) is None for peer in ("A", "B")),
            deadline,
            "A and B startup responses",
        )

    def _await_dispatch_event(self, operation: str) -> None:
        deadline = self._query_deadlines[operation]
        self._wait_until(
            lambda: operation in self._dispatch_sequences,
            deadline,
            f"{operation} QUERY_DISPATCH event",
        )

    def _await_regular_query(self, operation: str) -> None:
        deadline = self._query_deadlines[operation]
        self._wait_until(
            lambda: operation in self.captures and operation in self._reply_ready,
            deadline,
            f"{operation} response and REPLY_READY event",
        )

    def _check_no_peer_input(self, context: str) -> None:
        try:
            readable, _writable, _exceptional = self.select_fn(list(self.sockets.values()), [], [], 0)
        except OSError as error:
            self._fail(f"{context}: immediate peer poll failed: {error}")
        if readable:
            for peer, sock in self.sockets.items():
                if sock in readable:
                    self._read_peer(peer)

    def _await_a3_blocked(self) -> None:
        deadline = self._query_deadlines["A3"]
        self._wait_until(
            lambda: any(
                event.kind == deadlock_events.Kind.BLOCKED
                and event.actor_peer == deadlock_events.Peer.A
                and event.actor_query_ordinal == 3
                for event in self.event_records
            ),
            deadline,
            "A3 BLOCKED event",
        )
        if self.validator.progress.next_dispatch_operation != "B3":
            self._fail("A3 BLOCKED did not authorize exactly the next B3 dispatch")
        self._check_no_peer_input("A3 blocked before B3")

    def _await_deadlock_pair(self) -> None:
        deadline = min(self._query_deadlines["A3"], self._query_deadlines["B3"])
        self._wait_until(
            lambda: (
                "A3" in self.captures
                and "B3" in self.captures
                and "A3" in self._reply_ready
                and "B3" in self._reply_ready
                and self.validator.progress.next_dispatch_operation == "B4"
            ),
            deadline,
            "both deadlock UPDATE responses and owner events",
        )

    def _send_terminates(self) -> None:
        deadline = self._deadline(self.shutdown_timeout, "A and B Terminate packets")
        if self._pending_by_peer:
            self._fail("cannot send Terminate while a SQL response is outstanding")
        if self._pending_captures:
            self._fail("cannot send Terminate while a completed response lacks owner-event authorization")
        for peer in ("A", "B"):
            self._send_bytes(peer, _TERMINATE_FRAME, deadline, f"{peer} Terminate")
            self._terminated.add(peer)
            self._record("terminate_sent", peer=peer)

    def _await_shutdown(self) -> None:
        deadline = self._deadline(self.shutdown_timeout, "RUN_END and all three EOFs")
        self._wait_until(
            lambda: self.validator.progress.complete
            and self._event_eof
            and self._peer_eof == {"A", "B"},
            deadline,
            "RUN_END and all three EOFs",
        )
        if len(self.event_records) != deadlock_events.EXPECTED_FRAME_COUNT:
            self._fail(
                f"received {len(self.event_records)} owner records, expected "
                f"{deadlock_events.EXPECTED_FRAME_COUNT}"
            )
        if len(self.captures) != len(deadlock_events.EXPECTED_DISPATCHES):
            self._fail("candidate did not capture all 11 scheduled Query responses")
        if self._pending_captures:
            self._fail("candidate ended with responses that lacked owner-event authorization")
        if self._sent_operations != {
            spec.operation for spec in deadlock_events.EXPECTED_DISPATCHES
        }:
            self._fail("candidate did not send exactly the 11 fixed Query operations")
        if self._sent_bytes["events"] != 0:
            self._fail("deadlock v2 event stream must not receive reverse control bytes")

    def run(self) -> DeadlockCandidateRun:
        if self._started:
            raise RuntimeError("DeadlockCandidateDriver instances can run only once")
        self._started = True
        result: DeadlockCandidateRun | None = None
        failure: BaseException | None = None
        try:
            self._prepare_sockets()
            startup_deadline = self._deadline(self.startup_timeout, "A and B startup")
            self._send_startup("A", startup_deadline)
            self._send_startup("B", startup_deadline)
            self._await_startup()

            for spec in deadlock_events.EXPECTED_DISPATCHES:
                context = self._send_query(spec)
                self._await_dispatch_event(spec.operation)
                if spec.operation == "A3":
                    self._await_a3_blocked()
                elif spec.operation == "B3":
                    self._await_deadlock_pair()
                else:
                    self._await_regular_query(spec.operation)
                if context.operation == "B7":
                    self._record("candidate_outcome_verified", operation="B7")

            self._send_terminates()
            self._await_shutdown()
            self.validator.finish()
            end_event = self.event_records[-1] if self.event_records else None
            if end_event is None or end_event.kind != deadlock_events.Kind.RUN_END:
                self._fail("validated event stream has no terminal RUN_END record")
            certified_end = end_event.final_certified_end
            ordered_captures = tuple(
                self.captures[spec.operation] for spec in deadlock_events.EXPECTED_DISPATCHES
            )
            result = DeadlockCandidateRun(
                victim="B",
                survivor="A",
                final_rows=(("1", "11"), ("2", "111")),
                certified_end=certified_end,
                captures=ordered_captures,
                events=tuple(self.event_records),
                timeline=tuple(self.timeline),
                received_bytes=dict(self._received_bytes),
                sent_bytes=dict(self._sent_bytes),
            )
        except DeadlockCandidateError as error:
            failure = error
        except (deadlock_events.EventError, candidate.CandidateError, OSError) as error:
            failure = DeadlockCandidateError(f"deadlock candidate stream failed: {error}", self.timeline)
        except BaseException as error:
            failure = error

        restore_errors = self._restore_sockets()
        if failure is not None:
            if restore_errors:
                partial_timeline = getattr(failure, "timeline", self.timeline)
                raise DeadlockCandidateError(
                    f"{failure}; cleanup: {'; '.join(restore_errors)}", partial_timeline
                ) from failure
            raise failure
        if restore_errors:
            self._fail("; ".join(restore_errors))
        if result is None:
            self._fail("candidate controller returned without a result or failure")
        return result


def run_deadlock_candidate(
    session_a: socket.socket,
    session_b: socket.socket,
    event_stream: socket.socket,
    **options: object,
) -> DeadlockCandidateRun:
    """Drive and validate one fixed deadlock run over caller-owned sockets."""

    return DeadlockCandidateDriver(session_a, session_b, event_stream, **options).run()


__all__ = [
    "DeadlockCandidateDriver",
    "DeadlockCandidateError",
    "DeadlockCandidateRun",
    "QueryCapture",
    "run_deadlock_candidate",
]
