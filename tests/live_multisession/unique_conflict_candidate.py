"""Bounded controller for one fixed unique-int4 wait outcome.

The caller supplies already-connected private AF_UNIX streams A, B, and the
owner-event stream. This module does not launch a server or create the seeded
database. Commit and rollback outcomes use separate fresh invocations.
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
import unique_conflict_events as events  # noqa: E402


STARTUP_TIMEOUT_SECONDS = 10.0
QUERY_TIMEOUT_SECONDS = 20.0
RUN_TIMEOUT_SECONDS = 120.0
SHUTDOWN_TIMEOUT_SECONDS = 10.0
MAX_RECV_BYTES = 4096
MAX_QUERY_SQL_BYTES = 4096
MAX_RELEASE_GRANT_BYTES = 1
_QUERY_FRAME = b"Q"
_TERMINATE_FRAME = b"X\x00\x00\x00\x04"
_RELEASE_GRANT = b"R"
_TABLE = "bloodpg_multisession.unique_items"
_FINAL_SELECT = f"SELECT id, value FROM {_TABLE} ORDER BY id"
_EVENT_OPERATIONS = frozenset(spec.operation for spec in events.EXPECTED_DISPATCHES)

ReleaseName = Literal["commit", "rollback"]


class UniqueConflictCandidateError(RuntimeError):
    """The candidate stream, schedule, reply, or completion contract failed."""

    def __init__(self, message: str, timeline: Sequence[candidate.TimelineRecord] = ()) -> None:
        self.timeline = tuple(timeline)
        super().__init__(message)


@dataclass(frozen=True)
class QueryCapture:
    """One fixed Query and its complete raw and parsed backend response."""

    operation: str
    peer: str
    sql: str
    dispatch_event_sequence: int | None
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class _PendingCapture:
    operation: str
    peer: str
    sql: str
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class UniqueConflictCandidateRun:
    """Successful evidence from one fresh commit or rollback socket run."""

    release: ReleaseName
    final_rows: tuple[tuple[str, str], ...]
    captures: tuple[QueryCapture, ...]
    events: tuple[events.Event, ...]
    timeline: tuple[candidate.TimelineRecord, ...]
    received_bytes: Mapping[str, int]
    sent_bytes: Mapping[str, int]


@dataclass(frozen=True)
class _ExpectedReply:
    ready_status: str
    command: str | None = None
    rows: tuple[tuple[str, ...], ...] = ()
    descriptor: tuple[Mapping[str, object], ...] = ()
    error: Mapping[str, str] | None = None


_SQL_PREFIX: Mapping[str, tuple[str, str]] = {
    "A1": ("A", "BEGIN ISOLATION LEVEL READ COMMITTED"),
    "A2": ("A", f"UPDATE {_TABLE} SET value = 99 WHERE id = 1"),
    "B1": ("B", "BEGIN ISOLATION LEVEL READ COMMITTED"),
    "B2": ("B", f"UPDATE {_TABLE} SET value = 99 WHERE id = 2"),
}
_ERROR_23505 = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "23505",
    "message": 'duplicate key value violates unique constraint "unique_items_value_key"',
    "constraint_name": "unique_items_value_key",
}
_ERROR_25P02 = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "25P02",
    "message": "current transaction is aborted, commands ignored until end of transaction block",
}


def _column_descriptor(name: str, attribute_number: int) -> Mapping[str, object]:
    return {
        "name": name,
        "table_oid": events.EXPECTED_RELATION_OID,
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


def _expected_replies(release: ReleaseName) -> Mapping[str, _ExpectedReply]:
    if release == "commit":
        return {
            "A1": _ExpectedReply("T", command="BEGIN"),
            "A2": _ExpectedReply("T", command="UPDATE 1"),
            "B1": _ExpectedReply("T", command="BEGIN"),
            "A3": _ExpectedReply("I", command="COMMIT"),
            "B2": _ExpectedReply("E", error=_ERROR_23505),
            "B_failed_select": _ExpectedReply("E", error=_ERROR_25P02),
            "B_rollback": _ExpectedReply("I", command="ROLLBACK"),
            "B_final_select": _ExpectedReply(
                "I",
                command="SELECT 2",
                rows=(("1", "99"), ("2", "20")),
                descriptor=_ROWS_DESCRIPTOR,
            ),
        }
    if release == "rollback":
        return {
            "A1": _ExpectedReply("T", command="BEGIN"),
            "A2": _ExpectedReply("T", command="UPDATE 1"),
            "B1": _ExpectedReply("T", command="BEGIN"),
            "A3": _ExpectedReply("I", command="ROLLBACK"),
            "B2": _ExpectedReply("T", command="UPDATE 1"),
            "B_commit": _ExpectedReply("I", command="COMMIT"),
            "B_final_select": _ExpectedReply(
                "I",
                command="SELECT 2",
                rows=(("1", "10"), ("2", "99")),
                descriptor=_ROWS_DESCRIPTOR,
            ),
        }
    raise ValueError("release must be 'commit' or 'rollback'")


def _query_plan(release: ReleaseName) -> tuple[tuple[str, str, str], ...]:
    release_sql = "COMMIT" if release == "commit" else "ROLLBACK"
    plan: list[tuple[str, str, str]] = [
        ("A1", *_SQL_PREFIX["A1"]),
        ("A2", *_SQL_PREFIX["A2"]),
        ("B1", *_SQL_PREFIX["B1"]),
        ("B2", *_SQL_PREFIX["B2"]),
        ("A3", "A", release_sql),
    ]
    if release == "commit":
        plan.extend(
            (
                ("B_failed_select", "B", _FINAL_SELECT),
                ("B_rollback", "B", "ROLLBACK"),
            )
        )
    else:
        plan.append(("B_commit", "B", "COMMIT"))
    plan.append(("B_final_select", "B", _FINAL_SELECT))
    return tuple(plan)


def _query_packet(sql: str, operation: str) -> bytes:
    if not isinstance(sql, str) or "\0" in sql:
        raise ValueError(f"{operation}: SQL must be a NUL-free string")
    encoded = sql.encode("utf-8")
    if not encoded or len(encoded) > MAX_QUERY_SQL_BYTES:
        raise ValueError(f"{operation}: SQL size outside 1..{MAX_QUERY_SQL_BYTES} bytes")
    return _QUERY_FRAME + struct.pack("!I", len(encoded) + 5) + encoded + b"\0"


class UniqueConflictCandidateDriver:
    """Drive one exact release outcome over caller-owned A, B, and event sockets."""

    def __init__(
        self,
        session_a: socket.socket,
        session_b: socket.socket,
        event_stream: socket.socket,
        *,
        release: ReleaseName,
        startup_timeout: float = STARTUP_TIMEOUT_SECONDS,
        query_timeout: float = QUERY_TIMEOUT_SECONDS,
        run_timeout: float = RUN_TIMEOUT_SECONDS,
        shutdown_timeout: float = SHUTDOWN_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        select_fn: Callable[..., tuple[list[socket.socket], list[socket.socket], list[socket.socket]]] = select.select,
        send_fn: Callable[[socket.socket, bytes], int] | None = None,
    ) -> None:
        sockets = (session_a, session_b, event_stream)
        if any(not isinstance(sock, socket.socket) for sock in sockets):
            raise TypeError("session_a, session_b, and event_stream must be sockets")
        if len({id(sock) for sock in sockets}) != 3:
            raise ValueError("A, B, and event_stream must be three distinct sockets")
        for name, sock in zip(("A", "B", "events"), sockets, strict=True):
            if sock.family != socket.AF_UNIX or sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM:
                raise ValueError(f"{name} must be a connected AF_UNIX SOCK_STREAM socket")
            try:
                sock.getpeername()
            except OSError as error:
                raise ValueError(f"{name} must already be connected") from error
        if release not in ("commit", "rollback"):
            raise ValueError("release must be 'commit' or 'rollback'")

        self.sockets = {"A": session_a, "B": session_b}
        self.event_stream = event_stream
        self.release: ReleaseName = release
        self.expected = _expected_replies(release)
        self.plan = _query_plan(release)
        self.startup_timeout = self._positive_timeout(startup_timeout, "startup timeout")
        self.query_timeout = self._positive_timeout(query_timeout, "query timeout")
        self.run_timeout = self._positive_timeout(run_timeout, "run timeout")
        self.shutdown_timeout = self._positive_timeout(shutdown_timeout, "shutdown timeout")
        if not callable(clock) or not callable(select_fn):
            raise ValueError("clock and select_fn must be callable")
        if send_fn is not None and not callable(send_fn):
            raise ValueError("send_fn must be callable")
        self.clock = clock
        self.select_fn = select_fn
        self.send_fn = send_fn if send_fn is not None else self._default_send

        self.validator = events.EventValidator()
        self.decoder = events.EventDecoder()
        self.timeline: list[candidate.TimelineRecord] = []
        self.event_records: list[events.Event] = []
        self.captures: dict[str, QueryCapture] = {}
        self._pending_captures: dict[str, _PendingCapture] = {}
        self._dispatch_sequences: dict[str, int] = {}
        self._reply_ready: dict[str, events.Event] = {}
        self._event_dispatches: list[str] = []
        self._scheduled_sent: list[str] = []
        self._pending_by_peer: dict[str, candidate._QueryContext] = {}
        self._frames = {peer: candidate._BackendFrames(peer) for peer in ("A", "B")}
        self._query_deadlines: dict[str, float] = {}
        self._terminated: set[str] = set()
        self._peer_eof: set[str] = set()
        self._event_eof = False
        self._blocked_seen = False
        self._grant_sent = False
        self._event_frame_bytes_consumed = 0
        self._raw_event_buffer = bytearray()
        self._received_bytes = {"A": 0, "B": 0, "events": 0}
        self._sent_bytes = {"A": 0, "B": 0, "events": 0}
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

    @staticmethod
    def _default_send(sock: socket.socket, data: bytes) -> int:
        return sock.send(data)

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
        raise UniqueConflictCandidateError(message, self.timeline)

    def _prepare_sockets(self) -> None:
        for sock in (*self.sockets.values(), self.event_stream):
            self._original_timeouts[sock] = sock.gettimeout()
            sock.setblocking(False)

    def _restore_sockets(self) -> tuple[str, ...]:
        failures: list[str] = []
        for sock, timeout in self._original_timeouts.items():
            try:
                sock.settimeout(timeout)
            except OSError as error:
                failures.append(f"socket timeout restore failed: {error}")
        return tuple(failures)

    def _readers(self) -> list[socket.socket]:
        readers = [self.event_stream] if not self._event_eof else []
        readers.extend(self.sockets[peer] for peer in ("A", "B") if peer not in self._peer_eof)
        return readers

    def _process_readable(self, readable: Sequence[socket.socket]) -> None:
        # Drain the single event stream first; SQL completion order remains an
        # independent observation and never changes event chronology.
        if self.event_stream in readable:
            self._read_events()
        for peer in ("A", "B"):
            sock = self.sockets[peer]
            if sock in readable:
                self._read_peer(peer)

    def _wait_ready(
        self,
        readers: Sequence[socket.socket],
        writers: Sequence[socket.socket],
        deadline: float,
        context: str,
    ) -> tuple[tuple[socket.socket, ...], tuple[socket.socket, ...]]:
        while True:
            remaining = self._remaining(deadline, context)
            if not readers and not writers:
                self._fail(f"{context}: no open streams remain before completion")
            try:
                readable, writable, _exceptional = self.select_fn(
                    list(readers), list(writers), [], remaining
                )
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"{context}: poll failed: {error}")
            if not readable and not writable:
                self._fail(f"{context}: timed out")
            return tuple(readable), tuple(writable)

    def _poll(self, deadline: float, context: str) -> None:
        readable, _writable = self._wait_ready(self._readers(), (), deadline, context)
        self._process_readable(readable)

    def _readable_now(self, readers: Sequence[socket.socket], context: str) -> tuple[socket.socket, ...]:
        while True:
            try:
                readable, _writable, _exceptional = self.select_fn(list(readers), [], [], 0)
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"{context}: immediate poll failed: {error}")
            return tuple(readable)

    def _check_pregrant_input_now(self, context: str) -> None:
        if not self._blocked_seen or self._grant_sent:
            self._fail(f"{context}: no validated ungranted BLOCKED release")
        readers = self._readers()
        while True:
            readable = self._readable_now(readers, context)
            if not readable:
                break
            self._process_readable(readable)
        self._reject_unconsumed_pregrant_event_bytes(context)

    def _reject_unconsumed_pregrant_event_bytes(self, context: str) -> None:
        if not self._blocked_seen or self._grant_sent:
            return
        unconsumed = self._received_bytes["events"] - self._event_frame_bytes_consumed
        if unconsumed < 0:
            self._fail("event frame accounting consumed more bytes than the owner sent")
        if unconsumed:
            self._fail(
                f"{context}: event stream has {unconsumed} unconsumed bytes after BLOCKED "
                "and before reverse release grant R"
            )

    def _send_bytes(
        self,
        peer: str,
        data: bytes,
        deadline: float,
        context: str,
        *,
        query: candidate._QueryContext | None = None,
        release: bool = False,
        startup: bool = False,
        grant: bool = False,
    ) -> None:
        if peer == "events":
            if data != _RELEASE_GRANT or not grant or query is not None or release or startup:
                self._fail("event stream supports only the one-byte reverse release grant R")
            if self._sent_bytes["events"] + len(data) > MAX_RELEASE_GRANT_BYTES:
                self._fail("reverse release-grant byte budget is exhausted")
            sock = self.event_stream
        else:
            if peer not in self.sockets:
                self._fail(f"unknown candidate output stream {peer!r}")
            sock = self.sockets[peer]

        offset = 0
        while offset < len(data):
            readers = self._readers()
            readable, writable = self._wait_ready(readers, (sock,), deadline, context)
            self._process_readable(readable)
            if sock not in writable:
                continue
            if release or grant:
                # This zero-time check runs after readiness handling and before
                # every raw write, including retries after short writes/EAGAIN.
                self._check_pregrant_input_now(f"{context} pre-grant barrier")
            if deadline - self.clock() <= 0:
                self._fail(f"{context}: deadline expired before write")
            try:
                sent = self.send_fn(sock, data[offset:])
            except (BlockingIOError, InterruptedError):
                self._record(
                    "write_retry",
                    peer=peer,
                    operation=query.operation if query is not None else None,
                    details={"offset": offset},
                )
                continue
            except OSError as error:
                self._fail(f"{peer}: write failed while sending {context}: {error}")
            if sent <= 0 or sent > len(data) - offset:
                self._fail(f"{peer}: write made invalid progress while sending {context}: {sent}")
            offset += sent
            self._sent_bytes[peer] += sent
            limit = MAX_RELEASE_GRANT_BYTES if peer == "events" else candidate.MAX_PEER_STREAM_BYTES
            if self._sent_bytes[peer] > limit:
                self._fail(f"{peer}: stream exceeded {limit} sent bytes")
            self._record(
                "write_progress",
                peer=peer,
                operation=query.operation if query is not None else None,
                details={"count": sent, "offset": offset, "packet_bytes": len(data)},
            )

        if query is not None:
            query.sent = True
            self._record(
                "query_sent",
                peer=query.peer,
                operation=query.operation,
                details={"sql": query.sql, "packet_bytes": len(data)},
            )
        elif startup:
            pending = self._pending_by_peer.get(peer)
            if pending is None or pending.kind != "startup":
                self._fail(f"{peer}: startup context disappeared before packet completion")
            pending.sent = True
            self._record("startup_fully_sent", peer=peer)
        elif data == _TERMINATE_FRAME:
            self._terminated.add(peer)
            self._record("terminate_sent", peer=peer)
        elif grant:
            self._grant_sent = True
            self._record("release_grant_sent", peer="events", operation="A3", details={"byte": "52"})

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
            startup=True,
        )

    def _await_startup(self, deadline: float) -> None:
        self._wait_until(
            lambda: all(peer not in self._pending_by_peer for peer in ("A", "B")),
            deadline,
            "A and B startup responses",
        )

    def _event_operation(self, event: events.Event) -> str | None:
        if event.actor_peer == events.Peer.NONE:
            return None
        for spec in events.EXPECTED_DISPATCHES:
            if (event.actor_peer, event.actor_query_ordinal) == (spec.peer, spec.ordinal):
                return spec.operation
        self._fail(f"{event.kind.name}: actor identity does not map to the five-query plan")
        raise AssertionError("unreachable")

    def _accept_event(self, event: events.Event) -> None:
        operation = self._event_operation(event)
        if self._blocked_seen and not self._grant_sent:
            self._fail(
                f"{event.kind.name}: owner event arrived after BLOCKED and before reverse grant R"
            )
        if operation is not None and operation not in self._scheduled_sent:
            self._fail(f"{event.kind.name}: owner reported {operation} before its Query was fully sent")
        if event.kind == events.Kind.QUERY_DISPATCH:
            if len(self._event_dispatches) >= len(self._scheduled_sent):
                self._fail(f"QUERY_DISPATCH for {operation} arrived before its full Query packet was sent")
            expected = events.EXPECTED_DISPATCHES[len(self._event_dispatches)]
            if operation != expected.operation or self._scheduled_sent[len(self._event_dispatches)] != operation:
                self._fail(f"QUERY_DISPATCH order drifted at {len(self._event_dispatches) + 1}")

        try:
            progress = self.validator.accept(event)
        except events.EventError as error:
            # EventError is terminal. Do not retain or consult any prior
            # ValidationProgress object as a release or completion gate.
            self._fail(f"invalid unique-conflict owner event: {error}")
        self.event_records.append(event)
        if event.kind == events.Kind.QUERY_DISPATCH:
            assert operation is not None
            self._event_dispatches.append(operation)
            self._dispatch_sequences[operation] = event.sequence
        elif event.kind == events.Kind.REPLY_READY:
            assert operation is not None
            self._reply_ready[operation] = event
        elif event.kind == events.Kind.BLOCKED:
            self._blocked_seen = True
        self._record(
            "event_accepted",
            peer=event.actor_peer.name if event.actor_peer != events.Peer.NONE else None,
            operation=operation,
            event_sequence=event.sequence,
            details={
                "event": event,
                "next_dispatch_operation": progress.next_dispatch_operation,
                "release_allowed": progress.release_allowed,
                "ready_operations": progress.ready_operations,
                "complete": progress.complete,
            },
        )
        if operation is not None:
            self._authorize_pending_capture(operation)

    def _read_events(self) -> None:
        if self._event_eof:
            return
        while True:
            try:
                chunk = self.event_stream.recv(MAX_RECV_BYTES)
            except BlockingIOError:
                break
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"owner event read failed: {error}")
            if not chunk:
                try:
                    self.decoder.finish()
                    self.validator.finish()
                except events.EventError as error:
                    self._fail(f"owner event EOF failed decoder/validator finish: {error}")
                self._event_eof = True
                self._record("event_eof")
                break
            self._received_bytes["events"] += len(chunk)
            self._record("event_chunk_received", details={"byte_count": len(chunk)})
            self._raw_event_buffer.extend(chunk)
            try:
                decoded_events = self.decoder.feed(chunk)
                for event in decoded_events:
                    canonical_frame = events.encode_event(event)
                    frame_length = len(canonical_frame)
                    if len(self._raw_event_buffer) < frame_length:
                        self._fail(f"{event.kind.name}: decoder consumed bytes outside the raw event buffer")
                    raw_frame = bytes(self._raw_event_buffer[:frame_length])
                    del self._raw_event_buffer[:frame_length]
                    if raw_frame != canonical_frame:
                        self._fail(f"{event.kind.name}: raw owner event frame does not round-trip canonically")
                    self._event_frame_bytes_consumed += frame_length
                    self._accept_event(event)
                    self._reject_unconsumed_pregrant_event_bytes("event read")
            except events.EventError as error:
                self._fail(f"invalid unique-conflict owner event stream: {error}")
            self._reject_unconsumed_pregrant_event_bytes("event read")

    def _check_capture(self, operation: str, capture: Mapping[str, object]) -> None:
        expected = self.expected[operation]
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
        if expected.error is not None:
            if protocol.get("message_kinds") != ["E", "Z"]:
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
        expected_descriptor = [dict(column) for column in expected.descriptor]
        if capture.get("descriptor") != expected_descriptor:
            self._fail(f"{operation}: exact int4 RowDescription differs from the fixed contract")
        expected_rows = [list(row) for row in expected.rows]
        if capture.get("rows") != expected_rows:
            self._fail(f"{operation}: rows {capture.get('rows')!r}, expected {expected_rows!r}")
        if expected.descriptor:
            expected_kinds = ["T", *("D" for _ in expected.rows), "C", "Z"]
        else:
            expected_kinds = ["C", "Z"]
        if protocol.get("message_kinds") != expected_kinds:
            self._fail(f"{operation}: backend frame sequence differs from {expected_kinds!r}")

    def _authorize_pending_capture(self, operation: str) -> None:
        pending = self._pending_captures.get(operation)
        if pending is None:
            return
        if operation in _EVENT_OPERATIONS:
            if operation not in self._dispatch_sequences or operation not in self._reply_ready:
                return
        self._check_capture(operation, pending.capture)
        dispatch_sequence = self._dispatch_sequences.get(operation)
        ready_event = self._reply_ready.get(operation)
        if operation in _EVENT_OPERATIONS:
            if ready_event is None or dispatch_sequence is None:
                self._fail(f"{operation}: response became authorized without Query and Ready events")
            self._check_response_event(operation, pending.capture, ready_event)
        if operation in self.captures:
            self._fail(f"{operation}: duplicate completed response")
        self.captures[operation] = QueryCapture(
            operation=operation,
            peer=pending.peer,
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
            event_sequence=ready_event.sequence if ready_event is not None else None,
            details={
                "dispatch_event_sequence": dispatch_sequence,
                "reply_ready_event_sequence": ready_event.sequence if ready_event else None,
                "completion_sequence": pending.completion_sequence,
            },
        )

    def _check_response_event(
        self,
        operation: str,
        capture: Mapping[str, object],
        ready_event: events.Event,
    ) -> None:
        error = capture.get("error")
        if isinstance(error, Mapping):
            backend_class = events.BackendClass.ERROR
            sqlstate = error.get("sqlstate")
        else:
            backend_class = events.BackendClass.COMMAND_COMPLETE
            sqlstate = None
        protocol = capture.get("protocol")
        if not isinstance(protocol, Mapping):
            self._fail(f"{operation}: response lacks protocol metadata")
        status_name = protocol.get("ready_status")
        status_value = {
            "I": events.ReadyStatus.IDLE,
            "T": events.ReadyStatus.IN_TRANSACTION,
            "E": events.ReadyStatus.FAILED,
        }.get(status_name)
        if status_value is None:
            self._fail(f"{operation}: response has an unknown ReadyForQuery status")
        if (
            ready_event.backend_class != backend_class
            or ready_event.sqlstate != sqlstate
            or ready_event.value != int(status_value)
        ):
            self._fail(f"{operation}: SQL response differs from its REPLY_READY owner event")

    def _read_peer(self, peer: str) -> None:
        sock = self.sockets[peer]
        while peer not in self._peer_eof:
            try:
                chunk = sock.recv(MAX_RECV_BYTES)
            except BlockingIOError:
                return
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"{peer}: backend read failed: {error}")
            if not chunk:
                try:
                    self._frames[peer].eof()
                except candidate.CandidateError as error:
                    self._fail(str(error))
                if peer not in self._terminated:
                    self._fail(f"{peer}: backend EOF before Terminate")
                self._peer_eof.add(peer)
                self._record("peer_eof", peer=peer)
                return

            self._received_bytes[peer] += len(chunk)
            if self._received_bytes[peer] > candidate.MAX_PEER_STREAM_BYTES:
                self._fail(f"{peer}: stream exceeded its fixed byte budget")
            context = self._pending_by_peer.get(peer)
            if context is None:
                self._fail(f"{peer}: unsolicited backend bytes: {chunk[:32].hex()}")
            if not context.sent:
                self._fail(f"{context.operation}: backend bytes arrived before its request was fully sent")
            if context.operation in ("A3", "B2") and not self._grant_sent:
                self._fail(f"{context.operation}: response bytes arrived before reverse release grant R")
            try:
                completed = self._frames[peer].feed(chunk)
            except candidate.CandidateError as error:
                self._fail(str(error))
            if completed is None:
                continue
            self._pending_by_peer.pop(peer, None)
            if completed.context.kind == "startup":
                self._record("startup_ready", peer=peer)
                continue
            if completed.capture is None:
                self._fail(f"{completed.context.operation}: backend response has no parsed capture")
            operation = completed.context.operation
            completion_sequence = self._record(
                "query_result",
                peer=peer,
                operation=operation,
                event_sequence=self._dispatch_sequences.get(operation),
                details={"capture": completed.capture},
            )
            if operation in self.captures or operation in self._pending_captures:
                self._fail(f"{operation}: duplicate completed response")
            if any(item.peer == peer for item in self._pending_captures.values()):
                self._fail(f"{peer}: response exceeded its one-capture event wait bound")
            if len(self._pending_captures) >= 2:
                self._fail("completed responses exceeded the two-capture event wait bound")
            self._pending_captures[operation] = _PendingCapture(
                operation=operation,
                peer=peer,
                sql=completed.context.sql,
                completion_sequence=completion_sequence,
                capture=completed.capture,
            )
            self._authorize_pending_capture(operation)

    def _wait_until(self, predicate: Callable[[], bool], deadline: float, context: str) -> None:
        while not predicate():
            self._poll(deadline, context)

    def _await_dispatch(self, operation: str) -> None:
        deadline = self._query_deadlines[operation]
        self._wait_until(
            lambda: operation in self._dispatch_sequences,
            deadline,
            f"{operation} QUERY_DISPATCH event",
        )

    def _await_regular(self, operation: str) -> None:
        deadline = self._query_deadlines[operation]
        event_gated = operation in _EVENT_OPERATIONS
        context = f"{operation} response" + (" and REPLY_READY" if event_gated else "")
        self._wait_until(
            lambda: operation in self.captures
            and (not event_gated or operation in self._reply_ready),
            deadline,
            context,
        )

    def _await_blocked(self) -> None:
        deadline = self._query_deadlines["B2"]
        self._wait_until(
            lambda: self.validator.progress.blocked_validated
            and self.validator.progress.release_allowed
            and "B2" in self._dispatch_sequences,
            deadline,
            "validated B2 BLOCKED event",
        )
        # Fetch progress again at the actual gate. No cached progress snapshot
        # survives an EventError or authorizes A3 later.
        try:
            progress = self.validator.progress
        except events.EventError as error:
            self._fail(f"unique-conflict validator failed before A3: {error}")
        if not progress.blocked_validated or not progress.release_allowed:
            self._fail("A3 release is not authorized by the current validated BLOCKED prefix")
        if "B2" in self.captures:
            self._fail("B2 waiter response completed before A3 and reverse grant R")
        self._check_pregrant_input_now("after validated B2 BLOCKED")

    def _send_query(self, operation: str, peer: str, sql: str, *, release: bool = False) -> None:
        event_operation = operation in _EVENT_OPERATIONS
        if event_operation:
            try:
                progress = self.validator.progress
            except events.EventError as error:
                self._fail(f"{operation}: validator cannot authorize Query after EventError: {error}")
            if progress.next_dispatch_operation != operation:
                self._fail(f"{operation}: Query is not authorized by the current event sequence")
        if release:
            try:
                progress = self.validator.progress
            except events.EventError as error:
                self._fail(f"A3: validator cannot authorize release after EventError: {error}")
            if operation != "A3" or not progress.release_allowed:
                self._fail("A3: no fully validated B2 BLOCKED event authorizes holder release")
        if peer in self._pending_by_peer:
            self._fail(f"{peer}: second Query attempted before prior response completed")
        if any(pending.peer == peer for pending in self._pending_captures.values()):
            self._fail(f"{peer}: second Query attempted before prior response was event-authorized")

        context = candidate._QueryContext(operation, peer, sql, "unique-conflict")
        try:
            self._frames[peer].begin(context)
        except candidate.CandidateError as error:
            self._fail(str(error))
        self._pending_by_peer[peer] = context
        deadline = self._deadline(self.query_timeout, f"{operation} Query")
        self._query_deadlines[operation] = deadline
        self._send_bytes(
            peer,
            _query_packet(sql, operation),
            deadline,
            f"{operation} Query",
            query=context,
            release=release,
        )
        if event_operation:
            self._scheduled_sent.append(operation)
        if release:
            # A3's dispatch, publication, terminal and replies remain withheld
            # until R. Drain both SQL peers and events after the final Query
            # byte, then repeat the same guard before each raw R write attempt.
            self._check_pregrant_input_now("A3 fully sent before reverse grant R")
            self._send_bytes(
                "events",
                _RELEASE_GRANT,
                deadline,
                "reverse release grant R for A3",
                grant=True,
            )

    def _await_release_pair(self) -> None:
        deadline = min(self._query_deadlines["A3"], self._query_deadlines["B2"])
        self._wait_until(
            lambda: (
                "A3" in self.captures
                and "B2" in self.captures
                and "A3" in self._reply_ready
                and "B2" in self._reply_ready
                and self.validator.progress.complete
            ),
            deadline,
            "A3 and B2 responses and complete owner event trace",
        )

    def _send_terminates(self) -> None:
        if self._pending_by_peer:
            self._fail("cannot send Terminate while a SQL response is outstanding")
        if self._pending_captures:
            self._fail("cannot send Terminate while a response lacks event authorization")
        deadline = self._deadline(self.shutdown_timeout, "A and B Terminate packets")
        for peer in ("A", "B"):
            self._send_bytes(peer, _TERMINATE_FRAME, deadline, f"{peer} Terminate")

    def _await_shutdown(self) -> None:
        deadline = self._deadline(self.shutdown_timeout, "RUN_END, event EOF, and both peer EOFs")
        self._wait_until(
            lambda: self._event_eof and self._peer_eof == {"A", "B"},
            deadline,
            "RUN_END, event EOF, and both peer EOFs",
        )
        try:
            progress = self.validator.progress
        except events.EventError as error:
            self._fail(f"validator failed after event EOF: {error}")
        if not progress.complete or progress.outcome != (
            events.ReleaseOutcome.COMMITTED if self.release == "commit" else events.ReleaseOutcome.ABORTED
        ):
            self._fail("validated event outcome differs from the requested fresh release run")
        if len(self.event_records) != (
            events.EXPECTED_COMMIT_RECORDS if self.release == "commit" else events.EXPECTED_ABORT_RECORDS
        ):
            self._fail("candidate received the wrong number of validated owner events")
        if not self._grant_sent or self._sent_bytes["events"] != 1:
            self._fail("candidate did not send exactly one reverse release grant R")
        if self._scheduled_sent != [spec.operation for spec in events.EXPECTED_DISPATCHES]:
            self._fail("candidate did not send exactly the five scheduled Query operations")
        expected_operations = [operation for operation, _peer, _sql in self.plan]
        if set(self.captures) != set(expected_operations) or len(self.captures) != len(expected_operations):
            self._fail("candidate did not capture every fixed SQL response")
        if self._pending_by_peer or self._pending_captures:
            self._fail("candidate ended with an outstanding SQL or event-authority capture")

    def run(self) -> UniqueConflictCandidateRun:
        if self._started:
            raise RuntimeError("UniqueConflictCandidateDriver instances can run only once")
        self._started = True
        result: UniqueConflictCandidateRun | None = None
        failure: BaseException | None = None
        try:
            self._prepare_sockets()
            startup_deadline = self._deadline(self.startup_timeout, "A and B startup")
            self._send_startup("A", startup_deadline)
            self._send_startup("B", startup_deadline)
            self._await_startup(startup_deadline)

            for operation, peer, sql in self.plan[:4]:
                self._send_query(operation, peer, sql)
                self._await_dispatch(operation)
                if operation == "B2":
                    self._await_blocked()
                else:
                    self._await_regular(operation)

            operation, peer, sql = self.plan[4]
            self._send_query(operation, peer, sql, release=True)
            self._await_release_pair()

            for operation, peer, sql in self.plan[5:]:
                self._send_query(operation, peer, sql)
                self._await_regular(operation)

            self._send_terminates()
            self._await_shutdown()
            final_capture = self.captures["B_final_select"].capture
            final_rows = tuple(tuple(row) for row in final_capture["rows"])  # type: ignore[index]
            result = UniqueConflictCandidateRun(
                release=self.release,
                final_rows=final_rows,  # type: ignore[arg-type]
                captures=tuple(self.captures[operation] for operation, _peer, _sql in self.plan),
                events=tuple(self.event_records),
                timeline=tuple(self.timeline),
                received_bytes=dict(self._received_bytes),
                sent_bytes=dict(self._sent_bytes),
            )
        except UniqueConflictCandidateError as error:
            failure = error
        except (events.EventError, candidate.CandidateError, OSError, ValueError) as error:
            failure = UniqueConflictCandidateError(
                f"unique-conflict candidate stream failed: {error}", self.timeline
            )
        except BaseException as error:
            failure = error

        restore_errors = self._restore_sockets()
        if failure is not None:
            if restore_errors:
                partial_timeline = getattr(failure, "timeline", self.timeline)
                raise UniqueConflictCandidateError(
                    f"{failure}; cleanup: {'; '.join(restore_errors)}", partial_timeline
                ) from failure
            raise failure
        if restore_errors:
            self._fail("; ".join(restore_errors))
        if result is None:
            self._fail("candidate controller returned without a result or failure")
        return result


def run_unique_conflict_candidate(
    session_a: socket.socket,
    session_b: socket.socket,
    event_stream: socket.socket,
    *,
    release: ReleaseName,
    **options: object,
) -> UniqueConflictCandidateRun:
    """Drive one fresh commit or rollback outcome over caller-owned sockets."""

    return UniqueConflictCandidateDriver(
        session_a,
        session_b,
        event_stream,
        release=release,
        **options,
    ).run()


__all__ = [
    "QueryCapture",
    "ReleaseName",
    "UniqueConflictCandidateDriver",
    "UniqueConflictCandidateError",
    "UniqueConflictCandidateRun",
    "run_unique_conflict_candidate",
]
