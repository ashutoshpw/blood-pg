"""Bounded controller core for the five live BloodPG multi-session schedules.

This module accepts three already-connected private Unix streams. It does not
launch a Blood process, create a database root, start PostgreSQL, or claim live
evidence merely by running its offline controls.
"""

from __future__ import annotations

from dataclasses import dataclass
import importlib.machinery
import importlib.util
import math
from pathlib import Path
import select
import socket
import struct
import sys
import time
from types import ModuleType
from typing import Any, Callable, Mapping, Sequence


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
_INT4_SOCKET_CHECK = ROOT / "tests" / "int4" / "linux_socket_check.py"

if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import events  # noqa: E402
import reference_trace  # noqa: E402


def _load_module(name: str, path: Path) -> ModuleType:
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    if spec is None:
        raise RuntimeError(f"cannot load repository-local helper {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    loader.exec_module(module)
    return module


_COMPARATOR_CONTRACT = reference_trace._load_comparator_contract()
_COMPARATOR = sys.modules[reference_trace._COMPARATOR_MODULE_NAME]
_REFERENCE_HARNESS = reference_trace._load_reference_harness()
_SOCKET_HELPERS = _load_module("bloodpg_candidate_int4_socket_helpers", _INT4_SOCKET_CHECK)
_ORACLE = _REFERENCE_HARNESS.oracle

STARTUP_TIMEOUT_SECONDS = 10.0
QUERY_TIMEOUT_SECONDS = 20.0
RUN_TIMEOUT_SECONDS = 180.0
SHUTDOWN_TIMEOUT_SECONDS = 10.0
MAX_BACKEND_FRAME_BYTES = 1_048_576
MAX_QUERY_RESPONSE_BYTES = 2 * 1_048_576
MAX_PEER_STREAM_BYTES = 16 * 1_048_576
MAX_QUERY_SQL_BYTES = 4096
MAX_QUERY_FRAMES = 64
MAX_RECV_BYTES = 4096
_QUERY_FRAME = b"Q"
_TERMINATE = b"X\x00\x00\x00\x04"
_RELEASE_GRANT = b"R"

_WAIT_OPERATION_PAIRS = (
    ("rc_commit_recheck.b_recheck", "rc_commit_recheck.a_commit"),
    ("rc_rollback_recheck.b_recheck", "rc_rollback_recheck.a_rollback"),
)
_WAITER_OPERATIONS = frozenset(waiter for waiter, _release in _WAIT_OPERATION_PAIRS)
_RELEASE_TO_WAITER = {release: waiter for waiter, release in _WAIT_OPERATION_PAIRS}
_MAX_RELEASE_GRANT_BYTES = len(_WAIT_OPERATION_PAIRS)


class CandidateError(RuntimeError):
    """The candidate stream, schedule, or cleanup contract failed."""

    def __init__(self, message: str, timeline: Sequence["TimelineRecord"] = ()) -> None:
        self.timeline = tuple(timeline)
        super().__init__(message)


@dataclass(frozen=True)
class TimelineRecord:
    """One controller observation in append-only order."""

    sequence: int
    kind: str
    peer: str | None = None
    operation: str | None = None
    event_sequence: int | None = None
    details: Mapping[str, object] | None = None


@dataclass(frozen=True)
class ResetCapture:
    reset_index: int
    row_id: int
    peer: str
    dispatch_sequence: int
    completion_sequence: int
    capture: Mapping[str, object]


@dataclass(frozen=True)
class CandidateRun:
    """Complete candidate evidence before any process or evidence-directory wrapper."""

    comparison: object
    workload: tuple[object, ...]
    resets: tuple[ResetCapture, ...]
    events: tuple[object, ...]
    timeline: tuple[TimelineRecord, ...]
    received_bytes: Mapping[str, int]
    sent_bytes: Mapping[str, int]


@dataclass
class _QueryContext:
    operation: str
    peer: str
    sql: str
    kind: str
    role: str | None = None
    reset_index: int | None = None
    row_id: int | None = None
    dispatch_sequence: int | None = None
    sent: bool = False


@dataclass(frozen=True)
class _CompletedResponse:
    context: _QueryContext
    capture: Mapping[str, object] | None


class _BackendFrames:
    """Incremental, bounded backend message reader for one private stream."""

    def __init__(self, peer: str) -> None:
        self.peer = peer
        self.buffer = bytearray()
        self.pending: _QueryContext | None = None
        self.messages: list[tuple[bytes, bytes, bytes]] = []
        self.response_bytes = 0
        self.stream_bytes = 0

    def begin(self, context: _QueryContext) -> None:
        if self.pending is not None or self.buffer or self.messages:
            raise CandidateError(f"{self.peer}: response reader is already active")
        self.pending = context
        self.response_bytes = 0
        self.messages = []

    def feed(self, data: bytes) -> _CompletedResponse | None:
        if self.pending is None:
            raise CandidateError(f"{self.peer}: unsolicited backend bytes: {data[:32].hex()}")
        if not data:
            return None
        self.response_bytes += len(data)
        self.stream_bytes += len(data)
        if self.response_bytes > MAX_QUERY_RESPONSE_BYTES:
            raise CandidateError(
                f"{self.peer} {self.pending.operation}: response exceeded "
                f"{MAX_QUERY_RESPONSE_BYTES} bytes"
            )
        if self.stream_bytes > MAX_PEER_STREAM_BYTES:
            raise CandidateError(f"{self.peer}: stream exceeded {MAX_PEER_STREAM_BYTES} received bytes")
        self.buffer.extend(data)
        while len(self.buffer) >= 5:
            kind = bytes(self.buffer[:1])
            length_bytes = bytes(self.buffer[1:5])
            (payload_length,) = struct.unpack("!I", length_bytes)
            if payload_length < 4:
                raise CandidateError(f"{self.peer}: backend frame length {payload_length} is below 4")
            if payload_length > MAX_BACKEND_FRAME_BYTES:
                raise CandidateError(
                    f"{self.peer}: backend frame length {payload_length} exceeds "
                    f"{MAX_BACKEND_FRAME_BYTES}"
                )
            frame_length = 1 + payload_length
            if len(self.buffer) < frame_length:
                break
            raw = bytes(self.buffer[:frame_length])
            del self.buffer[:frame_length]
            payload = raw[5:]
            self.messages.append((kind, payload, raw))
            if len(self.messages) > MAX_QUERY_FRAMES:
                raise CandidateError(f"{self.peer} {self.pending.operation}: too many backend frames")
            if kind != b"Z":
                continue
            if self.buffer:
                raise CandidateError(
                    f"{self.peer} {self.pending.operation}: bytes followed ReadyForQuery "
                    "without a new Query"
                )
            context = self.pending
            messages = tuple(self.messages)
            self.pending = None
            self.messages = []
            self.response_bytes = 0
            if context.kind == "startup":
                expected = tuple(_SOCKET_HELPERS.startup_response())
                actual = tuple((message[0], message[1]) for message in messages)
                if actual != expected:
                    raise CandidateError(
                        f"{self.peer}: startup frames differ from the synthetic Blood contract; "
                        f"actual={[(kind.decode('ascii', 'replace'), body.hex()) for kind, body in actual]!r}"
                    )
                return _CompletedResponse(context, None)
            try:
                capture = _ORACLE.parse_simple_query_response(messages)
            except _ORACLE.OracleError as error:
                raise CandidateError(
                    f"{self.peer} {context.operation}: malformed backend response: {error}"
                ) from error
            return _CompletedResponse(context, capture)
        return None

    def eof(self) -> None:
        if self.pending is not None:
            raise CandidateError(f"{self.peer}: EOF during {self.pending.operation}")
        if self.buffer:
            raise CandidateError(f"{self.peer}: EOF truncated a backend frame")
        if self.messages:
            raise CandidateError(f"{self.peer}: EOF before ReadyForQuery")


class CandidateDriver:
    """Run the fixed schedule over already-connected A, B, and event streams.

    The caller owns all sockets, the candidate process, the private root, and
    evidence persistence. This controller temporarily switches the supplied
    sockets to nonblocking mode, sends SQL and Terminate packets, drains the
    three streams, and restores each socket's original timeout on return.
    """

    def __init__(
        self,
        session_a: socket.socket,
        session_b: socket.socket,
        event_stream: socket.socket,
        reference: object,
        *,
        startup_timeout: float = STARTUP_TIMEOUT_SECONDS,
        query_timeout: float = QUERY_TIMEOUT_SECONDS,
        run_timeout: float = RUN_TIMEOUT_SECONDS,
        shutdown_timeout: float = SHUTDOWN_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        select_fn: Callable[..., tuple[list[socket.socket], list[socket.socket], list[socket.socket]]] = select.select,
    ) -> None:
        self.sockets = {"A": session_a, "B": session_b}
        self.event_stream = event_stream
        self.reference = reference
        self.startup_timeout = startup_timeout
        self.query_timeout = query_timeout
        self.run_timeout = run_timeout
        self.shutdown_timeout = shutdown_timeout
        self.clock = clock
        self.select_fn = select_fn
        self.validator = events.EventValidator()
        self.decoder = events.EventDecoder()
        self.timeline: list[TimelineRecord] = []
        self.event_records: list[object] = []
        self._event_frame_bytes_consumed = 0
        self._pending_release_grant: str | None = None
        self._sequence = 0
        self._started_at = clock()
        self._run_deadline = self._deadline(run_timeout, "complete candidate run")
        self._original_timeouts: dict[socket.socket, float | None] = {}
        self._frames = {peer: _BackendFrames(peer) for peer in ("A", "B")}
        self._pending: dict[str, _QueryContext] = {}
        self._sent_operations: list[str] = []
        self._event_dispatches: list[str] = []
        self._workload_responses: dict[str, object] = {}
        self._reset_responses: dict[tuple[int, int], ResetCapture] = {}
        self._completed_waiters: dict[str, object] = {}
        self._accepted_waiters: set[str] = set()
        self._granted_waiters: set[str] = set()
        self._received_bytes = {"A": 0, "B": 0, "events": 0}
        self._sent_bytes = {"A": 0, "B": 0, "events": 0}
        self._peer_eof: set[str] = set()
        self._terminated: set[str] = set()
        self._event_eof = False
        self._reference_operations = {
            entry.operation: entry for entry in getattr(reference, "operations", ())
        }
        self._reference_resets = {
            (entry.reset_index, entry.row_id): entry for entry in getattr(reference, "resets", ())
        }
        self._reference_responses = {
            entry.operation: entry for entry in getattr(reference, "workload_responses", ())
        }
        self._dispatch_by_identity = {
            (spec.peer, spec.ordinal): spec for spec in events.EXPECTED_DISPATCHES
        }
        self._dispatch_by_name = {spec.operation: spec for spec in events.EXPECTED_DISPATCHES}
        self._dispatch_index = 0
        self._validate_reference()
        self._prepare_sockets()

    def _deadline(self, timeout: float, context: str) -> float:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise CandidateError(f"{context}: timeout must be a finite positive number", self.timeline)
        try:
            value = float(timeout)
        except (OverflowError, ValueError) as error:
            raise CandidateError(f"{context}: timeout must be finite", self.timeline) from error
        if not math.isfinite(value) or value <= 0:
            raise CandidateError(f"{context}: timeout must be finite and positive", self.timeline)
        return min(self._run_deadline, self.clock() + value) if hasattr(self, "_run_deadline") else self.clock() + value

    def _validate_reference(self) -> None:
        if len(self._reference_operations) != 47 or len(self._reference_resets) != 12:
            raise CandidateError(
                "reference must be a validated five-schedule trace with 47 operations and 12 resets",
                self.timeline,
            )
        expected_names = {spec.operation for spec in _COMPARATOR_CONTRACT.operation_specs}
        if set(self._reference_operations) != expected_names:
            raise CandidateError("reference operation IDs differ from the fixed comparator contract", self.timeline)
        if set(self._reference_responses) != expected_names:
            raise CandidateError("reference response IDs differ from the fixed comparator contract", self.timeline)
        expected_resets = {(number, row) for number in range(1, 7) for row in (1, 2)}
        if set(self._reference_resets) != expected_resets:
            raise CandidateError("reference reset identities differ from the six fixed pairs", self.timeline)

    def _prepare_sockets(self) -> None:
        all_sockets = (self.sockets["A"], self.sockets["B"], self.event_stream)
        descriptors = [sock.fileno() for sock in all_sockets]
        if any(fd < 0 for fd in descriptors) or len(set(descriptors)) != 3:
            raise CandidateError("A, B, and event streams must be three distinct open descriptors", self.timeline)
        for sock in all_sockets:
            if sock.family != socket.AF_UNIX or sock.type & 0xF != socket.SOCK_STREAM:
                raise CandidateError("all candidate streams must be AF_UNIX SOCK_STREAM sockets", self.timeline)

        # Snapshot and validate every caller-owned socket before changing any
        # of them. A failure on the third stream must not leave A or B in a
        # different mode even though construction never returned a driver.
        try:
            original_timeouts = {sock: sock.gettimeout() for sock in all_sockets}
        except OSError as error:
            raise CandidateError(f"cannot inspect candidate stream mode: {error}", self.timeline) from error

        changed: list[socket.socket] = []
        try:
            for sock in all_sockets:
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
            raise CandidateError(detail, self.timeline) from error
        self._original_timeouts.update(original_timeouts)

    def _restore_sockets(self) -> None:
        for sock, timeout in self._original_timeouts.items():
            try:
                sock.settimeout(timeout)
            except OSError:
                # The supplied socket can be closed by its process owner at any
                # point. The original controller error remains authoritative.
                continue

    def _record(
        self,
        kind: str,
        *,
        peer: str | None = None,
        operation: str | None = None,
        event_sequence: int | None = None,
        details: Mapping[str, object] | None = None,
    ) -> int:
        self._sequence += 1
        self.timeline.append(
            TimelineRecord(self._sequence, kind, peer, operation, event_sequence, details)
        )
        return self._sequence

    def _fail(self, message: str) -> None:
        raise CandidateError(message, self.timeline)

    def _raise_timeout(self, context: str) -> None:
        self._fail(f"deadline expired while waiting for {context}")

    def _remaining(self, deadline: float, context: str) -> float:
        remaining = deadline - self.clock()
        if remaining <= 0:
            self._raise_timeout(context)
        return remaining

    def _read_events(self) -> None:
        while not self._event_eof:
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
                except events.EventError as error:
                    self._fail(f"event stream ended invalidly: {error}")
                self._event_eof = True
                self._record("event_eof")
                return
            self._received_bytes["events"] += len(chunk)
            if self._received_bytes["events"] > events.MAX_STREAM_BYTES:
                self._fail("event stream exceeded its fixed byte budget")
            try:
                decoded = self.decoder.feed(chunk)
            except events.EventError as error:
                self._fail(f"event stream decode failed: {error}")
            for record in decoded:
                self._event_frame_bytes_consumed += len(events.encode_event(record))
                self._accept_event(record)
                self._reject_unconsumed_pregrant_event_bytes()
            self._reject_unconsumed_pregrant_event_bytes()

    def _reject_unconsumed_pregrant_event_bytes(self) -> None:
        operation = self._pending_release_grant
        if operation is None or _RELEASE_TO_WAITER[operation] in self._granted_waiters:
            return
        unconsumed = self._received_bytes["events"] - self._event_frame_bytes_consumed
        if unconsumed < 0:
            self._fail("event frame accounting consumed more bytes than the owner sent")
        if unconsumed:
            self._fail(
                f"event stream has {unconsumed} unconsumed bytes after BLOCKED and before "
                f"the {operation} reverse release grant"
            )

    def _event_operation(self, record: object) -> str | None:
        if record.actor_peer == events.Peer.NONE:
            return None
        spec = self._dispatch_by_identity.get((record.actor_peer, record.actor_query_ordinal))
        if spec is None:
            self._fail("event actor identity does not map to the fixed query plan")
        return spec.operation

    def _accept_event(self, record: object) -> None:
        if self._pending_release_grant is not None:
            waiter = _RELEASE_TO_WAITER[self._pending_release_grant]
            if waiter not in self._granted_waiters:
                self._fail(
                    f"owner event arrived after BLOCKED and before the "
                    f"{self._pending_release_grant} reverse release grant"
                )
        if record.kind == events.Kind.QUERY_DISPATCH:
            spec = self._dispatch_by_identity.get((record.actor_peer, record.actor_query_ordinal))
            if spec is None:
                self._fail("QUERY_DISPATCH identity is absent from the fixed query plan")
            if spec.operation in _RELEASE_TO_WAITER:
                waiter = _RELEASE_TO_WAITER[spec.operation]
                if waiter not in self._granted_waiters:
                    self._fail(
                        f"QUERY_DISPATCH for {spec.operation} arrived before its reverse release grant"
                    )
            if len(self._event_dispatches) >= len(self._sent_operations):
                self._fail(
                    f"QUERY_DISPATCH for {spec.operation} arrived before its full Query packet was sent"
                )
            sent_operation = self._sent_operations[len(self._event_dispatches)]
            if sent_operation != spec.operation:
                self._fail(
                    f"QUERY_DISPATCH for {spec.operation} arrived while {sent_operation} was the next sent request"
                )
            self._event_dispatches.append(spec.operation)
        try:
            progress = self.validator.accept(record)
        except events.EventError as error:
            self._fail(f"event validation failed: {error}")
        self.event_records.append(record)
        if record.kind == events.Kind.BLOCKED:
            if progress.authorized_release is not None:
                if self._pending_release_grant is not None:
                    self._fail("a second BLOCKED record arrived before the prior reverse grant")
                self._pending_release_grant = progress.authorized_release
        self._record(
            "owner_event",
            operation=self._event_operation(record),
            event_sequence=record.sequence,
            details={
                "kind": record.kind.name,
                "actor_peer": record.actor_peer.name,
                "actor_query_ordinal": record.actor_query_ordinal,
            },
        )
        if progress.complete and record.kind != events.Kind.RUN_END:
            self._fail("event validator completed without RUN_END")
        self._maybe_accept_waiters()

    def _read_peer(self, peer: str) -> None:
        sock = self.sockets[peer]
        reader = self._frames[peer]
        while peer not in self._peer_eof:
            try:
                chunk = sock.recv(MAX_RECV_BYTES)
            except BlockingIOError:
                return
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"{peer}: socket read failed: {error}")
            if not chunk:
                try:
                    reader.eof()
                except CandidateError as error:
                    self._fail(str(error))
                if peer not in self._terminated:
                    self._fail(f"{peer}: candidate closed the session before Terminate")
                self._peer_eof.add(peer)
                self._record("session_eof", peer=peer)
                return
            self._received_bytes[peer] += len(chunk)
            if self._received_bytes[peer] > MAX_PEER_STREAM_BYTES:
                self._fail(f"{peer}: stream exceeded {MAX_PEER_STREAM_BYTES} received bytes")
            context = reader.pending
            if context is None:
                self._fail(f"{peer}: unsolicited backend bytes: {chunk[:32].hex()}")
            if not context.sent:
                self._fail(f"{peer} {context.operation}: backend bytes arrived before the request was fully sent")
            if context.operation in _WAITER_OPERATIONS:
                if context.operation not in self._granted_waiters:
                    self._fail(
                        f"{peer} {context.operation}: early or invalid waiter bytes before release grant"
                    )
                try:
                    self.validator.observe_waiter_bytes(context.operation)
                except events.EventError as error:
                    self._fail(f"{peer} {context.operation}: early or invalid waiter bytes: {error}")
                self._record("waiter_bytes", peer=peer, operation=context.operation, details={"count": len(chunk)})
            if context.operation in _RELEASE_TO_WAITER:
                waiter = _RELEASE_TO_WAITER[context.operation]
                if waiter not in self._granted_waiters:
                    self._fail(
                        f"{peer} {context.operation}: early or invalid release response bytes before grant"
                    )
            try:
                completed = reader.feed(chunk)
            except CandidateError as error:
                self._fail(str(error))
            if completed is None:
                continue
            self._complete_response(completed)

    def _complete_response(self, completed: _CompletedResponse) -> None:
        context = completed.context
        self._pending.pop(context.peer, None)
        if context.kind == "startup":
            self._record("startup_ready", peer=context.peer)
            return
        if completed.capture is None:
            self._fail(f"{context.peer} {context.operation}: query response has no parsed capture")
        completion_sequence = self._record(
            "query_result", peer=context.peer, operation=context.operation,
            details={"capture": completed.capture},
        )
        expected_status: str | None = None
        if context.kind == "workload":
            reference = self._reference_operations[context.operation]
            expected_status = reference.capture["protocol"]["ready_status"]
        elif context.kind == "reset":
            expected_status = "I"
        actual_status = completed.capture.get("protocol", {}).get("ready_status")
        if actual_status != expected_status:
            self._fail(
                f"{context.operation}: ReadyForQuery status {actual_status!r}, expected {expected_status!r}"
            )
        if context.kind == "reset":
            assert context.reset_index is not None and context.row_id is not None
            expected = self._reference_resets[(context.reset_index, context.row_id)]
            self._require_exact_capture(
                context.operation, completed.capture, expected.capture, "reset UPDATE"
            )
            if context.dispatch_sequence is None:
                self._fail(f"{context.operation}: dispatch sequence was not recorded")
            self._reset_responses[(context.reset_index, context.row_id)] = ResetCapture(
                context.reset_index,
                context.row_id,
                context.peer,
                context.dispatch_sequence,
                completion_sequence,
                completed.capture,
            )
            return
        if context.kind != "workload" or context.role is None or context.dispatch_sequence is None:
            self._fail(f"{context.operation}: malformed workload response context")
        response = _COMPARATOR_CONTRACT.WorkloadResponse(
            operation=context.operation,
            role=context.role,
            session=context.peer,
            dispatch_sequence=context.dispatch_sequence,
            completion_sequence=completion_sequence,
            sql=context.sql,
            capture=completed.capture,
        )
        self._workload_responses[context.operation] = response
        if context.operation in _WAITER_OPERATIONS:
            expected = self._reference_responses[context.operation].capture
            self._require_exact_capture(
                context.operation, completed.capture, expected, "blocked UPDATE before B commit"
            )
            self._completed_waiters[context.operation] = response
            self._maybe_accept_waiters()

    def _require_exact_capture(
        self,
        operation: str,
        actual: Mapping[str, object],
        expected: Mapping[str, object],
        context: str,
    ) -> None:
        if actual.get("raw_backend_frames") != expected.get("raw_backend_frames"):
            self._fail(f"{operation}: raw backend frames differ from the validated reference {context}")
        if actual != expected:
            self._fail(f"{operation}: parsed capture differs from the validated reference {context}")

    def _maybe_accept_waiters(self) -> None:
        ready = set(self.validator.progress.waiter_responses_ready)
        for operation, response in tuple(self._completed_waiters.items()):
            if operation in self._accepted_waiters or operation not in ready:
                continue
            try:
                self.validator.accept_waiter_response(operation)
            except events.EventError as error:
                self._fail(f"{operation}: waiter response acceptance failed: {error}")
            self._accepted_waiters.add(operation)
            self._record("waiter_accepted", peer="B", operation=operation)

    def _record_query_sent(self, context: _QueryContext) -> None:
        if context.operation in self._sent_operations:
            self._fail(f"{context.operation}: Query was sent more than once")
        context.sent = True
        context.dispatch_sequence = self._record(
            "query_sent", peer=context.peer, operation=context.operation, details={"sql": context.sql}
        )
        self._sent_operations.append(context.operation)

    def _poll(self, deadline: float, context: str, *, writable: socket.socket | None = None) -> bool:
        while True:
            remaining = self._remaining(deadline, context)
            readable = [self.sockets[peer] for peer in ("A", "B") if peer not in self._peer_eof]
            if not self._event_eof:
                readable.append(self.event_stream)
            writable_sockets = [writable] if writable is not None else []
            if not readable and not writable_sockets:
                self._fail(f"no open streams remain while waiting for {context}")
            try:
                ready_read, ready_write, _ = self.select_fn(
                    readable, writable_sockets, [], remaining
                )
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"cannot poll candidate streams while waiting for {context}: {error}")
            if not ready_read and not ready_write:
                self._raise_timeout(context)
            # Read every ready stream before attempting a write. In particular,
            # a same-batch B byte must be classified before an A release write.
            if self.sockets["A"] in ready_read:
                self._read_peer("A")
            if self.sockets["B"] in ready_read:
                self._read_peer("B")
            if self.event_stream in ready_read:
                self._read_events()
            return writable is not None and writable in ready_write

    def _check_waiter_readable_now(self) -> None:
        """Catch B bytes immediately before every partial or final A release write."""

        while True:
            try:
                readable, _, _ = self.select_fn([self.sockets["B"]], [], [], 0)
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"cannot check B immediately before holder release write: {error}")
            if self.sockets["B"] in readable:
                self._read_peer("B")
            return

    def _check_release_pregrant_input_now(self, operation: str) -> None:
        """Drain all forward input observed before the fixed reverse grant."""

        if self._pending_release_grant != operation:
            self._fail(f"{operation}: pre-grant input check has no matching BLOCKED event")
        readable_sockets = [self.sockets["A"], self.sockets["B"]]
        if not self._event_eof:
            readable_sockets.append(self.event_stream)
        while True:
            try:
                readable, _, _ = self.select_fn(readable_sockets, [], [], 0)
                break
            except InterruptedError:
                continue
            except (OSError, ValueError, TypeError) as error:
                self._fail(f"cannot check pre-grant input for {operation}: {error}")
        if self.sockets["A"] in readable:
            self._read_peer("A")
        if self.sockets["B"] in readable:
            self._read_peer("B")
        if self.event_stream in readable:
            self._read_events()
        self._reject_unconsumed_pregrant_event_bytes()

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        """Write once, checking all input at the raw reverse-grant boundary."""

        if sock is self.event_stream and data == _RELEASE_GRANT:
            operation = self._pending_release_grant
            if operation is None:
                self._fail("reverse release grant has no pending BLOCKED operation")
            self._check_release_pregrant_input_now(operation)
        return sock.send(data)

    def _send_bytes(
        self,
        peer: str,
        data: bytes,
        deadline: float,
        context: str,
        *,
        query: _QueryContext | None = None,
        release: bool = False,
        startup: bool = False,
    ) -> None:
        if peer == "events":
            if data != _RELEASE_GRANT or query is not None or release or startup:
                self._fail("event stream supports only the fixed one-byte release grant")
            if self._sent_bytes["events"] + len(data) > _MAX_RELEASE_GRANT_BYTES:
                self._fail("reverse release-grant byte budget is exhausted")
            sock = self.event_stream
        else:
            sock = self.sockets[peer]
        offset = 0
        while offset < len(data):
            if release:
                self._check_waiter_readable_now()
            if not self._poll(deadline, context, writable=sock):
                continue
            if release:
                # Readiness can change after select. This zero-time check is
                # repeated before each send, including every short-write suffix.
                self._check_waiter_readable_now()
            try:
                sent = self._send_once(sock, data[offset:])
            except BlockingIOError:
                continue
            except InterruptedError:
                continue
            except OSError as error:
                self._fail(f"{peer}: write failed while sending {context}: {error}")
            if sent <= 0:
                self._fail(f"{peer}: write made no progress while sending {context}")
            offset += sent
            self._sent_bytes[peer] += sent
            limit = _MAX_RELEASE_GRANT_BYTES if peer == "events" else MAX_PEER_STREAM_BYTES
            if self._sent_bytes[peer] > limit:
                self._fail(f"{peer}: stream exceeded {limit} sent bytes")
        if query is not None:
            self._record_query_sent(query)
            if release:
                self._record("release_fully_sent", peer=peer, operation=query.operation)
        elif startup:
            context = self._frames[peer].pending
            if context is None or context.kind != "startup":
                self._fail(f"{peer}: startup context disappeared before packet completion")
            context.sent = True
            self._record("startup_fully_sent", peer=peer)
        elif data == _TERMINATE:
            self._terminated.add(peer)
            self._record("terminate_sent", peer=peer)

    def _send_release_grant(self, operation: str, deadline: float) -> None:
        waiter = _RELEASE_TO_WAITER.get(operation)
        if waiter is None:
            self._fail(f"{operation}: no fixed waiter is associated with a release grant")
        if waiter in self._granted_waiters:
            self._fail(f"{operation}: duplicate reverse release grant")
        if len(self._granted_waiters) >= _MAX_RELEASE_GRANT_BYTES:
            self._fail("reverse release-grant byte budget is exhausted")
        expected_waiter = _WAIT_OPERATION_PAIRS[len(self._granted_waiters)][0]
        if waiter != expected_waiter:
            self._fail(f"{operation}: reverse release grant is out of fixed schedule order")
        if self._pending_release_grant != operation:
            self._fail(f"{operation}: no matching BLOCKED event is pending a reverse grant")
        self._send_bytes(
            "events",
            _RELEASE_GRANT,
            deadline,
            f"reverse release grant for {operation}",
        )
        self._granted_waiters.add(waiter)
        self._pending_release_grant = None
        self._record(
            "release_grant_sent",
            peer="events",
            operation=operation,
            details={"byte": _RELEASE_GRANT.hex()},
        )

    def _start_startup(self, peer: str) -> None:
        context = _QueryContext("startup", peer, "", "startup")
        self._frames[peer].begin(context)
        self._record("startup_sent", peer=peer)
        self._send_bytes(
            peer,
            _SOCKET_HELPERS.startup(),
            self._deadline(self.startup_timeout, f"{peer} startup"),
            f"{peer} startup",
            startup=True,
        )
        deadline = self._deadline(self.startup_timeout, f"{peer} startup response")
        while self._frames[peer].pending is not None:
            self._poll(deadline, f"{peer} startup response")

    def _context_for(self, dispatch: object) -> _QueryContext:
        operation = dispatch.operation
        if operation.startswith("reset_"):
            try:
                reset_index = int(operation.split("_", 1)[1].split(".", 1)[0])
                row_id = 1 if operation.endswith("row1") else 2 if operation.endswith("row2") else 0
                reference_reset = self._reference_resets[(reset_index, row_id)]
            except (ValueError, KeyError) as error:
                raise CandidateError(f"{operation}: no matching validated reference reset", self.timeline) from error
            if dispatch.peer != events.Peer.A:
                self._fail(f"{operation}: candidate reset must use physical A")
            return _QueryContext(
                operation,
                "A",
                reference_reset.sql,
                "reset",
                reset_index=reset_index,
                row_id=row_id,
            )
        reference_operation = self._reference_operations.get(operation)
        if reference_operation is None:
            self._fail(f"{operation}: no matching validated reference operation")
        peer = dispatch.peer.name
        return _QueryContext(
            operation,
            peer,
            reference_operation.sql,
            "workload",
            role=reference_operation.role,
        )

    def _query_packet(self, sql: str, operation: str) -> bytes:
        if not isinstance(sql, str) or "\0" in sql:
            self._fail(f"{operation}: SQL is not a NUL-free string")
        encoded = sql.encode("utf-8")
        if not encoded or len(encoded) > MAX_QUERY_SQL_BYTES:
            self._fail(f"{operation}: SQL byte length is outside 1..{MAX_QUERY_SQL_BYTES}")
        return _QUERY_FRAME + struct.pack("!I", len(encoded) + 5) + encoded + b"\0"

    def _current_dispatch_accepted(self, operation: str) -> bool:
        return operation in self._event_dispatches

    def _dispatch_advanced_past(self, operation: str) -> bool:
        spec = self._dispatch_by_name[operation]
        return len(self._event_dispatches) > spec.global_ordinal - 1

    def _wait_for(self, predicate: Callable[[], bool], deadline: float, context: str) -> None:
        while not predicate():
            self._poll(deadline, context)

    def _send_query(self, dispatch: object) -> _QueryContext:
        if self._dispatch_index >= len(events.EXPECTED_DISPATCHES):
            self._fail("more than 59 Query packets were scheduled")
        expected_dispatch = events.EXPECTED_DISPATCHES[self._dispatch_index]
        if dispatch != expected_dispatch:
            self._fail(f"controller dispatch drift at {self._dispatch_index + 1}: {dispatch!r}")
        if self.validator.progress.next_dispatch_operation != dispatch.operation:
            self._fail(
                f"{dispatch.operation}: owner event stream has not validated the preceding Query dispatch"
            )
        if dispatch.peer == events.Peer.NONE:
            self._fail(f"{dispatch.operation}: physical Query peer cannot be NONE")
        context = self._context_for(dispatch)
        if context.peer in self._pending:
            self._fail(f"{context.peer}: attempted a second Query before the prior response completed")
        if context.operation == "repeatable_read_conflict.a_rollback" and context.sql != "ROLLBACK":
            self._fail("A ordinal 32 must send the literal ROLLBACK query")
        self._pending[context.peer] = context
        self._frames[context.peer].begin(context)
        release = context.operation in _RELEASE_TO_WAITER
        if release and self.validator.progress.authorized_release != context.operation:
            self._fail(f"{context.operation}: no validated B BLOCKED event authorized this release")
        packet = self._query_packet(context.sql, context.operation)
        deadline = self._deadline(self.query_timeout, context.operation)
        self._send_bytes(
            context.peer,
            packet,
            deadline,
            f"Query {context.operation}",
            query=context,
            release=release,
        )
        if release:
            # The owner withholds release dispatch and replies until it reads
            # the reverse grant. Drain both SQL peers and forward events after
            # the final Query byte and before changing validator state so
            # queued early bytes cannot race the last per-write readiness check.
            self._check_release_pregrant_input_now(context.operation)
            try:
                progress = self.validator.mark_release_sent(context.operation)
            except events.EventError as error:
                self._fail(f"{context.operation}: release sent without authorization: {error}")
            if progress.authorized_release is not None:
                self._fail("release authorization remained active after its Query was fully sent")
            self._record("release_armed", peer=context.peer, operation=context.operation)
            self._send_release_grant(context.operation, deadline)
        self._dispatch_index += 1
        return context

    def _await_regular(self, context: _QueryContext) -> None:
        deadline = self._deadline(self.query_timeout, f"{context.operation} response and event")
        if context.kind == "reset":
            if context.reset_index is None or context.row_id is None:
                self._fail(f"{context.operation}: reset context is incomplete")
            response_ready = lambda: (context.reset_index, context.row_id) in self._reset_responses
        else:
            response_ready = lambda: context.operation in self._workload_responses
        self._wait_for(response_ready, deadline, f"{context.operation} response")
        self._wait_for(
            lambda: self._dispatch_advanced_past(context.operation),
            deadline,
            f"{context.operation} QUERY_DISPATCH event",
        )
        if context.kind == "reset" and (context.reset_index, context.row_id) not in self._reset_responses:
            self._fail(f"{context.operation}: reset response was not captured")

    def _await_blocked(self, context: _QueryContext) -> None:
        release = next((release for waiter, release in _WAIT_OPERATION_PAIRS if waiter == context.operation), None)
        if release is None:
            self._fail(f"{context.operation}: not a fixed blocker operation")
        deadline = self._deadline(self.query_timeout, f"{context.operation} BLOCKED event")
        self._wait_for(
            lambda: self.validator.progress.authorized_release == release
            and self._dispatch_advanced_past(context.operation),
            deadline,
            f"validated blocker for {context.operation}",
        )
        if context.operation in self._workload_responses:
            self._fail(f"{context.operation}: waiter response completed before A release was sent")

    def _await_release(self, context: _QueryContext) -> None:
        waiter = _RELEASE_TO_WAITER[context.operation]
        deadline = self._deadline(self.query_timeout, f"{context.operation} and {waiter} responses")
        self._wait_for(
            lambda: context.operation in self._workload_responses
            and waiter in self._accepted_waiters
            and self._dispatch_advanced_past(context.operation),
            deadline,
            f"validated release and waiter responses for {context.operation}",
        )

    def _send_terminates(self) -> None:
        deadline = self._deadline(self.shutdown_timeout, "both Terminate packets")
        for peer in ("A", "B"):
            self._send_bytes(peer, _TERMINATE, deadline, f"{peer} Terminate")

    def _await_end_and_close(self) -> None:
        deadline = self._deadline(self.shutdown_timeout, "RUN_END, event EOF, and session EOF")
        self._wait_for(
            lambda: self._event_eof and self._peer_eof == {"A", "B"},
            deadline,
            "RUN_END, event EOF, and session EOF",
        )
        if len(self.event_records) != events.EXPECTED_FRAME_COUNT:
            self._fail(
                f"event stream contained {len(self.event_records)} records, expected "
                f"{events.EXPECTED_FRAME_COUNT}"
            )
        if len(self._event_dispatches) != 59 or len(self._sent_operations) != 59:
            self._fail("candidate did not send and validate exactly 59 Query dispatches")
        if len(self._workload_responses) != 47 or len(self._reset_responses) != 12:
            self._fail(
                f"candidate captured {len(self._workload_responses)} workload responses and "
                f"{len(self._reset_responses)} resets; expected 47 and 12"
            )
        if self._accepted_waiters != _WAITER_OPERATIONS:
            self._fail(f"candidate accepted waiter set {sorted(self._accepted_waiters)!r}")
        if self._granted_waiters != _WAITER_OPERATIONS:
            self._fail(f"candidate reverse-granted waiter set {sorted(self._granted_waiters)!r}")
        if self._sent_bytes["events"] != _MAX_RELEASE_GRANT_BYTES:
            self._fail(
                f"candidate sent {self._sent_bytes['events']} reverse control bytes, "
                f"expected {_MAX_RELEASE_GRANT_BYTES}"
            )

    def run(self) -> CandidateRun:
        try:
            self._start_startup("A")
            self._start_startup("B")
            for dispatch in events.EXPECTED_DISPATCHES:
                context = self._send_query(dispatch)
                if context.operation in _WAITER_OPERATIONS:
                    self._await_blocked(context)
                elif context.operation in _RELEASE_TO_WAITER:
                    self._await_release(context)
                else:
                    self._await_regular(context)
            self._send_terminates()
            self._await_end_and_close()
            workload = tuple(
                self._workload_responses[entry.operation]
                for entry in self.reference.workload_responses
            )
            reference_workload = self.reference.workload_responses
            try:
                comparison = _COMPARATOR.compare_paired_workloads(reference_workload, workload)
            except _COMPARATOR.CandidateMismatch as error:
                self._fail(f"final paired response comparison failed: {error}")
            resets = tuple(
                self._reset_responses[(number, row)]
                for number in range(1, 7)
                for row in (1, 2)
            )
            return CandidateRun(
                comparison=comparison,
                workload=workload,
                resets=resets,
                events=tuple(self.event_records),
                timeline=tuple(self.timeline),
                received_bytes=dict(self._received_bytes),
                sent_bytes=dict(self._sent_bytes),
            )
        except CandidateError:
            raise
        except (events.EventError, reference_trace.ReferenceTraceError) as error:
            raise CandidateError(str(error), self.timeline) from error
        except (OSError, _ORACLE.OracleError) as error:
            raise CandidateError(f"candidate stream failed: {error}", self.timeline) from error
        finally:
            self._restore_sockets()


def run_candidate(
    session_a: socket.socket,
    session_b: socket.socket,
    event_stream: socket.socket,
    reference: object,
    **options: object,
) -> CandidateRun:
    """Drive and compare one live run using caller-provided private streams.

    ``reference`` must be the value returned by
    ``reference_trace.extract_reference_trace``. Process launch, fresh-root
    initialization, evidence-file creation, and process reaping are deliberately
    left to the later server-specific wrapper.
    """

    return CandidateDriver(session_a, session_b, event_stream, reference, **options).run()
