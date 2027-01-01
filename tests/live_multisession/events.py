"""Bounded v1 decoder and incremental validator for BloodPG owner events.

This module validates the test-only sideband contract. It does not drive SQL,
read PostgreSQL frames, or establish that a live owner emitted truthful events.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
import math
import select
import struct
import time
from typing import Callable, Final


VERSION: Final = 1
MAX_BODY_LENGTH: Final = 92
MAX_FRAME_LENGTH: Final = 4 + MAX_BODY_LENGTH
MAX_STREAM_BYTES: Final = 8192
EXPECTED_FRAME_COUNT: Final = 82
EXPECTED_RELATION_OID: Final = 16400
EXPECTED_STABLE_ROW_ID: Final = 1

_PREFIX = struct.Struct("!I")
_HEADER = struct.Struct("!HBBBBHQII")
_U64 = struct.Struct("!Q")
_BEGIN = struct.Struct("!QQQ")
_PAIR = struct.Struct("!QQQQIQQQQ")


class EventError(ValueError):
    """The sideband bytes or event chronology violate the v1 contract."""


class Peer(IntEnum):
    NONE = 0
    A = 1
    B = 2


class Kind(IntEnum):
    QUERY_DISPATCH = 1
    TXN_BEGIN = 2
    BLOCKED = 3
    TXN_TERMINAL = 4
    WAKE_PENDING_RECHECK = 5
    RECHECK_RESULT = 6
    REPLY_READY = 7
    RUN_END = 8


class TerminalOutcome(IntEnum):
    COMMITTED = 1
    ABORTED = 2
    DISCONNECTED = 3


class RecheckResult(IntEnum):
    ACCEPTED = 1
    REJECTED = 2


class ReadyStatus(IntEnum):
    IDLE = 1
    IN_TRANSACTION = 2
    FAILED = 3


class ResponseDisposition(IntEnum):
    BUFFER = 1
    READY_TO_ACCEPT = 2


@dataclass(frozen=True)
class Event:
    kind: Kind
    actor_peer: Peer
    other_peer: Peer
    value: int
    sequence: int
    actor_query_ordinal: int
    other_query_ordinal: int
    actor_book_id: int = 0
    actor_xid: int = 0
    other_book_id: int = 0
    other_xid: int = 0
    relation_oid: int = 0
    stable_row_id: int = 0
    wait_ticket: int = 0
    actor_transport_ticket: int = 0
    other_transport_ticket: int = 0
    records_before_end: int = 0


@dataclass(frozen=True)
class DispatchSpec:
    operation: str
    peer: Peer
    ordinal: int
    global_ordinal: int


@dataclass(frozen=True)
class ValidationProgress:
    next_dispatch_operation: str | None
    authorized_release: str | None
    waiter_responses_ready: tuple[str, ...]
    complete: bool


@dataclass(frozen=True)
class _WaitCase:
    name: str
    blocked_operation: str
    holder_operation: str
    release_operation: str
    terminal_outcome: TerminalOutcome
    recheck_result: RecheckResult


@dataclass
class _WaitState:
    case: _WaitCase
    blocked: Event | None = None
    release_sent: bool = False
    terminal: Event | None = None
    wake: Event | None = None
    recheck: Event | None = None
    reply_ready: Event | None = None
    waiter_bytes_seen: bool = False
    waiter_response_accepted: bool = False
    release_transport_ticket: int = 0


def _raw_dispatch_order() -> tuple[tuple[str, Peer], ...]:
    """Fixed candidate dispatch order, including all reset statements.

    B's predicate UPDATE is dispatched while A still holds row 1. Its reply
    waits for the later A release. Observer verification reads use physical B.
    """

    order: list[tuple[str, Peer]] = []

    def add(operation: str, peer: Peer) -> None:
        order.append((operation, peer))

    def reset(number: int) -> None:
        add(f"reset_{number}.row1", Peer.A)
        add(f"reset_{number}.row2", Peer.A)

    reset(1)
    add("disjoint.a_begin", Peer.A)
    add("disjoint.a_update_row1", Peer.A)
    add("disjoint.b_begin", Peer.B)
    add("disjoint.b_update_row2", Peer.B)
    add("disjoint.b_commit", Peer.B)
    add("disjoint.verify_during_a", Peer.B)
    add("disjoint.a_rollback", Peer.A)
    add("disjoint.verify_final", Peer.B)

    reset(2)
    add("rc_commit_recheck.a_begin", Peer.A)
    add("rc_commit_recheck.a_update", Peer.A)
    add("rc_commit_recheck.b_begin", Peer.B)
    add("rc_commit_recheck.b_recheck", Peer.B)
    add("rc_commit_recheck.a_commit", Peer.A)
    add("rc_commit_recheck.b_commit", Peer.B)
    add("rc_commit_recheck.verify_final", Peer.B)

    reset(3)
    add("rc_rollback_recheck.a_begin", Peer.A)
    add("rc_rollback_recheck.a_update", Peer.A)
    add("rc_rollback_recheck.b_begin", Peer.B)
    add("rc_rollback_recheck.b_recheck", Peer.B)
    add("rc_rollback_recheck.a_rollback", Peer.A)
    add("rc_rollback_recheck.b_commit", Peer.B)
    add("rc_rollback_recheck.verify_final", Peer.B)

    reset(4)
    add("no_dirty_reads.no_dirty_ru_a_begin", Peer.A)
    add("no_dirty_reads.no_dirty_ru_a_update", Peer.A)
    add("no_dirty_reads.no_dirty_ru_b_begin", Peer.B)
    add("no_dirty_reads.no_dirty_ru_read_before", Peer.B)
    add("no_dirty_reads.no_dirty_ru_a_commit", Peer.A)
    add("no_dirty_reads.no_dirty_ru_read_after", Peer.B)
    add("no_dirty_reads.no_dirty_ru_b_commit", Peer.B)
    add("no_dirty_reads.no_dirty_ru_verify_final", Peer.B)

    reset(5)
    add("no_dirty_reads.no_dirty_rc_a_begin", Peer.A)
    add("no_dirty_reads.no_dirty_rc_a_update", Peer.A)
    add("no_dirty_reads.no_dirty_rc_b_begin", Peer.B)
    add("no_dirty_reads.no_dirty_rc_read_before", Peer.B)
    add("no_dirty_reads.no_dirty_rc_a_commit", Peer.A)
    add("no_dirty_reads.no_dirty_rc_read_after", Peer.B)
    add("no_dirty_reads.no_dirty_rc_b_commit", Peer.B)
    add("no_dirty_reads.no_dirty_rc_verify_final", Peer.B)

    reset(6)
    add("repeatable_read_conflict.a_begin", Peer.A)
    add("repeatable_read_conflict.a_read_initial", Peer.A)
    add("repeatable_read_conflict.b_begin", Peer.B)
    add("repeatable_read_conflict.b_update", Peer.B)
    add("repeatable_read_conflict.b_commit", Peer.B)
    add("repeatable_read_conflict.a_read_snapshot", Peer.A)
    add("repeatable_read_conflict.a_update_conflict", Peer.A)
    add("repeatable_read_conflict.a_rollback", Peer.A)
    add("repeatable_read_conflict.verify_final", Peer.B)
    return tuple(order)


def _make_dispatch_plan() -> tuple[DispatchSpec, ...]:
    counts = {Peer.A: 0, Peer.B: 0}
    plan: list[DispatchSpec] = []
    for global_ordinal, (operation, peer) in enumerate(_raw_dispatch_order(), start=1):
        counts[peer] += 1
        plan.append(DispatchSpec(operation, peer, counts[peer], global_ordinal))
    if len(plan) != 59 or counts != {Peer.A: 32, Peer.B: 27}:
        raise RuntimeError("the fixed live multi-session dispatch map drifted")
    return tuple(plan)


EXPECTED_DISPATCHES: Final = _make_dispatch_plan()
_DISPATCH_BY_OPERATION: Final = {item.operation: item for item in EXPECTED_DISPATCHES}
_DISPATCH_BY_IDENTITY: Final = {
    (item.peer, item.ordinal): item for item in EXPECTED_DISPATCHES
}
_BEGIN_OPERATIONS: Final = frozenset(
    item.operation
    for item in EXPECTED_DISPATCHES
    if item.operation.endswith(".a_begin")
    or item.operation.endswith(".b_begin")
    or item.operation.endswith("_a_begin")
    or item.operation.endswith("_b_begin")
)
_WAIT_CASES: Final = (
    _WaitCase(
        "rc_commit_recheck",
        "rc_commit_recheck.b_recheck",
        "rc_commit_recheck.a_update",
        "rc_commit_recheck.a_commit",
        TerminalOutcome.COMMITTED,
        RecheckResult.REJECTED,
    ),
    _WaitCase(
        "rc_rollback_recheck",
        "rc_rollback_recheck.b_recheck",
        "rc_rollback_recheck.a_update",
        "rc_rollback_recheck.a_rollback",
        TerminalOutcome.ABORTED,
        RecheckResult.ACCEPTED,
    ),
)


def _uint(value: int, bits: int, name: str, *, zero_ok: bool = True) -> None:
    if type(value) is not int or value < (0 if zero_ok else 1) or value >= 1 << bits:
        lower = 0 if zero_ok else 1
        raise EventError(f"{name} must be an unsigned {bits}-bit integer in [{lower}, {1 << bits})")


def _require_zero(event: Event, *names: str) -> None:
    for name in names:
        if getattr(event, name) != 0:
            raise EventError(f"{event.kind.name} has nonzero unused field {name}")


def _validate_event(event: Event) -> None:
    if not isinstance(event, Event):
        raise EventError("event must be an Event")
    if not isinstance(event.kind, Kind) or not isinstance(event.actor_peer, Peer) or not isinstance(event.other_peer, Peer):
        raise EventError("event kind and peer fields must use their v1 enum types")
    try:
        kind = Kind(event.kind)
        actor = Peer(event.actor_peer)
        other = Peer(event.other_peer)
    except (TypeError, ValueError) as error:
        raise EventError("event kind or peer value is unknown") from error
    if kind != event.kind or actor != event.actor_peer or other != event.other_peer:
        raise EventError("event enum fields are not canonical")
    _uint(event.sequence, 64, "event sequence", zero_ok=False)
    _uint(event.actor_query_ordinal, 32, "actor query ordinal")
    _uint(event.other_query_ordinal, 32, "other query ordinal")
    _uint(event.value, 8, "event value")

    if kind == Kind.QUERY_DISPATCH:
        if actor == Peer.NONE or other != Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError("QUERY_DISPATCH requires one physical actor and a nonzero ordinal")
        if event.other_query_ordinal != 0 or event.value != 0:
            raise EventError("QUERY_DISPATCH has nonzero unused header fields")
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _require_zero(
            event,
            "actor_book_id",
            "actor_xid",
            "other_book_id",
            "other_xid",
            "relation_oid",
            "stable_row_id",
            "wait_ticket",
            "other_transport_ticket",
            "records_before_end",
        )
        return

    if kind == Kind.TXN_BEGIN:
        if actor == Peer.NONE or other != Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError("TXN_BEGIN requires one physical actor and a nonzero ordinal")
        if event.other_query_ordinal != 0 or event.value != 0:
            raise EventError("TXN_BEGIN has nonzero unused header fields")
        _uint(event.actor_book_id, 64, "actor book id", zero_ok=False)
        _uint(event.actor_xid, 64, "actor xid", zero_ok=False)
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _require_zero(
            event,
            "other_book_id",
            "other_xid",
            "relation_oid",
            "stable_row_id",
            "wait_ticket",
            "other_transport_ticket",
            "records_before_end",
        )
        return

    if kind == Kind.RUN_END:
        if actor != Peer.NONE or other != Peer.NONE or event.value != 0:
            raise EventError("RUN_END requires zero peers and zero value")
        if event.actor_query_ordinal != 0 or event.other_query_ordinal != 0:
            raise EventError("RUN_END requires zero query ordinals")
        _uint(event.records_before_end, 64, "records before end")
        _require_zero(
            event,
            "actor_book_id",
            "actor_xid",
            "other_book_id",
            "other_xid",
            "relation_oid",
            "stable_row_id",
            "wait_ticket",
            "actor_transport_ticket",
            "other_transport_ticket",
        )
        return

    if actor == Peer.NONE or other == Peer.NONE or actor == other:
        raise EventError(f"{kind.name} requires distinct physical actor and other peers")
    if event.actor_query_ordinal == 0 or event.other_query_ordinal == 0:
        raise EventError(f"{kind.name} requires two nonzero query ordinals")
    _uint(event.actor_book_id, 64, "actor book id", zero_ok=False)
    _uint(event.actor_xid, 64, "actor xid", zero_ok=False)
    _uint(event.other_book_id, 64, "other book id", zero_ok=False)
    _uint(event.other_xid, 64, "other xid", zero_ok=False)
    _uint(event.relation_oid, 32, "relation oid", zero_ok=False)
    _uint(event.stable_row_id, 64, "stable row id", zero_ok=False)
    _uint(event.wait_ticket, 64, "wait ticket", zero_ok=False)
    _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
    _uint(event.other_transport_ticket, 64, "other transport ticket", zero_ok=False)
    _uint(event.records_before_end, 64, "records before end")
    if event.records_before_end != 0:
        raise EventError(f"{kind.name} has nonzero unused field records_before_end")

    if kind in (Kind.BLOCKED, Kind.WAKE_PENDING_RECHECK) and event.value != 0:
        raise EventError(f"{kind.name} value must be zero")
    if kind == Kind.TXN_TERMINAL and event.value not in set(TerminalOutcome):
        raise EventError("TXN_TERMINAL outcome is unknown")
    if kind == Kind.RECHECK_RESULT and event.value not in set(RecheckResult):
        raise EventError("RECHECK_RESULT value is unknown")
    if kind == Kind.REPLY_READY and event.value not in set(ReadyStatus):
        raise EventError("REPLY_READY status is unknown")


def encode_event(event: Event) -> bytes:
    """Encode one canonical v1 event frame for offline fixtures."""

    _validate_event(event)
    header = _HEADER.pack(
        VERSION,
        int(event.kind),
        int(event.actor_peer),
        int(event.other_peer),
        event.value,
        0,
        event.sequence,
        event.actor_query_ordinal,
        event.other_query_ordinal,
    )
    if event.kind == Kind.QUERY_DISPATCH:
        payload = _U64.pack(event.actor_transport_ticket)
    elif event.kind == Kind.TXN_BEGIN:
        payload = _BEGIN.pack(
            event.actor_book_id,
            event.actor_xid,
            event.actor_transport_ticket,
        )
    elif event.kind == Kind.RUN_END:
        payload = _U64.pack(event.records_before_end)
    else:
        payload = _PAIR.pack(
            event.actor_book_id,
            event.actor_xid,
            event.other_book_id,
            event.other_xid,
            event.relation_oid,
            event.stable_row_id,
            event.wait_ticket,
            event.actor_transport_ticket,
            event.other_transport_ticket,
        )
    body = header + payload
    return _PREFIX.pack(len(body)) + body


def decode_frame(frame: bytes) -> Event:
    """Decode exactly one complete, length-prefixed event frame."""

    if not isinstance(frame, bytes):
        raise EventError("frame must be bytes")
    if len(frame) < _PREFIX.size:
        raise EventError("truncated length prefix")
    (body_length,) = _PREFIX.unpack_from(frame)
    if body_length > MAX_BODY_LENGTH:
        raise EventError("frame body exceeds the v1 maximum")
    if len(frame) != _PREFIX.size + body_length:
        raise EventError("frame byte count does not equal its length prefix")
    event = _decode_body(frame[_PREFIX.size :])
    return event


def _decode_body(body: bytes) -> Event:
    if len(body) < _HEADER.size:
        raise EventError("event body is shorter than the common header")
    (
        version,
        raw_kind,
        raw_actor,
        raw_other,
        value,
        reserved,
        sequence,
        actor_ordinal,
        other_ordinal,
    ) = _HEADER.unpack_from(body)
    if version != VERSION:
        raise EventError(f"unsupported event schema version {version}")
    if reserved != 0:
        raise EventError("common-header reserved field must be zero")
    try:
        kind = Kind(raw_kind)
        actor = Peer(raw_actor)
        other = Peer(raw_other)
    except ValueError as error:
        raise EventError("unknown kind or peer enum") from error

    expected_length = {
        Kind.QUERY_DISPATCH: _HEADER.size + _U64.size,
        Kind.TXN_BEGIN: _HEADER.size + _BEGIN.size,
        Kind.BLOCKED: _HEADER.size + _PAIR.size,
        Kind.TXN_TERMINAL: _HEADER.size + _PAIR.size,
        Kind.WAKE_PENDING_RECHECK: _HEADER.size + _PAIR.size,
        Kind.RECHECK_RESULT: _HEADER.size + _PAIR.size,
        Kind.REPLY_READY: _HEADER.size + _PAIR.size,
        Kind.RUN_END: _HEADER.size + _U64.size,
    }[kind]
    if len(body) != expected_length:
        raise EventError(f"{kind.name} body length must be exactly {expected_length}")

    event = Event(
        kind=kind,
        actor_peer=actor,
        other_peer=other,
        value=value,
        sequence=sequence,
        actor_query_ordinal=actor_ordinal,
        other_query_ordinal=other_ordinal,
    )
    payload = body[_HEADER.size :]
    if kind == Kind.QUERY_DISPATCH:
        (ticket,) = _U64.unpack(payload)
        event = Event(**{**event.__dict__, "actor_transport_ticket": ticket})
    elif kind == Kind.TXN_BEGIN:
        book_id, xid, ticket = _BEGIN.unpack(payload)
        event = Event(
            **{
                **event.__dict__,
                "actor_book_id": book_id,
                "actor_xid": xid,
                "actor_transport_ticket": ticket,
            }
        )
    elif kind == Kind.RUN_END:
        (count,) = _U64.unpack(payload)
        event = Event(**{**event.__dict__, "records_before_end": count})
        if count != sequence - 1:
            raise EventError("RUN_END record count must equal event_seq minus one")
    else:
        (
            actor_book_id,
            actor_xid,
            other_book_id,
            other_xid,
            relation_oid,
            stable_row_id,
            wait_ticket,
            actor_ticket,
            other_ticket,
        ) = _PAIR.unpack(payload)
        event = Event(
            **{
                **event.__dict__,
                "actor_book_id": actor_book_id,
                "actor_xid": actor_xid,
                "other_book_id": other_book_id,
                "other_xid": other_xid,
                "relation_oid": relation_oid,
                "stable_row_id": stable_row_id,
                "wait_ticket": wait_ticket,
                "actor_transport_ticket": actor_ticket,
                "other_transport_ticket": other_ticket,
            }
        )
    _validate_event(event)
    return event


class EventDecoder:
    """Incremental stream decoder with bounded storage and explicit EOF."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._total_bytes = 0
        self._next_sequence = 1
        self._ended = False

    def feed(self, data: bytes | bytearray | memoryview) -> tuple[Event, ...]:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise EventError("stream input must be bytes-like")
        if isinstance(data, memoryview):
            try:
                chunk_size = data.nbytes
            except ValueError as error:
                raise EventError("stream input memoryview is released") from error
        else:
            chunk_size = len(data)
        if self._ended and chunk_size:
            raise EventError("bytes arrived after RUN_END")
        remaining_bytes = MAX_STREAM_BYTES - self._total_bytes
        if chunk_size > remaining_bytes:
            raise EventError("event stream exceeds its fixed byte budget")
        if isinstance(data, memoryview):
            if data.c_contiguous:
                self._buffer.extend(data.cast("B"))
            else:
                self._buffer.extend(data.tobytes())
        else:
            self._buffer.extend(data)
        self._total_bytes += chunk_size
        events: list[Event] = []
        while len(self._buffer) >= _PREFIX.size:
            (body_length,) = _PREFIX.unpack_from(self._buffer)
            if body_length > MAX_BODY_LENGTH:
                raise EventError("frame body exceeds the v1 maximum")
            if body_length < _HEADER.size:
                raise EventError("frame body is shorter than the common header")
            frame_length = _PREFIX.size + body_length
            if len(self._buffer) < frame_length:
                break
            frame = bytes(self._buffer[:frame_length])
            del self._buffer[:frame_length]
            event = decode_frame(frame)
            if event.sequence != self._next_sequence:
                raise EventError(
                    f"event sequence {event.sequence} received, expected {self._next_sequence}"
                )
            self._next_sequence += 1
            if event.kind == Kind.RUN_END:
                if self._buffer:
                    raise EventError("event bytes trail RUN_END in the same read")
                self._ended = True
            events.append(event)
        return tuple(events)

    def finish(self) -> None:
        """Assert EOF arrived exactly after RUN_END and a complete frame."""

        if self._buffer:
            raise EventError("EOF truncated an event frame")
        if not self._ended:
            raise EventError("EOF arrived before RUN_END")


def _begin_operation_for(event: Event) -> str:
    spec = _DISPATCH_BY_IDENTITY.get((event.actor_peer, event.actor_query_ordinal))
    if spec is None or spec.operation not in _BEGIN_OPERATIONS:
        raise EventError("TXN_BEGIN does not map to a scheduled explicit BEGIN")
    return spec.operation


def _pair_matches(
    event: Event,
    *,
    actor_peer: Peer,
    other_peer: Peer,
    actor_operation: str,
    other_operation: str,
    actor_txn: tuple[int, int],
    other_txn: tuple[int, int],
    actor_ticket: int,
    other_ticket: int,
    wait_ticket: int,
) -> bool:
    actor_spec = _DISPATCH_BY_OPERATION[actor_operation]
    other_spec = _DISPATCH_BY_OPERATION[other_operation]
    return (
        event.actor_peer == actor_peer
        and event.other_peer == other_peer
        and event.actor_query_ordinal == actor_spec.ordinal
        and event.other_query_ordinal == other_spec.ordinal
        and (event.actor_book_id, event.actor_xid) == actor_txn
        and (event.other_book_id, event.other_xid) == other_txn
        and event.relation_oid == EXPECTED_RELATION_OID
        and event.stable_row_id == EXPECTED_STABLE_ROW_ID
        and event.wait_ticket == wait_ticket
        and event.actor_transport_ticket == actor_ticket
        and event.other_transport_ticket == other_ticket
    )


class EventValidator:
    """Incremental, sideband-only validator for the fixed 59-query run.

    The driver calls ``mark_release_sent`` only after completely writing the
    authorized A release query. It calls ``observe_waiter_bytes`` on the first
    B response byte and retains those bytes itself until the response is ready
    and the SQL comparator has accepted them.
    """

    def __init__(self) -> None:
        self._dispatch_index = 0
        self._dispatch_tickets: dict[str, int] = {}
        self._begin_txns: dict[str, tuple[int, int]] = {}
        self._seen_xids: set[int] = set()
        self._book_id: int | None = None
        self._last_transport_ticket = 0
        self._last_sequence = 0
        self._pending_begin: str | None = None
        self._waits = [_WaitState(case) for case in _WAIT_CASES]
        self._wait_index = 0
        self._ended = False
        self._frame_count = 0

    def _active_wait(self) -> _WaitState | None:
        if self._wait_index >= len(self._waits):
            return None
        return self._waits[self._wait_index]

    def _find_wait(self, operation: str) -> _WaitState:
        for state in self._waits:
            if operation in (
                state.case.blocked_operation,
                state.case.release_operation,
            ):
                return state
        raise EventError(f"operation {operation!r} is not a wait operation")

    def _progress(self) -> ValidationProgress:
        next_dispatch = (
            EXPECTED_DISPATCHES[self._dispatch_index].operation
            if self._dispatch_index < len(EXPECTED_DISPATCHES)
            else None
        )
        active = self._active_wait()
        authorized_release = None
        if active is not None and active.blocked is not None and not active.release_sent:
            authorized_release = active.case.release_operation
        ready = tuple(
            state.case.blocked_operation
            for state in self._waits
            if state.reply_ready is not None and state.waiter_bytes_seen
        )
        return ValidationProgress(next_dispatch, authorized_release, ready, self._ended)

    @property
    def progress(self) -> ValidationProgress:
        return self._progress()

    def accept(self, event: Event) -> ValidationProgress:
        """Validate one already decoded record and return current gate state."""

        if self._ended:
            raise EventError("event received after RUN_END")
        _validate_event(event)
        if event.sequence != self._last_sequence + 1:
            raise EventError(
                f"event sequence {event.sequence} received, expected {self._last_sequence + 1}"
            )
        self._last_sequence = event.sequence
        self._frame_count += 1
        if self._pending_begin is not None and event.kind != Kind.TXN_BEGIN:
            raise EventError("TXN_BEGIN must immediately follow its Query dispatch")

        if event.kind == Kind.QUERY_DISPATCH:
            self._accept_dispatch(event)
        elif event.kind == Kind.TXN_BEGIN:
            self._accept_begin(event)
        elif event.kind == Kind.BLOCKED:
            self._accept_blocked(event)
        elif event.kind == Kind.TXN_TERMINAL:
            self._accept_terminal(event)
        elif event.kind == Kind.WAKE_PENDING_RECHECK:
            self._accept_wake(event)
        elif event.kind == Kind.RECHECK_RESULT:
            self._accept_recheck(event)
        elif event.kind == Kind.REPLY_READY:
            self._accept_reply_ready(event)
        elif event.kind == Kind.RUN_END:
            self._accept_end(event)
        else:  # Kind is closed, retain a fail-closed guard for future edits.
            raise EventError(f"unsupported event kind {event.kind!r}")
        return self._progress()

    def _accept_dispatch(self, event: Event) -> None:
        if self._pending_begin is not None:
            raise EventError("a new Query arrived before the prior BEGIN identity")
        if self._dispatch_index >= len(EXPECTED_DISPATCHES):
            raise EventError("extra Query dispatch after the fixed 59-query run")
        spec = EXPECTED_DISPATCHES[self._dispatch_index]
        if (event.actor_peer, event.actor_query_ordinal) != (spec.peer, spec.ordinal):
            raise EventError(
                f"dispatch {self._dispatch_index + 1} must be "
                f"{spec.operation} on {spec.peer.name} ordinal {spec.ordinal}"
            )
        if event.actor_transport_ticket <= self._last_transport_ticket:
            raise EventError("transport tickets must increase in global dispatch order")
        self._last_transport_ticket = event.actor_transport_ticket
        self._dispatch_tickets[spec.operation] = event.actor_transport_ticket

        for state in self._waits:
            if spec.operation == state.case.release_operation:
                if not state.release_sent or state.blocked is None:
                    raise EventError("holder release dispatch has no prior validated Blocked authorization")
            if spec.operation == state.case.release_operation:
                state.release_transport_ticket = event.actor_transport_ticket
            if spec.operation == state.case.blocked_operation and state.blocked is not None:
                raise EventError("duplicate blocked-query dispatch")

        if spec.operation in _BEGIN_OPERATIONS:
            self._pending_begin = spec.operation
        self._dispatch_index += 1

        if spec.operation.endswith(".b_commit") or spec.operation.endswith("_b_commit"):
            for state in self._waits:
                if state.case.blocked_operation in self._dispatch_tickets:
                    if spec.operation == state.case.blocked_operation.replace("b_recheck", "b_commit"):
                        if not state.waiter_response_accepted:
                            raise EventError("B commit dispatched before its waiter response was accepted")

    def _accept_begin(self, event: Event) -> None:
        if self._pending_begin is None:
            raise EventError("unexpected TXN_BEGIN without a dispatched explicit BEGIN")
        operation = _begin_operation_for(event)
        if operation != self._pending_begin:
            raise EventError("TXN_BEGIN maps to the wrong physical Query")
        expected = _DISPATCH_BY_OPERATION[operation]
        if event.actor_peer != expected.peer or event.actor_query_ordinal != expected.ordinal:
            raise EventError("TXN_BEGIN physical query identity is wrong")
        if event.actor_transport_ticket != self._dispatch_tickets.get(operation):
            raise EventError("TXN_BEGIN transport ticket differs from its Query dispatch")
        if self._book_id is None:
            self._book_id = event.actor_book_id
        elif event.actor_book_id != self._book_id:
            raise EventError("all explicit transactions must use the same book")
        if event.actor_xid in self._seen_xids:
            raise EventError("runtime xid was reused")
        self._seen_xids.add(event.actor_xid)
        self._begin_txns[operation] = (event.actor_book_id, event.actor_xid)
        self._pending_begin = None

    def _case_for_blocked_event(self, event: Event) -> _WaitState:
        state = self._active_wait()
        if state is None:
            raise EventError("extra Blocked event after both RC wait cases")
        if state.blocked is not None:
            raise EventError("duplicate Blocked event for the active RC case")
        if state.case.blocked_operation not in self._dispatch_tickets:
            raise EventError("Blocked event arrived before B's predicate Query dispatch")
        return state

    def _accept_blocked(self, event: Event) -> None:
        state = self._case_for_blocked_event(event)
        case = state.case
        holder_spec = _DISPATCH_BY_OPERATION[case.holder_operation]
        waiter_spec = _DISPATCH_BY_OPERATION[case.blocked_operation]
        holder_begin = case.name + ".a_begin"
        waiter_begin = case.name + ".b_begin"
        holder_txn = self._begin_txns.get(holder_begin)
        waiter_txn = self._begin_txns.get(waiter_begin)
        if holder_txn is None or waiter_txn is None:
            raise EventError("both A and B BEGIN identities are required before Blocked")
        if event.relation_oid != EXPECTED_RELATION_OID or event.stable_row_id != EXPECTED_STABLE_ROW_ID:
            raise EventError("Blocked must identify the exact seeded row-1 lock key")
        if not _pair_matches(
            event,
            actor_peer=Peer.B,
            other_peer=Peer.A,
            actor_operation=case.blocked_operation,
            other_operation=case.holder_operation,
            actor_txn=waiter_txn,
            other_txn=holder_txn,
            actor_ticket=self._dispatch_tickets[case.blocked_operation],
            other_ticket=self._dispatch_tickets[case.holder_operation],
            wait_ticket=event.wait_ticket,
        ):
            raise EventError("Blocked waiter, holder, key, ordinal, or transport correlation differs")
        if any(previous.blocked and previous.blocked.wait_ticket == event.wait_ticket for previous in self._waits):
            raise EventError("lock wait ticket was reused")
        if self._book_id != event.actor_book_id or event.actor_book_id != event.other_book_id:
            raise EventError("Blocked participants must share the recorded scheduler book")
        state.blocked = event

    def _require_active_wait(self, event: Event, *, stage: str) -> _WaitState:
        state = self._active_wait()
        if state is None or state.blocked is None:
            raise EventError(f"{stage} arrived without a validated Blocked event")
        return state

    def _wait_pair(self, state: _WaitState) -> Event:
        assert state.blocked is not None
        return state.blocked

    def _accept_terminal(self, event: Event) -> None:
        state = self._require_active_wait(event, stage="TXN_TERMINAL")
        blocked = self._wait_pair(state)
        case = state.case
        expected_actor = self._begin_txns[case.name + ".a_begin"]
        expected_other = self._begin_txns[case.name + ".b_begin"]
        release_ticket = self._dispatch_tickets.get(case.release_operation)
        if not state.release_sent or release_ticket is None:
            raise EventError("TXN_TERMINAL arrived before the authorized A release dispatch")
        if event.value != int(case.terminal_outcome):
            raise EventError("holder terminal outcome differs from the RC case")
        if not _pair_matches(
            event,
            actor_peer=Peer.A,
            other_peer=Peer.B,
            actor_operation=case.release_operation,
            other_operation=case.blocked_operation,
            actor_txn=expected_actor,
            other_txn=expected_other,
            actor_ticket=release_ticket,
            other_ticket=blocked.actor_transport_ticket,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("holder terminal record does not match the blocked request")
        if state.terminal is not None:
            raise EventError("duplicate holder terminal event")
        state.terminal = event

    def _accept_wake(self, event: Event) -> None:
        state = self._require_active_wait(event, stage="WAKE_PENDING_RECHECK")
        blocked = self._wait_pair(state)
        case = state.case
        if state.terminal is None:
            raise EventError("wake arrived before the matching holder terminal event")
        if not _pair_matches(
            event,
            actor_peer=Peer.A,
            other_peer=Peer.B,
            actor_operation=case.release_operation,
            other_operation=case.blocked_operation,
            actor_txn=self._begin_txns[case.name + ".a_begin"],
            other_txn=self._begin_txns[case.name + ".b_begin"],
            actor_ticket=state.release_transport_ticket,
            other_ticket=blocked.actor_transport_ticket,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("wake does not identify the exact held row and blocked request")
        if state.wake is not None:
            raise EventError("duplicate wake event")
        state.wake = event

    def _accept_recheck(self, event: Event) -> None:
        state = self._require_active_wait(event, stage="RECHECK_RESULT")
        blocked = self._wait_pair(state)
        case = state.case
        if state.wake is None:
            raise EventError("recheck arrived before the matching wake")
        if event.value != int(case.recheck_result):
            raise EventError("predicate recheck result differs from the RC case")
        if not _pair_matches(
            event,
            actor_peer=Peer.B,
            other_peer=Peer.A,
            actor_operation=case.blocked_operation,
            other_operation=case.release_operation,
            actor_txn=self._begin_txns[case.name + ".b_begin"],
            other_txn=self._begin_txns[case.name + ".a_begin"],
            actor_ticket=blocked.actor_transport_ticket,
            other_ticket=state.release_transport_ticket,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("recheck does not identify the exact blocked request")
        if state.recheck is not None:
            raise EventError("duplicate predicate recheck event")
        state.recheck = event

    def _accept_reply_ready(self, event: Event) -> None:
        state = self._require_active_wait(event, stage="REPLY_READY")
        blocked = self._wait_pair(state)
        case = state.case
        if state.recheck is None:
            raise EventError("waiter reply became ready before predicate recheck")
        if event.value != int(ReadyStatus.IN_TRANSACTION):
            raise EventError("waiter UPDATE reply must carry ReadyForQuery T")
        if not _pair_matches(
            event,
            actor_peer=Peer.B,
            other_peer=Peer.A,
            actor_operation=case.blocked_operation,
            other_operation=case.release_operation,
            actor_txn=self._begin_txns[case.name + ".b_begin"],
            other_txn=self._begin_txns[case.name + ".a_begin"],
            actor_ticket=blocked.actor_transport_ticket,
            other_ticket=state.release_transport_ticket,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("waiter reply-ready record does not match the blocked request")
        if state.reply_ready is not None:
            raise EventError("duplicate waiter reply-ready event")
        state.reply_ready = event

    def _accept_end(self, event: Event) -> None:
        if self._pending_begin is not None:
            raise EventError("RUN_END arrived before a BEGIN identity")
        if self._dispatch_index != len(EXPECTED_DISPATCHES):
            raise EventError("RUN_END arrived before all 59 scheduled Query dispatches")
        if len(self._begin_txns) != 12:
            raise EventError("RUN_END requires all twelve explicit BEGIN identities")
        if self._frame_count != EXPECTED_FRAME_COUNT:
            raise EventError(f"RUN_END arrived after {self._frame_count} frames, expected 82")
        if event.records_before_end != self._frame_count - 1:
            raise EventError("RUN_END count does not match preceding records")
        if self._wait_index != len(self._waits):
            raise EventError("RUN_END arrived before both waiter replies were accepted")
        self._ended = True

    def mark_release_sent(self, operation: str) -> ValidationProgress:
        """Record that the driver fully wrote the authorized A release query."""

        state = self._active_wait()
        if state is None or state.blocked is None:
            raise EventError("A release cannot be sent before validated Blocked")
        if operation != state.case.release_operation:
            raise EventError("release operation does not match the active RC wait case")
        if state.release_sent:
            raise EventError("holder release was already sent")
        if self._dispatch_index >= len(EXPECTED_DISPATCHES):
            raise EventError("no scheduled release dispatch remains")
        expected = EXPECTED_DISPATCHES[self._dispatch_index]
        if expected.operation != operation or expected.peer != Peer.A:
            raise EventError("release is not the next globally scheduled Query")
        state.release_sent = True
        return self._progress()

    def observe_waiter_bytes(self, operation: str) -> ResponseDisposition:
        """Note the first or later B response bytes without accepting them.

        The caller owns the bounded raw-byte buffer. Bytes before a complete A
        release write are a protocol failure. Post-release bytes are buffered
        until the exact terminal, wake, recheck, and reply-ready records arrive.
        """

        state = self._find_wait(operation)
        if operation != state.case.blocked_operation:
            raise EventError("only the blocked B Query has a waiter response")
        if not state.release_sent:
            raise EventError("waiter wire bytes arrived before A release was sent")
        if state.waiter_response_accepted:
            raise EventError("waiter bytes arrived after the response was accepted")
        state.waiter_bytes_seen = True
        if state.reply_ready is None:
            return ResponseDisposition.BUFFER
        return ResponseDisposition.READY_TO_ACCEPT

    def accept_waiter_response(self, operation: str) -> ValidationProgress:
        """Mark a fully framed waiter response accepted by the SQL comparator."""

        state = self._find_wait(operation)
        if operation != state.case.blocked_operation:
            raise EventError("only the blocked B Query can be accepted as a waiter response")
        if not state.waiter_bytes_seen or state.reply_ready is None:
            raise EventError("waiter response requires buffered bytes and matching REPLY_READY")
        if state.waiter_response_accepted:
            raise EventError("waiter response was already accepted")
        state.waiter_response_accepted = True
        if state is not self._active_wait():
            raise EventError("waiter responses were accepted out of case order")
        self._wait_index += 1
        return self._progress()

    def finish(self) -> None:
        """Require a semantically complete run after EventDecoder.finish()."""

        if not self._ended:
            raise EventError("semantic event stream is missing RUN_END")


def decode_stream(data: bytes) -> tuple[Event, ...]:
    """Decode a complete bounded event stream and require its RUN_END."""

    decoder = EventDecoder()
    result = decoder.feed(data)
    decoder.finish()
    return result


def read_event_stream(
    sock: object,
    deadline: float,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[Event, ...]:
    """Read a complete stream to EOF under one absolute monotonic deadline.

    The live barrier controller normally feeds ``EventDecoder`` and
    ``EventValidator`` incrementally. This bounded convenience path is useful
    for offline socket tests and startup validation. It never renews the
    caller's deadline after a fragment or interrupted wait.
    """

    if isinstance(deadline, bool) or not isinstance(deadline, (int, float)):
        raise EventError("deadline must be a finite monotonic timestamp")
    try:
        absolute_deadline = float(deadline)
    except (OverflowError, ValueError) as error:
        raise EventError("deadline must be a finite monotonic timestamp") from error
    if not math.isfinite(absolute_deadline):
        raise EventError("deadline must be a finite monotonic timestamp")
    decoder = EventDecoder()
    events: list[Event] = []
    while True:
        remaining = absolute_deadline - clock()
        if remaining <= 0:
            raise EventError("event stream deadline expired")
        try:
            readable, _, _ = select.select([sock], [], [], remaining)
        except InterruptedError:
            continue
        except (OSError, ValueError, TypeError) as error:
            raise EventError(f"cannot wait for event stream: {error}") from error
        if not readable:
            raise EventError("event stream deadline expired")
        try:
            chunk = sock.recv(4096)  # type: ignore[attr-defined]
        except (BlockingIOError, InterruptedError):
            continue
        except OSError as error:
            raise EventError(f"cannot read event stream: {error}") from error
        if not chunk:
            decoder.finish()
            return tuple(events)
        events.extend(decoder.feed(chunk))
