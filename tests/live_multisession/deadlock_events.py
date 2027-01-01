"""Bounded v2 sideband decoder and validator for the fixed deadlock run.

This module validates synthetic or future live owner-event bytes. It does not
drive SQL, inspect backend protocol responses, or establish live BloodPG
concurrency.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
import struct
from typing import Final


VERSION: Final = 2
MAX_BODY_LENGTH: Final = 92
MAX_FRAME_LENGTH: Final = 4 + MAX_BODY_LENGTH
MAX_STREAM_BYTES: Final = 8192
EXPECTED_FRAME_COUNT: Final = 31
EXPECTED_RECORDS_BEFORE_END: Final = 30
EXPECTED_RELATION_OID: Final = 16400
EXPECTED_WAL_TRANSACTION_ID: Final = 2
EXPECTED_TERMINAL_LSN: Final = 5
EXPECTED_CERTIFIED_END: Final = 12472

_PREFIX = struct.Struct("!I")
_HEADER = struct.Struct("!HBBBBHQII")
_U64 = struct.Struct("!Q")
_BEGIN = struct.Struct("!QQQ")
_PAIR = struct.Struct("!QQQQIQQQQ")
_VICTIM = struct.Struct("!QQQQQQ")
_REPLY_READY = struct.Struct("!QB5s2s")
_PUBLICATION = struct.Struct("!QQQQQ")
_RUN_END = struct.Struct("!QQ")


class EventError(ValueError):
    """The v2 sideband bytes or fixed event chronology are invalid."""


class Peer(IntEnum):
    NONE = 0
    A = 1
    B = 2


class Kind(IntEnum):
    QUERY_DISPATCH = 1
    TXN_BEGIN = 2
    BLOCKED = 3
    WAKE = 5
    RECHECK = 6
    REPLY_READY = 7
    RUN_END = 8
    DEADLOCK_VICTIM = 9
    PUBLICATION_COMMITTED = 10


class ReadyStatus(IntEnum):
    IDLE = 1
    IN_TRANSACTION = 2
    FAILED = 3


class BackendClass(IntEnum):
    COMMAND_COMPLETE = ord("C")
    ERROR = ord("E")
    ROW_DESCRIPTION = ord("T")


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
    backend_class: BackendClass | None = None
    sqlstate: str | None = None
    victim_book_id: int = 0
    victim_xid: int = 0
    survivor_book_id: int = 0
    survivor_xid: int = 0
    victim_wait_ticket: int = 0
    survivor_wait_ticket: int = 0
    wal_transaction_id: int = 0
    terminal_lsn: int = 0
    certified_end: int = 0
    records_before_end: int = 0
    final_certified_end: int = 0


@dataclass(frozen=True)
class DispatchSpec:
    operation: str
    peer: Peer
    ordinal: int


@dataclass(frozen=True)
class ValidationProgress:
    next_event_kind: Kind | None
    next_event_operation: str | None
    next_dispatch_operation: str | None
    blocked_operations: tuple[str, ...]
    ready_operations: tuple[str, ...]
    complete: bool


@dataclass(frozen=True)
class _Stage:
    kind: Kind
    operation: str | None


EXPECTED_DISPATCHES: Final = (
    DispatchSpec("A1", Peer.A, 1),  # BEGIN READ COMMITTED
    DispatchSpec("A2", Peer.A, 2),  # UPDATE id=1 to 11
    DispatchSpec("B1", Peer.B, 1),  # BEGIN READ COMMITTED
    DispatchSpec("B2", Peer.B, 2),  # UPDATE id=2 to 201
    DispatchSpec("A3", Peer.A, 3),  # UPDATE id=2 to 111, waits on B2
    DispatchSpec("B3", Peer.B, 3),  # UPDATE id=1 to 222, victim
    DispatchSpec("B4", Peer.B, 4),  # failed-block SELECT
    DispatchSpec("B5", Peer.B, 5),  # ROLLBACK
    DispatchSpec("B6", Peer.B, 6),  # baseline SELECT before A4 commit
    DispatchSpec("A4", Peer.A, 4),  # COMMIT
    DispatchSpec("B7", Peer.B, 7),  # final rows SELECT
)
_DISPATCH_BY_OPERATION = {spec.operation: spec for spec in EXPECTED_DISPATCHES}
_BEGIN_FOR_OPERATION = {"A1": "A1", "B1": "B1"}
_BEGIN_BY_ACTOR = {Peer.A: "A1", Peer.B: "B1"}


def _event_plan() -> tuple[_Stage, ...]:
    stages: list[_Stage] = []

    def dispatch(operation: str) -> None:
        stages.append(_Stage(Kind.QUERY_DISPATCH, operation))

    def begin(operation: str) -> None:
        stages.append(_Stage(Kind.TXN_BEGIN, operation))

    def ready(operation: str) -> None:
        stages.append(_Stage(Kind.REPLY_READY, operation))

    dispatch("A1")
    begin("A1")
    ready("A1")
    dispatch("A2")
    ready("A2")
    dispatch("B1")
    begin("B1")
    ready("B1")
    dispatch("B2")
    ready("B2")
    dispatch("A3")
    stages.append(_Stage(Kind.BLOCKED, "A3"))
    dispatch("B3")
    stages.extend(
        (
            _Stage(Kind.BLOCKED, "B3"),
            _Stage(Kind.WAKE, "A3"),
            _Stage(Kind.DEADLOCK_VICTIM, "B3"),
        )
    )
    ready("B3")
    stages.append(_Stage(Kind.RECHECK, "A3"))
    ready("A3")
    dispatch("B4")
    ready("B4")
    dispatch("B5")
    ready("B5")
    dispatch("B6")
    ready("B6")
    dispatch("A4")
    stages.append(_Stage(Kind.PUBLICATION_COMMITTED, "A4"))
    ready("A4")
    dispatch("B7")
    ready("B7")
    stages.append(_Stage(Kind.RUN_END, None))
    return tuple(stages)


_EVENT_PLAN: Final = _event_plan()
if len(_EVENT_PLAN) != EXPECTED_FRAME_COUNT:
    raise AssertionError("deadlock event plan must contain exactly 31 records")


def _uint(value: int, bits: int, name: str, *, zero_ok: bool = True) -> None:
    lower = 0 if zero_ok else 1
    if type(value) is not int or value < lower or value >= 1 << bits:
        raise EventError(f"{name} must be an unsigned {bits}-bit integer in [{lower}, {1 << bits})")


def _require_zero(event: Event, *names: str) -> None:
    for name in names:
        if getattr(event, name) != 0:
            raise EventError(f"{event.kind.name} has nonzero unused field {name}")


def _validate_event(event: Event) -> None:
    if not isinstance(event, Event):
        raise EventError("event must be an Event")
    if type(event.kind) is not Kind or type(event.actor_peer) is not Peer or type(event.other_peer) is not Peer:
        raise EventError("event kind and peer fields must use their v2 enum types")
    _uint(event.sequence, 64, "event sequence", zero_ok=False)
    _uint(event.actor_query_ordinal, 32, "actor query ordinal")
    _uint(event.other_query_ordinal, 32, "other query ordinal")
    _uint(event.value, 8, "event value")

    kind = event.kind
    actor = event.actor_peer
    other = event.other_peer
    if kind in (Kind.QUERY_DISPATCH, Kind.TXN_BEGIN, Kind.REPLY_READY, Kind.PUBLICATION_COMMITTED):
        if actor == Peer.NONE or other != Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError(f"{kind.name} requires one actor and a nonzero actor ordinal")
        if event.other_query_ordinal != 0:
            raise EventError(f"{kind.name} requires a zero other ordinal")
    elif kind == Kind.RUN_END:
        if actor != Peer.NONE or other != Peer.NONE or event.actor_query_ordinal or event.other_query_ordinal:
            raise EventError("RUN_END requires zero peers and query ordinals")
        if event.value != 0:
            raise EventError("RUN_END value must be zero")
    else:
        if actor == Peer.NONE or other == Peer.NONE or actor == other:
            raise EventError(f"{kind.name} requires distinct physical peers")
        if event.actor_query_ordinal == 0 or event.other_query_ordinal == 0:
            raise EventError(f"{kind.name} requires nonzero query ordinals")

    if kind == Kind.QUERY_DISPATCH:
        if event.value != 0:
            raise EventError("QUERY_DISPATCH value must be zero")
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid",
            "relation_oid", "stable_row_id", "wait_ticket", "other_transport_ticket",
            "victim_book_id", "victim_xid", "survivor_book_id", "survivor_xid",
            "victim_wait_ticket", "survivor_wait_ticket", "wal_transaction_id",
            "terminal_lsn", "certified_end", "records_before_end", "final_certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError("QUERY_DISPATCH has unused reply fields")
        return

    if kind == Kind.TXN_BEGIN:
        if event.value != 0:
            raise EventError("TXN_BEGIN value must be zero")
        _uint(event.actor_book_id, 64, "actor book id", zero_ok=False)
        _uint(event.actor_xid, 64, "actor xid", zero_ok=False)
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _require_zero(
            event,
            "other_book_id", "other_xid", "relation_oid", "stable_row_id", "wait_ticket",
            "other_transport_ticket", "victim_book_id", "victim_xid", "survivor_book_id",
            "survivor_xid", "victim_wait_ticket", "survivor_wait_ticket", "wal_transaction_id",
            "terminal_lsn", "certified_end", "records_before_end", "final_certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError("TXN_BEGIN has unused reply fields")
        return

    if kind in (Kind.BLOCKED, Kind.WAKE, Kind.RECHECK):
        _uint(event.actor_book_id, 64, "actor book id", zero_ok=False)
        _uint(event.actor_xid, 64, "actor xid", zero_ok=False)
        _uint(event.other_book_id, 64, "other book id", zero_ok=False)
        _uint(event.other_xid, 64, "other xid", zero_ok=False)
        _uint(event.relation_oid, 32, "relation oid", zero_ok=False)
        _uint(event.stable_row_id, 64, "stable row id", zero_ok=False)
        _uint(event.wait_ticket, 64, "wait ticket", zero_ok=False)
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _uint(event.other_transport_ticket, 64, "other transport ticket", zero_ok=False)
        if kind in (Kind.BLOCKED, Kind.WAKE) and event.value != 0:
            raise EventError(f"{kind.name} value must be zero")
        if kind == Kind.RECHECK and event.value not in (1, 2):
            raise EventError("RECHECK value must be accepted (1) or rejected (2)")
        _require_zero(
            event,
            "victim_book_id", "victim_xid", "survivor_book_id", "survivor_xid",
            "victim_wait_ticket", "survivor_wait_ticket", "wal_transaction_id", "terminal_lsn",
            "certified_end", "records_before_end", "final_certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError(f"{kind.name} has unused reply fields")
        return

    if kind == Kind.REPLY_READY:
        _uint(event.actor_transport_ticket, 64, "reply transport ticket", zero_ok=False)
        try:
            status = ReadyStatus(event.value)
        except ValueError as error:
            raise EventError("REPLY_READY status must be I, T, or E") from error
        if type(event.backend_class) is not BackendClass:
            raise EventError("REPLY_READY backend class must be C, E, or T")
        is_error = event.backend_class == BackendClass.ERROR
        if (status == ReadyStatus.FAILED) != is_error:
            raise EventError("REPLY_READY status and backend class disagree")
        if is_error:
            if not isinstance(event.sqlstate, str) or len(event.sqlstate) != 5:
                raise EventError("error REPLY_READY requires a five-byte SQLSTATE")
            try:
                state_bytes = event.sqlstate.encode("ascii")
            except UnicodeEncodeError as error:
                raise EventError("SQLSTATE must be ASCII") from error
            if len(state_bytes) != 5 or any(not (48 <= byte <= 57 or 65 <= byte <= 90) for byte in state_bytes):
                raise EventError("SQLSTATE must contain five uppercase ASCII letters or digits")
        elif event.sqlstate is not None:
            raise EventError("non-error REPLY_READY must have zero SQLSTATE bytes")
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "other_transport_ticket", "victim_book_id",
            "victim_xid", "survivor_book_id", "survivor_xid", "victim_wait_ticket",
            "survivor_wait_ticket", "wal_transaction_id", "terminal_lsn", "certified_end",
            "records_before_end", "final_certified_end",
        )
        return

    if kind == Kind.DEADLOCK_VICTIM:
        if event.value != 0:
            raise EventError("DEADLOCK_VICTIM value must be zero")
        for name in (
            "victim_book_id", "victim_xid", "survivor_book_id", "survivor_xid",
            "victim_wait_ticket", "survivor_wait_ticket",
        ):
            _uint(getattr(event, name), 64, name.replace("_", " "), zero_ok=False)
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "actor_transport_ticket", "other_transport_ticket",
            "wal_transaction_id", "terminal_lsn", "certified_end", "records_before_end",
            "final_certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError("DEADLOCK_VICTIM has unused reply fields")
        return

    if kind == Kind.PUBLICATION_COMMITTED:
        if event.value != 0:
            raise EventError("PUBLICATION_COMMITTED value must be zero")
        for name in ("actor_book_id", "actor_xid", "wal_transaction_id", "terminal_lsn", "certified_end"):
            _uint(getattr(event, name), 64, name.replace("_", " "), zero_ok=False)
        _require_zero(
            event,
            "other_book_id", "other_xid", "relation_oid", "stable_row_id", "wait_ticket",
            "actor_transport_ticket", "other_transport_ticket", "victim_book_id", "victim_xid",
            "survivor_book_id", "survivor_xid", "victim_wait_ticket", "survivor_wait_ticket",
            "records_before_end", "final_certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError("PUBLICATION_COMMITTED has unused reply fields")
        return

    if kind == Kind.RUN_END:
        _uint(event.records_before_end, 64, "records before end")
        _uint(event.final_certified_end, 64, "final certified end", zero_ok=False)
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "actor_transport_ticket", "other_transport_ticket",
            "victim_book_id", "victim_xid", "survivor_book_id", "survivor_xid",
            "victim_wait_ticket", "survivor_wait_ticket", "wal_transaction_id", "terminal_lsn",
            "certified_end",
        )
        if event.backend_class is not None or event.sqlstate is not None:
            raise EventError("RUN_END has unused reply fields")
        return

    raise EventError(f"unsupported event kind {kind!r}")


def _body_length(kind: Kind) -> int:
    payload_size = {
        Kind.QUERY_DISPATCH: _U64.size,
        Kind.TXN_BEGIN: _BEGIN.size,
        Kind.BLOCKED: _PAIR.size,
        Kind.WAKE: _PAIR.size,
        Kind.RECHECK: _PAIR.size,
        Kind.REPLY_READY: _REPLY_READY.size,
        Kind.RUN_END: _RUN_END.size,
        Kind.DEADLOCK_VICTIM: _VICTIM.size,
        Kind.PUBLICATION_COMMITTED: _PUBLICATION.size,
    }[kind]
    return _HEADER.size + payload_size


def encode_event(event: Event) -> bytes:
    """Encode one canonical v2 event frame for offline fixtures."""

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
    kind = event.kind
    if kind == Kind.QUERY_DISPATCH:
        payload = _U64.pack(event.actor_transport_ticket)
    elif kind == Kind.TXN_BEGIN:
        payload = _BEGIN.pack(event.actor_book_id, event.actor_xid, event.actor_transport_ticket)
    elif kind in (Kind.BLOCKED, Kind.WAKE, Kind.RECHECK):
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
    elif kind == Kind.REPLY_READY:
        sqlstate = event.sqlstate.encode("ascii") if event.sqlstate is not None else bytes(5)
        payload = _REPLY_READY.pack(event.actor_transport_ticket, int(event.backend_class), sqlstate, bytes(2))
    elif kind == Kind.RUN_END:
        payload = _RUN_END.pack(event.records_before_end, event.final_certified_end)
    elif kind == Kind.DEADLOCK_VICTIM:
        payload = _VICTIM.pack(
            event.victim_book_id,
            event.victim_xid,
            event.survivor_book_id,
            event.survivor_xid,
            event.victim_wait_ticket,
            event.survivor_wait_ticket,
        )
    elif kind == Kind.PUBLICATION_COMMITTED:
        payload = _PUBLICATION.pack(
            event.actor_book_id,
            event.actor_xid,
            event.wal_transaction_id,
            event.terminal_lsn,
            event.certified_end,
        )
    else:
        raise EventError(f"unsupported event kind {kind!r}")
    body = header + payload
    if len(body) != _body_length(kind):
        raise EventError(f"{kind.name} body length must be exactly {_body_length(kind)}")
    return _PREFIX.pack(len(body)) + body


def decode_frame(frame: bytes) -> Event:
    """Decode exactly one complete, length-prefixed v2 event frame."""

    if not isinstance(frame, bytes):
        raise EventError("frame must be bytes")
    if len(frame) < _PREFIX.size:
        raise EventError("truncated length prefix")
    (body_length,) = _PREFIX.unpack_from(frame)
    if body_length > MAX_BODY_LENGTH:
        raise EventError("frame body exceeds the v2 maximum")
    if body_length < _HEADER.size:
        raise EventError("frame body is shorter than the common header")
    if len(frame) != _PREFIX.size + body_length:
        raise EventError("frame byte count does not equal its length prefix")
    return _decode_body(frame[_PREFIX.size :])


def _decode_body(body: bytes) -> Event:
    if len(body) < _HEADER.size:
        raise EventError("event body is shorter than the common header")
    version, raw_kind, raw_actor, raw_other, value, reserved, sequence, actor_ordinal, other_ordinal = (
        _HEADER.unpack_from(body)
    )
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
    expected_length = _body_length(kind)
    if len(body) != expected_length:
        raise EventError(f"{kind.name} body length must be exactly {expected_length}")

    event = Event(kind, actor, other, value, sequence, actor_ordinal, other_ordinal)
    payload = body[_HEADER.size :]
    if kind == Kind.QUERY_DISPATCH:
        (ticket,) = _U64.unpack(payload)
        event = Event(**{**event.__dict__, "actor_transport_ticket": ticket})
    elif kind == Kind.TXN_BEGIN:
        book_id, xid, ticket = _BEGIN.unpack(payload)
        event = Event(**{**event.__dict__, "actor_book_id": book_id, "actor_xid": xid, "actor_transport_ticket": ticket})
    elif kind in (Kind.BLOCKED, Kind.WAKE, Kind.RECHECK):
        actor_book, actor_xid, other_book, other_xid, relation, row, wait_ticket, actor_ticket, other_ticket = _PAIR.unpack(payload)
        event = Event(
            **{
                **event.__dict__,
                "actor_book_id": actor_book,
                "actor_xid": actor_xid,
                "other_book_id": other_book,
                "other_xid": other_xid,
                "relation_oid": relation,
                "stable_row_id": row,
                "wait_ticket": wait_ticket,
                "actor_transport_ticket": actor_ticket,
                "other_transport_ticket": other_ticket,
            }
        )
    elif kind == Kind.REPLY_READY:
        ticket, raw_class, raw_sqlstate, reserved_tail = _REPLY_READY.unpack(payload)
        if reserved_tail != bytes(2):
            raise EventError("REPLY_READY reserved bytes must be zero")
        try:
            backend_class = BackendClass(raw_class)
        except ValueError as error:
            raise EventError("unknown REPLY_READY backend class") from error
        if backend_class == BackendClass.ERROR:
            try:
                sqlstate = raw_sqlstate.decode("ascii")
            except UnicodeDecodeError as error:
                raise EventError("SQLSTATE must be ASCII") from error
        else:
            if raw_sqlstate != bytes(5):
                raise EventError("non-error REPLY_READY SQLSTATE bytes must be zero")
            sqlstate = None
        event = Event(**{**event.__dict__, "actor_transport_ticket": ticket, "backend_class": backend_class, "sqlstate": sqlstate})
    elif kind == Kind.RUN_END:
        count, certified_end = _RUN_END.unpack(payload)
        event = Event(**{**event.__dict__, "records_before_end": count, "final_certified_end": certified_end})
        if count != sequence - 1:
            raise EventError("RUN_END record count must equal event_seq minus one")
    elif kind == Kind.DEADLOCK_VICTIM:
        victim_book, victim_xid, survivor_book, survivor_xid, victim_wait, survivor_wait = _VICTIM.unpack(payload)
        event = Event(
            **{
                **event.__dict__,
                "victim_book_id": victim_book,
                "victim_xid": victim_xid,
                "survivor_book_id": survivor_book,
                "survivor_xid": survivor_xid,
                "victim_wait_ticket": victim_wait,
                "survivor_wait_ticket": survivor_wait,
            }
        )
    elif kind == Kind.PUBLICATION_COMMITTED:
        book, xid, wal_txn, terminal_lsn, certified_end = _PUBLICATION.unpack(payload)
        event = Event(
            **{
                **event.__dict__,
                "actor_book_id": book,
                "actor_xid": xid,
                "wal_transaction_id": wal_txn,
                "terminal_lsn": terminal_lsn,
                "certified_end": certified_end,
            }
        )
    _validate_event(event)
    return event


class EventDecoder:
    """Incremental stream decoder with an 8 KiB byte budget and exact EOF."""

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
        if chunk_size > MAX_STREAM_BYTES - self._total_bytes:
            raise EventError("event stream exceeds its fixed byte budget")
        if isinstance(data, memoryview):
            try:
                if data.c_contiguous:
                    self._buffer.extend(data.cast("B"))
                else:
                    self._buffer.extend(data.tobytes())
            except (TypeError, ValueError) as error:
                raise EventError(f"cannot normalize stream memoryview: {error}") from error
        else:
            self._buffer.extend(data)
        self._total_bytes += chunk_size

        events: list[Event] = []
        while len(self._buffer) >= _PREFIX.size:
            (body_length,) = _PREFIX.unpack_from(self._buffer)
            if body_length > MAX_BODY_LENGTH:
                raise EventError("frame body exceeds the v2 maximum")
            if body_length < _HEADER.size:
                raise EventError("frame body is shorter than the common header")
            frame_length = _PREFIX.size + body_length
            if len(self._buffer) < frame_length:
                break
            frame = bytes(self._buffer[:frame_length])
            del self._buffer[:frame_length]
            event = decode_frame(frame)
            if event.sequence != self._next_sequence:
                raise EventError(f"event sequence {event.sequence} received, expected {self._next_sequence}")
            self._next_sequence += 1
            if event.kind == Kind.RUN_END:
                if self._buffer:
                    raise EventError("event bytes trail RUN_END in the same read")
                self._ended = True
            events.append(event)
        return tuple(events)

    def finish(self) -> None:
        """Assert EOF arrived just after RUN_END and a complete frame."""

        if self._buffer:
            raise EventError("EOF truncated an event frame")
        if not self._ended:
            raise EventError("EOF arrived before RUN_END")


def decode_stream(data: bytes | bytearray | memoryview) -> tuple[Event, ...]:
    """Decode a complete, bounded event stream and require its RUN_END."""

    decoder = EventDecoder()
    events = decoder.feed(data)
    decoder.finish()
    return events


def _pair_matches(
    event: Event,
    *,
    waiter_operation: str,
    holder_operation: str,
    row_id: int,
    transactions: dict[str, tuple[int, int]],
    tickets: dict[str, int],
    wait_ticket: int | None = None,
) -> bool:
    waiter_spec = _DISPATCH_BY_OPERATION[waiter_operation]
    holder_spec = _DISPATCH_BY_OPERATION[holder_operation]
    waiter_txn = transactions[_BEGIN_BY_ACTOR[waiter_spec.peer]]
    holder_txn = transactions[_BEGIN_BY_ACTOR[holder_spec.peer]]
    return (
        event.actor_peer == waiter_spec.peer
        and event.other_peer == holder_spec.peer
        and event.actor_query_ordinal == waiter_spec.ordinal
        and event.other_query_ordinal == holder_spec.ordinal
        and (event.actor_book_id, event.actor_xid) == waiter_txn
        and (event.other_book_id, event.other_xid) == holder_txn
        and event.relation_oid == EXPECTED_RELATION_OID
        and event.stable_row_id == row_id
        and (wait_ticket is None or event.wait_ticket == wait_ticket)
        and event.actor_transport_ticket == tickets[waiter_operation]
        and event.other_transport_ticket == tickets[holder_operation]
    )


class EventValidator:
    """Strict incremental validator for the fixed 11-query deadlock trace."""

    def __init__(self) -> None:
        self._stage_index = 0
        self._dispatch_index = 0
        self._last_transport_ticket = 0
        self._dispatch_tickets: dict[str, int] = {}
        self._transactions: dict[str, tuple[int, int]] = {}
        self._seen_xids: set[int] = set()
        self._book_id: int | None = None
        self._blocked: dict[str, Event] = {}
        self._seen_wait_tickets: set[int] = set()
        self._ready_operations: list[str] = []
        self._publication_end: int | None = None
        self._last_sequence = 0
        self._ended = False

    def _progress(self) -> ValidationProgress:
        stage = _EVENT_PLAN[self._stage_index] if self._stage_index < len(_EVENT_PLAN) else None
        return ValidationProgress(
            next_event_kind=stage.kind if stage else None,
            next_event_operation=stage.operation if stage else None,
            next_dispatch_operation=(
                stage.operation if stage is not None and stage.kind == Kind.QUERY_DISPATCH else None
            ),
            blocked_operations=tuple(operation for operation in ("A3", "B3") if operation in self._blocked),
            ready_operations=tuple(self._ready_operations),
            complete=self._ended,
        )

    @property
    def progress(self) -> ValidationProgress:
        return self._progress()

    def accept(self, event: Event) -> ValidationProgress:
        """Validate one already decoded event and return incremental gates."""

        if self._ended:
            raise EventError("event received after RUN_END")
        _validate_event(event)
        if event.sequence != self._last_sequence + 1:
            raise EventError(f"event sequence {event.sequence} received, expected {self._last_sequence + 1}")
        if self._stage_index >= len(_EVENT_PLAN):
            raise EventError("extra event after the fixed trace")
        stage = _EVENT_PLAN[self._stage_index]
        if event.kind != stage.kind:
            expected_name = stage.kind.name if stage.kind else "unknown"
            raise EventError(f"event {self._stage_index + 1} must be {expected_name}")
        operation = stage.operation

        if event.kind == Kind.QUERY_DISPATCH:
            self._accept_dispatch(event, operation)
        elif event.kind == Kind.TXN_BEGIN:
            self._accept_begin(event, operation)
        elif event.kind == Kind.BLOCKED:
            self._accept_blocked(event, operation)
        elif event.kind == Kind.WAKE:
            self._accept_wake(event)
        elif event.kind == Kind.RECHECK:
            self._accept_recheck(event)
        elif event.kind == Kind.DEADLOCK_VICTIM:
            self._accept_victim(event)
        elif event.kind == Kind.REPLY_READY:
            self._accept_reply_ready(event, operation)
        elif event.kind == Kind.PUBLICATION_COMMITTED:
            self._accept_publication(event)
        elif event.kind == Kind.RUN_END:
            self._accept_end(event)
        else:
            raise EventError(f"unsupported event kind {event.kind!r}")

        self._last_sequence = event.sequence
        self._stage_index += 1
        if event.kind == Kind.RUN_END:
            self._ended = True
        return self._progress()

    def _require_operation_header(self, event: Event, operation: str) -> DispatchSpec:
        spec = _DISPATCH_BY_OPERATION[operation]
        if event.actor_peer != spec.peer or event.actor_query_ordinal != spec.ordinal:
            raise EventError(f"event identity must match {operation} on {spec.peer.name} ordinal {spec.ordinal}")
        return spec

    def _accept_dispatch(self, event: Event, operation: str | None) -> None:
        if operation is None or self._dispatch_index >= len(EXPECTED_DISPATCHES):
            raise EventError("extra Query dispatch after the fixed 11-query run")
        spec = EXPECTED_DISPATCHES[self._dispatch_index]
        if operation != spec.operation:
            raise EventError("internal dispatch plan is inconsistent")
        self._require_operation_header(event, operation)
        if event.actor_transport_ticket <= self._last_transport_ticket:
            raise EventError("transport tickets must increase in global dispatch order")
        self._last_transport_ticket = event.actor_transport_ticket
        self._dispatch_tickets[operation] = event.actor_transport_ticket
        self._dispatch_index += 1

    def _accept_begin(self, event: Event, operation: str | None) -> None:
        if operation not in _BEGIN_FOR_OPERATION:
            raise EventError("TXN_BEGIN does not immediately follow a scheduled BEGIN dispatch")
        assert operation is not None
        self._require_operation_header(event, operation)
        if event.actor_transport_ticket != self._dispatch_tickets.get(operation):
            raise EventError("TXN_BEGIN transport ticket differs from its Query dispatch")
        if self._book_id is None:
            self._book_id = event.actor_book_id
        elif event.actor_book_id != self._book_id:
            raise EventError("all transactions must share one scheduler book")
        if event.actor_xid in self._seen_xids:
            raise EventError("runtime xid was reused")
        self._seen_xids.add(event.actor_xid)
        self._transactions[operation] = (event.actor_book_id, event.actor_xid)

    def _accept_blocked(self, event: Event, operation: str | None) -> None:
        if operation not in ("A3", "B3"):
            raise EventError("BLOCKED does not map to a scheduled wait")
        assert operation is not None
        waiter, holder, row_id = ("A3", "B2", 2) if operation == "A3" else ("B3", "A2", 1)
        if not _pair_matches(
            event,
            waiter_operation=waiter,
            holder_operation=holder,
            row_id=row_id,
            transactions=self._transactions,
            tickets=self._dispatch_tickets,
        ):
            raise EventError(f"BLOCKED correlation differs from the exact {waiter}/{holder} row-{row_id} edge")
        if event.wait_ticket in self._seen_wait_tickets:
            raise EventError("lock wait ticket was reused")
        self._seen_wait_tickets.add(event.wait_ticket)
        self._blocked[operation] = event

    def _accept_wake(self, event: Event) -> None:
        blocked = self._blocked.get("A3")
        if blocked is None or not _pair_matches(
            event,
            waiter_operation="A3",
            holder_operation="B2",
            row_id=2,
            transactions=self._transactions,
            tickets=self._dispatch_tickets,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("WAKE must repeat the exact first blocked edge A3/B2 on row 2")

    def _accept_recheck(self, event: Event) -> None:
        blocked = self._blocked.get("A3")
        if event.value != 1 or blocked is None or not _pair_matches(
            event,
            waiter_operation="A3",
            holder_operation="B2",
            row_id=2,
            transactions=self._transactions,
            tickets=self._dispatch_tickets,
            wait_ticket=blocked.wait_ticket,
        ):
            raise EventError("RECHECK must accept and repeat the exact first blocked edge A3/B2")

    def _accept_victim(self, event: Event) -> None:
        edge_a = self._blocked.get("A3")
        edge_b = self._blocked.get("B3")
        if edge_a is None or edge_b is None:
            raise EventError("DEADLOCK_VICTIM requires both validated wait edges")
        txn_a = self._transactions["A1"]
        txn_b = self._transactions["B1"]
        if txn_b[1] <= txn_a[1]:
            raise EventError("B must have the greatest runtime xid and be the deadlock victim")
        if (
            event.actor_peer != Peer.B
            or event.other_peer != Peer.A
            or event.actor_query_ordinal != 3
            or event.other_query_ordinal != 3
            or (event.victim_book_id, event.victim_xid) != txn_b
            or (event.survivor_book_id, event.survivor_xid) != txn_a
            or event.victim_wait_ticket != edge_b.wait_ticket
            or event.survivor_wait_ticket != edge_a.wait_ticket
        ):
            raise EventError("DEADLOCK_VICTIM must identify B3 as victim and A3 as survivor")

    def _accept_reply_ready(self, event: Event, operation: str | None) -> None:
        if operation is None:
            raise EventError("REPLY_READY has no scheduled Query")
        self._require_operation_header(event, operation)
        if event.actor_transport_ticket != self._dispatch_tickets.get(operation):
            raise EventError("REPLY_READY transport ticket differs from its Query dispatch")
        expected = {
            "A1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None),
            "A2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None),
            "B1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None),
            "B2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None),
            "A3": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None),
            "B3": (ReadyStatus.FAILED, BackendClass.ERROR, "40P01"),
            "B4": (ReadyStatus.FAILED, BackendClass.ERROR, "25P02"),
            "B5": (ReadyStatus.IDLE, BackendClass.COMMAND_COMPLETE, None),
            "B6": (ReadyStatus.IDLE, BackendClass.ROW_DESCRIPTION, None),
            "A4": (ReadyStatus.IDLE, BackendClass.COMMAND_COMPLETE, None),
            "B7": (ReadyStatus.IDLE, BackendClass.ROW_DESCRIPTION, None),
        }[operation]
        actual = (ReadyStatus(event.value), event.backend_class, event.sqlstate)
        if actual != expected:
            raise EventError(f"REPLY_READY metadata differs from the fixed {operation} outcome")
        self._ready_operations.append(operation)

    def _accept_publication(self, event: Event) -> None:
        self._require_operation_header(event, "A4")
        transaction = self._transactions.get("A1")
        if transaction is None or (event.actor_book_id, event.actor_xid) != transaction:
            raise EventError("publication identity differs from A's transaction")
        if (
            event.wal_transaction_id != EXPECTED_WAL_TRANSACTION_ID
            or event.terminal_lsn != EXPECTED_TERMINAL_LSN
            or event.certified_end != EXPECTED_CERTIFIED_END
        ):
            raise EventError("publication receipt metadata differs from the independently derived fixture")
        self._publication_end = event.certified_end

    def _accept_end(self, event: Event) -> None:
        if self._stage_index != EXPECTED_FRAME_COUNT - 1 or self._dispatch_index != len(EXPECTED_DISPATCHES):
            raise EventError("RUN_END arrived before all 30 preceding records and 11 dispatches")
        if len(self._transactions) != 2 or len(self._ready_operations) != len(EXPECTED_DISPATCHES):
            raise EventError("RUN_END requires both BEGIN identities and every reply-ready record")
        if self._publication_end is None or event.records_before_end != EXPECTED_RECORDS_BEFORE_END:
            raise EventError("RUN_END requires the exact preceding record count and a validated receipt")
        if event.records_before_end != event.sequence - 1:
            raise EventError("RUN_END count must equal event_seq minus one")
        if event.final_certified_end != self._publication_end:
            raise EventError("RUN_END certified end differs from the validated publication receipt")

    def finish(self) -> None:
        """Require a semantically complete run after EventDecoder.finish()."""

        if not self._ended:
            raise EventError("semantic event stream is missing RUN_END")


__all__ = [
    "BackendClass",
    "DispatchSpec",
    "Event",
    "EventDecoder",
    "EventError",
    "EventValidator",
    "EXPECTED_CERTIFIED_END",
    "EXPECTED_DISPATCHES",
    "EXPECTED_FRAME_COUNT",
    "EXPECTED_RECORDS_BEFORE_END",
    "EXPECTED_RELATION_OID",
    "EXPECTED_TERMINAL_LSN",
    "EXPECTED_WAL_TRANSACTION_ID",
    "Kind",
    "MAX_BODY_LENGTH",
    "MAX_FRAME_LENGTH",
    "MAX_STREAM_BYTES",
    "Peer",
    "ReadyStatus",
    "VERSION",
    "ValidationProgress",
    "decode_frame",
    "decode_stream",
    "encode_event",
]
