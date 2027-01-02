"""Bounded v3 decoder and validator for the fixed unique-conflict wait trace.

The module validates a test-only sideband stream. It does not drive SQL,
inspect backend frames, verify a recorder's event provenance, or prove live
BloodPG behavior.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
import re
import struct
from typing import Final, Iterator


VERSION: Final = 3
MAX_EVENT_BODY_BYTES: Final = 84
MAX_FRAME_BYTES: Final = 4 + MAX_EVENT_BODY_BYTES
MAX_STREAM_BYTES: Final = 1_024
MAX_DISPATCHES: Final = 5
MAX_EXPLICIT_BEGINS: Final = 2
MAX_WAIT_CHAINS: Final = 1
MAX_RECORDS: Final = 18
EXPECTED_RELATION_OID: Final = 16_401
EXPECTED_RESERVATION_VALUE: Final = 99
EXPECTED_RECHECK_ROW_ID: Final = 2
EXPECTED_COMMIT_RECORDS: Final = 18
EXPECTED_ABORT_RECORDS: Final = 17
EXPECTED_COMMIT_BYTES: Final = 944
EXPECTED_ABORT_BYTES: Final = 876

_PREFIX = struct.Struct("!I")
_HEADER = struct.Struct("!HBBBBHQII")
_U64 = struct.Struct("!Q")
_BEGIN = struct.Struct("!QQQ")
_PAIR = struct.Struct("!QQQQIB3sIQ")
_PUBLICATION = struct.Struct("!QQQQQ")
_REPLY = struct.Struct("!QB5s2s")
_RUN_END = struct.Struct("!QB7s")


class EventError(ValueError):
    """A frame, stream, or fixed event trace is invalid."""


class Peer(IntEnum):
    NONE = 0
    A = 1
    B = 2


class Kind(IntEnum):
    QUERY_DISPATCH = 1
    TXN_BEGIN = 2
    BLOCKED = 3
    PUBLICATION_COMMITTED = 4
    TXN_TERMINAL = 5
    WAKE_PENDING_RECHECK = 6
    RECHECK_RESULT = 7
    REPLY_READY = 8
    RUN_END = 9


class UniqueColumn(IntEnum):
    FIRST = 1
    SECOND = 2


class ReadyStatus(IntEnum):
    IDLE = 1
    IN_TRANSACTION = 2
    FAILED = 3


class BackendClass(IntEnum):
    COMMAND_COMPLETE = ord("C")
    ERROR = ord("E")


class ReleaseOutcome(IntEnum):
    COMMITTED = 1
    ABORTED = 2


class RecheckResult(IntEnum):
    ACCEPTED = 1
    REJECTED = 2


@dataclass(frozen=True)
class TransactionIdentity:
    book_id: int
    xid: int


@dataclass(frozen=True)
class UniqueInt4Reservation:
    relation_oid: int
    column: UniqueColumn
    value: int


@dataclass(frozen=True)
class WaitEvidence:
    waiter: TransactionIdentity
    holder: TransactionIdentity
    reservation: UniqueInt4Reservation
    wait_ticket: int


@dataclass(frozen=True)
class PublicationReceipt:
    book_id: int
    holder_xid: int
    wal_transaction_id: int
    terminal_lsn: int
    wal_end: int


@dataclass(frozen=True)
class Event:
    kind: Kind
    actor_peer: Peer
    other_peer: Peer
    value: int
    sequence: int
    actor_query_ordinal: int
    other_query_ordinal: int
    transport_ticket: int = 0
    transaction: TransactionIdentity | None = None
    wait: WaitEvidence | None = None
    row_id: int = 0
    publication: PublicationReceipt | None = None
    backend_class: BackendClass | None = None
    sqlstate: str | None = None
    records_before_end: int = 0


@dataclass(frozen=True)
class DispatchSpec:
    operation: str
    peer: Peer
    ordinal: int
    ticket: int


@dataclass(frozen=True)
class ValidationProgress:
    next_event_kind: Kind | None
    next_event_kinds: tuple[Kind, ...]
    next_event_operation: str | None
    next_dispatch_operation: str | None
    blocked_validated: bool
    release_allowed: bool
    publication_committed: bool
    waiter_resume_allowed: bool
    ready_operations: tuple[str, ...]
    outcome: ReleaseOutcome | None
    record_count: int
    stream_bytes: int
    complete: bool


@dataclass(frozen=True)
class _Stage:
    kind: Kind
    operation: str | None


EXPECTED_DISPATCHES: Final = (
    DispatchSpec("A1", Peer.A, 1, 1),
    DispatchSpec("A2", Peer.A, 2, 2),
    DispatchSpec("B1", Peer.B, 1, 3),
    DispatchSpec("B2", Peer.B, 2, 4),
    DispatchSpec("A3", Peer.A, 3, 5),
)
_DISPATCH_BY_OPERATION = {item.operation: item for item in EXPECTED_DISPATCHES}
_BEGIN_OPERATIONS = frozenset(("A1", "B1"))
_EVENT_PREFIX: Final = (
    _Stage(Kind.QUERY_DISPATCH, "A1"),
    _Stage(Kind.TXN_BEGIN, "A1"),
    _Stage(Kind.REPLY_READY, "A1"),
    _Stage(Kind.QUERY_DISPATCH, "A2"),
    _Stage(Kind.REPLY_READY, "A2"),
    _Stage(Kind.QUERY_DISPATCH, "B1"),
    _Stage(Kind.TXN_BEGIN, "B1"),
    _Stage(Kind.REPLY_READY, "B1"),
    _Stage(Kind.QUERY_DISPATCH, "B2"),
    _Stage(Kind.BLOCKED, "B2"),
    _Stage(Kind.QUERY_DISPATCH, "A3"),
)
_BODY_LENGTHS: Final = {
    Kind.QUERY_DISPATCH: 32,
    Kind.TXN_BEGIN: 48,
    Kind.BLOCKED: 76,
    Kind.PUBLICATION_COMMITTED: 64,
    Kind.TXN_TERMINAL: 76,
    Kind.WAKE_PENDING_RECHECK: 76,
    Kind.RECHECK_RESULT: 84,
    Kind.REPLY_READY: 40,
    Kind.RUN_END: 40,
}


def _uint(value: int, bits: int, name: str, *, zero_ok: bool = True) -> None:
    minimum = 0 if zero_ok else 1
    if type(value) is not int or value < minimum or value >= 1 << bits:
        raise EventError(
            f"{name} must be an unsigned {bits}-bit integer in "
            f"[{minimum}, {1 << bits})"
        )


def _int4(value: int, name: str) -> None:
    if type(value) is not int or value < -(1 << 31) or value >= 1 << 31:
        raise EventError(f"{name} must be a signed 32-bit integer")


def _identity(identity: TransactionIdentity, name: str) -> None:
    if type(identity) is not TransactionIdentity:
        raise EventError(f"{name} must be a typed transaction identity")
    _uint(identity.book_id, 64, f"{name} book id", zero_ok=False)
    _uint(identity.xid, 64, f"{name} xid", zero_ok=False)


def _wait(wait: WaitEvidence) -> None:
    if type(wait) is not WaitEvidence:
        raise EventError("wait payload must be typed WaitEvidence")
    _identity(wait.waiter, "waiter")
    _identity(wait.holder, "holder")
    if wait.waiter == wait.holder:
        raise EventError("waiter and holder transaction identities must differ")
    if wait.waiter.book_id != wait.holder.book_id:
        raise EventError("waiter and holder must share one scheduler book")
    if type(wait.reservation) is not UniqueInt4Reservation:
        raise EventError("wait reservation must be typed UniqueInt4Reservation")
    _uint(wait.reservation.relation_oid, 32, "reservation relation OID", zero_ok=False)
    if type(wait.reservation.column) is not UniqueColumn:
        raise EventError("reservation column must use UniqueColumn")
    _int4(wait.reservation.value, "reservation value")
    _uint(wait.wait_ticket, 64, "wait ticket", zero_ok=False)


def _empty_payload(event: Event, *, except_fields: tuple[str, ...] = ()) -> None:
    defaults: tuple[tuple[str, object], ...] = (
        ("transport_ticket", 0),
        ("transaction", None),
        ("wait", None),
        ("row_id", 0),
        ("publication", None),
        ("backend_class", None),
        ("sqlstate", None),
        ("records_before_end", 0),
    )
    allowed = frozenset(except_fields)
    for field, default in defaults:
        if field in allowed:
            continue
        actual = getattr(event, field)
        if (type(default) is int and (type(actual) is not int or actual != default)) or (
            default is None and actual is not None
        ):
            raise EventError(f"{event.kind.name} has unused field {field}")


def _validate_event(event: Event) -> None:
    if type(event) is not Event:
        raise EventError("event must be an Event")
    if type(event.kind) is not Kind:
        raise EventError("event kind must use its v3 enum type")
    if type(event.actor_peer) is not Peer or type(event.other_peer) is not Peer:
        raise EventError("event peers must use their v3 enum types")
    _uint(event.sequence, 64, "event sequence", zero_ok=False)
    _uint(event.actor_query_ordinal, 32, "actor Query ordinal")
    _uint(event.other_query_ordinal, 32, "other Query ordinal")
    _uint(event.value, 8, "kind-specific value")

    kind = event.kind
    if kind == Kind.RUN_END:
        if event.actor_peer != Peer.NONE or event.other_peer != Peer.NONE:
            raise EventError("RUN_END requires zero peers")
        if event.actor_query_ordinal or event.other_query_ordinal:
            raise EventError("RUN_END requires zero Query ordinals")
        try:
            ReleaseOutcome(event.value)
        except ValueError as error:
            raise EventError("RUN_END has an unknown release outcome") from error
        _uint(event.records_before_end, 64, "RUN_END prior record count")
        _empty_payload(event, except_fields=("records_before_end",))
        return

    if kind == Kind.REPLY_READY:
        if event.actor_peer == Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError("REPLY_READY requires one actor and nonzero Query ordinal")
        if event.other_peer == Peer.NONE:
            if event.other_query_ordinal != 0:
                raise EventError("single-actor REPLY_READY requires a zero other ordinal")
        elif event.other_peer == event.actor_peer or event.other_query_ordinal == 0:
            raise EventError("paired REPLY_READY requires distinct peers and nonzero ordinals")
        try:
            ReadyStatus(event.value)
        except ValueError as error:
            raise EventError("REPLY_READY has an unknown ReadyForQuery status") from error
        _uint(event.transport_ticket, 64, "REPLY_READY transport ticket", zero_ok=False)
        if type(event.backend_class) is not BackendClass:
            raise EventError("REPLY_READY requires a typed backend class")
        if event.backend_class == BackendClass.COMMAND_COMPLETE:
            if event.sqlstate is not None:
                raise EventError("successful REPLY_READY must not carry SQLSTATE")
        elif event.backend_class == BackendClass.ERROR:
            if type(event.sqlstate) is not str or re.fullmatch(r"[0-9A-Z]{5}", event.sqlstate) is None:
                raise EventError("error REPLY_READY requires a five-byte uppercase SQLSTATE")
        _empty_payload(event, except_fields=("transport_ticket", "backend_class", "sqlstate"))
        return

    if kind in (Kind.BLOCKED, Kind.TXN_TERMINAL, Kind.WAKE_PENDING_RECHECK, Kind.RECHECK_RESULT):
        if (
            event.actor_peer == Peer.NONE
            or event.other_peer == Peer.NONE
            or event.actor_peer == event.other_peer
            or event.actor_query_ordinal == 0
            or event.other_query_ordinal == 0
        ):
            raise EventError(f"{kind.name} requires distinct peers and nonzero Query ordinals")
        if event.wait is None:
            raise EventError(f"{kind.name} requires typed wait evidence")
        _wait(event.wait)
        if kind == Kind.TXN_TERMINAL:
            try:
                ReleaseOutcome(event.value)
            except ValueError as error:
                raise EventError("TXN_TERMINAL has an unknown release outcome") from error
            _empty_payload(event, except_fields=("wait",))
        elif kind == Kind.RECHECK_RESULT:
            try:
                RecheckResult(event.value)
            except ValueError as error:
                raise EventError("RECHECK_RESULT has an unknown result") from error
            _uint(event.row_id, 64, "RECHECK_RESULT row ID", zero_ok=False)
            _empty_payload(event, except_fields=("wait", "row_id"))
        else:
            if event.value != 0:
                raise EventError(f"{kind.name} value must be zero")
            _empty_payload(event, except_fields=("wait",))
        return

    if kind == Kind.PUBLICATION_COMMITTED:
        if (
            event.actor_peer == Peer.NONE
            or event.other_peer == Peer.NONE
            or event.actor_peer == event.other_peer
            or event.actor_query_ordinal == 0
            or event.other_query_ordinal == 0
        ):
            raise EventError("PUBLICATION_COMMITTED requires distinct peers and nonzero ordinals")
        if event.value != 0 or type(event.publication) is not PublicationReceipt:
            raise EventError("PUBLICATION_COMMITTED requires a typed receipt and zero value")
        _uint(event.publication.book_id, 64, "publication book id", zero_ok=False)
        _uint(event.publication.holder_xid, 64, "publication holder xid", zero_ok=False)
        _uint(event.publication.wal_transaction_id, 64, "WAL transaction ID", zero_ok=False)
        _uint(event.publication.terminal_lsn, 64, "terminal LSN", zero_ok=False)
        _uint(event.publication.wal_end, 64, "WAL end", zero_ok=False)
        _empty_payload(event, except_fields=("publication",))
        return

    if kind in (Kind.QUERY_DISPATCH, Kind.TXN_BEGIN):
        if event.actor_peer == Peer.NONE or event.other_peer != Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError(f"{kind.name} requires one actor and nonzero Query ordinal")
        if event.other_query_ordinal != 0 or event.value != 0:
            raise EventError(f"{kind.name} requires zero other ordinal and value")
        _uint(event.transport_ticket, 64, f"{kind.name} transport ticket", zero_ok=False)
        if kind == Kind.TXN_BEGIN:
            if event.transaction is None:
                raise EventError("TXN_BEGIN requires a typed transaction identity")
            _identity(event.transaction, "TXN_BEGIN transaction")
            _empty_payload(event, except_fields=("transport_ticket", "transaction"))
        else:
            _empty_payload(event, except_fields=("transport_ticket",))
        return

    raise EventError(f"unsupported event kind {kind!r}")


def _body_length(kind: Kind) -> int:
    try:
        return _BODY_LENGTHS[kind]
    except KeyError as error:
        raise EventError(f"unsupported event kind {kind!r}") from error


def _signed_int4(raw_value: int) -> int:
    return raw_value - (1 << 32) if raw_value & (1 << 31) else raw_value


def encode_event(event: Event) -> bytes:
    """Encode exactly one canonical v3 frame."""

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
        payload = _U64.pack(event.transport_ticket)
    elif event.kind == Kind.TXN_BEGIN:
        assert event.transaction is not None
        payload = _BEGIN.pack(
            event.transaction.book_id,
            event.transaction.xid,
            event.transport_ticket,
        )
    elif event.kind in (Kind.BLOCKED, Kind.TXN_TERMINAL, Kind.WAKE_PENDING_RECHECK):
        assert event.wait is not None
        wait = event.wait
        payload = _PAIR.pack(
            wait.waiter.book_id,
            wait.waiter.xid,
            wait.holder.book_id,
            wait.holder.xid,
            wait.reservation.relation_oid,
            int(wait.reservation.column),
            bytes(3),
            wait.reservation.value & 0xFFFF_FFFF,
            wait.wait_ticket,
        )
    elif event.kind == Kind.PUBLICATION_COMMITTED:
        assert event.publication is not None
        receipt = event.publication
        payload = _PUBLICATION.pack(
            receipt.book_id,
            receipt.holder_xid,
            receipt.wal_transaction_id,
            receipt.terminal_lsn,
            receipt.wal_end,
        )
    elif event.kind == Kind.RECHECK_RESULT:
        assert event.wait is not None
        wait = event.wait
        payload = _PAIR.pack(
            wait.waiter.book_id,
            wait.waiter.xid,
            wait.holder.book_id,
            wait.holder.xid,
            wait.reservation.relation_oid,
            int(wait.reservation.column),
            bytes(3),
            wait.reservation.value & 0xFFFF_FFFF,
            wait.wait_ticket,
        ) + _U64.pack(event.row_id)
    elif event.kind == Kind.REPLY_READY:
        assert event.backend_class is not None
        sqlstate = event.sqlstate.encode("ascii") if event.sqlstate is not None else bytes(5)
        payload = _REPLY.pack(event.transport_ticket, int(event.backend_class), sqlstate, bytes(2))
    elif event.kind == Kind.RUN_END:
        payload = _RUN_END.pack(event.records_before_end, event.value, bytes(7))
    else:
        raise EventError(f"unsupported event kind {event.kind!r}")

    body = header + payload
    expected_length = _body_length(event.kind)
    if len(body) != expected_length:
        raise EventError(f"{event.kind.name} body length must be exactly {expected_length}")
    return _PREFIX.pack(len(body)) + body


def decode_frame(frame: bytes) -> Event:
    """Decode exactly one complete, length-prefixed v3 frame."""

    if type(frame) is not bytes:
        raise EventError("frame must be bytes")
    if len(frame) < _PREFIX.size:
        raise EventError("frame is shorter than its length prefix")
    (body_length,) = _PREFIX.unpack_from(frame)
    if body_length > MAX_EVENT_BODY_BYTES:
        raise EventError("event body exceeds the maximum length")
    if body_length < _HEADER.size:
        raise EventError("event body is shorter than the common header")
    if len(frame) != _PREFIX.size + body_length:
        raise EventError("frame byte count differs from its length prefix")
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

    payload = body[_HEADER.size :]
    event = Event(kind, actor, other, value, sequence, actor_ordinal, other_ordinal)
    if kind == Kind.QUERY_DISPATCH:
        (ticket,) = _U64.unpack(payload)
        event = Event(kind, actor, other, value, sequence, actor_ordinal, other_ordinal, transport_ticket=ticket)
    elif kind == Kind.TXN_BEGIN:
        book_id, xid, ticket = _BEGIN.unpack(payload)
        event = Event(
            kind,
            actor,
            other,
            value,
            sequence,
            actor_ordinal,
            other_ordinal,
            transport_ticket=ticket,
            transaction=TransactionIdentity(book_id, xid),
        )
    elif kind in (Kind.BLOCKED, Kind.TXN_TERMINAL, Kind.WAKE_PENDING_RECHECK, Kind.RECHECK_RESULT):
        waiter_book, waiter_xid, holder_book, holder_xid, relation_oid, raw_column, reserved, raw_int4, wait_ticket = (
            _PAIR.unpack_from(payload)
        )
        if reserved != bytes(3):
            raise EventError(f"{kind.name} reservation reserved bytes must be zero")
        try:
            column = UniqueColumn(raw_column)
        except ValueError as error:
            raise EventError("unknown unique reservation column") from error
        wait = WaitEvidence(
            TransactionIdentity(waiter_book, waiter_xid),
            TransactionIdentity(holder_book, holder_xid),
            UniqueInt4Reservation(relation_oid, column, _signed_int4(raw_int4)),
            wait_ticket,
        )
        row_id = 0
        if kind == Kind.RECHECK_RESULT:
            (row_id,) = _U64.unpack_from(payload, _PAIR.size)
        event = Event(
            kind,
            actor,
            other,
            value,
            sequence,
            actor_ordinal,
            other_ordinal,
            wait=wait,
            row_id=row_id,
        )
    elif kind == Kind.PUBLICATION_COMMITTED:
        book_id, holder_xid, wal_transaction_id, terminal_lsn, wal_end = _PUBLICATION.unpack(payload)
        event = Event(
            kind,
            actor,
            other,
            value,
            sequence,
            actor_ordinal,
            other_ordinal,
            publication=PublicationReceipt(book_id, holder_xid, wal_transaction_id, terminal_lsn, wal_end),
        )
    elif kind == Kind.REPLY_READY:
        ticket, raw_class, raw_sqlstate, reserved_tail = _REPLY.unpack(payload)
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
        event = Event(
            kind,
            actor,
            other,
            value,
            sequence,
            actor_ordinal,
            other_ordinal,
            transport_ticket=ticket,
            backend_class=backend_class,
            sqlstate=sqlstate,
        )
    elif kind == Kind.RUN_END:
        records_before_end, raw_outcome, reserved_tail = _RUN_END.unpack(payload)
        if reserved_tail != bytes(7):
            raise EventError("RUN_END reserved bytes must be zero")
        try:
            header_outcome = ReleaseOutcome(value)
        except ValueError as error:
            raise EventError("RUN_END has an unknown common-header release outcome") from error
        try:
            payload_outcome = ReleaseOutcome(raw_outcome)
        except ValueError as error:
            raise EventError("RUN_END has an unknown payload release outcome") from error
        if header_outcome != payload_outcome:
            raise EventError("RUN_END common-header and payload release outcomes differ")
        event = Event(
            kind,
            actor,
            other,
            int(header_outcome),
            sequence,
            actor_ordinal,
            other_ordinal,
            records_before_end=records_before_end,
        )

    _validate_event(event)
    return event


class EventDecoder:
    """Incremental decoder capped at 1,024 bytes and 18 records."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._stream_bytes = 0
        self._record_count = 0
        self._run_end_seen = False
        self._finished = False
        self._failed = False

    def feed(self, chunk: bytes | bytearray | memoryview) -> Iterator[Event]:
        """Yield each complete frame before examining later coalesced bytes."""

        if self._failed:
            raise EventError("decoder is failed after an earlier invalid frame")
        if self._finished:
            raise EventError("decoder input received after EOF")
        try:
            yield from self._feed(chunk)
        except EventError:
            self._failed = True
            raise

    def _feed(self, chunk: bytes | bytearray | memoryview) -> Iterator[Event]:
        try:
            view = memoryview(chunk)
        except (TypeError, ValueError) as error:
            raise EventError("decoder input must be a live bytes-like object") from error
        incoming_size = view.nbytes
        if incoming_size > MAX_STREAM_BYTES - self._stream_bytes:
            raise EventError("event stream exceeds its byte budget")
        if self._run_end_seen and incoming_size:
            raise EventError("bytes received after RUN_END")
        data = view.tobytes()
        self._stream_bytes += incoming_size
        self._buffer.extend(data)

        while True:
            if self._run_end_seen:
                if self._buffer:
                    raise EventError("bytes trail RUN_END")
                return
            if len(self._buffer) < _PREFIX.size:
                return
            (body_length,) = _PREFIX.unpack_from(self._buffer)
            if body_length > MAX_EVENT_BODY_BYTES:
                raise EventError("event body exceeds the maximum length")
            if body_length < _HEADER.size:
                raise EventError("event body is shorter than the common header")
            frame_length = _PREFIX.size + body_length
            if len(self._buffer) < frame_length:
                return
            if self._record_count >= MAX_RECORDS:
                raise EventError("event stream exceeds the record limit")
            frame = bytes(self._buffer[:frame_length])
            del self._buffer[:frame_length]
            event = decode_frame(frame)
            self._record_count += 1
            if event.kind == Kind.RUN_END:
                self._run_end_seen = True
            elif self._record_count == MAX_RECORDS:
                raise EventError("maximum record count reached before RUN_END")
            yield event

    def finish(self) -> None:
        """Mark EOF and require RUN_END with no truncated or trailing bytes."""

        if self._failed:
            raise EventError("decoder is failed after an earlier invalid frame")
        if self._finished:
            return
        try:
            if self._buffer:
                if self._run_end_seen:
                    raise EventError("bytes trail RUN_END")
                raise EventError("truncated event prefix or body at EOF")
            if not self._run_end_seen:
                raise EventError("event stream ended before RUN_END")
            self._finished = True
        except EventError:
            self._failed = True
            raise


def decode_stream(data: bytes | bytearray | memoryview) -> tuple[Event, ...]:
    """Decode a complete bounded stream, including its required EOF."""

    decoder = EventDecoder()
    events = tuple(decoder.feed(data))
    decoder.finish()
    return events


class EventValidator:
    """Incrementally validate one exact commit or rollback unique wait trace."""

    def __init__(self) -> None:
        self._prefix_index = 0
        self._tail_stage = "release"
        self._dispatch_tickets: dict[str, int] = {}
        self._transactions: dict[str, TransactionIdentity] = {}
        self._book_id: int | None = None
        self._blocked: WaitEvidence | None = None
        self._publication: PublicationReceipt | None = None
        self._outcome: ReleaseOutcome | None = None
        self._ready_operations: list[str] = []
        self._record_count = 0
        self._stream_bytes = 0
        self._ended = False
        self._finished = False
        self._failed = False

    @property
    def progress(self) -> ValidationProgress:
        if self._failed:
            raise EventError("validator is failed after an earlier invalid event or EOF")
        if self._prefix_index < len(_EVENT_PREFIX):
            stage = _EVENT_PREFIX[self._prefix_index]
            next_kinds = (stage.kind,)
            operation = stage.operation
        elif self._tail_stage == "release":
            next_kinds = (Kind.PUBLICATION_COMMITTED, Kind.TXN_TERMINAL)
            operation = None
        else:
            tail_kind = {
                "commit-terminal": Kind.TXN_TERMINAL,
                "wake": Kind.WAKE_PENDING_RECHECK,
                "holder-reply": Kind.REPLY_READY,
                "recheck": Kind.RECHECK_RESULT,
                "waiter-reply": Kind.REPLY_READY,
                "end": Kind.RUN_END,
                "done": None,
            }[self._tail_stage]
            next_kinds = (tail_kind,) if tail_kind is not None else ()
            operation = {
                "commit-terminal": "A3",
                "wake": "A3",
                "holder-reply": "A3",
                "recheck": "B2",
                "waiter-reply": "B2",
                "end": None,
                "done": None,
            }[self._tail_stage]
        next_kind = next_kinds[0] if len(next_kinds) == 1 else None
        dispatch_operation = None
        if self._prefix_index < len(_EVENT_PREFIX) and next_kind == Kind.QUERY_DISPATCH:
            dispatch_operation = operation
        return ValidationProgress(
            next_event_kind=next_kind,
            next_event_kinds=next_kinds,
            next_event_operation=operation,
            next_dispatch_operation=dispatch_operation,
            blocked_validated=self._blocked is not None,
            release_allowed=self._blocked is not None and self._prefix_index == 10,
            publication_committed=self._publication is not None,
            waiter_resume_allowed=self._tail_stage == "recheck",
            ready_operations=tuple(self._ready_operations),
            outcome=self._outcome,
            record_count=self._record_count,
            stream_bytes=self._stream_bytes,
            complete=self._ended,
        )

    def accept(self, event: Event) -> ValidationProgress:
        """Validate one event and expose gates derived from the accepted prefix."""

        if self._failed:
            raise EventError("validator is failed after an earlier invalid event")
        if self._finished:
            self._failed = True
            raise EventError("event received after validator EOF")
        if self._ended:
            self._failed = True
            raise EventError("event received after RUN_END")
        try:
            _validate_event(event)
            if event.sequence != self._record_count + 1:
                raise EventError(
                    f"event sequence {event.sequence} received, expected {self._record_count + 1}"
                )
            frame_bytes = _PREFIX.size + _body_length(event.kind)
            if frame_bytes > MAX_STREAM_BYTES - self._stream_bytes:
                raise EventError("validated trace exceeds its byte budget")
            if self._record_count >= MAX_RECORDS:
                raise EventError("validated trace exceeds its record limit")

            if self._prefix_index < len(_EVENT_PREFIX):
                self._accept_prefix(event)
            else:
                self._accept_tail(event)

            self._record_count += 1
            self._stream_bytes += frame_bytes
            if event.kind == Kind.RUN_END:
                self._ended = True
            return self.progress
        except EventError:
            self._failed = True
            raise

    def _require_header(
        self,
        event: Event,
        *,
        actor: Peer,
        actor_ordinal: int,
        other: Peer = Peer.NONE,
        other_ordinal: int = 0,
        operation: str,
    ) -> None:
        if (
            event.actor_peer != actor
            or event.actor_query_ordinal != actor_ordinal
            or event.other_peer != other
            or event.other_query_ordinal != other_ordinal
        ):
            raise EventError(f"{event.kind.name} header must match {operation}")

    def _accept_prefix(self, event: Event) -> None:
        stage = _EVENT_PREFIX[self._prefix_index]
        if event.kind != stage.kind:
            raise EventError(f"event {self._record_count + 1} must be {stage.kind.name}")
        assert stage.operation is not None
        spec = _DISPATCH_BY_OPERATION[stage.operation]

        if event.kind == Kind.QUERY_DISPATCH:
            self._require_header(
                event,
                actor=spec.peer,
                actor_ordinal=spec.ordinal,
                operation=stage.operation,
            )
            if event.transport_ticket != spec.ticket:
                raise EventError(f"{stage.operation} dispatch has the wrong transport ticket")
            self._dispatch_tickets[stage.operation] = event.transport_ticket
        elif event.kind == Kind.TXN_BEGIN:
            self._require_header(
                event,
                actor=spec.peer,
                actor_ordinal=spec.ordinal,
                operation=stage.operation,
            )
            identity = event.transaction
            if stage.operation not in _BEGIN_OPERATIONS or identity is None:
                raise EventError("TXN_BEGIN does not follow a scheduled explicit BEGIN")
            if event.transport_ticket != self._dispatch_tickets.get(stage.operation):
                raise EventError("TXN_BEGIN transport ticket differs from its Query dispatch")
            if self._book_id is None:
                next_book = identity.book_id
            elif identity.book_id != self._book_id:
                raise EventError("both explicit transactions must share one scheduler book")
            else:
                next_book = self._book_id
            if any(existing.xid == identity.xid for existing in self._transactions.values()):
                raise EventError("runtime XID was reused")
            self._book_id = next_book
            self._transactions[stage.operation] = identity
        elif event.kind == Kind.BLOCKED:
            self._accept_blocked(event)
        elif event.kind == Kind.REPLY_READY:
            self._accept_initial_reply(event, stage.operation)

        self._prefix_index += 1

    def _accept_blocked(self, event: Event) -> None:
        self._require_header(
            event,
            actor=Peer.B,
            actor_ordinal=2,
            other=Peer.A,
            other_ordinal=2,
            operation="B2 waiter blocked by A2 holder",
        )
        wait = event.wait
        waiter = self._transactions.get("B1")
        holder = self._transactions.get("A1")
        if wait is None or waiter is None or holder is None:
            raise EventError("BLOCKED lacks both begun transaction identities")
        if wait.waiter != waiter or wait.holder != holder:
            raise EventError("BLOCKED typed identities differ from B1 waiter and A1 holder")
        if (
            wait.reservation.relation_oid != EXPECTED_RELATION_OID
            or wait.reservation.column != UniqueColumn.SECOND
            or wait.reservation.value != EXPECTED_RESERVATION_VALUE
        ):
            raise EventError("BLOCKED reservation differs from relation 16401, second column, value 99")
        if self._blocked is not None:
            raise EventError("more than one unique wait chain is not allowed")
        self._blocked = wait

    def _accept_initial_reply(self, event: Event, operation: str) -> None:
        spec = _DISPATCH_BY_OPERATION[operation]
        self._require_header(
            event,
            actor=spec.peer,
            actor_ordinal=spec.ordinal,
            operation=operation,
        )
        if event.transport_ticket != self._dispatch_tickets.get(operation):
            raise EventError(f"{operation} reply transport ticket differs from its Query dispatch")
        if (
            event.value != int(ReadyStatus.IN_TRANSACTION)
            or event.backend_class != BackendClass.COMMAND_COMPLETE
            or event.sqlstate is not None
        ):
            raise EventError(f"{operation} must return CommandComplete with Ready status T")
        self._ready_operations.append(operation)

    def _accept_tail(self, event: Event) -> None:
        if self._tail_stage == "release":
            if event.kind == Kind.PUBLICATION_COMMITTED:
                self._accept_publication(event)
                self._publication = event.publication
                self._tail_stage = "commit-terminal"
                return
            if event.kind == Kind.TXN_TERMINAL:
                self._accept_terminal(event, ReleaseOutcome.ABORTED)
                self._outcome = ReleaseOutcome.ABORTED
                self._tail_stage = "wake"
                return
            raise EventError("after A3 dispatch the trace must publish commit or terminate rollback")

        if self._tail_stage == "commit-terminal":
            if event.kind != Kind.TXN_TERMINAL:
                raise EventError("published commit must be followed by TXN_TERMINAL")
            self._accept_terminal(event, ReleaseOutcome.COMMITTED)
            self._outcome = ReleaseOutcome.COMMITTED
            self._tail_stage = "wake"
            return

        if self._tail_stage == "wake":
            if event.kind != Kind.WAKE_PENDING_RECHECK:
                raise EventError("TXN_TERMINAL must be followed by WAKE_PENDING_RECHECK")
            self._accept_wait_edge(event, Kind.WAKE_PENDING_RECHECK)
            self._tail_stage = "holder-reply"
            return

        if self._tail_stage == "holder-reply":
            if event.kind != Kind.REPLY_READY:
                raise EventError("WAKE_PENDING_RECHECK must be followed by the A3 reply")
            self._accept_holder_reply(event)
            self._ready_operations.append("A3")
            self._tail_stage = "recheck"
            return

        if self._tail_stage == "recheck":
            if event.kind != Kind.RECHECK_RESULT:
                raise EventError("A3 reply must precede B2 RECHECK_RESULT")
            self._accept_recheck(event)
            self._tail_stage = "waiter-reply"
            return

        if self._tail_stage == "waiter-reply":
            if event.kind != Kind.REPLY_READY:
                raise EventError("RECHECK_RESULT must be followed by the B2 reply")
            self._accept_waiter_reply(event)
            self._ready_operations.append("B2")
            self._tail_stage = "end"
            return

        if self._tail_stage == "end":
            if event.kind != Kind.RUN_END:
                raise EventError("the final record must be RUN_END")
            self._accept_end(event)
            self._tail_stage = "done"
            return

        raise EventError("extra event after the fixed trace")

    def _accept_publication(self, event: Event) -> None:
        self._require_header(
            event,
            actor=Peer.A,
            actor_ordinal=3,
            other=Peer.B,
            other_ordinal=2,
            operation="A3 release and B2 waiter",
        )
        holder = self._transactions.get("A1")
        receipt = event.publication
        if holder is None or receipt is None:
            raise EventError("PUBLICATION_COMMITTED lacks A1 holder identity or receipt")
        if receipt.book_id != holder.book_id or receipt.holder_xid != holder.xid:
            raise EventError("publication receipt differs from the A1 holder transaction")
        if min(receipt.wal_transaction_id, receipt.terminal_lsn, receipt.wal_end) <= 0:
            raise EventError("publication receipt IDs, LSN, and WAL end must be nonzero")
        if self._publication is not None:
            raise EventError("duplicate publication receipt")

    def _accept_terminal(self, event: Event, expected: ReleaseOutcome) -> None:
        self._accept_wait_edge(event, Kind.TXN_TERMINAL)
        if event.value != int(expected):
            raise EventError(f"TXN_TERMINAL outcome must be {expected.name}")
        if expected == ReleaseOutcome.COMMITTED and self._publication is None:
            raise EventError("committed terminal requires a validated publication receipt first")
        if expected == ReleaseOutcome.ABORTED and self._publication is not None:
            raise EventError("aborted terminal cannot follow a publication receipt")

    def _accept_wait_edge(self, event: Event, kind: Kind) -> None:
        if event.kind != kind:
            raise EventError(f"expected {kind.name}")
        self._require_header(
            event,
            actor=Peer.A,
            actor_ordinal=3,
            other=Peer.B,
            other_ordinal=2,
            operation="A3 release and B2 waiter",
        )
        if self._blocked is None or event.wait != self._blocked:
            raise EventError(f"{kind.name} must repeat the exact BLOCKED transaction and wait ticket")

    def _accept_holder_reply(self, event: Event) -> None:
        self._require_header(
            event,
            actor=Peer.A,
            actor_ordinal=3,
            other=Peer.B,
            other_ordinal=2,
            operation="A3 release and B2 waiter",
        )
        if (
            event.transport_ticket != self._dispatch_tickets.get("A3")
            or event.value != int(ReadyStatus.IDLE)
            or event.backend_class != BackendClass.COMMAND_COMPLETE
            or event.sqlstate is not None
        ):
            raise EventError("A3 release reply must be ticket 5 CommandComplete with Ready status I")

    def _accept_recheck(self, event: Event) -> None:
        self._require_header(
            event,
            actor=Peer.B,
            actor_ordinal=2,
            other=Peer.A,
            other_ordinal=3,
            operation="B2 waiter recheck after A3 release",
        )
        if self._blocked is None or event.wait != self._blocked:
            raise EventError("RECHECK_RESULT must repeat the exact BLOCKED transaction and wait ticket")
        if event.row_id != EXPECTED_RECHECK_ROW_ID:
            raise EventError("RECHECK_RESULT must name actual row ID 2")
        expected = (
            RecheckResult.REJECTED
            if self._outcome == ReleaseOutcome.COMMITTED
            else RecheckResult.ACCEPTED
        )
        if event.value != int(expected):
            raise EventError(f"RECHECK_RESULT must be {expected.name.lower()} after release")

    def _accept_waiter_reply(self, event: Event) -> None:
        self._require_header(
            event,
            actor=Peer.B,
            actor_ordinal=2,
            other=Peer.A,
            other_ordinal=3,
            operation="B2 waiter recheck after A3 release",
        )
        if event.transport_ticket != self._dispatch_tickets.get("B2"):
            raise EventError("B2 reply transport ticket differs from its Query dispatch")
        if self._outcome == ReleaseOutcome.COMMITTED:
            expected = (ReadyStatus.FAILED, BackendClass.ERROR, "23505")
        else:
            expected = (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE, None)
        actual = (ReadyStatus(event.value), event.backend_class, event.sqlstate)
        if actual != expected:
            raise EventError("B2 reply status, class, or SQLSTATE differs from release outcome")

    def _accept_end(self, event: Event) -> None:
        if self._outcome is None:
            raise EventError("RUN_END requires a validated transaction terminal")
        expected_records = 17 if self._outcome == ReleaseOutcome.COMMITTED else 16
        if event.value != int(self._outcome):
            raise EventError("RUN_END outcome differs from TXN_TERMINAL")
        if event.records_before_end != expected_records or event.records_before_end != self._record_count:
            raise EventError(f"RUN_END prior record count must be {expected_records}")
        if self._record_count + 1 != (
            EXPECTED_COMMIT_RECORDS if self._outcome == ReleaseOutcome.COMMITTED else EXPECTED_ABORT_RECORDS
        ):
            raise EventError("RUN_END total record count differs from release outcome")
        if (self._publication is not None) != (self._outcome == ReleaseOutcome.COMMITTED):
            raise EventError("publication presence differs from release outcome")

    def finish(self) -> None:
        """Require one complete fixed trace; call after EventDecoder.finish()."""

        if self._failed:
            raise EventError("validator is failed after an earlier invalid event")
        if self._finished:
            return
        if not self._ended:
            self._failed = True
            raise EventError("trace is incomplete or missing RUN_END")
        self._finished = True


def validate_stream(data: bytes | bytearray | memoryview) -> EventValidator:
    """Decode, validate, and require EOF for one complete fixed trace."""

    decoder = EventDecoder()
    validator = EventValidator()
    for event in decoder.feed(data):
        validator.accept(event)
    decoder.finish()
    validator.finish()
    return validator


__all__ = [
    "BackendClass",
    "DispatchSpec",
    "Event",
    "EventDecoder",
    "EventError",
    "EventValidator",
    "EXPECTED_ABORT_BYTES",
    "EXPECTED_ABORT_RECORDS",
    "EXPECTED_COMMIT_BYTES",
    "EXPECTED_COMMIT_RECORDS",
    "EXPECTED_DISPATCHES",
    "EXPECTED_RECHECK_ROW_ID",
    "EXPECTED_RELATION_OID",
    "EXPECTED_RESERVATION_VALUE",
    "Kind",
    "MAX_DISPATCHES",
    "MAX_EVENT_BODY_BYTES",
    "MAX_EXPLICIT_BEGINS",
    "MAX_FRAME_BYTES",
    "MAX_RECORDS",
    "MAX_STREAM_BYTES",
    "MAX_WAIT_CHAINS",
    "Peer",
    "PublicationReceipt",
    "ReadyStatus",
    "RecheckResult",
    "ReleaseOutcome",
    "TransactionIdentity",
    "UniqueColumn",
    "UniqueInt4Reservation",
    "ValidationProgress",
    "WaitEvidence",
    "decode_frame",
    "decode_stream",
    "encode_event",
    "validate_stream",
]
