"""Bounded v3 sideband decoder and validator for holder disconnect runs.

This module validates the fixed test-only event stream. It does not drive SQL,
inspect backend frames, verify a storage snapshot's provenance, or prove that a
live owner emitted truthful events.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import IntEnum
import struct
from typing import Final, Iterator


VERSION: Final = 3
MAX_BODY_LENGTH: Final = 92
MAX_FRAME_LENGTH: Final = 4 + MAX_BODY_LENGTH
MAX_STREAM_BYTES: Final = 8192
EXPECTED_FRAME_COUNT: Final = 21
EXPECTED_RECORDS_BEFORE_END: Final = 20
EXPECTED_RELATION_OID: Final = 16400
EXPECTED_STABLE_ROW_ID: Final = 1
EXPECTED_BASELINE_END: Final = 8304
EXPECTED_FINAL_END: Final = 12472
EXPECTED_WAL_TRANSACTION_ID: Final = 2
EXPECTED_TERMINAL_LSN: Final = 5

_PREFIX = struct.Struct("!I")
_HEADER = struct.Struct("!HBBBBHQII")
_U64 = struct.Struct("!Q")
_BEGIN = struct.Struct("!QQQ")
_PAIR = struct.Struct("!QQQQIQQQQ")
_REPLY_READY = struct.Struct("!QB5s2s")
_PUBLICATION = struct.Struct("!QQQQQ")
_RUN_END = struct.Struct("!QQ")
_HOLDER_DISCONNECTED = struct.Struct("!QQ")
_COMMITTED_BASELINE = struct.Struct("!Qiiii")


class EventError(ValueError):
    """The v3 sideband bytes or fixed holder-disconnect trace are invalid."""


class Peer(IntEnum):
    NONE = 0
    A = 1
    B = 2


class Kind(IntEnum):
    QUERY_DISPATCH = 1
    TXN_BEGIN = 2
    BLOCKED = 3
    WAKE_PENDING_RECHECK = 5
    RECHECK_RESULT = 6
    REPLY_READY = 7
    RUN_END = 8
    PUBLICATION_COMMITTED = 10
    HOLDER_DISCONNECTED = 11
    COMMITTED_BASELINE = 12


class DisconnectMethod(IntEnum):
    TERMINATE = 1
    SOCKET_CLOSE = 2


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
    wal_transaction_id: int = 0
    terminal_lsn: int = 0
    certified_end: int = 0
    baseline_certified_end: int = 0
    baseline_row_1_id: int = 0
    baseline_row_1_value: int = 0
    baseline_row_2_id: int = 0
    baseline_row_2_value: int = 0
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
    holder_disconnected: bool
    baseline_verified: bool
    publication_committed: bool
    complete: bool


@dataclass(frozen=True)
class _Stage:
    kind: Kind
    operation: str | None


EXPECTED_DISPATCHES: Final = (
    DispatchSpec("A1", Peer.A, 1),  # BEGIN READ COMMITTED
    DispatchSpec("A2", Peer.A, 2),  # UPDATE row 1 to 11
    DispatchSpec("B1", Peer.B, 1),  # BEGIN READ COMMITTED
    DispatchSpec("B2", Peer.B, 2),  # UPDATE row 1 to 20 where value is 10
    DispatchSpec("B3", Peer.B, 3),  # COMMIT
    DispatchSpec("B4", Peer.B, 4),  # final SELECT of both rows
)
_DISPATCH_BY_OPERATION = {item.operation: item for item in EXPECTED_DISPATCHES}
_BEGIN_FOR_OPERATION = {"A1": "A1", "B1": "B1"}

_EVENT_PLAN: Final = (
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
    _Stage(Kind.HOLDER_DISCONNECTED, "A2"),
    _Stage(Kind.WAKE_PENDING_RECHECK, "B2"),
    _Stage(Kind.RECHECK_RESULT, "B2"),
    _Stage(Kind.REPLY_READY, "B2"),
    _Stage(Kind.COMMITTED_BASELINE, "B2"),
    _Stage(Kind.QUERY_DISPATCH, "B3"),
    _Stage(Kind.PUBLICATION_COMMITTED, "B3"),
    _Stage(Kind.REPLY_READY, "B3"),
    _Stage(Kind.QUERY_DISPATCH, "B4"),
    _Stage(Kind.REPLY_READY, "B4"),
    _Stage(Kind.RUN_END, None),
)
if len(_EVENT_PLAN) != EXPECTED_FRAME_COUNT:
    raise AssertionError("holder-disconnect event plan must contain exactly 21 records")


def _uint(value: int, bits: int, name: str, *, zero_ok: bool = True) -> None:
    lower = 0 if zero_ok else 1
    if type(value) is not int or value < lower or value >= 1 << bits:
        raise EventError(f"{name} must be an unsigned {bits}-bit integer in [{lower}, {1 << bits})")


def _int4(value: int, name: str) -> None:
    if type(value) is not int or value < -(1 << 31) or value >= 1 << 31:
        raise EventError(f"{name} must be a signed 32-bit integer")


def _require_zero(event: Event, *names: str) -> None:
    for name in names:
        if getattr(event, name) != 0:
            raise EventError(f"{event.kind.name} has nonzero unused field {name}")


def _require_no_reply_fields(event: Event) -> None:
    if event.backend_class is not None or event.sqlstate is not None:
        raise EventError(f"{event.kind.name} has unused reply fields")


def _validate_event(event: Event) -> None:
    if not isinstance(event, Event):
        raise EventError("event must be an Event")
    if type(event.kind) is not Kind or type(event.actor_peer) is not Peer or type(event.other_peer) is not Peer:
        raise EventError("event kind and peer fields must use their v3 enum types")
    _uint(event.sequence, 64, "event sequence", zero_ok=False)
    _uint(event.actor_query_ordinal, 32, "actor query ordinal")
    _uint(event.other_query_ordinal, 32, "other query ordinal")
    _uint(event.value, 8, "event value")

    kind = event.kind
    single_actor_kinds = (
        Kind.QUERY_DISPATCH,
        Kind.TXN_BEGIN,
        Kind.REPLY_READY,
        Kind.PUBLICATION_COMMITTED,
        Kind.HOLDER_DISCONNECTED,
        Kind.COMMITTED_BASELINE,
    )
    pair_kinds = (Kind.BLOCKED, Kind.WAKE_PENDING_RECHECK, Kind.RECHECK_RESULT)
    if kind in single_actor_kinds:
        if event.actor_peer == Peer.NONE or event.other_peer != Peer.NONE or event.actor_query_ordinal == 0:
            raise EventError(f"{kind.name} requires one actor and a nonzero actor ordinal")
        if event.other_query_ordinal != 0:
            raise EventError(f"{kind.name} requires a zero other ordinal")
    elif kind == Kind.RUN_END:
        if event.actor_peer != Peer.NONE or event.other_peer != Peer.NONE:
            raise EventError("RUN_END requires zero peers")
        if event.actor_query_ordinal or event.other_query_ordinal:
            raise EventError("RUN_END requires zero query ordinals")
        if event.value != 0:
            raise EventError("RUN_END value must be zero")
    elif kind in pair_kinds:
        if event.actor_peer == Peer.NONE or event.other_peer == Peer.NONE or event.actor_peer == event.other_peer:
            raise EventError(f"{kind.name} requires distinct physical peers")
        if event.actor_query_ordinal == 0 or event.other_query_ordinal == 0:
            raise EventError(f"{kind.name} requires nonzero query ordinals")

    if kind == Kind.QUERY_DISPATCH:
        if event.value != 0:
            raise EventError("QUERY_DISPATCH value must be zero")
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "other_transport_ticket", "wal_transaction_id",
            "terminal_lsn", "certified_end", "baseline_certified_end", "baseline_row_1_id",
            "baseline_row_1_value", "baseline_row_2_id", "baseline_row_2_value",
            "records_before_end", "final_certified_end",
        )
        _require_no_reply_fields(event)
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
            "other_transport_ticket", "wal_transaction_id", "terminal_lsn", "certified_end",
            "baseline_certified_end", "baseline_row_1_id", "baseline_row_1_value",
            "baseline_row_2_id", "baseline_row_2_value", "records_before_end", "final_certified_end",
        )
        _require_no_reply_fields(event)
        return

    if kind in pair_kinds:
        _uint(event.actor_book_id, 64, "actor book id", zero_ok=False)
        _uint(event.actor_xid, 64, "actor xid", zero_ok=False)
        _uint(event.other_book_id, 64, "other book id", zero_ok=False)
        _uint(event.other_xid, 64, "other xid", zero_ok=False)
        _uint(event.relation_oid, 32, "relation oid", zero_ok=False)
        _uint(event.stable_row_id, 64, "stable row id", zero_ok=False)
        _uint(event.wait_ticket, 64, "wait ticket", zero_ok=False)
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
        _uint(event.other_transport_ticket, 64, "other transport ticket", zero_ok=False)
        if kind in (Kind.BLOCKED, Kind.WAKE_PENDING_RECHECK) and event.value != 0:
            raise EventError(f"{kind.name} value must be zero")
        if kind == Kind.RECHECK_RESULT and event.value not in (1, 2):
            raise EventError("RECHECK_RESULT value must be accepted (1) or rejected (2)")
        _require_zero(
            event,
            "wal_transaction_id", "terminal_lsn", "certified_end", "baseline_certified_end",
            "baseline_row_1_id", "baseline_row_1_value", "baseline_row_2_id",
            "baseline_row_2_value", "records_before_end", "final_certified_end",
        )
        _require_no_reply_fields(event)
        return

    if kind == Kind.REPLY_READY:
        _uint(event.actor_transport_ticket, 64, "actor transport ticket", zero_ok=False)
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
            if len(state_bytes) != 5 or any(
                not (48 <= byte <= 57 or 65 <= byte <= 90) for byte in state_bytes
            ):
                raise EventError("SQLSTATE must contain five uppercase ASCII letters or digits")
        elif event.sqlstate is not None:
            raise EventError("non-error REPLY_READY must have zero SQLSTATE bytes")
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "other_transport_ticket", "wal_transaction_id",
            "terminal_lsn", "certified_end", "baseline_certified_end", "baseline_row_1_id",
            "baseline_row_1_value", "baseline_row_2_id", "baseline_row_2_value",
            "records_before_end", "final_certified_end",
        )
        return

    if kind == Kind.HOLDER_DISCONNECTED:
        if event.value not in (int(DisconnectMethod.TERMINATE), int(DisconnectMethod.SOCKET_CLOSE)):
            raise EventError("HOLDER_DISCONNECTED value must be Terminate (1) or socket close (2)")
        _uint(event.actor_book_id, 64, "holder book id", zero_ok=False)
        _uint(event.actor_xid, 64, "holder xid", zero_ok=False)
        _require_zero(
            event,
            "other_book_id", "other_xid", "relation_oid", "stable_row_id", "wait_ticket",
            "actor_transport_ticket", "other_transport_ticket", "wal_transaction_id", "terminal_lsn",
            "certified_end", "baseline_certified_end", "baseline_row_1_id", "baseline_row_1_value",
            "baseline_row_2_id", "baseline_row_2_value", "records_before_end", "final_certified_end",
        )
        _require_no_reply_fields(event)
        return

    if kind == Kind.COMMITTED_BASELINE:
        if event.value != 0:
            raise EventError("COMMITTED_BASELINE value must be zero")
        _uint(event.baseline_certified_end, 64, "baseline certified end", zero_ok=False)
        for name in (
            "baseline_row_1_id", "baseline_row_1_value", "baseline_row_2_id", "baseline_row_2_value"
        ):
            _int4(getattr(event, name), name.replace("_", " "))
        if event.baseline_row_1_id <= 0 or event.baseline_row_2_id <= 0:
            raise EventError("COMMITTED_BASELINE row IDs must be positive")
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "actor_transport_ticket", "other_transport_ticket",
            "wal_transaction_id", "terminal_lsn", "certified_end", "records_before_end",
            "final_certified_end",
        )
        _require_no_reply_fields(event)
        return

    if kind == Kind.PUBLICATION_COMMITTED:
        if event.value != 0:
            raise EventError("PUBLICATION_COMMITTED value must be zero")
        for name in ("actor_book_id", "actor_xid", "wal_transaction_id", "terminal_lsn", "certified_end"):
            _uint(getattr(event, name), 64, name.replace("_", " "), zero_ok=False)
        _require_zero(
            event,
            "other_book_id", "other_xid", "relation_oid", "stable_row_id", "wait_ticket",
            "actor_transport_ticket", "other_transport_ticket", "baseline_certified_end",
            "baseline_row_1_id", "baseline_row_1_value", "baseline_row_2_id", "baseline_row_2_value",
            "records_before_end", "final_certified_end",
        )
        _require_no_reply_fields(event)
        return

    if kind == Kind.RUN_END:
        _uint(event.records_before_end, 64, "records before end")
        _uint(event.final_certified_end, 64, "final certified end", zero_ok=False)
        _require_zero(
            event,
            "actor_book_id", "actor_xid", "other_book_id", "other_xid", "relation_oid",
            "stable_row_id", "wait_ticket", "actor_transport_ticket", "other_transport_ticket",
            "wal_transaction_id", "terminal_lsn", "certified_end", "baseline_certified_end",
            "baseline_row_1_id", "baseline_row_1_value", "baseline_row_2_id", "baseline_row_2_value",
        )
        _require_no_reply_fields(event)
        if event.records_before_end != event.sequence - 1:
            raise EventError("RUN_END record count must equal event_seq minus one")
        return

    raise EventError(f"unsupported event kind {kind!r}")


def _body_length(kind: Kind) -> int:
    payload_size = {
        Kind.QUERY_DISPATCH: _U64.size,
        Kind.TXN_BEGIN: _BEGIN.size,
        Kind.BLOCKED: _PAIR.size,
        Kind.WAKE_PENDING_RECHECK: _PAIR.size,
        Kind.RECHECK_RESULT: _PAIR.size,
        Kind.REPLY_READY: _REPLY_READY.size,
        Kind.RUN_END: _RUN_END.size,
        Kind.PUBLICATION_COMMITTED: _PUBLICATION.size,
        Kind.HOLDER_DISCONNECTED: _HOLDER_DISCONNECTED.size,
        Kind.COMMITTED_BASELINE: _COMMITTED_BASELINE.size,
    }[kind]
    return _HEADER.size + payload_size


def encode_event(event: Event) -> bytes:
    """Encode one canonical v3 event frame."""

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
        payload = _BEGIN.pack(event.actor_book_id, event.actor_xid, event.actor_transport_ticket)
    elif event.kind in (Kind.BLOCKED, Kind.WAKE_PENDING_RECHECK, Kind.RECHECK_RESULT):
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
    elif event.kind == Kind.REPLY_READY:
        sqlstate = event.sqlstate.encode("ascii") if event.sqlstate is not None else bytes(5)
        payload = _REPLY_READY.pack(event.actor_transport_ticket, int(event.backend_class), sqlstate, bytes(2))
    elif event.kind == Kind.RUN_END:
        payload = _RUN_END.pack(event.records_before_end, event.final_certified_end)
    elif event.kind == Kind.PUBLICATION_COMMITTED:
        payload = _PUBLICATION.pack(
            event.actor_book_id,
            event.actor_xid,
            event.wal_transaction_id,
            event.terminal_lsn,
            event.certified_end,
        )
    elif event.kind == Kind.HOLDER_DISCONNECTED:
        payload = _HOLDER_DISCONNECTED.pack(event.actor_book_id, event.actor_xid)
    elif event.kind == Kind.COMMITTED_BASELINE:
        payload = _COMMITTED_BASELINE.pack(
            event.baseline_certified_end,
            event.baseline_row_1_id,
            event.baseline_row_1_value,
            event.baseline_row_2_id,
            event.baseline_row_2_value,
        )
    else:
        raise EventError(f"unsupported event kind {event.kind!r}")
    body = header + payload
    expected_length = _body_length(event.kind)
    if len(body) != expected_length:
        raise EventError(f"{event.kind.name} body length must be exactly {expected_length}")
    return _PREFIX.pack(len(body)) + body


def decode_frame(frame: bytes) -> Event:
    """Decode exactly one complete, length-prefixed v3 event frame."""

    if type(frame) is not bytes:
        raise EventError("frame must be bytes")
    if len(frame) < _PREFIX.size:
        raise EventError("frame is shorter than its length prefix")
    (body_length,) = _PREFIX.unpack_from(frame)
    if body_length > MAX_BODY_LENGTH:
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

    event = Event(kind, actor, other, value, sequence, actor_ordinal, other_ordinal)
    payload = body[_HEADER.size :]
    if kind == Kind.QUERY_DISPATCH:
        (ticket,) = _U64.unpack(payload)
        event = replace(event, actor_transport_ticket=ticket)
    elif kind == Kind.TXN_BEGIN:
        book, xid, ticket = _BEGIN.unpack(payload)
        event = replace(event, actor_book_id=book, actor_xid=xid, actor_transport_ticket=ticket)
    elif kind in (Kind.BLOCKED, Kind.WAKE_PENDING_RECHECK, Kind.RECHECK_RESULT):
        actor_book, actor_xid, other_book, other_xid, relation, row, wait_ticket, actor_ticket, other_ticket = (
            _PAIR.unpack(payload)
        )
        event = replace(
            event,
            actor_book_id=actor_book,
            actor_xid=actor_xid,
            other_book_id=other_book,
            other_xid=other_xid,
            relation_oid=relation,
            stable_row_id=row,
            wait_ticket=wait_ticket,
            actor_transport_ticket=actor_ticket,
            other_transport_ticket=other_ticket,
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
        event = replace(
            event,
            actor_transport_ticket=ticket,
            backend_class=backend_class,
            sqlstate=sqlstate,
        )
    elif kind == Kind.RUN_END:
        count, certified_end = _RUN_END.unpack(payload)
        event = replace(event, records_before_end=count, final_certified_end=certified_end)
    elif kind == Kind.PUBLICATION_COMMITTED:
        book, xid, wal_txn, terminal_lsn, certified_end = _PUBLICATION.unpack(payload)
        event = replace(
            event,
            actor_book_id=book,
            actor_xid=xid,
            wal_transaction_id=wal_txn,
            terminal_lsn=terminal_lsn,
            certified_end=certified_end,
        )
    elif kind == Kind.HOLDER_DISCONNECTED:
        book, xid = _HOLDER_DISCONNECTED.unpack(payload)
        event = replace(event, actor_book_id=book, actor_xid=xid)
    elif kind == Kind.COMMITTED_BASELINE:
        baseline_end, row_1_id, row_1_value, row_2_id, row_2_value = _COMMITTED_BASELINE.unpack(payload)
        event = replace(
            event,
            baseline_certified_end=baseline_end,
            baseline_row_1_id=row_1_id,
            baseline_row_1_value=row_1_value,
            baseline_row_2_id=row_2_id,
            baseline_row_2_value=row_2_value,
        )
    _validate_event(event)
    return event


class EventDecoder:
    """Incremental length-prefixed decoder with an 8 KiB stream budget.

    `feed` is an iterator: each complete event is yielded before the decoder
    attempts the following coalesced frame. A caller can retain that valid
    prefix if a later frame in the same input chunk is malformed.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._stream_bytes = 0
        self._run_end_seen = False
        self._failed = False

    def feed(self, chunk: bytes | bytearray | memoryview) -> Iterator[Event]:
        """Yield complete events from one fragment, preserving prior yields on error."""

        if self._failed:
            raise EventError("decoder is failed after an earlier invalid frame")
        try:
            yield from self._feed(chunk)
        except EventError:
            self._failed = True
            raise

    def _feed(self, chunk: bytes | bytearray | memoryview) -> Iterator[Event]:
        try:
            view = memoryview(chunk)
        except TypeError as error:
            raise EventError("decoder input must be bytes-like") from error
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
            if body_length > MAX_BODY_LENGTH:
                raise EventError("event body exceeds the maximum length")
            if body_length < _HEADER.size:
                raise EventError("event body is shorter than the common header")
            frame_length = _PREFIX.size + body_length
            if len(self._buffer) < frame_length:
                return
            frame = bytes(self._buffer[:frame_length])
            del self._buffer[:frame_length]
            event = decode_frame(frame)
            if event.kind == Kind.RUN_END:
                self._run_end_seen = True
            yield event

    def finish(self) -> None:
        """Require a complete RUN_END frame and no prefix/body/trailing bytes."""

        if self._failed:
            raise EventError("decoder is failed after an earlier invalid frame")
        if self._buffer:
            if self._run_end_seen:
                raise EventError("bytes trail RUN_END")
            raise EventError("truncated event prefix or body at EOF")
        if not self._run_end_seen:
            raise EventError("event stream ended before RUN_END")


def decode_stream(data: bytes | bytearray | memoryview) -> tuple[Event, ...]:
    """Decode a complete, bounded stream ending in RUN_END."""

    decoder = EventDecoder()
    events = tuple(decoder.feed(data))
    decoder.finish()
    return events


class EventValidator:
    """Incremental validator for the fixed 21-event holder-disconnect run."""

    def __init__(self, *, expected_method: str) -> None:
        if expected_method == "terminate":
            self._expected_disconnect = DisconnectMethod.TERMINATE
        elif expected_method == "socket-close":
            self._expected_disconnect = DisconnectMethod.SOCKET_CLOSE
        else:
            raise EventError("expected_method must be 'terminate' or 'socket-close'")
        self._stage_index = 0
        self._dispatch_index = 0
        self._last_transport_ticket = 0
        self._dispatch_tickets: dict[str, int] = {}
        self._transactions: dict[str, tuple[int, int]] = {}
        self._seen_xids: set[int] = set()
        self._book_id: int | None = None
        self._blocked: Event | None = None
        self._ready_operations: list[str] = []
        self._holder_disconnected = False
        self._baseline_verified = False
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
            blocked_operations=("B2",) if self._blocked is not None else (),
            ready_operations=tuple(self._ready_operations),
            holder_disconnected=self._holder_disconnected,
            baseline_verified=self._baseline_verified,
            publication_committed=self._publication_end is not None,
            complete=self._ended,
        )

    @property
    def progress(self) -> ValidationProgress:
        return self._progress()

    def accept(self, event: Event) -> ValidationProgress:
        """Validate one decoded event and return incremental controller gates."""

        if self._ended:
            raise EventError("event received after RUN_END")
        _validate_event(event)
        if event.sequence != self._last_sequence + 1:
            raise EventError(f"event sequence {event.sequence} received, expected {self._last_sequence + 1}")
        if self._stage_index >= len(_EVENT_PLAN):
            raise EventError("extra event after the fixed trace")
        stage = _EVENT_PLAN[self._stage_index]
        if event.kind != stage.kind:
            raise EventError(f"event {self._stage_index + 1} must be {stage.kind.name}")

        if event.kind == Kind.QUERY_DISPATCH:
            self._accept_dispatch(event, stage.operation)
        elif event.kind == Kind.TXN_BEGIN:
            self._accept_begin(event, stage.operation)
        elif event.kind == Kind.BLOCKED:
            self._accept_blocked(event, stage.operation)
        elif event.kind == Kind.HOLDER_DISCONNECTED:
            self._accept_holder_disconnected(event, stage.operation)
        elif event.kind == Kind.WAKE_PENDING_RECHECK:
            self._accept_repeat_edge(event, Kind.WAKE_PENDING_RECHECK)
        elif event.kind == Kind.RECHECK_RESULT:
            self._accept_repeat_edge(event, Kind.RECHECK_RESULT)
        elif event.kind == Kind.REPLY_READY:
            self._accept_reply_ready(event, stage.operation)
        elif event.kind == Kind.COMMITTED_BASELINE:
            self._accept_baseline(event, stage.operation)
        elif event.kind == Kind.PUBLICATION_COMMITTED:
            self._accept_publication(event, stage.operation)
        elif event.kind == Kind.RUN_END:
            self._accept_end(event)
        else:
            raise EventError(f"unsupported event kind {event.kind!r}")

        self._last_sequence = event.sequence
        self._stage_index += 1
        if event.kind == Kind.RUN_END:
            self._ended = True
        return self._progress()

    def _require_operation_header(self, event: Event, operation: str) -> None:
        spec = _DISPATCH_BY_OPERATION[operation]
        if event.actor_peer != spec.peer or event.actor_query_ordinal != spec.ordinal:
            raise EventError(f"event identity must match {operation} on {spec.peer.name} ordinal {spec.ordinal}")

    def _accept_dispatch(self, event: Event, operation: str | None) -> None:
        if operation is None or self._dispatch_index >= len(EXPECTED_DISPATCHES):
            raise EventError("extra Query dispatch after the fixed six-query run")
        expected = EXPECTED_DISPATCHES[self._dispatch_index]
        if operation != expected.operation:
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

    def _pair_matches(self, event: Event, *, wait_ticket: int | None = None) -> bool:
        waiter = self._transactions.get("B1")
        holder = self._transactions.get("A1")
        return bool(
            self._blocked is not None
            and waiter is not None
            and holder is not None
            and event.actor_peer == Peer.B
            and event.other_peer == Peer.A
            and event.actor_query_ordinal == 2
            and event.other_query_ordinal == 2
            and (event.actor_book_id, event.actor_xid) == waiter
            and (event.other_book_id, event.other_xid) == holder
            and event.relation_oid == EXPECTED_RELATION_OID
            and event.stable_row_id == EXPECTED_STABLE_ROW_ID
            and event.wait_ticket == (self._blocked.wait_ticket if wait_ticket is None else wait_ticket)
            and event.actor_transport_ticket == self._dispatch_tickets.get("B2")
            and event.other_transport_ticket == self._dispatch_tickets.get("A2")
        )

    def _accept_blocked(self, event: Event, operation: str | None) -> None:
        if operation != "B2" or self._blocked is not None:
            raise EventError("BLOCKED does not map to the single scheduled B2/A2 wait")
        waiter = self._transactions.get("B1")
        holder = self._transactions.get("A1")
        if (
            waiter is None
            or holder is None
            or event.actor_peer != Peer.B
            or event.other_peer != Peer.A
            or event.actor_query_ordinal != 2
            or event.other_query_ordinal != 2
            or (event.actor_book_id, event.actor_xid) != waiter
            or (event.other_book_id, event.other_xid) != holder
            or event.relation_oid != EXPECTED_RELATION_OID
            or event.stable_row_id != EXPECTED_STABLE_ROW_ID
            or event.actor_transport_ticket != self._dispatch_tickets.get("B2")
            or event.other_transport_ticket != self._dispatch_tickets.get("A2")
        ):
            raise EventError("BLOCKED correlation differs from the exact B2/A2 row-1 edge")
        self._blocked = event

    def _accept_holder_disconnected(self, event: Event, operation: str | None) -> None:
        holder = self._transactions.get("A1")
        if (
            operation != "A2"
            or holder is None
            or event.actor_peer != Peer.A
            or event.actor_query_ordinal != 2
            or (event.actor_book_id, event.actor_xid) != holder
            or event.value != int(self._expected_disconnect)
        ):
            raise EventError("HOLDER_DISCONNECTED must match A2, its transaction, and expected_method")
        self._holder_disconnected = True

    def _accept_repeat_edge(self, event: Event, kind: Kind) -> None:
        if self._blocked is None or not self._pair_matches(event):
            raise EventError(f"{kind.name} must repeat the exact blocked B2/A2 row-1 edge")
        if kind == Kind.RECHECK_RESULT and event.value != 1:
            raise EventError("RECHECK_RESULT must accept the exact blocked B2/A2 edge")

    def _accept_reply_ready(self, event: Event, operation: str | None) -> None:
        if operation is None:
            raise EventError("REPLY_READY has no scheduled Query")
        self._require_operation_header(event, operation)
        if event.actor_transport_ticket != self._dispatch_tickets.get(operation):
            raise EventError("REPLY_READY transport ticket differs from its Query dispatch")
        expected = {
            "A1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "A2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B3": (ReadyStatus.IDLE, BackendClass.COMMAND_COMPLETE),
            "B4": (ReadyStatus.IDLE, BackendClass.ROW_DESCRIPTION),
        }[operation]
        if (event.value, event.backend_class) != (int(expected[0]), expected[1]) or event.sqlstate is not None:
            raise EventError(f"REPLY_READY metadata differs from scheduled {operation}")
        self._ready_operations.append(operation)

    def _accept_baseline(self, event: Event, operation: str | None) -> None:
        if (
            operation != "B2"
            or event.actor_peer != Peer.B
            or event.actor_query_ordinal != 2
            or event.baseline_certified_end != EXPECTED_BASELINE_END
            or (
                event.baseline_row_1_id,
                event.baseline_row_1_value,
                event.baseline_row_2_id,
                event.baseline_row_2_value,
            )
            != (1, 10, 2, 200)
        ):
            raise EventError("COMMITTED_BASELINE differs from end 8304 and rows (1,10),(2,200)")
        self._baseline_verified = True

    def _accept_publication(self, event: Event, operation: str | None) -> None:
        transaction = self._transactions.get("B1")
        if (
            operation != "B3"
            or transaction is None
            or event.actor_peer != Peer.B
            or event.actor_query_ordinal != 3
            or (event.actor_book_id, event.actor_xid) != transaction
            or event.wal_transaction_id != EXPECTED_WAL_TRANSACTION_ID
            or event.terminal_lsn != EXPECTED_TERMINAL_LSN
            or event.certified_end != EXPECTED_FINAL_END
        ):
            raise EventError("PUBLICATION_COMMITTED differs from B3's expected receipt")
        self._publication_end = event.certified_end

    def _accept_end(self, event: Event) -> None:
        if event.records_before_end != EXPECTED_RECORDS_BEFORE_END:
            raise EventError("RUN_END record count must be 20")
        if self._publication_end is None or event.final_certified_end != self._publication_end:
            raise EventError("RUN_END certified end differs from the validated publication receipt")
        if event.final_certified_end != EXPECTED_FINAL_END:
            raise EventError("RUN_END certified end must be 12472")

    def finish(self) -> None:
        """Require every fixed event, including RUN_END, to have been accepted."""

        if not self._ended:
            raise EventError("fixed holder-disconnect trace is incomplete or missing RUN_END")


__all__ = [
    "BackendClass",
    "DisconnectMethod",
    "Event",
    "EventDecoder",
    "EventError",
    "EventValidator",
    "EXPECTED_BASELINE_END",
    "EXPECTED_DISPATCHES",
    "EXPECTED_FINAL_END",
    "EXPECTED_FRAME_COUNT",
    "EXPECTED_RECORDS_BEFORE_END",
    "EXPECTED_RELATION_OID",
    "EXPECTED_STABLE_ROW_ID",
    "EXPECTED_TERMINAL_LSN",
    "EXPECTED_WAL_TRANSACTION_ID",
    "Kind",
    "MAX_BODY_LENGTH",
    "MAX_FRAME_LENGTH",
    "MAX_STREAM_BYTES",
    "Peer",
    "ReadyStatus",
    "ValidationProgress",
    "decode_frame",
    "decode_stream",
    "encode_event",
]
