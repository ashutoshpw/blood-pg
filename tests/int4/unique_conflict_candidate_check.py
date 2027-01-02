#!/usr/bin/env python3
"""Run both isolated Linux unique-conflict schedules and retain local evidence.

This controller uses only Python's standard library. It does not import the
in-flight comparison controller. It reuses the merged project-owned #198
event contract and does not start PostgreSQL. The supplied Blood executable
is driven over private local AF_UNIX socketpairs.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import time
from typing import Any

TESTS_DIR = Path(__file__).resolve().parents[1]
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from live_multisession import unique_conflict_events as event_contract


EVENT_VERSION = 3
MAX_EVENT_BYTES = 1_024
MAX_EVENT_RECORDS = 18
MAX_EVENT_BODY = 84
FIXTURE_BOOK_ID = 45_329
FIXTURE_RELATION_OID = 16_401
UNIQUE_CONSTRAINT = "unique_items_value_key"
SCHEMA = "bloodpg_multisession"
SQL_BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED"
SQL_UPDATE_A = f"UPDATE {SCHEMA}.unique_items SET value = 99 WHERE id = 1"
SQL_UPDATE_B = f"UPDATE {SCHEMA}.unique_items SET value = 99 WHERE id = 2"
SQL_COMMIT = "COMMIT"
SQL_ROLLBACK = "ROLLBACK"
SQL_FINAL_SELECT = f"SELECT id, value FROM {SCHEMA}.unique_items ORDER BY id"
SQL_FAILED_SELECT = SQL_FINAL_SELECT
CLIENT_TIMEOUT_SECONDS = 30.0
FRAGMENT_SIZES = (1, 2, 3, 5, 8, 13)
BODY_LENGTHS = {1: 32, 2: 48, 3: 76, 4: 64, 5: 76, 6: 76, 7: 84, 8: 40, 9: 40}
RELEASE_ARRANGEMENT = {
    "commit": "A3 fully sent before R",
    "rollback": "A3 fragmented around R",
}


class CandidateError(RuntimeError):
    """The process, SQL schedule, or v3 sideband violated its contract."""


def _fail(message: str) -> None:
    raise CandidateError(message)


def _recv_exact(sock: socket.socket, count: int, deadline: float, label: str) -> bytes:
    chunks = bytearray()
    while len(chunks) < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _fail(f"{label}: timed out with {len(chunks)}/{count} bytes")
        sock.settimeout(remaining)
        try:
            chunk = sock.recv(count - len(chunks))
        except (OSError, TimeoutError) as error:
            raise CandidateError(f"{label}: receive failed: {error}") from error
        if not chunk:
            _fail(f"{label}: EOF after {len(chunks)}/{count} bytes")
        chunks.extend(chunk)
    return bytes(chunks)


def _send_fragmented(sock: socket.socket, data: bytes, label: str) -> None:
    offset = 0
    step = 0
    while offset < len(data):
        count = FRAGMENT_SIZES[step % len(FRAGMENT_SIZES)]
        part = data[offset : offset + count]
        try:
            sock.sendall(part)
        except OSError as error:
            raise CandidateError(f"{label}: send failed at byte {offset}: {error}") from error
        offset += len(part)
        step += 1


def _frontend_message(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _startup_packet() -> bytes:
    body = (
        struct.pack("!I", 196_608)
        + b"user\0synthetic-user\0"
        + b"database\0postgres\0"
        + b"client_encoding\0UTF8\0"
        + b"options\0-c TimeZone=UTC -c DateStyle=ISO,MDY\0\0"
    )
    return struct.pack("!I", len(body) + 4) + body


def _query_packet(sql: str) -> bytes:
    return _frontend_message(b"Q", sql.encode("ascii") + b"\0")


def _read_backend_reply(sock: socket.socket, label: str) -> list[tuple[bytes, bytes]]:
    deadline = time.monotonic() + CLIENT_TIMEOUT_SECONDS
    messages: list[tuple[bytes, bytes]] = []
    total = 0
    while True:
        kind = _recv_exact(sock, 1, deadline, f"{label} backend kind")
        length = struct.unpack("!I", _recv_exact(sock, 4, deadline, f"{label} backend length"))[0]
        if length < 4 or length > 65_536:
            _fail(f"{label}: invalid backend message length {length}")
        payload = _recv_exact(sock, length - 4, deadline, f"{label} backend payload")
        total += 1 + length
        if total > 65_536:
            _fail(f"{label}: backend reply exceeded the local bound")
        messages.append((kind, payload))
        if kind == b"Z":
            if len(payload) != 1 or payload[0:1] not in (b"I", b"T", b"E"):
                _fail(f"{label}: malformed ReadyForQuery payload {payload!r}")
            return messages


def _cstring(payload: bytes, offset: int, label: str) -> tuple[str, int]:
    end = payload.find(b"\0", offset)
    if end < 0:
        _fail(f"{label}: missing C-string terminator")
    try:
        value = payload[offset:end].decode("utf-8")
    except UnicodeDecodeError as error:
        raise CandidateError(f"{label}: invalid UTF-8 field") from error
    return value, end + 1


def _command(reply: list[tuple[bytes, bytes]], tag: str, status: bytes, label: str) -> None:
    if len(reply) != 2 or reply[0][0] != b"C" or reply[1][0] != b"Z":
        _fail(f"{label}: expected exactly CommandComplete and ReadyForQuery, got {[k for k, _ in reply]!r}")
    actual_tag, end = _cstring(reply[0][1], 0, label)
    if end != len(reply[0][1]) or actual_tag != tag or reply[1][1] != status:
        _fail(f"{label}: expected {tag!r}/{status!r}, got {actual_tag!r}/{reply[1][1]!r}")


def _error_fields(payload: bytes, label: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    offset = 0
    while offset < len(payload):
        code = payload[offset]
        offset += 1
        if code == 0:
            if offset != len(payload):
                _fail(f"{label}: trailing bytes after ErrorResponse terminator")
            return fields
        value, offset = _cstring(payload, offset, label)
        key = chr(code)
        if key in fields:
            _fail(f"{label}: duplicate ErrorResponse field {key!r}")
        fields[key] = value
    _fail(f"{label}: missing ErrorResponse terminator")
    raise AssertionError("unreachable")


def _error(reply: list[tuple[bytes, bytes]], sqlstate: str, status: bytes, label: str) -> dict[str, str]:
    if len(reply) != 2 or reply[0][0] != b"E" or reply[1][0] != b"Z":
        _fail(f"{label}: expected exactly ErrorResponse and ReadyForQuery, got {[k for k, _ in reply]!r}")
    fields = _error_fields(reply[0][1], label)
    if fields.get("C") != sqlstate or reply[1][1] != status:
        _fail(f"{label}: expected SQLSTATE/status {sqlstate}/{status!r}, got {fields.get('C')!r}/{reply[1][1]!r}")
    return fields


def _decode_select(reply: list[tuple[bytes, bytes]], label: str) -> list[list[str]]:
    if len(reply) < 3 or reply[0][0] != b"T" or reply[-2][0] != b"C" or reply[-1][0] != b"Z":
        _fail(f"{label}: malformed SELECT response frame order {[kind for kind, _ in reply]!r}")
    descriptor = reply[0][1]
    if len(descriptor) < 2:
        _fail(f"{label}: truncated RowDescription")
    count = struct.unpack_from("!H", descriptor, 0)[0]
    offset = 2
    names: list[str] = []
    for _ in range(count):
        name, offset = _cstring(descriptor, offset, label)
        if offset + 18 > len(descriptor):
            _fail(f"{label}: truncated RowDescription column metadata")
        table_oid, attr, type_oid, type_size, type_modifier, format_code = struct.unpack_from(
            "!IhIhih", descriptor, offset
        )
        offset += 18
        if table_oid != FIXTURE_RELATION_OID or type_oid != 23 or type_size != 4 or type_modifier != -1 or format_code != 0:
            _fail(f"{label}: unexpected int4 descriptor metadata for {name!r}")
        if name == "id" and attr != 1 or name == "value" and attr != 2:
            _fail(f"{label}: unexpected attribute number for {name!r}: {attr}")
        names.append(name)
    if offset != len(descriptor) or names != ["id", "value"]:
        _fail(f"{label}: unexpected descriptor columns {names!r}")

    rows: list[list[str]] = []
    for kind, payload in reply[1:-2]:
        if kind != b"D" or len(payload) < 2:
            _fail(f"{label}: expected DataRow, got {kind!r}")
        field_count = struct.unpack_from("!H", payload, 0)[0]
        if field_count != 2:
            _fail(f"{label}: DataRow has {field_count} columns")
        pos = 2
        values: list[str] = []
        for _ in range(field_count):
            if pos + 4 > len(payload):
                _fail(f"{label}: truncated DataRow field length")
            length = struct.unpack_from("!i", payload, pos)[0]
            pos += 4
            if length < 0 or pos + length > len(payload):
                _fail(f"{label}: invalid DataRow field length {length}")
            try:
                values.append(payload[pos : pos + length].decode("ascii"))
            except UnicodeDecodeError as error:
                raise CandidateError(f"{label}: non-ASCII int4 value") from error
            pos += length
        if pos != len(payload):
            _fail(f"{label}: trailing bytes in DataRow")
        rows.append(values)
    command_tag, command_end = _cstring(reply[-2][1], 0, label)
    if command_end != len(reply[-2][1]) or command_tag != f"SELECT {len(rows)}" or reply[-1][1] != b"I":
        _fail(f"{label}: bad SELECT command or Ready status {command_tag!r}/{reply[-1][1]!r}")
    return rows


def _header(frame: bytes) -> dict[str, Any]:
    if len(frame) < 4:
        _fail("event frame prefix is truncated")
    length = struct.unpack_from("!I", frame, 0)[0]
    if length != len(frame) - 4 or length < 24 or length > MAX_EVENT_BODY:
        _fail(f"invalid event body length {length}")
    body = frame[4:]
    version, = struct.unpack_from("!H", body, 0)
    kind, actor, other, value = body[2:6]
    reserved = body[6:8]
    sequence, = struct.unpack_from("!Q", body, 8)
    actor_ordinal, other_ordinal = struct.unpack_from("!II", body, 16)
    if version != EVENT_VERSION or reserved != b"\0\0":
        _fail("event version or reserved header bytes are invalid")
    if kind not in BODY_LENGTHS or length != BODY_LENGTHS[kind]:
        _fail(f"event kind {kind} has invalid body length {length}")
    return {
        "raw": frame,
        "body": body,
        "kind": kind,
        "actor": actor,
        "other": other,
        "value": value,
        "sequence": sequence,
        "actor_ordinal": actor_ordinal,
        "other_ordinal": other_ordinal,
        "payload": body[24:],
    }


def _decode_event_stream(data: bytes, outcome: str) -> list[dict[str, Any]]:
    if not data or len(data) > MAX_EVENT_BYTES:
        _fail(f"event stream size {len(data)} is outside 1..{MAX_EVENT_BYTES}")
    records: list[dict[str, Any]] = []
    offset = 0
    while offset < len(data):
        if offset + 4 > len(data):
            _fail("truncated event frame prefix")
        length = struct.unpack_from("!I", data, offset)[0]
        if length < 24 or length > MAX_EVENT_BODY or offset + 4 + length > len(data):
            _fail(f"truncated or out-of-range event frame at byte {offset}")
        frame = data[offset : offset + 4 + length]
        record = _header(frame)
        if record["sequence"] != len(records) + 1:
            _fail(f"event sequence gap at frame {len(records) + 1}")
        records.append(record)
        if len(records) > MAX_EVENT_RECORDS:
            _fail("event record count exceeds the v3 bound")
        offset += 4 + length
        if record["kind"] == 9 and offset != len(data):
            _fail("bytes follow RUN_END")
    if not records or records[-1]["kind"] != 9:
        _fail("event stream ended without RUN_END")
    _validate_schedule(records, outcome)
    return records


def _validate_reply_record(record: dict[str, Any], ticket: int, actor: int, ordinal: int, status: int, first: bytes, sqlstate: bytes) -> None:
    body = record["body"]
    payload = record["payload"]
    if record["kind"] != 8 or record["actor"] != actor or record["actor_ordinal"] != ordinal:
        _fail(f"REPLY_READY correlation differs for transport ticket {ticket}")
    if len(payload) != 16:
        _fail(f"REPLY_READY payload has {len(payload)} bytes")
    actual_ticket, = struct.unpack_from("!Q", payload, 0)
    if actual_ticket != ticket or record["value"] != status or payload[8:9] != first or payload[9:14] != sqlstate or payload[14:16] != b"\0\0":
        _fail(f"REPLY_READY content differs for transport ticket {ticket}")
    if len(body) != 40:
        _fail("REPLY_READY body size changed")


def _validate_schedule(records: list[dict[str, Any]], outcome: str) -> None:
    committed = outcome == "commit"
    if outcome not in ("commit", "rollback"):
        _fail(f"unknown schedule outcome {outcome!r}")
    expected_kinds = (
        [1, 2, 8, 1, 8, 1, 2, 8, 1, 3, 1, 4, 5, 6, 8, 7, 8, 9]
        if committed
        else [1, 2, 8, 1, 8, 1, 2, 8, 1, 3, 1, 5, 6, 8, 7, 8, 9]
    )
    if [record["kind"] for record in records] != expected_kinds:
        _fail(f"unexpected v3 record order: {[record['kind'] for record in records]!r}")
    if len(records) != len(expected_kinds):
        _fail(f"unexpected v3 record count {len(records)}")

    dispatches = ((0, 1, 1, 1), (3, 1, 2, 2), (5, 2, 1, 3), (8, 2, 2, 4), (10, 1, 3, 5))
    for index, actor, ordinal, ticket in dispatches:
        record = records[index]
        if record["actor"] != actor or record["actor_ordinal"] != ordinal or record["other"] != 0 or record["payload"] != struct.pack("!Q", ticket):
            _fail(f"QUERY_DISPATCH {ticket} has wrong peer, ordinal, or ticket")

    begin_a = records[1]
    begin_b = records[6]
    for record, actor, ordinal, ticket in ((begin_a, 1, 1, 1), (begin_b, 2, 1, 3)):
        if record["kind"] != 2 or record["actor"] != actor or record["actor_ordinal"] != ordinal or len(record["payload"]) != 24:
            _fail("TXN_BEGIN shape differs from fixed schedule")
        book, xid, begin_ticket = struct.unpack("!QQQ", record["payload"])
        if book != FIXTURE_BOOK_ID or xid == 0 or begin_ticket != ticket:
            _fail("TXN_BEGIN identity or dispatch ticket is invalid")
    holder_book, holder_xid, _ = struct.unpack("!QQQ", begin_a["payload"])
    waiter_book, waiter_xid, _ = struct.unpack("!QQQ", begin_b["payload"])
    if holder_book != waiter_book or holder_xid == waiter_xid:
        _fail("holder and waiter transaction identities are not distinct peers in one book")

    _validate_reply_record(records[2], 1, 1, 1, 2, b"C", bytes(5))
    _validate_reply_record(records[4], 2, 1, 2, 2, b"C", bytes(5))
    _validate_reply_record(records[7], 3, 2, 1, 2, b"C", bytes(5))

    blocked = records[9]
    payload = blocked["payload"]
    if blocked["actor"] != 2 or blocked["other"] != 1 or blocked["actor_ordinal"] != 2 or blocked["other_ordinal"] != 2 or len(payload) != 52:
        _fail("BLOCKED does not refer to B2 waiting on A2")
    wait_book, wait_xid, block_book, block_xid = struct.unpack_from("!QQQQ", payload, 0)
    relation_oid, = struct.unpack_from("!I", payload, 32)
    column = payload[36]
    key_value, = struct.unpack_from("!i", payload, 40)
    wait_ticket, = struct.unpack_from("!Q", payload, 44)
    if (wait_book, wait_xid, block_book, block_xid) != (waiter_book, waiter_xid, holder_book, holder_xid):
        _fail("BLOCKED transaction identities differ from TXN_BEGIN records")
    if relation_oid != FIXTURE_RELATION_OID or column != 2 or key_value != 99 or wait_ticket == 0:
        _fail("BLOCKED typed unique-int4 reservation differs from #197 fixture")
    for index in (12 if committed else 11, 13 if committed else 12):
        release_record = records[index]
        if release_record["payload"][:52] != payload:
            _fail("terminal or wake event changed the actual reservation wait context")

    holder_reply_index = 14 if committed else 13
    recheck_index = 15 if committed else 14
    waiter_reply_index = 16 if committed else 15
    if committed:
        publication = records[11]
        if publication["actor"] != 1 or publication["other"] != 2 or publication["actor_ordinal"] != 3 or publication["other_ordinal"] != 2 or len(publication["payload"]) != 40:
            _fail("PUBLICATION_COMMITTED does not identify holder A3")
        pub_book, pub_xid, txid, terminal_lsn, wal_end = struct.unpack("!QQQQQ", publication["payload"])
        if pub_book != holder_book or pub_xid != holder_xid or min(txid, terminal_lsn, wal_end) == 0:
            _fail("PUBLICATION_COMMITTED lacks the actual holder receipt")
        if records[12]["value"] != 1 or records[15]["value"] != 2:
            _fail("committed terminal or rejected recheck value is wrong")
        _validate_reply_record(records[holder_reply_index], 5, 1, 3, 1, b"C", bytes(5))
        _validate_reply_record(records[waiter_reply_index], 4, 2, 2, 3, b"E", b"23505")
    else:
        if records[11]["value"] != 2 or records[14]["value"] != 1:
            _fail("aborted terminal or accepted recheck value is wrong")
        _validate_reply_record(records[holder_reply_index], 5, 1, 3, 1, b"C", bytes(5))
        _validate_reply_record(records[waiter_reply_index], 4, 2, 2, 2, b"C", bytes(5))

    recheck = records[recheck_index]
    if recheck["actor"] != 2 or recheck["other"] != 1 or recheck["actor_ordinal"] != 2 or recheck["other_ordinal"] != 3 or recheck["payload"][:52] != payload:
        _fail("RECHECK_RESULT correlation differs from B2/A3")
    row_id, = struct.unpack_from("!Q", recheck["payload"], 52)
    if row_id != 2:
        _fail(f"actual unique-value recheck targeted RowId {row_id}, expected 2")

    end = records[-1]
    expected_outcome = 1 if committed else 2
    if end["actor"] != 0 or end["other"] != 0 or end["value"] != expected_outcome or end["payload"] != struct.pack("!QB7x", len(records) - 1, expected_outcome):
        _fail("RUN_END payload or outcome differs from the completed v3 chain")


def _validate_event_negative_controls(stream: bytes, outcome: str) -> list[str]:
    records = _decode_event_stream(stream, outcome)
    offsets: list[int] = []
    position = 0
    for record in records:
        offsets.append(position)
        position += len(record["raw"])

    cases: list[tuple[str, bytes]] = []
    cases.append(("truncated RUN_END", stream[:-1]))
    cases.append(("trailing byte after RUN_END", stream + b"X"))

    bad_sequence = bytearray(stream)
    second_body = offsets[1] + 4
    bad_sequence[second_body + 8 : second_body + 16] = struct.pack("!Q", 99)
    cases.append(("event sequence gap", bytes(bad_sequence)))

    blocked_index = 9
    bad_kind = bytearray(stream)
    bad_kind[offsets[blocked_index] + 4 + 2] = 6
    cases.append(("BLOCKED replaced by WAKE", bytes(bad_kind)))

    bad_end = bytearray(stream)
    end_offset = offsets[-1] + 4
    bad_end[end_offset + 5] = 3
    cases.append(("wrong RUN_END outcome", bytes(bad_end)))

    bad_length = bytearray(stream)
    first_length, = struct.unpack_from("!I", bad_length, 0)
    struct.pack_into("!I", bad_length, 0, first_length + 1)
    cases.append(("wrong first frame length", bytes(bad_length)))

    rejected: list[str] = []
    for name, corrupted in cases:
        try:
            _decode_event_stream(corrupted, outcome)
        except CandidateError:
            rejected.append(name)
        else:
            _fail(f"negative control was accepted: {name}")
    return rejected


def _read_event_frame(sock: socket.socket, expected_sequence: int, label: str) -> bytes:
    deadline = time.monotonic() + CLIENT_TIMEOUT_SECONDS
    prefix = _recv_exact(sock, 4, deadline, f"{label} event prefix")
    length, = struct.unpack("!I", prefix)
    if length < 24 or length > MAX_EVENT_BODY:
        _fail(f"{label}: invalid event body length {length}")
    body = _recv_exact(sock, length, deadline, f"{label} event body")
    frame = prefix + body
    record = _header(frame)
    if record["sequence"] != expected_sequence:
        _fail(f"{label}: expected event sequence {expected_sequence}, got {record['sequence']}")
    return frame


def _validate_pregrant_prefix(data: bytes) -> tuple[event_contract.Event, ...]:
    """Require the entire ten-record v3 prefix before the controller grants R."""

    decoder = event_contract.EventDecoder()
    validator = event_contract.EventValidator()
    try:
        events = tuple(decoder.feed(data))
        if len(events) != 10:
            _fail(f"pregrant prefix has {len(events)} records, expected ten")
        progress = None
        for event in events:
            progress = validator.accept(event)
    except event_contract.EventError as error:
        raise CandidateError(f"pregrant v3 validation failed: {error}") from error
    if (
        progress is None
        or progress.record_count != 10
        or not progress.blocked_validated
        or not progress.release_allowed
    ):
        _fail("complete ten-record prefix did not authorize release after validated BLOCKED")
    if events[-1].kind != event_contract.Kind.BLOCKED:
        _fail("pregrant prefix did not end on BLOCKED")
    return events


def _prefix_frame_offsets(data: bytes) -> list[int]:
    offsets: list[int] = []
    position = 0
    while position < len(data):
        if position + 4 > len(data):
            _fail("pregrant mutation input has a truncated frame prefix")
        body_length, = struct.unpack_from("!I", data, position)
        end = position + 4 + body_length
        if end > len(data):
            _fail("pregrant mutation input has a truncated frame body")
        offsets.append(position)
        position = end
    return offsets


def _validate_pregrant_negative_controls(prefix: bytes) -> list[str]:
    """Prove pregrant validation rejects mutations across the complete prefix."""

    events = _validate_pregrant_prefix(prefix)
    offsets = _prefix_frame_offsets(prefix)
    if len(offsets) != 10:
        _fail(f"pregrant mutation controls need ten frames, got {len(offsets)}")
    payload_at = lambda index: offsets[index] + 4 + 24
    cases: list[tuple[str, bytes]] = []

    def changed(name: str, absolute: int, format_string: str, value: int) -> None:
        result = bytearray(prefix)
        struct.pack_into(format_string, result, absolute, value)
        cases.append((name, bytes(result)))

    for name, index in (
        ("A1 dispatch ticket", 0),
        ("A2 dispatch ticket", 3),
        ("B1 dispatch ticket", 5),
        ("B2 dispatch ticket", 8),
    ):
        changed(name, payload_at(index), "!Q", 99)
    holder_xid = events[1].transaction.xid if events[1].transaction is not None else 0
    waiter_xid = events[6].transaction.xid if events[6].transaction is not None else 0
    changed("A1 BEGIN zero XID", payload_at(1) + 8, "!Q", 0)
    changed("A1 BEGIN dispatch ticket", payload_at(1) + 16, "!Q", 99)
    changed("B1 BEGIN reused XID", payload_at(6) + 8, "!Q", holder_xid)
    changed("B1 begin dispatch ticket", payload_at(6) + 16, "!Q", 99)
    for name, index in (
        ("A1 reply ticket", 2),
        ("A2 reply ticket", 4),
        ("B1 reply ticket", 7),
    ):
        changed(name, payload_at(index), "!Q", 99)
    changed("BLOCKED waiter identity", payload_at(9) + 8, "!Q", waiter_xid + 1)
    changed("BLOCKED holder identity", payload_at(9) + 24, "!Q", holder_xid + 1)
    changed("BLOCKED query ordinal", offsets[9] + 4 + 16, "!I", 3)
    changed("BLOCKED reservation relation", payload_at(9) + 32, "!I", FIXTURE_RELATION_OID + 1)
    changed("BLOCKED reservation column", payload_at(9) + 36, "!B", 1)
    changed("BLOCKED reservation value", payload_at(9) + 40, "!i", 98)
    changed("BLOCKED wait ticket", payload_at(9) + 44, "!Q", 0)

    rejected: list[str] = []
    for name, corrupted in cases:
        try:
            _validate_pregrant_prefix(corrupted)
        except CandidateError:
            rejected.append(name)
        else:
            _fail(f"pregrant negative control was accepted: {name}")
    return rejected


def _capture_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)


def _store_query(
    query_log: list[dict[str, object]],
    session: str,
    sql: str,
    reply: list[tuple[bytes, bytes]],
) -> None:
    query_log.append(
        {
            "session": session,
            "sql": sql,
            "message_kinds": [kind.decode("ascii") for kind, _ in reply],
            "frames_hex": [kind.hex() + struct.pack("!I", len(payload) + 4).hex() + payload.hex() for kind, payload in reply],
            "ready_status": reply[-1][1].decode("ascii"),
        }
    )


def _run_schedule(server: Path, evidence: Path, outcome: str) -> dict[str, object]:
    evidence.mkdir(mode=0o700)
    os.chmod(evidence, 0o700)
    root = evidence / "database-root"
    root.mkdir(mode=0o700)

    a_parent, a_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    b_parent, b_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    event_parent, event_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    for peer in (a_parent, b_parent, event_parent):
        peer.settimeout(CLIENT_TIMEOUT_SECONDS)
    a_child.set_inheritable(True)
    b_child.set_inheritable(True)
    event_child.set_inheritable(True)
    stdout_path = evidence / "candidate.stdout"
    stderr_path = evidence / "candidate.stderr"
    query_log: list[dict[str, object]] = []
    event_stream = bytearray()
    process: subprocess.Popen[bytes] | None = None
    result: dict[str, object] = {"outcome": outcome, "evidence": str(evidence), "root": str(root)}

    try:
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
            os.chmod(stdout_path, 0o600)
            os.chmod(stderr_path, 0o600)
            process = subprocess.Popen(
                [str(server), outcome, str(a_child.fileno()), str(b_child.fileno()), str(event_child.fileno()), str(root)],
                pass_fds=(a_child.fileno(), b_child.fileno(), event_child.fileno()),
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                close_fds=True,
                env={**os.environ, "LC_ALL": "C", "TZ": "UTC", "TMPDIR": str(evidence)},
            )
        a_child.close()
        b_child.close()
        event_child.close()

        startup = _startup_packet()
        expected_startup = (
            _frontend_message(b"R", bytes(4))
            + b"".join(
                _frontend_message(b"S", name + b"\0" + value + b"\0")
                for name, value in (
                    (b"server_version", b"18.6"),
                    (b"server_encoding", b"UTF8"),
                    (b"client_encoding", b"UTF8"),
                    (b"DateStyle", b"ISO, MDY"),
                    (b"TimeZone", b"UTC"),
                )
            )
            + _frontend_message(b"Z", b"I")
        )
        _send_fragmented(a_parent, startup, "A startup")
        a_startup_reply = _read_backend_reply(a_parent, "A startup")
        if b"".join(_frontend_message(kind, payload) for kind, payload in a_startup_reply) != expected_startup:
            _fail("A startup reply differs from the fixed test startup")
        _send_fragmented(b_parent, startup, "B startup")
        b_startup_reply = _read_backend_reply(b_parent, "B startup")
        if b"".join(_frontend_message(kind, payload) for kind, payload in b_startup_reply) != expected_startup:
            _fail("B startup reply differs from the fixed test startup")

        def send_query(peer: socket.socket, actor: str, sql: str, label: str) -> list[tuple[bytes, bytes]]:
            _send_fragmented(peer, _query_packet(sql), f"{label} query")
            reply = _read_backend_reply(peer, label)
            _store_query(query_log, actor, sql, reply)
            return reply

        _command(send_query(a_parent, "A", SQL_BEGIN, "A1 BEGIN"), "BEGIN", b"T", "A1 BEGIN")
        _command(send_query(a_parent, "A", SQL_UPDATE_A, "A2 UPDATE"), "UPDATE 1", b"T", "A2 UPDATE")
        _command(send_query(b_parent, "B", SQL_BEGIN, "B1 BEGIN"), "BEGIN", b"T", "B1 BEGIN")
        _send_fragmented(b_parent, _query_packet(SQL_UPDATE_B), "B2 UPDATE query")

        fixed_frames: list[bytes] = []
        while True:
            frame = _read_event_frame(event_parent, len(fixed_frames) + 1, f"{outcome} blocked wait")
            event_stream.extend(frame)
            fixed_frames.append(frame)
            if _header(frame)["kind"] == 3:
                break
            if len(fixed_frames) > 10:
                _fail("more than nine pre-BLOCKED records were emitted")
        prefix_records = [_header(frame) for frame in fixed_frames]
        expected_prefix = [1, 2, 8, 1, 8, 1, 2, 8, 1, 3]
        if [record["kind"] for record in prefix_records] != expected_prefix:
            _fail(f"pre-release stream does not end at actual BLOCKED: {[r['kind'] for r in prefix_records]!r}")
        if prefix_records[-1]["actor"] != 2 or prefix_records[-1]["other"] != 1:
            _fail("controller refused to grant: BLOCKED did not identify waiter B and holder A")
        pregrant_prefix = b"".join(fixed_frames)
        _validate_pregrant_prefix(pregrant_prefix)
        pregrant_controls = _validate_pregrant_negative_controls(pregrant_prefix)

        # R is sent only after the complete ten-record prefix, including the
        # typed BLOCKED reservation and all dispatch/identity/reply links, has
        # passed the merged #198 validator.
        release_sql = SQL_COMMIT if outcome == "commit" else SQL_ROLLBACK
        release_packet = _query_packet(release_sql)
        if outcome == "commit":
            _send_fragmented(a_parent, release_packet, "A3 complete holder Query before R")
            _send_fragmented(event_parent, b"R", "single release grant after complete A3")
        else:
            split = max(1, len(release_packet) // 2)
            _send_fragmented(a_parent, release_packet[:split], "A3 partial holder Query")
            _send_fragmented(event_parent, b"R", "single release grant between A3 fragments")
            _send_fragmented(a_parent, release_packet[split:], "A3 remaining holder Query")

        holder_reply = _read_backend_reply(a_parent, f"A3 {release_sql}")
        _store_query(query_log, "A", release_sql, holder_reply)
        _command(holder_reply, release_sql, b"I", f"A3 {release_sql}")
        waiter_reply = _read_backend_reply(b_parent, "B2 unique UPDATE")
        _store_query(query_log, "B", SQL_UPDATE_B, waiter_reply)
        if outcome == "commit":
            fields = _error(waiter_reply, "23505", b"E", "B2 unique UPDATE")
            if fields.get("n") != UNIQUE_CONSTRAINT:
                _fail(f"B2 23505 did not name {UNIQUE_CONSTRAINT!r}: {fields!r}")
        else:
            _command(waiter_reply, "UPDATE 1", b"T", "B2 update resumed after holder rollback")

        while True:
            frame = _read_event_frame(event_parent, len(fixed_frames) + 1, f"{outcome} terminal chain")
            event_stream.extend(frame)
            fixed_frames.append(frame)
            if _header(frame)["kind"] == 9:
                break
            if len(fixed_frames) > MAX_EVENT_RECORDS:
                _fail("v3 event stream exceeded its record bound")
        eof_deadline = time.monotonic() + CLIENT_TIMEOUT_SECONDS
        event_parent.settimeout(max(0.001, eof_deadline - time.monotonic()))
        trailing = event_parent.recv(1)
        if trailing:
            _fail(f"event stream has bytes after RUN_END: {trailing!r}")
        records = _decode_event_stream(bytes(event_stream), outcome)
        try:
            validated_stream = event_contract.validate_stream(bytes(event_stream))
        except event_contract.EventError as error:
            raise CandidateError(f"merged #198 v3 validation failed: {error}") from error
        expected_event_outcome = (
            event_contract.ReleaseOutcome.COMMITTED
            if outcome == "commit"
            else event_contract.ReleaseOutcome.ABORTED
        )
        if validated_stream.progress.outcome != expected_event_outcome or not validated_stream.progress.complete:
            _fail("merged #198 validator did not complete the expected release outcome")
        negative_controls = _validate_event_negative_controls(bytes(event_stream), outcome)
        event_path = evidence / "events.v3.bin"
        event_path.write_bytes(event_stream)
        os.chmod(event_path, 0o600)

        if outcome == "commit":
            failed = send_query(b_parent, "B", SQL_FAILED_SELECT, "B3 failed SELECT")
            _error(failed, "25P02", b"E", "B3 failed SELECT")
            rolled_back = send_query(b_parent, "B", SQL_ROLLBACK, "B4 ROLLBACK")
            _command(rolled_back, "ROLLBACK", b"I", "B4 ROLLBACK")
        else:
            waiter_commit = send_query(b_parent, "B", SQL_COMMIT, "B3 COMMIT")
            _command(waiter_commit, "COMMIT", b"I", "B3 COMMIT")
        final = send_query(b_parent, "B", SQL_FINAL_SELECT, "final SQL rows")
        expected_rows = [["1", "99"], ["2", "20"]] if outcome == "commit" else [["1", "10"], ["2", "99"]]
        actual_rows = _decode_select(final, "final SQL rows")
        if actual_rows != expected_rows:
            _fail(f"final SQL rows differ: expected {expected_rows!r}, got {actual_rows!r}")

        _send_fragmented(a_parent, _frontend_message(b"X", b""), "A Terminate")
        _send_fragmented(b_parent, _frontend_message(b"X", b""), "B Terminate")
        eof_deadline = time.monotonic() + CLIENT_TIMEOUT_SECONDS
        for peer, label in ((a_parent, "A"), (b_parent, "B")):
            peer.settimeout(max(0.001, eof_deadline - time.monotonic()))
            try:
                trailing = peer.recv(1)
            except (OSError, TimeoutError) as error:
                raise CandidateError(f"{label}: peer did not close after Terminate: {error}") from error
            if trailing:
                _fail(f"{label}: unexpected bytes after Terminate")

        try:
            return_code = process.wait(timeout=CLIENT_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as error:
            raise CandidateError(f"{outcome}: Blood executable did not exit after both Terminate frames") from error
        stdout = stdout_path.read_text(encoding="utf-8")
        stderr = stderr_path.read_text(encoding="utf-8")
        if return_code != 0:
            _fail(f"{outcome}: Blood executable exited {return_code}; stderr={stderr!r}")
        if stderr:
            _fail(f"{outcome}: Blood executable wrote stderr: {stderr!r}")
        marker_lines = [line for line in stdout.splitlines() if line.startswith("UCC_CERTIFIED_END=")]
        if len(marker_lines) != 1:
            _fail(f"{outcome}: expected one UCC_CERTIFIED_END marker, got {stdout!r}")
        certified_end = int(marker_lines[0].split("=", 1)[1])
        if certified_end <= 0:
            _fail(f"{outcome}: certified end must be positive")

        reopen_results: list[dict[str, object]] = []
        for pass_number in (1, 2):
            reopen_stdout_path = evidence / f"reopen-{pass_number}.stdout"
            reopen_stderr_path = evidence / f"reopen-{pass_number}.stderr"
            completed = subprocess.run(
                [str(server), "reopen", outcome, str(root), str(certified_end)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=CLIENT_TIMEOUT_SECONDS,
                check=False,
                env={**os.environ, "LC_ALL": "C", "TZ": "UTC", "TMPDIR": str(evidence)},
            )
            reopen_stdout_path.write_bytes(completed.stdout)
            reopen_stderr_path.write_bytes(completed.stderr)
            os.chmod(reopen_stdout_path, 0o600)
            os.chmod(reopen_stderr_path, 0o600)
            if completed.returncode != 0 or completed.stderr:
                _fail(f"{outcome}: independent reopen {pass_number} failed ({completed.returncode})")
            expected_marker = f"UCC_CERTIFIED_END={certified_end}\n".encode("ascii")
            if completed.stdout != expected_marker:
                _fail(f"{outcome}: independent reopen {pass_number} changed certified end")
            reopen_results.append({"pass": pass_number, "certified_end": certified_end, "returncode": completed.returncode})

        result.update(
            {
                "returncode": return_code,
                "certified_end": certified_end,
                "event_bytes": len(event_stream),
                "event_records": len(records),
                "event_kinds": [record["kind"] for record in records],
                "event_stream_hex": bytes(event_stream).hex(),
                "negative_controls_rejected": negative_controls,
                "pregrant_records": 10,
                "pregrant_mutations_rejected": pregrant_controls,
                "release_arrangement": RELEASE_ARRANGEMENT[outcome],
                "sql_rows": actual_rows,
                "independent_reopens": reopen_results,
                "queries": query_log,
            }
        )
        _capture_json(evidence / "run.json", result)
        return result
    except BaseException as error:
        result["error"] = str(error)
        result["partial_event_stream_hex"] = bytes(event_stream).hex()
        result["queries"] = query_log
        event_path = evidence / "events.v3.bin"
        if not event_path.exists():
            event_path.write_bytes(event_stream)
            os.chmod(event_path, 0o600)
        _capture_json(evidence / "run.json", result)
        raise
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        for peer in (a_parent, b_parent, event_parent, a_child, b_child, event_child):
            try:
                peer.close()
            except OSError:
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path, help="Blood executable built from unique_conflict_candidate.blood")
    parser.add_argument("--evidence-dir", type=Path, help="new private directory for retained run evidence")
    args = parser.parse_args()
    server = args.server.expanduser().resolve(strict=True)
    if not server.is_file() or not os.access(server, os.X_OK):
        _fail(f"candidate path is not an executable file: {server}")
    if args.evidence_dir is None:
        evidence_root = Path(tempfile.mkdtemp(prefix="bloodpg-unique-conflict-"))
    else:
        evidence_root = args.evidence_dir.expanduser().absolute()
        evidence_root.mkdir(mode=0o700, parents=True, exist_ok=False)
    os.chmod(evidence_root, 0o700)
    outcomes: list[dict[str, object]] = []
    try:
        for outcome in ("commit", "rollback"):
            outcomes.append(_run_schedule(server, evidence_root / outcome, outcome))
    except CandidateError as error:
        print(f"unique-conflict candidate failed: {error}", file=os.sys.stderr)
        print(f"retained evidence: {evidence_root}", file=os.sys.stderr)
        return 1
    summary = {
        "server": str(server),
        "evidence_root": str(evidence_root),
        "schedules": outcomes,
        "postgresql_comparison": "not run by this local controller",
    }
    _capture_json(evidence_root / "summary.json", summary)
    print(f"unique-conflict live candidate passed: commit and rollback; retained evidence {evidence_root}")
    for item in outcomes:
        print(
            f"{item['outcome']}: {item['event_records']} v3 records/{item['event_bytes']} bytes, "
            f"pregrant controls={len(item['pregrant_mutations_rejected'])}, "
            f"release={item['release_arrangement']}, certified_end={item['certified_end']}, "
            "two independent clean reopens"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
