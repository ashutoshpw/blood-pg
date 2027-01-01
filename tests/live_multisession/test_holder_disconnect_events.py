"""Offline mutation tests for the bounded v3 holder-disconnect contract."""

from __future__ import annotations

import struct
import tracemalloc
import unittest
from dataclasses import replace

from holder_disconnect_events import (
    BackendClass,
    DisconnectMethod,
    Event,
    EventDecoder,
    EventError,
    EventValidator,
    EXPECTED_BASELINE_END,
    EXPECTED_DISPATCHES,
    EXPECTED_FINAL_END,
    EXPECTED_FRAME_COUNT,
    EXPECTED_RECORDS_BEFORE_END,
    EXPECTED_TERMINAL_LSN,
    EXPECTED_WAL_TRANSACTION_ID,
    Kind,
    MAX_STREAM_BYTES,
    Peer,
    ReadyStatus,
    decode_frame,
    decode_stream,
    encode_event,
)


BOOK_ID = 7001
XID_A = 1001
XID_B = 1002
WAIT_TICKET = 41
PAGE_IMAGE_RECORD_BYTES = 4136
TERMINAL_RECORD_BYTES = 32


def build_trace(method: str) -> tuple[Event, ...]:
    """Build a fixed synthetic trace; it is not live BloodPG evidence."""

    if method not in ("terminate", "socket-close"):
        raise ValueError("method must be 'terminate' or 'socket-close'")
    events: list[Event] = []
    tickets: dict[str, int] = {}
    transactions = {"A1": (BOOK_ID, XID_A), "B1": (BOOK_ID, XID_B)}

    def append(event: Event) -> Event:
        sequenced = replace(event, sequence=len(events) + 1)
        events.append(sequenced)
        return sequenced

    def spec(operation: str):
        return next(item for item in EXPECTED_DISPATCHES if item.operation == operation)

    def dispatch(operation: str) -> None:
        item = spec(operation)
        ticket = len(tickets) + 1
        tickets[operation] = ticket
        append(
            Event(
                Kind.QUERY_DISPATCH,
                item.peer,
                Peer.NONE,
                0,
                0,
                item.ordinal,
                0,
                actor_transport_ticket=ticket,
            )
        )

    def begin(operation: str) -> None:
        item = spec(operation)
        book, xid = transactions[operation]
        append(
            Event(
                Kind.TXN_BEGIN,
                item.peer,
                Peer.NONE,
                0,
                0,
                item.ordinal,
                0,
                actor_book_id=book,
                actor_xid=xid,
                actor_transport_ticket=tickets[operation],
            )
        )

    def ready(operation: str) -> None:
        item = spec(operation)
        metadata = {
            "A1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "A2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B1": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B2": (ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE),
            "B3": (ReadyStatus.IDLE, BackendClass.COMMAND_COMPLETE),
            "B4": (ReadyStatus.IDLE, BackendClass.ROW_DESCRIPTION),
        }
        status, backend_class = metadata[operation]
        append(
            Event(
                Kind.REPLY_READY,
                item.peer,
                Peer.NONE,
                int(status),
                0,
                item.ordinal,
                0,
                actor_transport_ticket=tickets[operation],
                backend_class=backend_class,
            )
        )

    def pair(kind: Kind, *, value: int = 0, wait_ticket: int = WAIT_TICKET) -> Event:
        return append(
            Event(
                kind,
                Peer.B,
                Peer.A,
                value,
                0,
                2,
                2,
                actor_book_id=BOOK_ID,
                actor_xid=XID_B,
                other_book_id=BOOK_ID,
                other_xid=XID_A,
                relation_oid=16400,
                stable_row_id=1,
                wait_ticket=wait_ticket,
                actor_transport_ticket=tickets["B2"],
                other_transport_ticket=tickets["A2"],
            )
        )

    dispatch("A1")
    begin("A1")
    ready("A1")
    dispatch("A2")
    ready("A2")
    dispatch("B1")
    begin("B1")
    ready("B1")
    dispatch("B2")
    blocked = pair(Kind.BLOCKED)
    append(
        Event(
            Kind.HOLDER_DISCONNECTED,
            Peer.A,
            Peer.NONE,
            int(DisconnectMethod.TERMINATE if method == "terminate" else DisconnectMethod.SOCKET_CLOSE),
            0,
            2,
            0,
            actor_book_id=BOOK_ID,
            actor_xid=XID_A,
        )
    )
    pair(Kind.WAKE_PENDING_RECHECK, wait_ticket=blocked.wait_ticket)
    pair(Kind.RECHECK_RESULT, value=1, wait_ticket=blocked.wait_ticket)
    ready("B2")
    append(
        Event(
            Kind.COMMITTED_BASELINE,
            Peer.B,
            Peer.NONE,
            0,
            0,
            2,
            0,
            baseline_certified_end=EXPECTED_BASELINE_END,
            baseline_row_1_id=1,
            baseline_row_1_value=10,
            baseline_row_2_id=2,
            baseline_row_2_value=200,
        )
    )
    dispatch("B3")
    append(
        Event(
            Kind.PUBLICATION_COMMITTED,
            Peer.B,
            Peer.NONE,
            0,
            0,
            3,
            0,
            actor_book_id=BOOK_ID,
            actor_xid=XID_B,
            wal_transaction_id=EXPECTED_WAL_TRANSACTION_ID,
            terminal_lsn=EXPECTED_TERMINAL_LSN,
            certified_end=EXPECTED_FINAL_END,
        )
    )
    ready("B3")
    dispatch("B4")
    ready("B4")
    append(
        Event(
            Kind.RUN_END,
            Peer.NONE,
            Peer.NONE,
            0,
            0,
            0,
            0,
            records_before_end=len(events),
            final_certified_end=EXPECTED_FINAL_END,
        )
    )
    if len(events) != EXPECTED_FRAME_COUNT:
        raise AssertionError(f"synthetic trace has {len(events)} events, expected {EXPECTED_FRAME_COUNT}")
    return tuple(events)


def encode_trace(events: tuple[Event, ...] | list[Event]) -> bytes:
    return b"".join(encode_event(event) for event in events)


def validate_trace(events: tuple[Event, ...] | list[Event], *, method: str) -> EventValidator:
    validator = EventValidator(expected_method=method)
    for event in events:
        validator.accept(event)
    validator.finish()
    return validator


def resequence(events: list[Event]) -> tuple[Event, ...]:
    return tuple(replace(event, sequence=index) for index, event in enumerate(events, start=1))


class HolderDisconnectEventWireTests(unittest.TestCase):
    def test_round_trip_both_disconnect_methods_and_exact_stream_size(self) -> None:
        for method in ("terminate", "socket-close"):
            with self.subTest(method=method):
                events = build_trace(method)
                encoded = encode_trace(events)
                self.assertEqual(len(events), 21)
                self.assertEqual(len(encoded), 1080)
                self.assertEqual(decode_stream(encoded), events)
                self.assertTrue(validate_trace(events, method=method).progress.complete)

    def test_exact_body_lengths_and_independent_wal_derivation(self) -> None:
        events = build_trace("terminate")
        lengths = {event.kind: struct.unpack_from("!I", encode_event(event))[0] for event in events}
        self.assertEqual(
            lengths,
            {
                Kind.QUERY_DISPATCH: 32,
                Kind.TXN_BEGIN: 48,
                Kind.BLOCKED: 92,
                Kind.HOLDER_DISCONNECTED: 40,
                Kind.WAKE_PENDING_RECHECK: 92,
                Kind.RECHECK_RESULT: 92,
                Kind.REPLY_READY: 40,
                Kind.COMMITTED_BASELINE: 48,
                Kind.PUBLICATION_COMMITTED: 64,
                Kind.RUN_END: 40,
            },
        )

        # The seed commits catalog + heap images and one terminal. A's
        # disconnected private update is not published. B adds one heap image
        # and one terminal, so transaction 2 ends at LSN 5 and byte 12,472.
        baseline_end = 2 * PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
        final_end = baseline_end + PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
        self.assertEqual(baseline_end, EXPECTED_BASELINE_END)
        self.assertEqual((1 + 1, 3 + 2, final_end), (2, 5, EXPECTED_FINAL_END))
        self.assertEqual(EXPECTED_RECORDS_BEFORE_END, 20)

    def test_fragmented_input_emits_only_complete_events(self) -> None:
        events = build_trace("terminate")
        encoded = encode_trace(events)
        decoder = EventDecoder()
        decoded: list[Event] = []
        for byte in encoded:
            decoded.extend(decoder.feed(bytes((byte,))))
        decoder.finish()
        self.assertEqual(tuple(decoded), events)

    def test_coalesced_failure_preserves_yielded_valid_prefix(self) -> None:
        events = build_trace("terminate")
        valid_prefix = encode_trace(events[:3])
        invalid_frame = struct.pack("!I", 23) + bytes(23)
        decoder = EventDecoder()
        observed: list[Event] = []
        with self.assertRaisesRegex(EventError, "shorter than the common header"):
            for event in decoder.feed(valid_prefix + invalid_frame):
                observed.append(event)
        self.assertEqual(tuple(observed), events[:3])

    def test_rejects_bad_prefix_body_version_reserved_kind_and_peer(self) -> None:
        frame = encode_event(build_trace("terminate")[0])
        with self.assertRaisesRegex(EventError, "length prefix"):
            decode_frame(frame[:3])
        with self.assertRaisesRegex(EventError, "byte count"):
            decode_frame(frame + b"x")
        with self.assertRaisesRegex(EventError, "maximum"):
            tuple(EventDecoder().feed(struct.pack("!I", 93)))
        with self.assertRaisesRegex(EventError, "shorter than the common header"):
            decode_frame(struct.pack("!I", 23) + bytes(23))

        bad_version = bytearray(frame)
        bad_version[4:6] = struct.pack("!H", 2)
        with self.assertRaisesRegex(EventError, "schema version"):
            decode_frame(bytes(bad_version))
        bad_reserved = bytearray(frame)
        bad_reserved[10:12] = b"\x00\x01"
        with self.assertRaisesRegex(EventError, "reserved field"):
            decode_frame(bytes(bad_reserved))
        bad_kind = bytearray(frame)
        bad_kind[6] = 4
        with self.assertRaisesRegex(EventError, "unknown kind"):
            decode_frame(bytes(bad_kind))
        bad_peer = bytearray(frame)
        bad_peer[7] = 3
        with self.assertRaisesRegex(EventError, "unknown kind or peer"):
            decode_frame(bytes(bad_peer))

    def test_reply_and_baseline_reserved_bytes_are_exact(self) -> None:
        events = list(build_trace("terminate"))
        reply = next(event for event in events if event.kind == Kind.REPLY_READY)
        encoded_reply = bytearray(encode_event(reply))
        encoded_reply[-2:] = b"\x00\x01"
        with self.assertRaisesRegex(EventError, "REPLY_READY reserved bytes"):
            decode_frame(bytes(encoded_reply))

        baseline = next(event for event in events if event.kind == Kind.COMMITTED_BASELINE)
        with self.assertRaisesRegex(EventError, "unused field actor_xid"):
            encode_event(replace(baseline, actor_xid=9))

        # Kind 7 retains the v2 error encoding even though this fixed schedule
        # has no error outcome; the chronology validator rejects it in place.
        error_reply = replace(
            reply,
            value=int(ReadyStatus.FAILED),
            backend_class=BackendClass.ERROR,
            sqlstate="40001",
        )
        self.assertEqual(decode_frame(encode_event(error_reply)), error_reply)
        events[2] = error_reply
        with self.assertRaisesRegex(EventError, "A1"):
            validate_trace(events, method="terminate")

    def test_eof_and_run_end_trailing_bytes_fail_closed(self) -> None:
        encoded = encode_trace(build_trace("terminate"))
        decoder = EventDecoder()
        tuple(decoder.feed(encoded[:-1]))
        with self.assertRaisesRegex(EventError, "truncated"):
            decoder.finish()

        decoder = EventDecoder()
        tuple(decoder.feed(encode_trace(build_trace("terminate")[:-1])))
        with self.assertRaisesRegex(EventError, "before RUN_END"):
            decoder.finish()

        decoder = EventDecoder()
        observed: list[Event] = []
        with self.assertRaisesRegex(EventError, "trail RUN_END"):
            for event in decoder.feed(encoded + b"x"):
                observed.append(event)
        self.assertEqual(tuple(observed), build_trace("terminate"))

    def test_stream_budget_checks_typed_and_strided_memoryview_sizes(self) -> None:
        decoder = EventDecoder()
        with self.assertRaisesRegex(EventError, "byte budget"):
            tuple(decoder.feed(bytes(MAX_STREAM_BYTES + 1)))

        source = bytearray(MAX_STREAM_BYTES * 2 + 2)
        strided = memoryview(source)[::2]
        self.assertEqual(strided.nbytes, MAX_STREAM_BYTES + 1)
        with self.assertRaisesRegex(EventError, "byte budget"):
            tuple(EventDecoder().feed(strided))

        large_source = bytearray(4 * 1024 * 1024)
        typed_view = memoryview(large_source).cast("I")
        tracemalloc.start()
        try:
            with self.assertRaisesRegex(EventError, "byte budget"):
                tuple(EventDecoder().feed(typed_view))
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 64 * 1024)


class HolderDisconnectEventStateMachineTests(unittest.TestCase):
    def test_progress_exposes_block_disconnect_baseline_and_publication_gates(self) -> None:
        events = build_trace("terminate")
        validator = EventValidator(expected_method="terminate")
        self.assertEqual(validator.progress.next_dispatch_operation, "A1")
        for event in events:
            progress = validator.accept(event)
            if event.kind == Kind.QUERY_DISPATCH and event.actor_peer == Peer.B and event.actor_query_ordinal == 2:
                self.assertEqual(progress.next_event_kind, Kind.BLOCKED)
                self.assertIsNone(progress.next_dispatch_operation)
            if event.kind == Kind.BLOCKED:
                self.assertEqual(progress.blocked_operations, ("B2",))
                self.assertFalse(progress.holder_disconnected)
            if event.kind == Kind.HOLDER_DISCONNECTED:
                self.assertTrue(progress.holder_disconnected)
                self.assertEqual(progress.next_event_kind, Kind.WAKE_PENDING_RECHECK)
            if event.kind == Kind.COMMITTED_BASELINE:
                self.assertTrue(progress.baseline_verified)
                self.assertEqual(progress.next_dispatch_operation, "B3")
            if event.kind == Kind.PUBLICATION_COMMITTED:
                self.assertTrue(progress.publication_committed)
                self.assertEqual(progress.next_event_kind, Kind.REPLY_READY)
            if event.kind == Kind.RUN_END:
                self.assertTrue(progress.complete)
        validator.finish()
        self.assertEqual(validator.progress.ready_operations, ("A1", "A2", "B1", "B2", "B3", "B4"))

    def test_expected_method_is_required_and_mismatch_is_rejected(self) -> None:
        with self.assertRaisesRegex(EventError, "expected_method"):
            EventValidator(expected_method="disconnect")
        with self.assertRaisesRegex(EventError, "expected_method"):
            validate_trace(build_trace("socket-close"), method="terminate")
        with self.assertRaisesRegex(EventError, "expected_method"):
            validate_trace(build_trace("terminate"), method="socket-close")

    def test_dispatch_order_ordinals_and_transport_tickets_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        original[0] = replace(original[0], actor_query_ordinal=2)
        with self.assertRaisesRegex(EventError, "must match A1"):
            validate_trace(original, method="terminate")

        events = list(build_trace("terminate"))
        indices = [index for index, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH]
        events[indices[0]], events[indices[1]] = events[indices[1]], events[indices[0]]
        with self.assertRaisesRegex(EventError, "must match A1"):
            validate_trace(resequence(events), method="terminate")

        events = list(build_trace("terminate"))
        events[3] = replace(events[3], actor_transport_ticket=1)
        with self.assertRaisesRegex(EventError, "tickets must increase"):
            validate_trace(events, method="terminate")

    def test_begin_book_xid_and_transport_ticket_correlations_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        events = list(original)
        events[6] = replace(events[6], actor_xid=XID_A)
        with self.assertRaisesRegex(EventError, "xid was reused"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[6] = replace(events[6], actor_book_id=BOOK_ID + 1)
        with self.assertRaisesRegex(EventError, "share one scheduler book"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[1] = replace(events[1], actor_transport_ticket=999)
        with self.assertRaisesRegex(EventError, "differs from its Query dispatch"):
            validate_trace(events, method="terminate")

    def test_blocked_edge_and_repeated_wake_recheck_are_exact(self) -> None:
        original = list(build_trace("terminate"))
        for field, value in (
            ("stable_row_id", 2),
            ("relation_oid", 16401),
            ("other_xid", 9999),
            ("actor_transport_ticket", 9999),
        ):
            with self.subTest(field=field):
                events = list(original)
                events[9] = replace(events[9], **{field: value})
                with self.assertRaisesRegex(EventError, "exact B2/A2 row-1 edge"):
                    validate_trace(events, method="terminate")

        events = list(original)
        events[11] = replace(events[11], wait_ticket=WAIT_TICKET + 1)
        with self.assertRaisesRegex(EventError, "repeat the exact blocked"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[12] = replace(events[12], value=2)
        with self.assertRaisesRegex(EventError, "must accept"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[12] = replace(events[12], actor_xid=XID_A)
        with self.assertRaisesRegex(EventError, "repeat the exact blocked"):
            validate_trace(events, method="terminate")

    def test_holder_disconnect_identity_cause_and_order_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        events = list(original)
        events[10] = replace(events[10], actor_xid=XID_B)
        with self.assertRaisesRegex(EventError, "match A2"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[9], events[10] = events[10], events[9]
        with self.assertRaisesRegex(EventError, "event 10 must be BLOCKED"):
            validate_trace(resequence(events), method="terminate")

        events = list(original)
        events[10] = replace(events[10], value=int(DisconnectMethod.SOCKET_CLOSE))
        with self.assertRaisesRegex(EventError, "expected_method"):
            validate_trace(events, method="terminate")

    def test_baseline_values_and_barrier_before_commit_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        events = list(original)
        events[14] = replace(events[14], baseline_certified_end=EXPECTED_BASELINE_END + 1)
        with self.assertRaisesRegex(EventError, "COMMITTED_BASELINE"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[14] = replace(events[14], baseline_row_1_value=11)
        with self.assertRaisesRegex(EventError, "COMMITTED_BASELINE"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[14], events[15] = events[15], events[14]
        with self.assertRaisesRegex(EventError, "event 15 must be COMMITTED_BASELINE"):
            validate_trace(resequence(events), method="terminate")

    def test_reply_ready_class_status_and_ticket_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        events = list(original)
        events[13] = replace(events[13], value=int(ReadyStatus.IDLE))
        with self.assertRaisesRegex(EventError, "B2"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[19] = replace(events[19], backend_class=BackendClass.COMMAND_COMPLETE)
        with self.assertRaisesRegex(EventError, "B4"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[17] = replace(events[17], actor_transport_ticket=999)
        with self.assertRaisesRegex(EventError, "transport ticket"):
            validate_trace(events, method="terminate")

    def test_publication_receipt_and_final_end_are_fixed(self) -> None:
        original = list(build_trace("terminate"))
        for field, value in (
            ("actor_xid", XID_A),
            ("wal_transaction_id", EXPECTED_WAL_TRANSACTION_ID + 1),
            ("terminal_lsn", EXPECTED_TERMINAL_LSN + 1),
            ("certified_end", EXPECTED_FINAL_END + 1),
        ):
            with self.subTest(field=field):
                events = list(original)
                events[16] = replace(events[16], **{field: value})
                with self.assertRaisesRegex(EventError, "PUBLICATION_COMMITTED"):
                    validate_trace(events, method="terminate")

        events = list(original)
        events[-1] = replace(events[-1], final_certified_end=EXPECTED_FINAL_END + 1)
        with self.assertRaisesRegex(EventError, "certified end differs"):
            validate_trace(events, method="terminate")

        events = list(original)
        events[-1] = replace(events[-1], records_before_end=EXPECTED_RECORDS_BEFORE_END - 1)
        with self.assertRaisesRegex(EventError, "record count"):
            validate_trace(events, method="terminate")

    def test_missing_extra_gap_and_early_reply_fail_closed(self) -> None:
        with self.assertRaisesRegex(EventError, "incomplete or missing RUN_END"):
            validate_trace(build_trace("terminate")[:-1], method="terminate")

        events = list(build_trace("terminate"))
        events.insert(-1, events[0])
        with self.assertRaisesRegex(EventError, "event 21 must be RUN_END"):
            validate_trace(resequence(events), method="terminate")

        events = list(build_trace("terminate"))
        events[13] = replace(events[13], sequence=15)
        validator = EventValidator(expected_method="terminate")
        with self.assertRaisesRegex(EventError, "event sequence"):
            for event in events[:14]:
                validator.accept(event)


if __name__ == "__main__":
    unittest.main()
