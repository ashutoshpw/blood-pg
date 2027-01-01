"""Offline mutation tests for the bounded v2 deadlock event contract."""

from __future__ import annotations

import struct
import tracemalloc
import unittest
from dataclasses import replace

from deadlock_events import (
    BackendClass,
    Event,
    EventDecoder,
    EventError,
    EventValidator,
    EXPECTED_CERTIFIED_END,
    EXPECTED_DISPATCHES,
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
WAIT_TICKET_A3 = 41
WAIT_TICKET_B3 = 42

# These are the encoded record sizes in src/storage/wal_codec.blood. The
# expected receipt is derived from two seed images plus one changed heap image.
PAGE_IMAGE_RECORD_BYTES = 4136
TERMINAL_RECORD_BYTES = 32


def build_trace(*, wait_tickets_equal_transport: bool = False) -> tuple[Event, ...]:
    """Build one internally consistent synthetic trace, not live evidence."""

    events: list[Event] = []
    dispatch_tickets: dict[str, int] = {}
    transactions = {"A1": (BOOK_ID, XID_A), "B1": (BOOK_ID, XID_B)}
    wait_ticket_a3 = 5 if wait_tickets_equal_transport else WAIT_TICKET_A3
    wait_ticket_b3 = 6 if wait_tickets_equal_transport else WAIT_TICKET_B3

    def append(event: Event) -> Event:
        sequenced = replace(event, sequence=len(events) + 1)
        events.append(sequenced)
        return sequenced

    def dispatch(operation: str) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        ticket = len(dispatch_tickets) + 1
        dispatch_tickets[operation] = ticket
        append(
            Event(
                Kind.QUERY_DISPATCH,
                spec.peer,
                Peer.NONE,
                0,
                0,
                spec.ordinal,
                0,
                actor_transport_ticket=ticket,
            )
        )

    def begin(operation: str) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        book, xid = transactions[operation]
        append(
            Event(
                Kind.TXN_BEGIN,
                spec.peer,
                Peer.NONE,
                0,
                0,
                spec.ordinal,
                0,
                actor_book_id=book,
                actor_xid=xid,
                actor_transport_ticket=dispatch_tickets[operation],
            )
        )

    def ready(operation: str) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        metadata = {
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
        }
        status, backend_class, sqlstate = metadata[operation]
        append(
            Event(
                Kind.REPLY_READY,
                spec.peer,
                Peer.NONE,
                int(status),
                0,
                spec.ordinal,
                0,
                actor_transport_ticket=dispatch_tickets[operation],
                backend_class=backend_class,
                sqlstate=sqlstate,
            )
        )

    def blocked(waiter: str, holder: str, row_id: int, wait_ticket: int) -> Event:
        waiter_spec = next(item for item in EXPECTED_DISPATCHES if item.operation == waiter)
        holder_spec = next(item for item in EXPECTED_DISPATCHES if item.operation == holder)
        waiter_txn = transactions["A1" if waiter_spec.peer == Peer.A else "B1"]
        holder_txn = transactions["A1" if holder_spec.peer == Peer.A else "B1"]
        return append(
            Event(
                Kind.BLOCKED,
                waiter_spec.peer,
                holder_spec.peer,
                0,
                0,
                waiter_spec.ordinal,
                holder_spec.ordinal,
                actor_book_id=waiter_txn[0],
                actor_xid=waiter_txn[1],
                other_book_id=holder_txn[0],
                other_xid=holder_txn[1],
                relation_oid=16400,
                stable_row_id=row_id,
                wait_ticket=wait_ticket,
                actor_transport_ticket=dispatch_tickets[waiter],
                other_transport_ticket=dispatch_tickets[holder],
            )
        )

    def repeat_edge(kind: Kind, wait_ticket: int, *, value: int = 0) -> None:
        append(
            Event(
                kind,
                Peer.A,
                Peer.B,
                value,
                0,
                3,
                2,
                actor_book_id=BOOK_ID,
                actor_xid=XID_A,
                other_book_id=BOOK_ID,
                other_xid=XID_B,
                relation_oid=16400,
                stable_row_id=2,
                wait_ticket=wait_ticket,
                actor_transport_ticket=dispatch_tickets["A3"],
                other_transport_ticket=dispatch_tickets["B2"],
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
    ready("B2")
    dispatch("A3")
    edge_a3 = blocked("A3", "B2", 2, wait_ticket_a3)
    dispatch("B3")
    edge_b3 = blocked("B3", "A2", 1, wait_ticket_b3)
    repeat_edge(Kind.WAKE, edge_a3.wait_ticket)
    append(
        Event(
            Kind.DEADLOCK_VICTIM,
            Peer.B,
            Peer.A,
            0,
            0,
            3,
            3,
            victim_book_id=BOOK_ID,
            victim_xid=XID_B,
            survivor_book_id=BOOK_ID,
            survivor_xid=XID_A,
            victim_wait_ticket=edge_b3.wait_ticket,
            survivor_wait_ticket=edge_a3.wait_ticket,
        )
    )
    ready("B3")
    repeat_edge(Kind.RECHECK, edge_a3.wait_ticket, value=1)
    ready("A3")
    dispatch("B4")
    ready("B4")
    dispatch("B5")
    ready("B5")
    dispatch("B6")
    ready("B6")
    dispatch("A4")
    append(
        Event(
            Kind.PUBLICATION_COMMITTED,
            Peer.A,
            Peer.NONE,
            0,
            0,
            4,
            0,
            actor_book_id=BOOK_ID,
            actor_xid=XID_A,
            wal_transaction_id=EXPECTED_WAL_TRANSACTION_ID,
            terminal_lsn=EXPECTED_TERMINAL_LSN,
            certified_end=EXPECTED_CERTIFIED_END,
        )
    )
    ready("A4")
    dispatch("B7")
    ready("B7")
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
            final_certified_end=EXPECTED_CERTIFIED_END,
        )
    )
    if len(events) != EXPECTED_FRAME_COUNT:
        raise AssertionError(f"synthetic trace has {len(events)} events, expected {EXPECTED_FRAME_COUNT}")
    return tuple(events)


def encode_trace(events: tuple[Event, ...] | list[Event]) -> bytes:
    return b"".join(encode_event(event) for event in events)


def validate_trace(events: tuple[Event, ...] | list[Event]) -> EventValidator:
    validator = EventValidator()
    for event in events:
        validator.accept(event)
    validator.finish()
    return validator


def resequence(events: list[Event]) -> tuple[Event, ...]:
    return tuple(replace(event, sequence=index) for index, event in enumerate(events, start=1))


class DeadlockEventWireTests(unittest.TestCase):
    def test_round_trip_coalesced_and_single_byte_fragmented_stream(self) -> None:
        events = build_trace()
        encoded = encode_trace(events)
        self.assertEqual(len(events), 31)
        self.assertEqual(len(encoded), 1556)
        self.assertEqual(decode_stream(encoded), events)

        decoder = EventDecoder()
        fragmented: list[Event] = []
        for byte in encoded:
            fragmented.extend(decoder.feed(bytes([byte])))
        decoder.finish()
        self.assertEqual(tuple(fragmented), events)

        padded = bytearray(len(encoded) * 2)
        padded[::2] = encoded
        self.assertEqual(decode_stream(memoryview(padded)[::2]), events)
        self.assertEqual(decode_stream(memoryview(bytearray(encoded)).cast("I")), events)

    def test_exact_v2_body_lengths_and_independent_wal_receipt_arithmetic(self) -> None:
        lengths = {event.kind: struct.unpack_from("!I", encode_event(event))[0] for event in build_trace()}
        self.assertEqual(
            lengths,
            {
                Kind.QUERY_DISPATCH: 32,
                Kind.TXN_BEGIN: 48,
                Kind.BLOCKED: 92,
                Kind.WAKE: 92,
                Kind.DEADLOCK_VICTIM: 72,
                Kind.REPLY_READY: 40,
                Kind.RECHECK: 92,
                Kind.PUBLICATION_COMMITTED: 64,
                Kind.RUN_END: 40,
            },
        )

        # Two seed images (catalog and heap) plus the seed terminal produce
        # LSN 3 and end 8,304. One changed heap plus its terminal then gives
        # transaction 2, terminal LSN 5, and certified end 12,472.
        seed_image_count = 2
        seed_terminal_lsn = seed_image_count + 1
        seed_end = seed_image_count * PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
        changed_record_count = 1 + 1
        expected_txn = 1 + 1
        expected_terminal_lsn = seed_terminal_lsn + changed_record_count
        expected_end = seed_end + PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
        self.assertEqual((expected_txn, expected_terminal_lsn, expected_end), (2, 5, 12472))
        publication = next(event for event in build_trace() if event.kind == Kind.PUBLICATION_COMMITTED)
        self.assertEqual(publication.wal_transaction_id, expected_txn)
        self.assertEqual(publication.terminal_lsn, expected_terminal_lsn)
        self.assertEqual(publication.certified_end, expected_end)

    def test_rejects_bad_prefix_body_version_reserved_enum_kind_and_sequence(self) -> None:
        frame = encode_event(build_trace()[0])
        with self.assertRaisesRegex(EventError, "length prefix"):
            decode_frame(frame[:3])
        with self.assertRaisesRegex(EventError, "byte count"):
            decode_frame(frame + b"x")
        with self.assertRaisesRegex(EventError, "maximum"):
            EventDecoder().feed(struct.pack("!I", 93))
        with self.assertRaisesRegex(EventError, "shorter than the common header"):
            EventDecoder().feed(struct.pack("!I", 23))

        bad_version = bytearray(frame)
        bad_version[4:6] = struct.pack("!H", 1)
        with self.assertRaisesRegex(EventError, "version"):
            decode_frame(bytes(bad_version))
        bad_reserved = bytearray(frame)
        bad_reserved[10] = 1
        with self.assertRaisesRegex(EventError, "reserved"):
            decode_frame(bytes(bad_reserved))
        bad_peer = bytearray(frame)
        bad_peer[7] = 3
        with self.assertRaisesRegex(EventError, "enum"):
            decode_frame(bytes(bad_peer))
        bad_kind = bytearray(frame)
        bad_kind[6] = 4
        with self.assertRaisesRegex(EventError, "unknown kind"):
            decode_frame(bytes(bad_kind))

        gap = replace(build_trace()[0], sequence=2)
        with self.assertRaisesRegex(EventError, "expected 1"):
            EventDecoder().feed(encode_event(gap))

    def test_reply_ready_payload_requires_exact_reserved_class_and_sqlstate_bytes(self) -> None:
        event = next(event for event in build_trace() if event.kind == Kind.REPLY_READY and event.sqlstate == "40P01")
        frame = bytearray(encode_event(event))
        bad_tail = bytearray(frame)
        bad_tail[42] = 1
        with self.assertRaisesRegex(EventError, "reserved bytes"):
            decode_frame(bytes(bad_tail))
        bad_class = bytearray(frame)
        bad_class[36] = ord("X")
        with self.assertRaisesRegex(EventError, "backend class"):
            decode_frame(bytes(bad_class))
        bad_sqlstate = bytearray(frame)
        bad_sqlstate[37:42] = b"40p01"
        with self.assertRaisesRegex(EventError, "uppercase"):
            decode_frame(bytes(bad_sqlstate))

        success = next(event for event in build_trace() if event.kind == Kind.REPLY_READY and event.sqlstate is None)
        bad_success_sqlstate = bytearray(encode_event(success))
        bad_success_sqlstate[37:42] = b"00000"
        with self.assertRaisesRegex(EventError, "must be zero"):
            decode_frame(bytes(bad_success_sqlstate))

    def test_eof_requires_complete_run_end_and_rejects_trailing_bytes(self) -> None:
        encoded = encode_trace(build_trace())
        decoder = EventDecoder()
        decoder.feed(encoded[:-1])
        with self.assertRaisesRegex(EventError, "truncated"):
            decoder.finish()

        decoder = EventDecoder()
        decoder.feed(encoded[:-44])
        with self.assertRaisesRegex(EventError, "before RUN_END"):
            decoder.finish()

        with self.assertRaisesRegex(EventError, "trail RUN_END"):
            EventDecoder().feed(encoded + b"\x00\x00\x00\x00")

        decoder = EventDecoder()
        decoder.feed(encoded)
        with self.assertRaisesRegex(EventError, "after RUN_END"):
            decoder.feed(b"x")

    def test_stream_budget_checks_memoryview_nbytes_before_copy(self) -> None:
        decoder = EventDecoder()
        with self.assertRaisesRegex(EventError, "byte budget"):
            decoder.feed(bytes(MAX_STREAM_BYTES + 1))

        source = bytearray(4 * 1024 * 1024)
        large_view = memoryview(source).cast("I")
        tracemalloc.start()
        try:
            with self.assertRaisesRegex(EventError, "byte budget"):
                EventDecoder().feed(large_view)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 64 * 1024)


class DeadlockEventStateMachineTests(unittest.TestCase):
    def test_fixed_trace_and_incremental_b3_gate(self) -> None:
        events = build_trace()
        validator = EventValidator()
        saw_a3_dispatch = False
        saw_a3_block = False
        for event in events:
            progress = validator.accept(event)
            if event.kind == Kind.QUERY_DISPATCH and event.actor_peer == Peer.A and event.actor_query_ordinal == 3:
                saw_a3_dispatch = True
                self.assertEqual(progress.next_event_kind, Kind.BLOCKED)
                self.assertIsNone(progress.next_dispatch_operation)
                self.assertEqual(progress.blocked_operations, ())
            if event.kind == Kind.BLOCKED and event.actor_peer == Peer.A:
                saw_a3_block = True
                self.assertEqual(progress.blocked_operations, ("A3",))
                self.assertEqual(progress.next_dispatch_operation, "B3")
            if event.kind == Kind.QUERY_DISPATCH and event.actor_peer == Peer.B and event.actor_query_ordinal == 3:
                self.assertTrue(saw_a3_block)
            if event.kind == Kind.REPLY_READY and event.actor_peer == Peer.B and event.actor_query_ordinal == 3:
                self.assertNotIn("A3", progress.ready_operations)
            if event.kind == Kind.REPLY_READY and event.actor_peer == Peer.A and event.actor_query_ordinal == 3:
                self.assertIn("B3", progress.ready_operations)
        validator.finish()
        self.assertTrue(saw_a3_dispatch)
        self.assertTrue(saw_a3_block)
        self.assertTrue(validator.progress.complete)
        self.assertEqual(
            validator.progress.ready_operations,
            ("A1", "A2", "B1", "B2", "B3", "A3", "B4", "B5", "B6", "A4", "B7"),
        )

    def test_transport_and_wait_ticket_namespaces_may_have_equal_numbers(self) -> None:
        events = build_trace(wait_tickets_equal_transport=True)
        self.assertEqual(validate_trace(events).progress.complete, True)
        edge_a3 = next(event for event in events if event.kind == Kind.BLOCKED and event.actor_peer == Peer.A)
        edge_b3 = next(event for event in events if event.kind == Kind.BLOCKED and event.actor_peer == Peer.B)
        self.assertEqual(edge_a3.wait_ticket, edge_a3.actor_transport_ticket)
        self.assertEqual(edge_b3.wait_ticket, edge_b3.actor_transport_ticket)

    def test_mutated_dispatch_order_ordinals_and_transport_tickets_fail_closed(self) -> None:
        original = list(build_trace())
        first_dispatch = next(index for index, event in enumerate(original) if event.kind == Kind.QUERY_DISPATCH)
        original[first_dispatch] = replace(original[first_dispatch], actor_query_ordinal=2)
        with self.assertRaisesRegex(EventError, "must match A1"):
            validate_trace(original)

        events = list(build_trace())
        dispatch_indices = [index for index, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH]
        first, second = dispatch_indices[:2]
        events[first], events[second] = events[second], events[first]
        with self.assertRaisesRegex(EventError, "must match A1"):
            validate_trace(resequence(events))

        events = list(build_trace())
        dispatch_indices = [index for index, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH]
        first_ticket = events[dispatch_indices[0]].actor_transport_ticket
        events[dispatch_indices[1]] = replace(events[dispatch_indices[1]], actor_transport_ticket=first_ticket)
        with self.assertRaisesRegex(EventError, "transport tickets must increase"):
            validate_trace(events)

    def test_begin_identity_book_ticket_and_immediate_order_are_validated(self) -> None:
        original = list(build_trace())
        begin_indices = [index for index, event in enumerate(original) if event.kind == Kind.TXN_BEGIN]

        events = list(original)
        events[begin_indices[1]] = replace(events[begin_indices[1]], actor_xid=XID_A)
        with self.assertRaisesRegex(EventError, "xid was reused"):
            validate_trace(events)

        events = list(original)
        events[begin_indices[1]] = replace(events[begin_indices[1]], actor_book_id=BOOK_ID + 1)
        with self.assertRaisesRegex(EventError, "share one scheduler book"):
            validate_trace(events)

        events = list(original)
        events[begin_indices[0]] = replace(events[begin_indices[0]], actor_transport_ticket=999)
        with self.assertRaisesRegex(EventError, "differs from its Query dispatch"):
            validate_trace(events)

        events = list(original)
        events[begin_indices[0]], events[begin_indices[0] + 1] = events[begin_indices[0] + 1], events[begin_indices[0]]
        with self.assertRaisesRegex(EventError, "event 2 must be TXN_BEGIN"):
            validate_trace(resequence(events))

    def test_wrong_wait_edge_key_identity_ticket_and_reuse_fail_closed(self) -> None:
        original = list(build_trace())
        first_block = next(index for index, event in enumerate(original) if event.kind == Kind.BLOCKED)
        mutations = (
            ("stable_row_id", 1, "exact A3/B2 row-2 edge"),
            ("relation_oid", 16401, "exact A3/B2 row-2 edge"),
            ("other_xid", 9999, "exact A3/B2 row-2 edge"),
            ("actor_transport_ticket", 9999, "exact A3/B2 row-2 edge"),
        )
        for field, value, message in mutations:
            with self.subTest(field=field):
                events = list(original)
                events[first_block] = replace(events[first_block], **{field: value})
                with self.assertRaisesRegex(EventError, message):
                    validate_trace(events)

        events = list(original)
        block_indices = [index for index, event in enumerate(events) if event.kind == Kind.BLOCKED]
        events[block_indices[1]] = replace(events[block_indices[1]], wait_ticket=events[block_indices[0]].wait_ticket)
        with self.assertRaisesRegex(EventError, "wait ticket was reused"):
            validate_trace(events)

    def test_deadlock_order_victim_and_recheck_correlations_are_exact(self) -> None:
        original = list(build_trace())
        victim_index = next(index for index, event in enumerate(original) if event.kind == Kind.DEADLOCK_VICTIM)
        victim = original[victim_index]
        for field, value in (
            ("victim_xid", XID_A),
            ("survivor_xid", XID_B),
            ("victim_wait_ticket", WAIT_TICKET_A3),
            ("survivor_wait_ticket", WAIT_TICKET_B3),
        ):
            with self.subTest(field=field):
                events = list(original)
                events[victim_index] = replace(victim, **{field: value})
                with self.assertRaisesRegex(EventError, "DEADLOCK_VICTIM"):
                    validate_trace(events)

        events = list(original)
        wake_index = next(index for index, event in enumerate(events) if event.kind == Kind.WAKE)
        events[victim_index], events[wake_index] = events[wake_index], events[victim_index]
        with self.assertRaisesRegex(EventError, "event 15 must be WAKE"):
            validate_trace(resequence(events))

        events = list(original)
        recheck_index = next(index for index, event in enumerate(events) if event.kind == Kind.RECHECK)
        events[recheck_index] = replace(events[recheck_index], value=2)
        with self.assertRaisesRegex(EventError, "must accept"):
            validate_trace(events)

        events = list(original)
        recheck_index = next(index for index, event in enumerate(events) if event.kind == Kind.RECHECK)
        events[recheck_index] = replace(events[recheck_index], wait_ticket=WAIT_TICKET_B3)
        with self.assertRaisesRegex(EventError, "exact first blocked edge"):
            validate_trace(events)

    def test_reply_ready_outcomes_and_dispatch_barriers_are_exact(self) -> None:
        original = list(build_trace())
        b3_ready = next(index for index, event in enumerate(original) if event.kind == Kind.REPLY_READY and event.actor_peer == Peer.B and event.actor_query_ordinal == 3)
        b4_ready = next(index for index, event in enumerate(original) if event.kind == Kind.REPLY_READY and event.actor_peer == Peer.B and event.actor_query_ordinal == 4)

        for index, field, value in (
            (b3_ready, "sqlstate", "40001"),
            (b3_ready, "value", int(ReadyStatus.IN_TRANSACTION)),
            (b3_ready, "backend_class", BackendClass.COMMAND_COMPLETE),
            (b4_ready, "sqlstate", "40P01"),
        ):
            with self.subTest(field=field, value=value):
                events = list(original)
                events[index] = replace(events[index], **{field: value})
                with self.assertRaisesRegex(EventError, "REPLY_READY (metadata|status and backend class)"):
                    validate_trace(events)

        events = list(original)
        b4_dispatch = next(index for index, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH and event.actor_peer == Peer.B and event.actor_query_ordinal == 4)
        b3_ready = next(index for index, event in enumerate(events) if event.kind == Kind.REPLY_READY and event.actor_peer == Peer.B and event.actor_query_ordinal == 3)
        events[b4_dispatch], events[b3_ready] = events[b3_ready], events[b4_dispatch]
        with self.assertRaisesRegex(EventError, "event 17 must be REPLY_READY"):
            validate_trace(resequence(events))

    def test_publication_receipt_and_final_certified_end_are_checked(self) -> None:
        original = list(build_trace())
        publication_index = next(index for index, event in enumerate(original) if event.kind == Kind.PUBLICATION_COMMITTED)
        publication = original[publication_index]
        for field, value in (
            ("actor_xid", XID_B),
            ("wal_transaction_id", XID_A),
            ("terminal_lsn", 4),
            ("certified_end", EXPECTED_CERTIFIED_END + 1),
        ):
            with self.subTest(field=field):
                events = list(original)
                events[publication_index] = replace(publication, **{field: value})
                with self.assertRaisesRegex(EventError, "publication"):
                    validate_trace(events)

        events = list(original)
        run_end = events[-1]
        events[-1] = replace(run_end, final_certified_end=EXPECTED_CERTIFIED_END + 1)
        with self.assertRaisesRegex(EventError, "certified end differs"):
            validate_trace(events)

        events = list(original)
        events[-1] = replace(events[-1], records_before_end=EXPECTED_RECORDS_BEFORE_END - 1)
        with self.assertRaisesRegex(EventError, "count"):
            validate_trace(events)

        events = list(original)
        events[publication_index], events[publication_index + 1] = events[publication_index + 1], events[publication_index]
        with self.assertRaisesRegex(EventError, "event 27 must be PUBLICATION_COMMITTED"):
            validate_trace(resequence(events))

    def test_missing_extra_and_incomplete_semantic_streams_fail_closed(self) -> None:
        with self.assertRaisesRegex(EventError, "missing RUN_END"):
            validate_trace(build_trace()[:-1])

        events = list(build_trace())
        events.insert(-1, events[0])
        events[-1] = replace(events[-1], sequence=len(events), records_before_end=len(events) - 1)
        with self.assertRaisesRegex(EventError, "extra event|event 31 must be RUN_END"):
            validate_trace(resequence(events))

        decoder = EventDecoder()
        decoder.feed(encode_trace(build_trace()[:-1]))
        with self.assertRaisesRegex(EventError, "before RUN_END"):
            decoder.finish()


if __name__ == "__main__":
    unittest.main()
