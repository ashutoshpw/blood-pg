"""Synthetic mutations for the bounded v3 unique-conflict event contract."""

from __future__ import annotations

from dataclasses import replace
import struct
import tracemalloc
import unittest

from unique_conflict_events import (
    BackendClass,
    Event,
    EventDecoder,
    EventError,
    EventValidator,
    EXPECTED_ABORT_BYTES,
    EXPECTED_ABORT_RECORDS,
    EXPECTED_COMMIT_BYTES,
    EXPECTED_COMMIT_RECORDS,
    EXPECTED_DISPATCHES,
    Kind,
    MAX_EVENT_BODY_BYTES,
    MAX_STREAM_BYTES,
    Peer,
    PublicationReceipt,
    ReadyStatus,
    RecheckResult,
    ReleaseOutcome,
    TransactionIdentity,
    UniqueColumn,
    UniqueInt4Reservation,
    WaitEvidence,
    decode_frame,
    decode_stream,
    encode_event,
    validate_stream,
)


BOOK_ID = 45_329
XID_A = 9_001
XID_B = 9_002
WAIT_TICKET = 77
RELATION_OID = 16_401
RESERVATION_VALUE = 99
ROW_ID = 2


def build_trace(outcome: ReleaseOutcome) -> tuple[Event, ...]:
    """Build one fixed synthetic trace; values do not come from a live owner."""

    if outcome not in (ReleaseOutcome.COMMITTED, ReleaseOutcome.ABORTED):
        raise ValueError("outcome must be committed or aborted")
    events: list[Event] = []
    identity_a = TransactionIdentity(BOOK_ID, XID_A)
    identity_b = TransactionIdentity(BOOK_ID, XID_B)
    wait = WaitEvidence(
        waiter=identity_b,
        holder=identity_a,
        reservation=UniqueInt4Reservation(
            relation_oid=RELATION_OID,
            column=UniqueColumn.SECOND,
            value=RESERVATION_VALUE,
        ),
        wait_ticket=WAIT_TICKET,
    )

    def append(event: Event) -> None:
        events.append(replace(event, sequence=len(events) + 1))

    def dispatch(operation: str) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        append(
            Event(
                Kind.QUERY_DISPATCH,
                spec.peer,
                Peer.NONE,
                0,
                0,
                spec.ordinal,
                0,
                transport_ticket=spec.ticket,
            )
        )

    def begin(operation: str, identity: TransactionIdentity) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        append(
            Event(
                Kind.TXN_BEGIN,
                spec.peer,
                Peer.NONE,
                0,
                0,
                spec.ordinal,
                0,
                transport_ticket=spec.ticket,
                transaction=identity,
            )
        )

    def reply(
        operation: str,
        status: ReadyStatus,
        backend_class: BackendClass,
        sqlstate: str | None = None,
    ) -> None:
        spec = next(item for item in EXPECTED_DISPATCHES if item.operation == operation)
        peer = Peer.B if operation == "B2" else spec.peer
        ordinal = 2 if operation == "B2" else spec.ordinal
        other_peer = Peer.A if operation == "B2" else Peer.B if operation == "A3" else Peer.NONE
        other_ordinal = 3 if operation == "B2" else 2 if operation == "A3" else 0
        append(
            Event(
                Kind.REPLY_READY,
                peer,
                other_peer,
                int(status),
                0,
                ordinal,
                other_ordinal,
                transport_ticket=spec.ticket,
                backend_class=backend_class,
                sqlstate=sqlstate,
            )
        )

    dispatch("A1")
    begin("A1", identity_a)
    reply("A1", ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE)
    dispatch("A2")
    reply("A2", ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE)
    dispatch("B1")
    begin("B1", identity_b)
    reply("B1", ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE)
    dispatch("B2")
    append(Event(Kind.BLOCKED, Peer.B, Peer.A, 0, 0, 2, 2, wait=wait))
    dispatch("A3")

    if outcome == ReleaseOutcome.COMMITTED:
        append(
            Event(
                Kind.PUBLICATION_COMMITTED,
                Peer.A,
                Peer.B,
                0,
                0,
                3,
                2,
                publication=PublicationReceipt(
                    book_id=BOOK_ID,
                    holder_xid=XID_A,
                    wal_transaction_id=2,
                    terminal_lsn=5,
                    wal_end=12_472,
                ),
            )
        )

    append(
        Event(
            Kind.TXN_TERMINAL,
            Peer.A,
            Peer.B,
            int(outcome),
            0,
            3,
            2,
            wait=wait,
        )
    )
    append(Event(Kind.WAKE_PENDING_RECHECK, Peer.A, Peer.B, 0, 0, 3, 2, wait=wait))
    reply("A3", ReadyStatus.IDLE, BackendClass.COMMAND_COMPLETE)

    recheck = (
        RecheckResult.REJECTED
        if outcome == ReleaseOutcome.COMMITTED
        else RecheckResult.ACCEPTED
    )
    append(
        Event(
            Kind.RECHECK_RESULT,
            Peer.B,
            Peer.A,
            int(recheck),
            0,
            2,
            3,
            wait=wait,
            row_id=ROW_ID,
        )
    )
    if outcome == ReleaseOutcome.COMMITTED:
        reply("B2", ReadyStatus.FAILED, BackendClass.ERROR, "23505")
        prior_records = 17
    else:
        reply("B2", ReadyStatus.IN_TRANSACTION, BackendClass.COMMAND_COMPLETE)
        prior_records = 16
    append(Event(Kind.RUN_END, Peer.NONE, Peer.NONE, int(outcome), 0, 0, 0, records_before_end=prior_records))
    return tuple(events)


def encode_trace(events: tuple[Event, ...] | list[Event]) -> bytes:
    return b"".join(encode_event(event) for event in events)


def validate_events(events: tuple[Event, ...] | list[Event]) -> EventValidator:
    validator = EventValidator()
    for event in events:
        validator.accept(event)
    validator.finish()
    return validator


def resequence(events: list[Event]) -> tuple[Event, ...]:
    return tuple(replace(event, sequence=index) for index, event in enumerate(events, start=1))


def set_wait(event: Event, **changes: object) -> Event:
    if event.wait is None:
        raise AssertionError("event has no wait evidence")
    return replace(event, wait=replace(event.wait, **changes))


class UniqueConflictEventWireTests(unittest.TestCase):
    def test_round_trip_commit_and_rollback_exact_bounds(self) -> None:
        for outcome, record_count, byte_count in (
            (ReleaseOutcome.COMMITTED, EXPECTED_COMMIT_RECORDS, EXPECTED_COMMIT_BYTES),
            (ReleaseOutcome.ABORTED, EXPECTED_ABORT_RECORDS, EXPECTED_ABORT_BYTES),
        ):
            with self.subTest(outcome=outcome.name):
                events = build_trace(outcome)
                encoded = encode_trace(events)
                self.assertEqual(len(events), record_count)
                self.assertEqual(len(encoded), byte_count)
                self.assertEqual(decode_stream(encoded), events)
                progress = validate_stream(encoded).progress
                self.assertTrue(progress.complete)
                self.assertEqual(progress.outcome, outcome)
                self.assertEqual(progress.record_count, record_count)
                self.assertEqual(progress.stream_bytes, byte_count)
                self.assertEqual(progress.ready_operations, ("A1", "A2", "B1", "A3", "B2"))

    def test_fragmented_input_and_release_gates_are_incremental(self) -> None:
        events = build_trace(ReleaseOutcome.COMMITTED)
        encoded = encode_trace(events)
        decoder = EventDecoder()
        validator = EventValidator()
        seen: list[Event] = []
        gates = []
        for byte in encoded:
            for event in decoder.feed(bytes((byte,))):
                seen.append(event)
                gates.append(validator.accept(event))
        decoder.finish()
        validator.finish()
        self.assertEqual(tuple(seen), events)

        blocked_progress = gates[9]
        self.assertTrue(blocked_progress.blocked_validated)
        self.assertTrue(blocked_progress.release_allowed)
        self.assertEqual(blocked_progress.next_dispatch_operation, "A3")
        release_dispatch_progress = gates[10]
        self.assertFalse(release_dispatch_progress.release_allowed)
        self.assertEqual(
            release_dispatch_progress.next_event_kinds,
            (Kind.PUBLICATION_COMMITTED, Kind.TXN_TERMINAL),
        )
        publication_progress = gates[11]
        self.assertTrue(publication_progress.publication_committed)
        holder_reply_progress = gates[14]
        self.assertTrue(holder_reply_progress.waiter_resume_allowed)

    def test_coalesced_input_and_boundary_fragments_decode(self) -> None:
        encoded = encode_trace(build_trace(ReleaseOutcome.ABORTED))
        for split in (1, 3, 4, 27, 28, 31, 32, len(encoded) // 2, len(encoded) - 1):
            with self.subTest(split=split):
                decoder = EventDecoder()
                decoded = tuple(decoder.feed(encoded[:split])) + tuple(decoder.feed(encoded[split:]))
                decoder.finish()
                self.assertEqual(decoded, build_trace(ReleaseOutcome.ABORTED))

        decoder = EventDecoder()
        decoded = tuple(decoder.feed(encoded))
        decoder.finish()
        self.assertEqual(decoded, build_trace(ReleaseOutcome.ABORTED))

    def test_coalesced_later_failure_preserves_yielded_valid_prefix(self) -> None:
        events = build_trace(ReleaseOutcome.COMMITTED)
        valid_prefix = encode_trace(events[:3])
        malformed = struct.pack("!I", 23) + bytes(23)
        decoder = EventDecoder()
        observed: list[Event] = []
        with self.assertRaisesRegex(EventError, "shorter than the common header"):
            for event in decoder.feed(valid_prefix + malformed):
                observed.append(event)
        self.assertEqual(tuple(observed), events[:3])
        with self.assertRaisesRegex(EventError, "failed"):
            tuple(decoder.feed(b""))

    def test_rejects_bad_prefix_body_version_reserved_kind_and_peer(self) -> None:
        frame = encode_event(build_trace(ReleaseOutcome.COMMITTED)[0])
        with self.assertRaisesRegex(EventError, "length prefix"):
            decode_frame(frame[:3])
        with self.assertRaisesRegex(EventError, "byte count"):
            decode_frame(frame + b"x")
        with self.assertRaisesRegex(EventError, "maximum"):
            tuple(EventDecoder().feed(struct.pack("!I", MAX_EVENT_BODY_BYTES + 1)))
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
        bad_kind[6] = 10
        with self.assertRaisesRegex(EventError, "unknown kind"):
            decode_frame(bytes(bad_kind))
        bad_peer = bytearray(frame)
        bad_peer[7] = 3
        with self.assertRaisesRegex(EventError, "unknown kind or peer"):
            decode_frame(bytes(bad_peer))

        bad_known_length = bytearray(frame + b"\x00")
        bad_known_length[:4] = struct.pack("!I", len(bad_known_length) - 4)
        with self.assertRaisesRegex(EventError, "body length must be exactly"):
            decode_frame(bytes(bad_known_length))

    def test_typed_reservation_and_reply_reserved_bytes_are_checked(self) -> None:
        events = build_trace(ReleaseOutcome.COMMITTED)
        blocked = bytearray(encode_event(events[9]))
        blocked[4 + 24 + 37] = 1
        with self.assertRaisesRegex(EventError, "reservation reserved bytes"):
            decode_frame(bytes(blocked))
        blocked = bytearray(encode_event(events[9]))
        blocked[4 + 24 + 36] = 3
        with self.assertRaisesRegex(EventError, "unique reservation column"):
            decode_frame(bytes(blocked))

        success = bytearray(encode_event(events[2]))
        success[4 + 24 + 8 + 1] = ord("2")
        with self.assertRaisesRegex(EventError, "non-error REPLY_READY SQLSTATE"):
            decode_frame(bytes(success))
        error = bytearray(encode_event(events[16]))
        error[4 + 24 + 8 + 1] = 0xFF
        with self.assertRaisesRegex(EventError, "SQLSTATE must be ASCII"):
            decode_frame(bytes(error))
        run_end = bytearray(encode_event(events[-1]))
        run_end[-1] = 1
        with self.assertRaisesRegex(EventError, "RUN_END reserved bytes"):
            decode_frame(bytes(run_end))

    def test_run_end_header_and_payload_outcomes_must_match_and_be_valid(self) -> None:
        header_value_offset = 4 + 5
        for outcome in (ReleaseOutcome.COMMITTED, ReleaseOutcome.ABORTED):
            other_outcome = (
                ReleaseOutcome.ABORTED
                if outcome == ReleaseOutcome.COMMITTED
                else ReleaseOutcome.COMMITTED
            )
            frame = encode_event(build_trace(outcome)[-1])
            with self.subTest(outcome=outcome.name, mutation="header only"):
                changed_header = bytearray(frame)
                changed_header[header_value_offset] = int(other_outcome)
                with self.assertRaisesRegex(EventError, "common-header and payload.*differ"):
                    decode_frame(bytes(changed_header))
                with self.assertRaisesRegex(EventError, "common-header and payload.*differ"):
                    validate_stream(encode_trace(build_trace(outcome)[:-1]) + bytes(changed_header))

            with self.subTest(outcome=outcome.name, mutation="payload only"):
                changed_payload = bytearray(frame)
                changed_payload[-8] = int(other_outcome)
                with self.assertRaisesRegex(EventError, "common-header and payload.*differ"):
                    decode_frame(bytes(changed_payload))
                with self.assertRaisesRegex(EventError, "common-header and payload.*differ"):
                    validate_stream(encode_trace(build_trace(outcome)[:-1]) + bytes(changed_payload))

            for invalid_code in (0, 3, 255):
                with self.subTest(outcome=outcome.name, invalid_header=invalid_code):
                    changed_header = bytearray(frame)
                    changed_header[header_value_offset] = invalid_code
                    with self.assertRaisesRegex(EventError, "unknown common-header release outcome"):
                        decode_frame(bytes(changed_header))

                with self.subTest(outcome=outcome.name, invalid_payload=invalid_code):
                    changed_payload = bytearray(frame)
                    changed_payload[-8] = invalid_code
                    with self.assertRaisesRegex(EventError, "unknown payload release outcome"):
                        decode_frame(bytes(changed_payload))

    def test_consistent_run_end_mutation_must_match_prior_terminal(self) -> None:
        header_value_offset = 4 + 5
        for outcome in (ReleaseOutcome.COMMITTED, ReleaseOutcome.ABORTED):
            other_outcome = (
                ReleaseOutcome.ABORTED
                if outcome == ReleaseOutcome.COMMITTED
                else ReleaseOutcome.COMMITTED
            )
            events = build_trace(outcome)
            changed_run_end = bytearray(encode_event(events[-1]))
            changed_run_end[header_value_offset] = int(other_outcome)
            changed_run_end[-8] = int(other_outcome)
            self.assertEqual(decode_frame(bytes(changed_run_end)).value, int(other_outcome))

            with self.subTest(outcome=outcome.name, changed_to=other_outcome.name):
                with self.assertRaisesRegex(EventError, "RUN_END outcome differs from TXN_TERMINAL"):
                    validate_stream(encode_trace(events[:-1]) + bytes(changed_run_end))

    def test_fragmented_run_end_disagreement_fails_decoder_and_validator_closed(self) -> None:
        events = build_trace(ReleaseOutcome.COMMITTED)
        changed_run_end = bytearray(encode_event(events[-1]))
        changed_run_end[4 + 5] = int(ReleaseOutcome.ABORTED)
        encoded_prefix = encode_trace(events[:-1])
        decoder = EventDecoder()
        validator = EventValidator()
        for event in decoder.feed(encoded_prefix):
            validator.accept(event)

        split = 17
        self.assertEqual(tuple(decoder.feed(bytes(changed_run_end[:split]))), ())
        with self.assertRaisesRegex(EventError, "common-header and payload.*differ"):
            tuple(decoder.feed(bytes(changed_run_end[split:])))
        with self.assertRaisesRegex(EventError, "decoder is failed"):
            tuple(decoder.feed(b""))
        self.assertFalse(validator.progress.complete)
        with self.assertRaisesRegex(EventError, "incomplete or missing RUN_END"):
            validator.finish()
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = validator.progress

    def test_eof_truncation_and_trailing_data_fail_closed(self) -> None:
        encoded = encode_trace(build_trace(ReleaseOutcome.COMMITTED))
        decoder = EventDecoder()
        tuple(decoder.feed(encoded[:-1]))
        with self.assertRaisesRegex(EventError, "truncated"):
            decoder.finish()

        decoder = EventDecoder()
        tuple(decoder.feed(encode_trace(build_trace(ReleaseOutcome.COMMITTED)[:-1])))
        with self.assertRaisesRegex(EventError, "before RUN_END"):
            decoder.finish()

        decoder = EventDecoder()
        observed: list[Event] = []
        with self.assertRaisesRegex(EventError, "trail RUN_END"):
            for event in decoder.feed(encoded + b"x"):
                observed.append(event)
        self.assertEqual(tuple(observed), build_trace(ReleaseOutcome.COMMITTED))

        decoder = EventDecoder()
        tuple(decoder.feed(encoded))
        decoder.finish()
        with self.assertRaisesRegex(EventError, "after EOF"):
            tuple(decoder.feed(b"x"))

    def test_byte_budget_precedes_copy_for_typed_and_strided_views(self) -> None:
        decoder = EventDecoder()
        with self.assertRaisesRegex(EventError, "byte budget"):
            tuple(decoder.feed(bytes(MAX_STREAM_BYTES + 1)))

        backing = bytearray(MAX_STREAM_BYTES * 2 + 2)
        strided = memoryview(backing)[::2]
        self.assertGreater(strided.nbytes, MAX_STREAM_BYTES)
        with self.assertRaisesRegex(EventError, "byte budget"):
            tuple(EventDecoder().feed(strided))

        large_backing = bytearray(4 * 1024 * 1024)
        typed = memoryview(large_backing).cast("I")
        tracemalloc.start()
        try:
            with self.assertRaisesRegex(EventError, "byte budget"):
                tuple(EventDecoder().feed(typed))
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 64 * 1024)

    def test_record_limit_rejects_an_eighteenth_nonterminal_record(self) -> None:
        dispatch = build_trace(ReleaseOutcome.COMMITTED)[0]
        repeated = b"".join(
            encode_event(replace(dispatch, sequence=sequence))
            for sequence in range(1, 19)
        )
        with self.assertRaisesRegex(EventError, "record count reached before RUN_END"):
            tuple(EventDecoder().feed(repeated))


class UniqueConflictEventValidatorTests(unittest.TestCase):
    def assert_rejected(self, events: tuple[Event, ...] | list[Event]) -> None:
        with self.assertRaises(EventError):
            validate_events(events)

    def test_dispatch_begin_and_reply_transport_links_are_fixed(self) -> None:
        original = list(build_trace(ReleaseOutcome.COMMITTED))
        for index, replacement in (
            (0, replace(original[0], transport_ticket=2)),
            (1, replace(original[1], transport_ticket=5)),
            (2, replace(original[2], transport_ticket=3)),
            (6, replace(original[6], transaction=TransactionIdentity(BOOK_ID + 1, XID_B))),
            (6, replace(original[6], transaction=TransactionIdentity(BOOK_ID, XID_A))),
        ):
            with self.subTest(index=index, replacement=replacement):
                mutated = list(original)
                mutated[index] = replacement
                self.assert_rejected(mutated)

        swapped = list(original)
        swapped[0], swapped[3] = swapped[3], swapped[0]
        self.assert_rejected(resequence(swapped))

        sequence_gap = list(original)
        sequence_gap[4] = replace(sequence_gap[4], sequence=99)
        self.assert_rejected(sequence_gap)

    def test_blocked_pair_requires_same_book_typed_key_and_wait_ticket(self) -> None:
        original = list(build_trace(ReleaseOutcome.COMMITTED))
        wait = original[9].wait
        self.assertIsNotNone(wait)
        bad_waits = (
            replace(wait, waiter=TransactionIdentity(BOOK_ID + 1, XID_B)),
            replace(wait, holder=TransactionIdentity(BOOK_ID, XID_B)),
            replace(
                wait,
                reservation=UniqueInt4Reservation(RELATION_OID + 1, UniqueColumn.SECOND, RESERVATION_VALUE),
            ),
            replace(
                wait,
                reservation=UniqueInt4Reservation(RELATION_OID, UniqueColumn.FIRST, RESERVATION_VALUE),
            ),
            replace(
                wait,
                reservation=UniqueInt4Reservation(RELATION_OID, UniqueColumn.SECOND, RESERVATION_VALUE + 1),
            ),
            replace(wait, wait_ticket=WAIT_TICKET + 1),
            replace(wait, reservation="row-only key"),
        )
        for bad_wait in bad_waits:
            with self.subTest(bad_wait=bad_wait):
                mutated = list(original)
                mutated[9] = replace(mutated[9], wait=bad_wait)
                self.assert_rejected(mutated)

        zero_xid = list(original)
        zero_xid[1] = replace(
            zero_xid[1],
            transaction=TransactionIdentity(BOOK_ID, 0),
        )
        self.assert_rejected(zero_xid)

    def test_release_order_publication_and_repeated_wait_evidence_are_fixed(self) -> None:
        original = list(build_trace(ReleaseOutcome.COMMITTED))
        swapped = list(original)
        swapped[11], swapped[12] = swapped[12], swapped[11]
        self.assert_rejected(resequence(swapped))

        for index, bad_event in (
            (12, set_wait(original[12], wait_ticket=WAIT_TICKET + 1)),
            (13, set_wait(original[13], holder=TransactionIdentity(BOOK_ID, XID_B))),
            (14, replace(original[14], transport_ticket=4)),
        ):
            mutated = list(original)
            mutated[index] = bad_event
            self.assert_rejected(mutated)

        bad_receipts = (
            replace(original[11].publication, holder_xid=XID_B),
            replace(original[11].publication, wal_transaction_id=0),
            replace(original[11].publication, wal_end=0),
        )
        for receipt in bad_receipts:
            mutated = list(original)
            mutated[11] = replace(mutated[11], publication=receipt)
            self.assert_rejected(mutated)

    def test_commit_and_rollback_recheck_status_and_sqlstate_are_paired(self) -> None:
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed[12] = replace(committed[12], value=int(ReleaseOutcome.ABORTED))
        self.assert_rejected(committed)
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed[15] = replace(committed[15], row_id=ROW_ID + 1)
        self.assert_rejected(committed)
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed[15] = replace(committed[15], value=int(RecheckResult.ACCEPTED))
        self.assert_rejected(committed)
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed[16] = replace(committed[16], sqlstate="40001")
        self.assert_rejected(committed)
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed[16] = replace(committed[16], value=int(ReadyStatus.IN_TRANSACTION))
        self.assert_rejected(committed)

        aborted = list(build_trace(ReleaseOutcome.ABORTED))
        aborted[11] = replace(aborted[11], value=int(ReleaseOutcome.COMMITTED))
        self.assert_rejected(aborted)
        aborted = list(build_trace(ReleaseOutcome.ABORTED))
        aborted[14] = replace(aborted[14], value=int(RecheckResult.REJECTED))
        self.assert_rejected(aborted)
        aborted = list(build_trace(ReleaseOutcome.ABORTED))
        aborted[15] = replace(aborted[15], value=int(ReadyStatus.IDLE))
        self.assert_rejected(aborted)

    def test_missing_wake_extra_records_and_run_end_mismatch_fail(self) -> None:
        committed = list(build_trace(ReleaseOutcome.COMMITTED))
        committed.pop(13)
        self.assert_rejected(resequence(committed))

        for index, changed in (
            (-1, replace(build_trace(ReleaseOutcome.COMMITTED)[-1], records_before_end=16)),
            (-1, replace(build_trace(ReleaseOutcome.COMMITTED)[-1], value=int(ReleaseOutcome.ABORTED))),
        ):
            mutated = list(build_trace(ReleaseOutcome.COMMITTED))
            mutated[index] = changed
            self.assert_rejected(mutated)

        validator = EventValidator()
        events = build_trace(ReleaseOutcome.ABORTED)
        for event in events:
            validator.accept(event)
        with self.assertRaisesRegex(EventError, "after RUN_END"):
            validator.accept(events[0])

    def test_failed_accept_invalidates_release_and_resume_gates(self) -> None:
        committed = build_trace(ReleaseOutcome.COMMITTED)

        release_validator = EventValidator()
        for event in committed[:10]:
            release_progress = release_validator.accept(event)
        self.assertTrue(release_progress.release_allowed)
        with self.assertRaisesRegex(EventError, "event sequence"):
            release_validator.accept(committed[11])
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = release_validator.progress
        # A caller that already observed this immutable prefix still has the
        # historical snapshot; it cannot ask the failed validator to reissue it.
        self.assertTrue(release_progress.release_allowed)

        resume_validator = EventValidator()
        for event in committed[:15]:
            resume_progress = resume_validator.accept(event)
        self.assertTrue(resume_progress.waiter_resume_allowed)
        with self.assertRaisesRegex(EventError, "event sequence"):
            resume_validator.accept(committed[16])
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = resume_validator.progress
        self.assertTrue(resume_progress.waiter_resume_allowed)

    def test_failure_after_run_end_makes_complete_progress_unavailable(self) -> None:
        events = build_trace(ReleaseOutcome.ABORTED)
        validator = EventValidator()
        for event in events:
            complete_progress = validator.accept(event)
        self.assertTrue(complete_progress.complete)
        validator.finish()
        with self.assertRaisesRegex(EventError, "after validator EOF"):
            validator.accept(events[0])
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = validator.progress
        self.assertTrue(complete_progress.complete)

        before_eof = EventValidator()
        for event in events:
            before_eof.accept(event)
        with self.assertRaisesRegex(EventError, "after RUN_END"):
            before_eof.accept(events[0])
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = before_eof.progress

    def test_incomplete_finish_is_terminal(self) -> None:
        validator = EventValidator()
        events = build_trace(ReleaseOutcome.ABORTED)
        validator.accept(events[0])
        with self.assertRaisesRegex(EventError, "incomplete or missing RUN_END"):
            validator.finish()
        with self.assertRaisesRegex(EventError, "validator is failed"):
            _ = validator.progress
        with self.assertRaisesRegex(EventError, "validator is failed"):
            validator.accept(events[1])

    def test_end_to_end_and_direct_validator_both_reject_trailing_event(self) -> None:
        events = build_trace(ReleaseOutcome.ABORTED)
        encoded = encode_trace(events) + encode_event(replace(events[0], sequence=len(events) + 1))
        with self.assertRaises(EventError):
            validate_stream(encoded)


if __name__ == "__main__":
    unittest.main()
