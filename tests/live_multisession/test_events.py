"""Offline mutation tests for the bounded live multi-session event contract."""

from __future__ import annotations

import socket
import struct
import time
import tracemalloc
import unittest
from dataclasses import replace
from unittest.mock import patch

from events import (
    EXPECTED_DISPATCHES,
    EXPECTED_FRAME_COUNT,
    EXPECTED_RELATION_OID,
    EXPECTED_STABLE_ROW_ID,
    MAX_STREAM_BYTES,
    Event,
    EventDecoder,
    EventError,
    EventValidator,
    Kind,
    Peer,
    ReadyStatus,
    RecheckResult,
    ResponseDisposition,
    TerminalOutcome,
    decode_frame,
    decode_stream,
    encode_event,
    read_event_stream,
)


BEGIN_OPERATIONS = frozenset(
    spec.operation
    for spec in EXPECTED_DISPATCHES
    if spec.operation.endswith(".a_begin")
    or spec.operation.endswith(".b_begin")
    or spec.operation.endswith("_a_begin")
    or spec.operation.endswith("_b_begin")
)
WAIT_CASES = (
    {
        "name": "rc_commit_recheck",
        "blocked": "rc_commit_recheck.b_recheck",
        "holder_update": "rc_commit_recheck.a_update",
        "release": "rc_commit_recheck.a_commit",
        "terminal": TerminalOutcome.COMMITTED,
        "recheck": RecheckResult.REJECTED,
    },
    {
        "name": "rc_rollback_recheck",
        "blocked": "rc_rollback_recheck.b_recheck",
        "holder_update": "rc_rollback_recheck.a_update",
        "release": "rc_rollback_recheck.a_rollback",
        "terminal": TerminalOutcome.ABORTED,
        "recheck": RecheckResult.ACCEPTED,
    },
)
SPEC_BY_OPERATION = {spec.operation: spec for spec in EXPECTED_DISPATCHES}
SPEC_BY_IDENTITY = {(spec.peer, spec.ordinal): spec for spec in EXPECTED_DISPATCHES}


def build_trace(*, wait_ticket_equals_b_transport: bool = False) -> tuple[Event, ...]:
    """Make an internally consistent synthetic trace, not live evidence."""

    events: list[Event] = []
    sequence = 0
    next_transport_ticket = 1
    next_xid = 1001
    book_id = 7001
    dispatch_tickets: dict[str, int] = {}
    transactions: dict[str, tuple[int, int]] = {}
    blocked_events: dict[str, Event] = {}
    begin_number = 0

    def append(event: Event) -> Event:
        nonlocal sequence
        sequence += 1
        sequenced = replace(event, sequence=sequence)
        events.append(sequenced)
        return sequenced

    for spec in EXPECTED_DISPATCHES:
        ticket = next_transport_ticket
        next_transport_ticket += 1
        dispatch_tickets[spec.operation] = ticket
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

        if spec.operation in BEGIN_OPERATIONS:
            xid = next_xid
            next_xid += 1
            begin_number += 1
            transactions[spec.operation] = (book_id, xid)
            append(
                Event(
                    Kind.TXN_BEGIN,
                    spec.peer,
                    Peer.NONE,
                    0,
                    0,
                    spec.ordinal,
                    0,
                    actor_book_id=book_id,
                    actor_xid=xid,
                    actor_transport_ticket=ticket,
                )
            )

        for case_index, case in enumerate(WAIT_CASES):
            blocked_operation = case["blocked"]
            if spec.operation == blocked_operation:
                waiter = transactions[f"{case['name']}.b_begin"]
                holder = transactions[f"{case['name']}.a_begin"]
                wait_ticket = ticket if wait_ticket_equals_b_transport else case_index + 1
                blocked = append(
                    Event(
                        Kind.BLOCKED,
                        Peer.B,
                        Peer.A,
                        0,
                        0,
                        SPEC_BY_OPERATION[case["blocked"]].ordinal,
                        SPEC_BY_OPERATION[case["holder_update"]].ordinal,
                        actor_book_id=waiter[0],
                        actor_xid=waiter[1],
                        other_book_id=holder[0],
                        other_xid=holder[1],
                        relation_oid=EXPECTED_RELATION_OID,
                        stable_row_id=EXPECTED_STABLE_ROW_ID,
                        wait_ticket=wait_ticket,
                        actor_transport_ticket=dispatch_tickets[case["blocked"]],
                        other_transport_ticket=dispatch_tickets[case["holder_update"]],
                    )
                )
                blocked_events[case["name"]] = blocked

            release_operation = case["release"]
            if spec.operation == release_operation:
                blocked = blocked_events[case["name"]]
                holder = transactions[f"{case['name']}.a_begin"]
                waiter = transactions[f"{case['name']}.b_begin"]
                blocked_ticket = dispatch_tickets[case["blocked"]]
                release_ticket = dispatch_tickets[release_operation]
                row_payload = {
                    "relation_oid": EXPECTED_RELATION_OID,
                    "stable_row_id": EXPECTED_STABLE_ROW_ID,
                    "wait_ticket": blocked.wait_ticket,
                }
                append(
                    Event(
                        Kind.TXN_TERMINAL,
                        Peer.A,
                        Peer.B,
                        int(case["terminal"]),
                        0,
                        SPEC_BY_OPERATION[release_operation].ordinal,
                        SPEC_BY_OPERATION[case["blocked"]].ordinal,
                        actor_book_id=holder[0],
                        actor_xid=holder[1],
                        other_book_id=waiter[0],
                        other_xid=waiter[1],
                        actor_transport_ticket=release_ticket,
                        other_transport_ticket=blocked_ticket,
                        **row_payload,
                    )
                )
                append(
                    Event(
                        Kind.WAKE_PENDING_RECHECK,
                        Peer.A,
                        Peer.B,
                        0,
                        0,
                        SPEC_BY_OPERATION[release_operation].ordinal,
                        SPEC_BY_OPERATION[case["blocked"]].ordinal,
                        actor_book_id=holder[0],
                        actor_xid=holder[1],
                        other_book_id=waiter[0],
                        other_xid=waiter[1],
                        actor_transport_ticket=release_ticket,
                        other_transport_ticket=blocked_ticket,
                        **row_payload,
                    )
                )
                append(
                    Event(
                        Kind.RECHECK_RESULT,
                        Peer.B,
                        Peer.A,
                        int(case["recheck"]),
                        0,
                        SPEC_BY_OPERATION[case["blocked"]].ordinal,
                        SPEC_BY_OPERATION[release_operation].ordinal,
                        actor_book_id=waiter[0],
                        actor_xid=waiter[1],
                        other_book_id=holder[0],
                        other_xid=holder[1],
                        actor_transport_ticket=blocked_ticket,
                        other_transport_ticket=release_ticket,
                        **row_payload,
                    )
                )
                append(
                    Event(
                        Kind.REPLY_READY,
                        Peer.B,
                        Peer.A,
                        int(ReadyStatus.IN_TRANSACTION),
                        0,
                        SPEC_BY_OPERATION[case["blocked"]].ordinal,
                        SPEC_BY_OPERATION[release_operation].ordinal,
                        actor_book_id=waiter[0],
                        actor_xid=waiter[1],
                        other_book_id=holder[0],
                        other_xid=holder[1],
                        actor_transport_ticket=blocked_ticket,
                        other_transport_ticket=release_ticket,
                        **row_payload,
                    )
                )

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
        )
    )
    if len(events) != EXPECTED_FRAME_COUNT or begin_number != 12:
        raise AssertionError("synthetic trace did not cover the fixed 82-record contract")
    return tuple(events)


def encode_trace(events: tuple[Event, ...] | list[Event]) -> bytes:
    return b"".join(encode_event(event) for event in events)


def operation_for(event: Event) -> str:
    return SPEC_BY_IDENTITY[(event.actor_peer, event.actor_query_ordinal)].operation


def validate_trace(events: tuple[Event, ...]) -> EventValidator:
    """Run the incremental driver gates over a synthetic event sequence."""

    validator = EventValidator()
    for event in events:
        if event.kind == Kind.BLOCKED:
            progress = validator.accept(event)
            case = next(case for case in WAIT_CASES if case["blocked"] == operation_for(event))
            if progress.authorized_release != case["release"]:
                raise AssertionError("validated Blocked did not authorize its holder release")
        elif event.kind == Kind.QUERY_DISPATCH:
            operation = operation_for(event)
            release_case = next((case for case in WAIT_CASES if case["release"] == operation), None)
            if release_case is not None:
                validator.mark_release_sent(operation)
                if release_case["name"] == "rc_commit_recheck":
                    disposition = validator.observe_waiter_bytes(release_case["blocked"])
                    if disposition != ResponseDisposition.BUFFER:
                        raise AssertionError("post-release waiter bytes were not buffered")
            validator.accept(event)
        elif event.kind == Kind.REPLY_READY:
            validator.accept(event)
            case = next(case for case in WAIT_CASES if case["blocked"] == operation_for(event))
            if case["name"] == "rc_rollback_recheck":
                disposition = validator.observe_waiter_bytes(case["blocked"])
                if disposition != ResponseDisposition.READY_TO_ACCEPT:
                    raise AssertionError("post-evidence waiter response was not made acceptable")
            progress = validator.progress
            if case["blocked"] not in progress.waiter_responses_ready:
                raise AssertionError("REPLY_READY did not open the waiter response gate")
            validator.accept_waiter_response(case["blocked"])
        else:
            validator.accept(event)
    validator.finish()
    return validator


class EventWireTests(unittest.TestCase):
    def test_round_trip_coalesced_and_single_byte_fragmented_stream(self) -> None:
        events = build_trace()
        encoded = encode_trace(events)
        self.assertEqual(decode_stream(encoded), events)

        decoder = EventDecoder()
        fragmented: list[Event] = []
        for byte in encoded:
            fragmented.extend(decoder.feed(bytes([byte])))
        decoder.finish()
        self.assertEqual(tuple(fragmented), events)

    def test_every_event_has_exact_v1_body_length(self) -> None:
        lengths = {event.kind: struct.unpack_from("!I", encode_event(event))[0] for event in build_trace()}
        self.assertEqual(lengths[Kind.QUERY_DISPATCH], 32)
        self.assertEqual(lengths[Kind.TXN_BEGIN], 48)
        self.assertEqual(lengths[Kind.BLOCKED], 92)
        self.assertEqual(lengths[Kind.TXN_TERMINAL], 92)
        self.assertEqual(lengths[Kind.WAKE_PENDING_RECHECK], 92)
        self.assertEqual(lengths[Kind.RECHECK_RESULT], 92)
        self.assertEqual(lengths[Kind.REPLY_READY], 92)
        self.assertEqual(lengths[Kind.RUN_END], 32)

    def test_rejects_bad_prefix_body_version_reserved_enum_and_sequence(self) -> None:
        event = Event(Kind.QUERY_DISPATCH, Peer.A, Peer.NONE, 0, 1, 1, 0, actor_transport_ticket=1)
        frame = encode_event(event)

        with self.assertRaisesRegex(EventError, "length prefix"):
            decode_frame(frame[:3])
        with self.assertRaisesRegex(EventError, "byte count"):
            decode_frame(frame + b"x")
        with self.assertRaisesRegex(EventError, "maximum"):
            EventDecoder().feed(struct.pack("!I", 93))

        bad_version = bytearray(frame)
        bad_version[4:6] = struct.pack("!H", 2)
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

        bad_unused_ordinal = bytearray(frame)
        bad_unused_ordinal[24:28] = struct.pack("!I", 1)
        with self.assertRaisesRegex(EventError, "unused header"):
            decode_frame(bytes(bad_unused_ordinal))

        bad_kind_length = struct.pack("!I", 33) + frame[4:] + b"\x00"
        with self.assertRaisesRegex(EventError, "exactly 32"):
            decode_frame(bad_kind_length)

        bad_kind = bytearray(frame)
        bad_kind[6] = 99
        with self.assertRaisesRegex(EventError, "kind or peer"):
            decode_frame(bytes(bad_kind))

        gap = replace(event, sequence=2)
        with self.assertRaisesRegex(EventError, "expected 1"):
            EventDecoder().feed(encode_event(gap))

    def test_eof_requires_complete_frame_run_end_and_no_trailing_bytes(self) -> None:
        encoded = encode_trace(build_trace())
        decoder = EventDecoder()
        decoder.feed(encoded[:-1])
        with self.assertRaisesRegex(EventError, "truncated"):
            decoder.finish()

        decoder = EventDecoder()
        decoder.feed(encoded[:-36])
        with self.assertRaisesRegex(EventError, "before RUN_END"):
            decoder.finish()

        with self.assertRaisesRegex(EventError, "trail RUN_END"):
            EventDecoder().feed(encoded + b"\x00\x00\x00\x00")

        decoder = EventDecoder()
        decoder.feed(encoded)
        with self.assertRaisesRegex(EventError, "after RUN_END"):
            decoder.feed(b"x")

    def test_decoder_caps_total_stream_bytes(self) -> None:
        decoder = EventDecoder()
        with self.assertRaisesRegex(EventError, "byte budget"):
            decoder.feed(bytes(8193))

    def test_oversized_memoryviews_fail_before_proportional_copy(self) -> None:
        source = bytearray(4 * 1024 * 1024)
        view = memoryview(source).cast("I")
        self.assertEqual(view.nbytes, len(source))
        self.assertLess(len(view), view.nbytes)

        def peak_for(decoder: EventDecoder, message: str) -> int:
            tracemalloc.start()
            try:
                with self.assertRaisesRegex(EventError, message):
                    decoder.feed(view)
                return tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()

        decoder = EventDecoder()
        self.assertLess(peak_for(decoder, "byte budget"), 64 * 1024)
        self.assertEqual(decoder._total_bytes, 0)
        self.assertEqual(decoder._buffer, bytearray())

        ended = EventDecoder()
        run_end = replace(build_trace()[-1], sequence=1, records_before_end=0)
        ended.feed(encode_event(run_end))
        self.assertLess(peak_for(ended, "after RUN_END"), 64 * 1024)

    def test_decoder_uses_remaining_budget_and_memoryview_nbytes(self) -> None:
        event = build_trace()[0]
        encoded = encode_event(event)

        decoder = EventDecoder()
        decoder.feed(encoded[:1])
        typed_view = memoryview(bytearray(8196)).cast("I")
        self.assertEqual(len(typed_view), 2049)
        self.assertEqual(typed_view.nbytes, 8196)
        with self.assertRaisesRegex(EventError, "byte budget"):
            decoder.feed(typed_view)
        self.assertEqual(decoder._total_bytes, 1)
        self.assertEqual(decoder.feed(encoded[1:]), (event,))

        decoder = EventDecoder()
        decoder.feed(encoded[:3])
        remaining = MAX_STREAM_BYTES - 3
        over_budget_view = memoryview(bytearray((remaining + 1) * 2))[::2]
        self.assertEqual(over_budget_view.nbytes, remaining + 1)
        with self.assertRaisesRegex(EventError, "byte budget"):
            decoder.feed(over_budget_view)
        self.assertEqual(decoder._total_bytes, 3)
        self.assertEqual(decoder.feed(encoded[3:]), (event,))

        exact_decoder = EventDecoder()
        exact_decoder.feed(b"\x00\x00\x00")
        exact_view = memoryview(bytearray(remaining * 2))[::2]
        self.assertEqual(exact_view.nbytes, remaining)
        with self.assertRaisesRegex(
            EventError, "frame body is shorter than the common header"
        ):
            exact_decoder.feed(exact_view)
        self.assertEqual(exact_decoder._total_bytes, MAX_STREAM_BYTES)

    def test_socket_reader_requires_end_and_eof_under_one_deadline(self) -> None:
        events = build_trace()
        reader, writer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with reader, writer:
            writer.sendall(encode_trace(events))
            writer.shutdown(socket.SHUT_WR)
            self.assertEqual(read_event_stream(reader, time.monotonic() + 1.0), events)

    def test_socket_reader_does_not_refresh_deadline_after_fragment(self) -> None:
        class FakeSocket:
            def recv(self, _maximum: int) -> bytes:
                return b"\x00"

        fake_socket = FakeSocket()
        clock_values = iter((10.0, 10.75))
        select_timeouts: list[float] = []

        def fake_select(readers: list[object], _writers: list[object], _errors: list[object], timeout: float):
            self.assertEqual(readers, [fake_socket])
            select_timeouts.append(timeout)
            return (readers, [], []) if len(select_timeouts) == 1 else ([], [], [])

        with patch("events.select.select", side_effect=fake_select):
            with self.assertRaisesRegex(EventError, "deadline expired"):
                read_event_stream(fake_socket, 11.0, clock=lambda: next(clock_values))
        self.assertEqual(select_timeouts, [1.0, 0.25])


class EventStateMachineTests(unittest.TestCase):
    def test_plan_covers_all_queries_resets_and_actual_block_before_release(self) -> None:
        self.assertEqual(len(EXPECTED_DISPATCHES), 59)
        self.assertEqual(sum(spec.peer == Peer.A for spec in EXPECTED_DISPATCHES), 32)
        self.assertEqual(sum(spec.peer == Peer.B for spec in EXPECTED_DISPATCHES), 27)
        by_operation = {spec.operation: spec for spec in EXPECTED_DISPATCHES}
        self.assertEqual(by_operation["reset_1.row1"].peer, Peer.A)
        self.assertEqual(by_operation["reset_6.row2"].peer, Peer.A)
        self.assertEqual(by_operation["repeatable_read_conflict.a_rollback"].ordinal, 32)
        self.assertNotIn("repeatable_read_conflict.a_failed_block_probe", by_operation)
        for case in WAIT_CASES:
            self.assertLess(
                by_operation[case["blocked"]].global_ordinal,
                by_operation[case["release"]].global_ordinal,
            )

    def test_valid_commit_reject_and_rollback_accept_chains(self) -> None:
        events = build_trace()
        self.assertEqual(len(events), 82)
        validator = validate_trace(events)
        self.assertTrue(validator.progress.complete)

    def test_release_authorization_is_incremental_and_wire_bytes_before_release_fail(self) -> None:
        validator = EventValidator()
        with self.assertRaisesRegex(EventError, "before validated Blocked"):
            validator.mark_release_sent("rc_commit_recheck.a_commit")
        for event in build_trace():
            if event.kind == Kind.BLOCKED:
                self.assertEqual(validator.progress.authorized_release, None)
                with self.assertRaisesRegex(EventError, "before A release"):
                    validator.observe_waiter_bytes("rc_commit_recheck.b_recheck")
                progress = validator.accept(event)
                self.assertEqual(progress.authorized_release, "rc_commit_recheck.a_commit")
                break
            validator.accept(event)

        with self.assertRaisesRegex(EventError, "does not match the active RC wait case"):
            validator.mark_release_sent("rc_rollback_recheck.a_rollback")
        self.assertEqual(
            validator.mark_release_sent("rc_commit_recheck.a_commit").authorized_release,
            None,
        )
        self.assertEqual(
            validator.observe_waiter_bytes("rc_commit_recheck.b_recheck"),
            ResponseDisposition.BUFFER,
        )

    def test_transport_ticket_may_equal_wait_ticket(self) -> None:
        events = build_trace(wait_ticket_equals_b_transport=True)
        self.assertEqual(len(events), 82)
        self.assertTrue(validate_trace(events).progress.complete)

    def test_mutated_dispatch_order_or_ordinal_fails_closed(self) -> None:
        events = list(build_trace())
        dispatch_index = next(i for i, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH)
        events[dispatch_index] = replace(events[dispatch_index], actor_query_ordinal=2)
        with self.assertRaisesRegex(EventError, "dispatch 1 must be reset_1.row1"):
            validate_trace(tuple(events))

        events = list(build_trace())
        first_dispatch = next(i for i, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH)
        second_dispatch = first_dispatch + 1
        events[first_dispatch], events[second_dispatch] = events[second_dispatch], events[first_dispatch]
        events = [replace(event, sequence=i) for i, event in enumerate(events, start=1)]
        with self.assertRaisesRegex(EventError, "dispatch 1 must be reset_1.row1"):
            validate_trace(tuple(events))

    def test_mutated_begin_identity_or_reused_xid_fails_closed(self) -> None:
        events = list(build_trace())
        begin_indices = [i for i, event in enumerate(events) if event.kind == Kind.TXN_BEGIN]
        first = events[begin_indices[0]]
        events[begin_indices[1]] = replace(events[begin_indices[1]], actor_xid=first.actor_xid)
        with self.assertRaisesRegex(EventError, "reused"):
            validate_trace(tuple(events))

        events = list(build_trace())
        begin_index = next(i for i, event in enumerate(events) if event.kind == Kind.TXN_BEGIN)
        events[begin_index] = replace(events[begin_index], actor_book_id=999)
        with self.assertRaisesRegex(EventError, "same book"):
            validate_trace(tuple(events))

    def test_wrong_blocker_key_or_wait_ticket_fails_closed(self) -> None:
        mutations = (
            ("other_xid", 9999, "holder"),
            ("stable_row_id", 2, "exact seeded row-1"),
            ("relation_oid", 16401, "exact seeded row-1"),
            ("wait_ticket", 0, "wait ticket"),
        )
        original = list(build_trace())
        blocked_index = next(i for i, event in enumerate(original) if event.kind == Kind.BLOCKED)
        for field, value, message in mutations:
            with self.subTest(field=field):
                events = list(original)
                events[blocked_index] = replace(events[blocked_index], **{field: value})
                with self.assertRaisesRegex(EventError, message):
                    validate_trace(tuple(events))

    def test_wait_ticket_reuse_and_nonmonotonic_transport_tickets_fail(self) -> None:
        events = list(build_trace())
        blocked_indices = [i for i, event in enumerate(events) if event.kind == Kind.BLOCKED]
        first_ticket = events[blocked_indices[0]].wait_ticket
        events[blocked_indices[1]] = replace(events[blocked_indices[1]], wait_ticket=first_ticket)
        with self.assertRaisesRegex(EventError, "wait ticket was reused"):
            validate_trace(tuple(events))

        events = list(build_trace())
        dispatch_indices = [i for i, event in enumerate(events) if event.kind == Kind.QUERY_DISPATCH]
        first_ticket = events[dispatch_indices[0]].actor_transport_ticket
        events[dispatch_indices[1]] = replace(
            events[dispatch_indices[1]], actor_transport_ticket=first_ticket
        )
        with self.assertRaisesRegex(EventError, "transport tickets must increase"):
            validate_trace(tuple(events))

    def test_wrong_terminal_wake_recheck_or_ready_fails_closed(self) -> None:
        original = list(build_trace())
        indices = {kind: next(i for i, event in enumerate(original) if event.kind == kind) for kind in (
            Kind.TXN_TERMINAL,
            Kind.WAKE_PENDING_RECHECK,
            Kind.RECHECK_RESULT,
            Kind.REPLY_READY,
        )}
        mutations = (
            (Kind.TXN_TERMINAL, "value", int(TerminalOutcome.ABORTED), "terminal outcome"),
            (Kind.WAKE_PENDING_RECHECK, "wait_ticket", 99, "exact held row"),
            (Kind.RECHECK_RESULT, "value", int(RecheckResult.ACCEPTED), "recheck result"),
            (Kind.REPLY_READY, "value", int(ReadyStatus.FAILED), "ReadyForQuery T"),
        )
        for kind, field, value, message in mutations:
            with self.subTest(kind=kind.name):
                events = list(original)
                events[indices[kind]] = replace(events[indices[kind]], **{field: value})
                with self.assertRaisesRegex(EventError, message):
                    validate_trace(tuple(events))

    def test_out_of_order_wake_and_missing_or_extra_frames_fail_closed(self) -> None:
        events = list(build_trace())
        terminal_index = next(i for i, event in enumerate(events) if event.kind == Kind.TXN_TERMINAL)
        wake_index = next(i for i, event in enumerate(events) if event.kind == Kind.WAKE_PENDING_RECHECK)
        events[terminal_index], events[wake_index] = events[wake_index], events[terminal_index]
        events = [replace(event, sequence=i) for i, event in enumerate(events, start=1)]
        with self.assertRaisesRegex(EventError, "wake arrived before"):
            validate_trace(tuple(events))

        shortened = build_trace()[:-2]
        with self.assertRaisesRegex(EventError, "RUN_END"):
            validate_trace(shortened)

        extra = list(build_trace())
        extra_query = replace(
            next(event for event in extra if event.kind == Kind.QUERY_DISPATCH),
            sequence=extra[-1].sequence,
        )
        extra.insert(-1, extra_query)
        extra[-1] = replace(extra[-1], sequence=extra[-2].sequence + 1, records_before_end=extra[-2].sequence)
        with self.assertRaisesRegex(EventError, "extra Query dispatch"):
            validate_trace(tuple(extra))

    def test_run_end_count_must_match_stream(self) -> None:
        events = list(build_trace())
        events[-1] = replace(events[-1], records_before_end=events[-1].records_before_end + 1)
        frame = encode_event(events[-1])
        with self.assertRaisesRegex(EventError, "count"):
            decode_frame(frame)


if __name__ == "__main__":
    unittest.main()
