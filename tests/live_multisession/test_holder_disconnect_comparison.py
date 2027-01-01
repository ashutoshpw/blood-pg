"""Offline mutation controls for holder-disconnect outcome comparison."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest
from collections.abc import Callable, Mapping

import holder_disconnect_candidate
import holder_disconnect_comparison
import holder_disconnect_events as holder_events
import holder_disconnect_reference
import reference_trace
import test_holder_disconnect_candidate
import test_holder_disconnect_reference


class HolderDisconnectComparisonTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-holder-comparison-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.reference = self.make_reference("terminate")
        self.candidate = self.make_candidate("terminate")

    def make_reference(
        self,
        method: str,
        *,
        waiter_response_placement: str = "after_absent",
        wait_retries: tuple[tuple[str, ...], tuple[str, ...]] = ((), ()),
    ) -> holder_disconnect_reference.HolderDisconnectReference:
        trace = test_holder_disconnect_reference._synthetic_trace(
            method=method,
            waiter_response_placement=waiter_response_placement,
            wait_retries=wait_retries,
        )
        path = test_holder_disconnect_reference._write_trace(
            self.root / f"postgresql-{method}-{waiter_response_placement}.jsonl",
            deepcopy(trace),
        )
        return holder_disconnect_reference.extract_holder_disconnect_reference(path, method)  # type: ignore[arg-type]

    @staticmethod
    def make_candidate(
        method: str,
        *,
        delayed_event_operations: tuple[str, ...] = (),
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        owner = test_holder_disconnect_candidate.FakeHolderOwner(
            method,
            fragmented=False,
            delayed_event_operations=delayed_event_operations,
        )
        try:
            result = holder_disconnect_candidate.run_holder_disconnect_candidate(
                owner.a_client,
                owner.b_client,
                owner.events_client,
                expected_method=method,  # type: ignore[arg-type]
                startup_timeout=1.0,
                query_timeout=1.5,
                run_timeout=5.0,
                shutdown_timeout=1.0,
            )
            owner.finish()
            return result
        finally:
            owner.close()

    @staticmethod
    def replace_candidate_capture(
        run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        operation: str,
        update: Callable[[dict[str, object]], None],
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        captures: list[holder_disconnect_candidate.QueryCapture] = []
        for item in run.captures:
            if item.operation != operation:
                captures.append(item)
                continue
            changed = deepcopy(dict(item.capture))
            update(changed)
            captures.append(replace(item, capture=changed))
        return replace(run, captures=tuple(captures))

    @staticmethod
    def replace_reference_pair(
        reference: holder_disconnect_reference.HolderDisconnectReference,
        *,
        session: str,
        sql: str,
        update: Callable[[dict[str, object]], None],
        duplicate_field: str | None = None,
        occurrence: int = 0,
    ) -> holder_disconnect_reference.HolderDisconnectReference:
        pairs: list[object] = []
        matching_index = 0
        changed_pair: reference_trace.QueryPair | None = None
        for pair in reference.query_pairs:
            if pair.session != session or pair.sql != sql:
                pairs.append(pair)
                continue
            if matching_index != occurrence:
                matching_index += 1
                pairs.append(pair)
                continue
            changed = deepcopy(dict(pair.capture))
            update(changed)
            changed_pair = replace(pair, capture=changed)
            pairs.append(changed_pair)
            matching_index += 1
        if changed_pair is None:
            raise AssertionError(f"missing synthetic pair {session} {sql}")
        changes: dict[str, object] = {"query_pairs": tuple(pairs)}
        if duplicate_field is not None:
            changes[duplicate_field] = changed_pair
        return replace(reference, **changes)

    @staticmethod
    def timeline_slot(
        run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        *,
        kind: str,
        operation: str,
        event_kind: str | None = None,
        event_sequence: int | None = None,
    ) -> int:
        return next(
            item.sequence
            for item in run.timeline
            if item.kind == kind
            and item.operation == operation
            and (event_sequence is None or item.event_sequence == event_sequence)
            and (
                event_kind is None
                or isinstance(item.details, Mapping)
                and item.details.get("kind") == event_kind
            )
        )

    @staticmethod
    def reorder_timeline_slots(
        run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        destination_to_source: dict[int, int],
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        if set(destination_to_source) != set(destination_to_source.values()):
            raise AssertionError("timeline slot mapping must permute a closed set of slots")
        original = run.timeline
        timeline = list(original)
        for destination, source in destination_to_source.items():
            timeline[destination - 1] = replace(original[source - 1], sequence=destination)

        completion_by_operation = {
            item.operation: item.sequence
            for item in timeline
            if item.kind == "query_result" and item.operation is not None
        }
        captures = tuple(
            replace(item, completion_sequence=completion_by_operation[item.operation])
            for item in run.captures
        )
        for index, item in enumerate(timeline):
            if item.kind != "capture_authorized" or item.operation is None:
                continue
            if not isinstance(item.details, Mapping):
                raise AssertionError("capture authorization details are missing")
            details = dict(item.details)
            details["completion_sequence"] = completion_by_operation[item.operation]
            timeline[index] = replace(item, details=details)
        return replace(run, timeline=tuple(timeline), captures=captures)

    @classmethod
    def move_timeline_slot(
        cls,
        run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        *,
        source: int,
        destination: int,
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        if not (1 <= source <= len(run.timeline) and 1 <= destination <= len(run.timeline)):
            raise AssertionError("timeline move slots must be in range")
        if source == destination:
            return run
        if source < destination:
            assignments = {
                slot: slot + 1 for slot in range(source, destination)
            }
            assignments[destination] = source
        else:
            assignments = {destination: source}
            assignments.update(
                {slot: slot - 1 for slot in range(destination + 1, source + 1)}
            )
        return cls.reorder_timeline_slots(run, assignments)

    @classmethod
    def place_query_result_relative_to_event(
        cls,
        run: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        *,
        operation: str,
        event_kind: str,
        relation: str,
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        spec = next(
            item
            for item in holder_events.EXPECTED_DISPATCHES
            if item.operation == operation
        )
        event = next(
            item
            for item in run.events
            if item.kind.name == event_kind
            and item.actor_peer == spec.peer
            and item.actor_query_ordinal == spec.ordinal
        )
        result = cls.timeline_slot(run, kind="query_result", operation=operation)
        if relation == "before_receipt":
            anchor = cls.timeline_slot(
                run,
                kind="event_received",
                operation=operation,
                event_sequence=event.sequence,
            )
            destination = anchor - 1
        elif relation == "after_acceptance":
            anchor = cls.timeline_slot(
                run,
                kind="event_accepted",
                operation=operation,
                event_sequence=event.sequence,
            )
            destination = anchor + 1
        else:
            raise AssertionError(f"unsupported event relation {relation}")
        return cls.move_timeline_slot(run, source=result, destination=destination)

    def test_accepts_both_methods_and_reports_sources_and_six_roles(self) -> None:
        for method in ("terminate", "socket-close"):
            with self.subTest(method=method):
                reference = self.make_reference(method)
                candidate_run = self.make_candidate(method)
                report = holder_disconnect_comparison.compare_holder_disconnect(
                    reference, candidate_run
                )

                self.assertEqual(report["method"], method)
                self.assertEqual(
                    report["comparison"],
                    "matched under the fixed holder-disconnect contract",
                )
                responses = report["response_roles"]
                assert isinstance(responses, dict)
                self.assertEqual(len(responses["postgresql"]), 6)
                self.assertEqual(len(responses["candidate"]), 6)
                self.assertEqual(
                    [item["operation"] for item in responses["candidate"]],
                    ["A1", "A2", "B1", "B2", "B3", "B4"],
                )

                baseline = report["precommit_baseline"]
                assert isinstance(baseline, dict)
                self.assertEqual(baseline["postgresql"]["source"], "observer O SQL SELECT")
                self.assertIn("COMMITTED_BASELINE", baseline["candidate"]["source"])
                self.assertTrue(baseline["rows_match"])
                final_rows = report["final_rows"]
                assert isinstance(final_rows, dict)
                self.assertEqual(final_rows["postgresql"]["peer"], "O")
                self.assertEqual(final_rows["candidate"]["peer"], "B")
                self.assertTrue(final_rows["rows_match"])
                json.dumps(report, sort_keys=True, allow_nan=False)

    def test_accepts_all_post_intent_b2_completion_placements(self) -> None:
        for placement in (
            "before_complete",
            "after_complete",
            "between_pid_send_result",
            "after_absent",
        ):
            with self.subTest(waiter_response_placement=placement):
                reference = self.make_reference(
                    "terminate", waiter_response_placement=placement
                )
                report = holder_disconnect_comparison.compare_holder_disconnect(
                    reference, self.candidate
                )
                timing = report["disconnect"]["b2_timing"]
                self.assertTrue(timing["postgresql_b2_completion_follows_disconnect_intent"])
                self.assertTrue(timing["b2_may_precede_disconnect_completion_or_backend_absence"])
                self.assertGreater(
                    timing["postgresql_b2_completion_sequence"],
                    timing["postgresql_disconnect_intent_sequence"],
                )

    def test_accepts_queue_visible_preliminary_poll_before_confirmed_waits(self) -> None:
        reference = self.make_reference(
            "terminate", wait_retries=(("queue-visible",), ())
        )
        report = holder_disconnect_comparison.compare_holder_disconnect(
            reference, self.candidate
        )

        samples = report["waits"]["postgresql_confirmed_samples"]
        self.assertEqual([len(sample["polls"]) for sample in samples], [2, 1])
        self.assertEqual(samples[0]["polls"][0]["capture"]["rows"][0][2:4], ["", ""])
        self.assertEqual(samples[0]["polls"][-1]["capture"]["rows"][0][2:4], ["Lock", "transactionid"])

    def test_accepts_sql_result_before_or_after_reply_ready_visibility(self) -> None:
        for relation in ("before_receipt", "after_acceptance"):
            with self.subTest(a1_result_relation=relation):
                candidate_run = self.place_query_result_relative_to_event(
                    self.candidate,
                    operation="A1",
                    event_kind="REPLY_READY",
                    relation=relation,
                )
                candidate_run = self.place_query_result_relative_to_event(
                    candidate_run,
                    operation="B4",
                    event_kind="QUERY_DISPATCH",
                    relation="before_receipt",
                )
                report = holder_disconnect_comparison.compare_holder_disconnect(
                    self.reference, candidate_run
                )

                a1_reply_received = self.timeline_slot(
                    candidate_run,
                    kind="event_received",
                    operation="A1",
                    event_kind=None,
                    event_sequence=next(
                        event.sequence
                        for event in candidate_run.events
                        if event.kind == holder_events.Kind.REPLY_READY
                        and event.actor_peer == holder_events.Peer.A
                        and event.actor_query_ordinal == 1
                    ),
                )
                a1_reply_accepted = self.timeline_slot(
                    candidate_run,
                    kind="event_accepted",
                    operation="A1",
                    event_kind="REPLY_READY",
                )
                a1_result = self.timeline_slot(
                    candidate_run, kind="query_result", operation="A1"
                )
                b4_dispatch_received = self.timeline_slot(
                    candidate_run,
                    kind="event_received",
                    operation="B4",
                    event_sequence=next(
                        event.sequence
                        for event in candidate_run.events
                        if event.kind == holder_events.Kind.QUERY_DISPATCH
                        and event.actor_peer == holder_events.Peer.B
                        and event.actor_query_ordinal == 4
                    ),
                )
                b4_result = self.timeline_slot(
                    candidate_run, kind="query_result", operation="B4"
                )

                if relation == "before_receipt":
                    self.assertLess(a1_result, a1_reply_received)
                else:
                    self.assertLess(a1_reply_accepted, a1_result)
                self.assertLess(b4_result, b4_dispatch_received)
                self.assertEqual(
                    report["comparison"],
                    "matched under the fixed holder-disconnect contract",
                )

    def test_accepts_b3_result_before_and_after_publication_receipt_visibility(self) -> None:
        for relation in ("before_receipt", "after_acceptance"):
            with self.subTest(b3_result_relation=relation):
                candidate_run = self.place_query_result_relative_to_event(
                    self.candidate,
                    operation="B3",
                    event_kind="PUBLICATION_COMMITTED",
                    relation=relation,
                )
                report = holder_disconnect_comparison.compare_holder_disconnect(
                    self.reference, candidate_run
                )
                b3_result = self.timeline_slot(
                    candidate_run, kind="query_result", operation="B3"
                )
                publication_event = next(
                    event
                    for event in candidate_run.events
                    if event.kind == holder_events.Kind.PUBLICATION_COMMITTED
                )
                publication_received = self.timeline_slot(
                    candidate_run,
                    kind="event_received",
                    operation="B3",
                    event_sequence=publication_event.sequence,
                )
                publication_accepted = self.timeline_slot(
                    candidate_run,
                    kind="event_accepted",
                    operation="B3",
                    event_sequence=publication_event.sequence,
                )
                if relation == "before_receipt":
                    self.assertLess(b3_result, publication_received)
                else:
                    self.assertLess(publication_accepted, b3_result)
                self.assertEqual(
                    report["comparison"],
                    "matched under the fixed holder-disconnect contract",
                )

    def test_rejects_reordered_v3_event_pairs(self) -> None:
        candidate_run = self.place_query_result_relative_to_event(
            self.candidate,
            operation="B3",
            event_kind="REPLY_READY",
            relation="after_acceptance",
        )
        publication_acceptance = self.timeline_slot(
            candidate_run,
            kind="event_accepted",
            operation="B3",
            event_kind="PUBLICATION_COMMITTED",
        )
        b3_result = self.timeline_slot(
            candidate_run, kind="query_result", operation="B3"
        )
        self.assertLess(publication_acceptance, b3_result)
        changed = self.reorder_timeline_slots(
            candidate_run,
            {
                publication_acceptance: b3_result,
                b3_result: publication_acceptance,
            },
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "ordered received/accepted event pairs",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

        blocked = next(
            event
            for event in self.candidate.events
            if event.kind == holder_events.Kind.BLOCKED
        )
        blocked_received = self.timeline_slot(
            self.candidate,
            kind="event_received",
            operation="B2",
            event_sequence=blocked.sequence,
        )
        blocked_accepted = self.timeline_slot(
            self.candidate,
            kind="event_accepted",
            operation="B2",
            event_sequence=blocked.sequence,
        )
        changed = self.reorder_timeline_slots(
            self.candidate,
            {
                blocked_received: blocked_accepted,
                blocked_accepted: blocked_received,
            },
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "ordered received/accepted event pairs",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_v3_event_peer_and_operation_role_mismatches(self) -> None:
        blocked = next(
            event
            for event in self.candidate.events
            if event.kind == holder_events.Kind.BLOCKED
        )
        accepted_slot = self.timeline_slot(
            self.candidate,
            kind="event_accepted",
            operation="B2",
            event_sequence=blocked.sequence,
        )
        timeline = list(self.candidate.timeline)
        timeline[accepted_slot - 1] = replace(
            timeline[accepted_slot - 1], peer="A", operation="A2"
        )
        changed = replace(self.candidate, timeline=tuple(timeline))
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "identity or role differs",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_query_send_after_dispatch_receipt(self) -> None:
        query_sent = self.timeline_slot(
            self.candidate, kind="query_sent", operation="A1"
        )
        dispatch_received = self.timeline_slot(
            self.candidate, kind="event_received", operation="A1"
        )
        changed = self.reorder_timeline_slots(
            self.candidate,
            {
                query_sent: dispatch_received,
                dispatch_received: query_sent,
            },
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "Query and accepted dispatch/reply event order is invalid",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_baseline_acceptance_after_b3_query_send(self) -> None:
        baseline = next(
            event
            for event in self.candidate.events
            if event.kind == holder_events.Kind.COMMITTED_BASELINE
        )
        baseline_accepted = self.timeline_slot(
            self.candidate,
            kind="event_accepted",
            operation="B2",
            event_sequence=baseline.sequence,
        )
        b3_query_sent = self.timeline_slot(
            self.candidate, kind="query_sent", operation="B3"
        )
        changed = self.reorder_timeline_slots(
            self.candidate,
            {
                baseline_accepted: b3_query_sent,
                b3_query_sent: baseline_accepted,
            },
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "B3 Query was sent before accepted COMMITTED_BASELINE",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_disconnect_action_order_violations_for_both_methods(self) -> None:
        for method in ("terminate", "socket-close"):
            reference = self.make_reference(method)
            candidate_run = self.make_candidate(method)
            action_kind = (
                "holder_terminate_sent" if method == "terminate" else "holder_socket_closed"
            )
            blocked = next(
                event
                for event in candidate_run.events
                if event.kind == holder_events.Kind.BLOCKED
            )
            disconnected = next(
                event
                for event in candidate_run.events
                if event.kind == holder_events.Kind.HOLDER_DISCONNECTED
            )
            blocked_accepted = self.timeline_slot(
                candidate_run,
                kind="event_accepted",
                operation="B2",
                event_sequence=blocked.sequence,
            )
            action = self.timeline_slot(
                candidate_run, kind=action_kind, operation="A2"
            )
            b2_result = self.timeline_slot(
                candidate_run, kind="query_result", operation="B2"
            )
            disconnect_received = self.timeline_slot(
                candidate_run,
                kind="event_received",
                operation="A2",
                event_sequence=disconnected.sequence,
            )

            with self.subTest(method=method, violation="action before accepted BLOCKED"):
                changed = self.reorder_timeline_slots(
                    candidate_run,
                    {blocked_accepted: action, action: blocked_accepted},
                )
                with self.assertRaisesRegex(
                    holder_disconnect_comparison.HolderDisconnectComparisonError,
                    "accepted B2 BLOCKED must precede the physical A action",
                ):
                    holder_disconnect_comparison.compare_holder_disconnect(reference, changed)

            with self.subTest(method=method, violation="B2 result before action"):
                changed = self.reorder_timeline_slots(
                    candidate_run, {action: b2_result, b2_result: action}
                )
                with self.assertRaisesRegex(
                    holder_disconnect_comparison.HolderDisconnectComparisonError,
                    "B2 result must follow the physical A action",
                ):
                    holder_disconnect_comparison.compare_holder_disconnect(reference, changed)

            with self.subTest(method=method, violation="disconnect receipt before action"):
                changed = self.reorder_timeline_slots(
                    candidate_run,
                    {
                        action: b2_result,
                        b2_result: disconnect_received,
                        disconnect_received: action,
                    },
                )
                with self.assertRaisesRegex(
                    holder_disconnect_comparison.HolderDisconnectComparisonError,
                    "physical A action must precede HOLDER_DISCONNECTED receipt",
                ):
                    holder_disconnect_comparison.compare_holder_disconnect(reference, changed)

    def test_rejects_contradictory_holder_action_records_for_both_methods(self) -> None:
        for method, contradictory_kind in (
            ("terminate", "holder_socket_closed"),
            ("socket-close", "holder_terminate_sent"),
        ):
            with self.subTest(method=method):
                candidate_run = self.make_candidate(method)
                action = next(
                    item
                    for item in candidate_run.timeline
                    if item.kind in {"holder_terminate_sent", "holder_socket_closed"}
                )
                contradiction = replace(
                    action,
                    sequence=len(candidate_run.timeline) + 1,
                    kind=contradictory_kind,
                )
                changed = replace(
                    candidate_run,
                    timeline=(*candidate_run.timeline, contradiction),
                )
                with self.assertRaisesRegex(
                    holder_disconnect_comparison.HolderDisconnectComparisonError,
                    "physical holder action records are missing, duplicated, or contradictory",
                ):
                    holder_disconnect_comparison.compare_holder_disconnect(
                        self.make_reference(method), changed
                    )

    def test_rejects_authorization_before_accepted_reply_independent_of_result(self) -> None:
        candidate_run = self.place_query_result_relative_to_event(
            self.candidate,
            operation="A1",
            event_kind="REPLY_READY",
            relation="after_acceptance",
        )
        reply_ready = self.timeline_slot(
            candidate_run,
            kind="event_accepted",
            operation="A1",
            event_kind="REPLY_READY",
        )
        result = self.timeline_slot(
            candidate_run, kind="query_result", operation="A1"
        )
        authorization = self.timeline_slot(
            candidate_run, kind="capture_authorized", operation="A1"
        )
        self.assertLess(reply_ready, result)
        changed = self.reorder_timeline_slots(
            candidate_run,
            {
                reply_ready: result,
                result: authorization,
                authorization: reply_ready,
            },
        )
        self.assertGreater(
            self.timeline_slot(changed, kind="capture_authorized", operation="A1"),
            self.timeline_slot(changed, kind="query_result", operation="A1"),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "capture authorization precedes accepted REPLY_READY",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_authorization_before_result_independent_of_reply_acceptance(self) -> None:
        candidate_run = self.place_query_result_relative_to_event(
            self.candidate,
            operation="A1",
            event_kind="REPLY_READY",
            relation="after_acceptance",
        )
        reply_ready = self.timeline_slot(
            candidate_run,
            kind="event_accepted",
            operation="A1",
            event_kind="REPLY_READY",
        )
        result = self.timeline_slot(
            candidate_run, kind="query_result", operation="A1"
        )
        authorization = self.timeline_slot(
            candidate_run, kind="capture_authorized", operation="A1"
        )
        self.assertLess(reply_ready, result)
        changed = self.reorder_timeline_slots(
            candidate_run, {result: authorization, authorization: result}
        )
        self.assertLess(
            self.timeline_slot(changed, kind="event_accepted", operation="A1", event_kind="REPLY_READY"),
            self.timeline_slot(changed, kind="capture_authorized", operation="A1"),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "capture authorization precedes query_result",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_reviewed_b3_reply_acceptance_authorization_swap(self) -> None:
        reply_ready = self.timeline_slot(
            self.candidate,
            kind="event_accepted",
            operation="B3",
            event_kind="REPLY_READY",
        )
        authorization = self.timeline_slot(
            self.candidate, kind="capture_authorized", operation="B3"
        )
        changed = self.reorder_timeline_slots(
            self.candidate, {reply_ready: authorization, authorization: reply_ready}
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "capture authorization precedes accepted REPLY_READY",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_query_result_before_query_send(self) -> None:
        query_sent = self.timeline_slot(
            self.candidate, kind="query_sent", operation="B4"
        )
        query_result = self.timeline_slot(
            self.candidate, kind="query_result", operation="B4"
        )
        changed = self.reorder_timeline_slots(
            self.candidate, {query_sent: query_result, query_result: query_sent}
        )
        self.assertGreater(
            self.timeline_slot(changed, kind="query_sent", operation="B4"),
            self.timeline_slot(changed, kind="query_result", operation="B4"),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "SQL result does not follow its Query send",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_query_send_after_accepted_dispatch(self) -> None:
        query_sent = self.timeline_slot(
            self.candidate, kind="query_sent", operation="A1"
        )
        dispatch = self.timeline_slot(
            self.candidate,
            kind="event_accepted",
            operation="A1",
            event_kind="QUERY_DISPATCH",
        )
        slots = tuple(range(query_sent, dispatch + 1))
        assignments = {
            destination: source
            for destination, source in zip(slots, (*slots[1:], slots[0]), strict=True)
        }
        changed = self.reorder_timeline_slots(self.candidate, assignments)
        self.assertGreater(
            self.timeline_slot(changed, kind="query_sent", operation="A1"),
            self.timeline_slot(
                changed,
                kind="event_accepted",
                operation="A1",
                event_kind="QUERY_DISPATCH",
            ),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "Query and accepted dispatch/reply event order is invalid",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_next_query_before_prior_capture_authorization(self) -> None:
        a2_authorization = self.timeline_slot(
            self.candidate, kind="capture_authorized", operation="A2"
        )
        b1_query_sent = self.timeline_slot(
            self.candidate, kind="query_sent", operation="B1"
        )
        changed = self.reorder_timeline_slots(
            self.candidate,
            {
                a2_authorization: b1_query_sent,
                b1_query_sent: a2_authorization,
            },
        )
        self.assertLess(
            self.timeline_slot(changed, kind="query_sent", operation="B1"),
            self.timeline_slot(changed, kind="capture_authorized", operation="A2"),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "Query was sent before A2 capture authorization",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

    def test_rejects_wrong_types_and_method_mismatches(self) -> None:
        with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
            holder_disconnect_comparison.compare_holder_disconnect(None, self.candidate)  # type: ignore[arg-type]
        with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, None)  # type: ignore[arg-type]
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "disconnect methods differ",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                self.reference, replace(self.candidate, expected_method="socket-close")
            )

    def test_rejects_missing_or_mutated_confirmed_postgresql_wait_samples(self) -> None:
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "both named confirmed wait samples",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                replace(self.reference, wait_samples=self.reference.wait_samples[:1]),
                self.candidate,
            )

        sample = self.reference.wait_samples[0]
        changed_event = deepcopy(dict(sample.event))
        changed_event["details"]["blockers"] = [self.reference.backend_pids["B"]]
        changed = replace(sample, event=changed_event)
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "confirmed wait identity or blocker",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                replace(self.reference, wait_samples=(changed, *self.reference.wait_samples[1:])),
                self.candidate,
            )

        changed_poll_capture = deepcopy(dict(sample.polls[-1].capture))
        changed_poll_capture["rows"][0][2] = "Client"
        changed_poll = replace(sample.polls[-1], capture=changed_poll_capture)
        changed_sample = replace(sample, polls=(*sample.polls[:-1], changed_poll))
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "poll differs from retained query_pairs",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                replace(self.reference, wait_samples=(changed_sample, *self.reference.wait_samples[1:])),
                self.candidate,
            )

    def test_cross_checks_reference_duplicate_captures_against_query_pairs(self) -> None:
        changed_capture = deepcopy(dict(self.reference.waiter_update.capture))
        changed_capture["command"] = "UPDATE 0"
        changed_waiter = replace(self.reference.waiter_update, capture=changed_capture)
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "retained waiter update differs from query_pairs",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                replace(self.reference, waiter_update=changed_waiter), self.candidate
            )

        changed_baseline = self.replace_reference_pair(
            self.reference,
            session="O",
            sql="SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
            update=lambda capture: capture["rows"][1].__setitem__(1, "201"),
            duplicate_field="precommit_baseline",
            occurrence=1,
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "precommit baseline: rows",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(changed_baseline, self.candidate)

    def test_rejects_candidate_capture_cardinality_order_and_identity_mutations(self) -> None:
        mutations = (
            ("missing", replace(self.candidate, captures=self.candidate.captures[:-1])),
            (
                "duplicate",
                replace(self.candidate, captures=(*self.candidate.captures, self.candidate.captures[-1])),
            ),
            (
                "reordered",
                replace(
                    self.candidate,
                    captures=(self.candidate.captures[1], self.candidate.captures[0], *self.candidate.captures[2:]),
                ),
            ),
            (
                "wrong peer",
                replace(
                    self.candidate,
                    captures=(replace(self.candidate.captures[0], peer="B"), *self.candidate.captures[1:]),
                ),
            ),
            (
                "wrong ordinal",
                replace(
                    self.candidate,
                    captures=(replace(self.candidate.captures[0], ordinal=2), *self.candidate.captures[1:]),
                ),
            ),
            (
                "wrong SQL",
                replace(
                    self.candidate,
                    captures=(replace(self.candidate.captures[0], sql="SELECT 1"), *self.candidate.captures[1:]),
                ),
            ),
            (
                "wrong event sequence",
                replace(
                    self.candidate,
                    captures=(replace(self.candidate.captures[0], dispatch_event_sequence=100), *self.candidate.captures[1:]),
                ),
            ),
        )
        for label, candidate_run in mutations:
            with self.subTest(mutation=label):
                with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
                    holder_disconnect_comparison.compare_holder_disconnect(self.reference, candidate_run)

    def test_rejects_candidate_command_status_rows_and_descriptor_mutations(self) -> None:
        mutations: tuple[tuple[str, Callable[[dict[str, object]], None]], ...] = (
            ("command", lambda capture: capture.__setitem__("command", "SELECT 1")),
            (
                "status",
                lambda capture: capture["protocol"].__setitem__("ready_status", "T"),
            ),
            ("rows", lambda capture: capture["rows"][0].__setitem__(1, "21")),
            (
                "descriptor",
                lambda capture: capture["descriptor"][0].__setitem__("type_oid", 25),
            ),
        )
        for label, update in mutations:
            with self.subTest(mutation=label):
                changed = self.replace_candidate_capture(self.candidate, "B4", update)
                with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
                    holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

        report = holder_disconnect_comparison.compare_holder_disconnect(
            self.reference, self.candidate
        )
        pg_oid = report["response_roles"]["postgresql"][-1]["capture"]["descriptor"][0]["table_oid"]
        candidate_oid = report["response_roles"]["candidate"][-1]["capture"]["descriptor"][0]["table_oid"]
        self.assertNotEqual(pg_oid, candidate_oid)
        self.assertTrue(report["final_rows"]["rows_match"])

    def test_rejects_wrong_disconnect_action_and_v3_receipt_or_gate(self) -> None:
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "Terminate mode lacks",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                self.reference,
                replace(self.candidate, holder_peer_eof_observed=False),
            )

        event_mutations = (
            (
                "disconnect cause",
                lambda event: replace(event, value=int(holder_events.DisconnectMethod.SOCKET_CLOSE)),
            ),
            ("receipt end", lambda event: replace(event, certified_end=event.certified_end + 1)),
            ("baseline row", lambda event: replace(event, baseline_row_1_value=9)),
        )
        for label, mutate in event_mutations:
            with self.subTest(mutation=label):
                changed_events = tuple(
                    mutate(event)
                    if event.kind
                    in {
                        holder_events.Kind.HOLDER_DISCONNECTED,
                        holder_events.Kind.PUBLICATION_COMMITTED,
                        holder_events.Kind.COMMITTED_BASELINE,
                    }
                    else event
                    for event in self.candidate.events
                )
                changed = replace(self.candidate, events=changed_events)
                with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
                    holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

        missing_baseline = tuple(
            event
            for event in self.candidate.events
            if event.kind != holder_events.Kind.COMMITTED_BASELINE
        )
        with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
            holder_disconnect_comparison.compare_holder_disconnect(
                self.reference, replace(self.candidate, events=missing_baseline)
            )

    def test_rejects_socket_close_action_and_eof_mismatches(self) -> None:
        candidate_run = self.make_candidate("socket-close")
        report = holder_disconnect_comparison.compare_holder_disconnect(
            self.make_reference("socket-close"), candidate_run
        )
        self.assertEqual(report["method"], "socket-close")

        mutations = (
            ("descriptor remains open", replace(candidate_run, holder_descriptor_closed_locally=False)),
            ("A EOF observed", replace(candidate_run, holder_peer_eof_observed=True)),
        )
        for label, changed in mutations:
            with self.subTest(mutation=label):
                with self.assertRaisesRegex(
                    holder_disconnect_comparison.HolderDisconnectComparisonError,
                    "inconsistent local-close or Terminate evidence",
                ):
                    holder_disconnect_comparison.compare_holder_disconnect(
                        self.make_reference("socket-close"), changed
                    )

        socket_close = next(
            item for item in candidate_run.timeline if item.kind == "holder_socket_closed"
        )
        timeline = (
            *candidate_run.timeline,
            replace(
                socket_close,
                sequence=len(candidate_run.timeline) + 1,
                kind="holder_terminate_sent",
                details={"frame": "5800000004"},
            ),
        )
        with self.assertRaisesRegex(
            holder_disconnect_comparison.HolderDisconnectComparisonError,
            "physical holder action records are missing, duplicated, or contradictory",
        ):
            holder_disconnect_comparison.compare_holder_disconnect(
                self.make_reference("socket-close"),
                replace(candidate_run, timeline=tuple(timeline)),
            )

    def test_rejects_postgresql_baseline_and_final_row_mutations(self) -> None:
        bad_final = self.replace_reference_pair(
            self.reference,
            session="O",
            sql="SELECT id, value FROM bloodpg_multisession.items ORDER BY id",
            update=lambda capture: capture["rows"][0].__setitem__(1, "21"),
            duplicate_field="final_rows",
            occurrence=2,
        )
        with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
            holder_disconnect_comparison.compare_holder_disconnect(bad_final, self.candidate)

        bad_candidate_rows = replace(self.candidate, final_rows=(("1", "20"), ("2", "201")))
        with self.assertRaises(holder_disconnect_comparison.HolderDisconnectComparisonError):
            holder_disconnect_comparison.compare_holder_disconnect(self.reference, bad_candidate_rows)

    def test_preserves_separate_identifier_domains_even_when_numbers_collide(self) -> None:
        xid_by_peer = {"A": 98, "B": 100}
        events = []
        for event in self.candidate.events:
            actor_xid = xid_by_peer.get(event.actor_peer.name, 0) if event.actor_xid else 0
            other_xid = xid_by_peer.get(event.other_peer.name, 0) if event.other_xid else 0
            events.append(
                replace(
                    event,
                    actor_book_id=99 if event.actor_book_id else 0,
                    actor_xid=actor_xid,
                    other_book_id=99 if event.other_book_id else 0,
                    other_xid=other_xid,
                )
            )
        events_by_sequence = {event.sequence: event for event in events}
        timeline = []
        for record in self.candidate.timeline:
            details = record.details
            if isinstance(details, dict) and isinstance(details.get("event"), holder_events.Event):
                details = dict(details)
                details["event"] = events_by_sequence[record.event_sequence]
            timeline.append(replace(record, details=details))
        changed = replace(self.candidate, events=tuple(events), timeline=tuple(timeline))
        report = holder_disconnect_comparison.compare_holder_disconnect(self.reference, changed)

        identities = report["identities"]
        self.assertEqual(identities["postgresql_backend_pids"], {"O": 98, "A": 99, "B": 100})
        self.assertEqual(
            identities["candidate_transactions"],
            {"A": {"book_id": 99, "xid": 98}, "B": {"book_id": 99, "xid": 100}},
        )
        self.assertFalse(identities["cross_engine_identifier_matching"])


if __name__ == "__main__":
    unittest.main()
