"""Offline branch and mutation controls for deadlock outcome comparison."""

from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest

import deadlock_candidate
import deadlock_comparison
import deadlock_events
import deadlock_reference
import test_deadlock_candidate
import test_deadlock_reference


class DeadlockComparisonTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-deadlock-comparison-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.candidate = self.make_candidate()

    def make_reference(self, victim: str) -> deadlock_reference.DeadlockReference:
        path = self.root / f"postgresql-victim-{victim}.jsonl"
        events = test_deadlock_reference._synthetic_trace(victim)
        test_deadlock_reference._write_trace(path, deepcopy(events))
        return deadlock_reference.extract_deadlock_reference(path)

    @staticmethod
    def make_candidate() -> deadlock_candidate.DeadlockCandidateRun:
        owner = test_deadlock_candidate.FakeDeadlockOwner(fragmented=False)
        try:
            run = deadlock_candidate.run_deadlock_candidate(
                owner.a_client,
                owner.b_client,
                owner.events_client,
                startup_timeout=1.0,
                query_timeout=1.5,
                run_timeout=5.0,
                shutdown_timeout=1.0,
            )
            owner.finish()
            return run
        finally:
            owner.close()

    @staticmethod
    def replace_capture(
        run: deadlock_candidate.DeadlockCandidateRun,
        operation: str,
        *,
        update: Callable[[dict[str, object]], None],
    ) -> deadlock_candidate.DeadlockCandidateRun:
        captures: list[deadlock_candidate.QueryCapture] = []
        for item in run.captures:
            if item.operation != operation:
                captures.append(item)
                continue
            changed = deepcopy(dict(item.capture))
            update(changed)
            captures.append(replace(item, capture=changed))
        return replace(run, captures=tuple(captures))

    def test_accepts_both_pg_victims_against_deterministic_blood_b(self) -> None:
        for victim in ("A", "B"):
            with self.subTest(postgresql_victim=victim):
                reference = self.make_reference(victim)
                report = deadlock_comparison.compare_deadlock(reference, self.candidate)

                self.assertEqual(report["comparison"], "matched under role and branch contracts")
                selection = report["victim_selection"]
                assert isinstance(selection, dict)
                self.assertEqual(
                    selection["postgresql"],
                    {"victim": victim, "survivor": "B" if victim == "A" else "A"},
                )
                self.assertEqual(selection["candidate"], {"victim": "B", "survivor": "A"})
                self.assertEqual(selection["same_victim"], victim == "B")
                identities = report["identities"]
                assert isinstance(identities, dict)
                self.assertEqual(identities["postgresql_backend_pids"], reference.backend_pids)
                self.assertEqual(
                    set(identities["candidate_transactions"]),
                    {"A", "B"},
                )

                final_rows = report["final_rows"]
                assert isinstance(final_rows, dict)
                pg_final = final_rows["postgresql"]
                blood_final = final_rows["candidate"]
                assert isinstance(pg_final, dict)
                assert isinstance(blood_final, dict)
                self.assertEqual(pg_final["peer"], "O")
                self.assertEqual(blood_final["peer"], "B")
                self.assertEqual(final_rows["same_rows"], victim == "B")
                self.assertEqual(
                    final_rows["difference_allowed_for_opposite_victims"],
                    victim == "A",
                )

                outcomes = report["response_roles"]
                assert isinstance(outcomes, dict)
                pg_outcomes = {item["role"]: item for item in outcomes["postgresql"]}
                blood_outcomes = {item["role"]: item for item in outcomes["candidate"]}
                self.assertEqual(len(pg_outcomes), 11)
                self.assertEqual(len(blood_outcomes), 11)
                self.assertEqual(pg_outcomes["deadlock_victim"]["peer"], victim)
                self.assertEqual(blood_outcomes["deadlock_victim"]["peer"], "B")
                self.assertEqual(
                    pg_outcomes["survivor_update"]["peer"],
                    "B" if victim == "A" else "A",
                )
                self.assertEqual(blood_outcomes["survivor_update"]["peer"], "A")
                self.assertEqual(pg_outcomes["victim_recovery_read"]["rows"], [["10"]])
                self.assertEqual(blood_outcomes["victim_recovery_read"]["rows"], [["10"]])

                diagnostics = report["diagnostics"]
                assert isinstance(diagnostics, dict)
                pg_diagnostics = diagnostics["postgresql"]
                blood_diagnostics = diagnostics["candidate"]
                assert isinstance(pg_diagnostics, dict)
                assert isinstance(blood_diagnostics, dict)
                self.assertIn("Process", pg_diagnostics["deadlock"]["detail"])
                self.assertEqual(
                    blood_diagnostics["deadlock"]["detail"],
                    "synthetic deadlock detail retained in the capture",
                )
                json.dumps(report, sort_keys=True)

    def test_ignores_dynamic_diagnostic_differences_but_preserves_them(self) -> None:
        reference = self.make_reference("A")
        candidate = self.replace_capture(
            self.candidate,
            "B3",
            update=lambda capture: capture["error"].update(
                detail="Blood-specific dynamic wait description",
                file="blood_deadlock.blood",
            ),
        )
        report = deadlock_comparison.compare_deadlock(reference, candidate)
        diagnostics = report["diagnostics"]
        assert isinstance(diagnostics, dict)
        blood_errors = diagnostics["candidate"]
        assert isinstance(blood_errors, dict)
        self.assertEqual(
            blood_errors["deadlock"]["detail"],
            "Blood-specific dynamic wait description",
        )
        self.assertIn("detail", diagnostics["postgresql"]["deadlock"])

    def test_rejects_candidate_identity_or_stable_error_mutations(self) -> None:
        reference = self.make_reference("B")
        mutations = (
            (
                "victim",
                replace(self.candidate, victim="A"),
                "fixed B-victim",
            ),
            (
                "SQLSTATE",
                self.replace_capture(
                    self.candidate,
                    "B3",
                    update=lambda capture: capture["error"].update(sqlstate="40001"),
                ),
                "SQLSTATE",
            ),
            (
                "failed-block SQLSTATE",
                self.replace_capture(
                    self.candidate,
                    "B4",
                    update=lambda capture: capture["error"].update(sqlstate="40P01"),
                ),
                "SQLSTATE",
            ),
            (
                "stable message",
                self.replace_capture(
                    self.candidate,
                    "B3",
                    update=lambda capture: capture["error"].update(message="different message"),
                ),
                "stable ErrorResponse fields",
            ),
            (
                "severity",
                self.replace_capture(
                    self.candidate,
                    "B4",
                    update=lambda capture: capture["error"].update(severity="FATAL"),
                ),
                "stable ErrorResponse fields",
            ),
        )
        for label, candidate, message in mutations:
            with self.subTest(mutation=label):
                with self.assertRaisesRegex(deadlock_comparison.DeadlockComparisonError, message):
                    deadlock_comparison.compare_deadlock(reference, candidate)

    def test_rejects_command_status_recovery_rows_and_final_rows_mutations(self) -> None:
        reference = self.make_reference("B")

        def bad_command(capture: dict[str, object]) -> None:
            capture["command"] = "COMMIT"

        def bad_status(capture: dict[str, object]) -> None:
            capture["protocol"]["ready_status"] = "T"

        def bad_rows(capture: dict[str, object]) -> None:
            capture["rows"] = [["99"]]

        def bad_final_rows(capture: dict[str, object]) -> None:
            capture["rows"] = [["1", "11"], ["2", "112"]]

        mutations = (
            ("rollback command", "B5", bad_command, "victim_rollback"),
            ("rollback status", "B5", bad_status, "victim_rollback"),
            ("recovery rows", "B6", bad_rows, "victim_recovery_read"),
            ("final rows", "B7", bad_final_rows, "final_rows"),
        )
        for label, operation, update, message in mutations:
            with self.subTest(mutation=label):
                candidate = self.replace_capture(self.candidate, operation, update=update)
                with self.assertRaisesRegex(deadlock_comparison.DeadlockComparisonError, message):
                    deadlock_comparison.compare_deadlock(reference, candidate)

    def test_rejects_mutated_reference_projection_or_cycle(self) -> None:
        reference = self.make_reference("A")
        changed_projection = tuple(
            replace(item, rows=(("9",),)) if item.role == "victim_recovery_read" else item
            for item in reference.response_projection
        )
        bad_recovery = replace(reference, response_projection=changed_projection)
        with self.assertRaisesRegex(
            deadlock_comparison.DeadlockComparisonError, "victim_recovery_read"
        ):
            deadlock_comparison.compare_deadlock(bad_recovery, self.candidate)

        bad_cycle = deepcopy(dict(reference.cycle))
        bad_cycle["a"]["blockers"] = [reference.backend_pids["A"]]
        with self.assertRaisesRegex(
            deadlock_comparison.DeadlockComparisonError, "reciprocal blocker"
        ):
            deadlock_comparison.compare_deadlock(
                replace(reference, cycle=bad_cycle), self.candidate
            )

    def test_rejects_wait_edge_and_recovery_order_mutations(self) -> None:
        reference = self.make_reference("B")
        events = list(self.candidate.events)
        blocked_index = next(
            index
            for index, event in enumerate(events)
            if event.kind == deadlock_events.Kind.BLOCKED
            and event.actor_peer == deadlock_events.Peer.A
        )
        events[blocked_index] = replace(events[blocked_index], stable_row_id=1)
        bad_wait = replace(self.candidate, events=tuple(events))
        with self.assertRaisesRegex(
            deadlock_comparison.DeadlockComparisonError, "BLOCKED evidence"
        ):
            deadlock_comparison.compare_deadlock(reference, bad_wait)

        identity_events = list(self.candidate.events)
        blocked_index = next(
            index
            for index, event in enumerate(identity_events)
            if event.kind == deadlock_events.Kind.TXN_BEGIN
            and event.actor_peer == deadlock_events.Peer.A
        )
        identity_events[blocked_index] = replace(
            identity_events[blocked_index], actor_xid=identity_events[blocked_index].actor_xid + 1000
        )
        bad_identity = replace(self.candidate, events=tuple(identity_events))
        with self.assertRaisesRegex(
            deadlock_comparison.DeadlockComparisonError, "transaction identities"
        ):
            deadlock_comparison.compare_deadlock(reference, bad_identity)

        timeline = tuple(
            replace(item, sequence=100)
            if item.kind == "query_result" and item.operation == "B6"
            else replace(item, sequence=99)
            if item.kind == "query_sent" and item.operation == "A4"
            else item
            for item in self.candidate.timeline
        )
        bad_order = replace(self.candidate, timeline=timeline)
        with self.assertRaisesRegex(
            deadlock_comparison.DeadlockComparisonError, "recovery read did not complete"
        ):
            deadlock_comparison.compare_deadlock(reference, bad_order)


if __name__ == "__main__":
    unittest.main()
