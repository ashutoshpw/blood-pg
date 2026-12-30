"""Offline regressions for committed Linux DELETE histories."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
from pathlib import Path
import stat
import sys
import tempfile
import unittest


CHECK_PATH = Path(__file__).with_name("check.py")
loader = importlib.machinery.SourceFileLoader("bloodpg_linux_delete_test_check", str(CHECK_PATH))
spec = importlib.util.spec_from_loader(loader.name, loader)
if spec is None:
    raise RuntimeError(f"cannot load Linux DELETE check at {CHECK_PATH}")
check = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = check
loader.exec_module(check)


class LinuxDeleteCheckTests(unittest.TestCase):
    def test_scenario_has_committed_duplicate_zero_rollback_empty_and_reinsert_cases(self) -> None:
        sessions = check.build_scenario(3)
        ledger = check.ExpectedLedger()
        expected: dict[str, check.ExpectedReply] = {}
        for session in sessions:
            expected.update(ledger.play(session))

        self.assertEqual(expected["delete-all-matching-duplicates"].command, "DELETE 3")
        self.assertEqual(expected["delete-no-matches"].command, "DELETE 0")
        self.assertEqual(expected["delete-last-row"].command, "DELETE 1")
        self.assertEqual(expected["rollback-staged-empty-select"].rows, check.Counter())
        self.assertEqual(sum(expected["rollback-restored-select"].rows.values()), 1)
        self.assertEqual(expected["after-delete-empty-select"].rows, check.Counter())
        self.assertEqual(sum(expected["after-reinsert-select"].rows.values()), 1)
        self.assertEqual(sum(expected["reinsert-clean-select"].rows.values()), 1)
        self.assertFalse(ledger.in_transaction)

    def test_independent_model_preserves_identical_duplicate_multiplicity(self) -> None:
        sessions = check.build_scenario(13)
        ledger = check.ExpectedLedger()
        seed_session = sessions[0]
        replies = ledger.play(seed_session)
        duplicate = seed_session.statements[1].row
        self.assertIsNotNone(duplicate)
        self.assertEqual(replies["seed-select"].rows[duplicate], 2)
        self.assertEqual(sum(replies["seed-select"].rows.values()), 4)

    def test_independent_expected_command_count_rejects_a_wrong_delete_tag(self) -> None:
        session = check.build_scenario(29)[2]
        ledger = check.ExpectedLedger()
        for earlier in check.build_scenario(29)[:2]:
            ledger.play(earlier)
        expected = ledger.play(session)["delete-all-matching-duplicates"]
        wrong = check.history.command_response("DELETE 2", "T")
        with self.assertRaises(check.CheckError):
            check.validate_expected_reply(wrong, expected, "negative control: lost duplicate count")

    def test_shared_comparator_rejects_lost_duplicate_data_row(self) -> None:
        postgres = check.history.rows_response(((8, 80), (8, 80), (9, 90)), "I")
        probe = check.history.rows_response(((8, 80), (9, 90)), "I")
        with self.assertRaises(check.oracle.DifferentialMismatch):
            check.oracle.compare_query_responses(
                postgres,
                probe,
                table_select=False,
                oid_state={"PostgreSQL": None, "Linux probe": None},
                context="negative control: duplicate row multiplicity",
            )

    def test_reopen_boundaries_include_clean_and_dirty_observations(self) -> None:
        sessions = check.build_scenario(3)
        by_name = {session.name: session for session in sessions}
        for name in (
            "duplicate-delete-clean-reopen",
            "rollback-clean-reopen",
            "empty-clean-reopen",
            "reinsert-clean-reopen",
        ):
            self.assertTrue(by_name[name].read_only_reopen)
            self.assertFalse(by_name[name].dirty_data)
        for name in (
            "duplicate-delete-dirty-reopen",
            "rollback-dirty-reopen",
            "empty-dirty-reopen",
            "reinsert-dirty-reopen",
        ):
            self.assertTrue(by_name[name].read_only_reopen)
            self.assertTrue(by_name[name].dirty_data)

    def test_comparison_failure_annotation_retains_raw_reply_evidence(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-delete-evidence-test-") as temporary:
            evidence_dir = Path(temporary)
            evidence_path = evidence_dir / "seed-3-case.json"
            original = {
                "probe": {"validation_error": None, "raw_stdout_hex": "010203"},
                "statements": [
                    {
                        "postgres_raw_reply_hex": "040506",
                        "linux_probe_raw_reply_hex": "010203",
                    }
                ],
            }
            evidence_path.write_text(json.dumps(original), encoding="utf-8")
            evidence_path.chmod(0o600)

            check._mark_comparison_failure(evidence_dir, 3, "case", RuntimeError("wrong row count"))

            artifact = json.loads(evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(artifact["probe"]["raw_stdout_hex"], "010203")
            self.assertEqual(artifact["statements"][0]["postgres_raw_reply_hex"], "040506")
            self.assertEqual(artifact["statements"][0]["linux_probe_raw_reply_hex"], "010203")
            self.assertIn("wrong row count", artifact["probe"]["validation_error"])
            self.assertEqual(stat.S_IMODE(evidence_path.stat().st_mode), 0o600)

    def test_exact_repair_positive_control_accepts_the_complete_clean_baseline(self) -> None:
        clean_baseline = bytes(range(256)) * 256
        check.require_exact_repair_image(clean_baseline, clean_baseline, "positive repair control")

    def test_exact_repair_negative_control_rejects_a_one_byte_difference(self) -> None:
        clean_baseline = bytes(range(256)) * 256
        one_byte_drift = clean_baseline[:-1] + bytes((clean_baseline[-1] ^ 1,))
        with self.assertRaisesRegex(check.CheckError, "byte 65535"):
            check.require_exact_repair_image(clean_baseline, one_byte_drift, "negative repair control")

    def test_summary_values_are_derived_from_checked_responses(self) -> None:
        observations = {
            "delete-all-matching-duplicates": check.validate_expected_reply(
                check.history.command_response("DELETE 3", "T"),
                check.ExpectedReply("DELETE 3", "T"),
                "observed duplicate delete",
            ),
            "delete-no-matches": check.validate_expected_reply(
                check.history.command_response("DELETE 0", "I"),
                check.ExpectedReply("DELETE 0", "I"),
                "observed zero-match delete",
            ),
            "rollback-restored-select": check.validate_expected_reply(
                check.history.rows_response(((8, 80),), "I"),
                check.ExpectedReply("SELECT 1", "I", check.Counter({(8, 80): 1})),
                "observed rollback state",
            ),
            "after-delete-empty-select": check.validate_expected_reply(
                check.history.rows_response((), "I"),
                check.ExpectedReply("SELECT 0", "I", check.Counter()),
                "observed empty state",
            ),
            "after-reinsert-select": check.validate_expected_reply(
                check.history.rows_response(((8, 80),), "I"),
                check.ExpectedReply("SELECT 1", "I", check.Counter({(8, 80): 1})),
                "observed reinserted state",
            ),
        }

        summary = check.summarize_checked_observations(observations)

        self.assertEqual(summary["duplicate_delete_command"], "DELETE 3")
        self.assertEqual(summary["duplicate_delete_rows"], 3)
        self.assertEqual(summary["zero_match_delete_command"], "DELETE 0")
        self.assertEqual(summary["zero_match_delete_rows"], 0)
        self.assertEqual(summary["rollback_visible_rows"], 1)
        self.assertEqual(summary["empty_state_rows"], 0)
        self.assertEqual(summary["reinserted_rows"], 1)

    def test_live_callback_coverage_requires_all_seed_session_query_and_dirty_runs(self) -> None:
        scenario = check.build_scenario(check.SEEDS[0])
        report = {
            "seed": check.SEEDS[0],
            "session_names": [session.name for session in scenario],
            "session_count": len(scenario),
            "query_count": sum(len(session.statements) for session in scenario),
            "dirty_reopen_count": sum(session.dirty_data for session in scenario),
        }
        callback_reports = [dict(report, seed=seed) for seed in check.SEEDS]

        check._assert_callback_coverage(callback_reports, {"seeds": callback_reports})

        incomplete = [*callback_reports]
        incomplete[0] = dict(incomplete[0], session_names=incomplete[0]["session_names"][:-1])
        with self.assertRaisesRegex(check.CheckError, "intended sessions"):
            check._assert_callback_coverage(incomplete, {"seeds": incomplete})


if __name__ == "__main__":
    unittest.main()
