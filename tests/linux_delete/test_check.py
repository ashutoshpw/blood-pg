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


if __name__ == "__main__":
    unittest.main()
