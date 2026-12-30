"""Bounded controls for the merged Linux history interruption controller."""

from __future__ import annotations

import os
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import stat
import sys
import tempfile
import unittest

TEST_DIR = Path(__file__).resolve().parent


def load_local_module(name: str, filename: str) -> object:
    spec = spec_from_file_location(name, TEST_DIR / filename)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {filename}")
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


staged_history_build = load_local_module("_bloodpg_history_interrupt_build_tests", "build.py")
check = load_local_module("_bloodpg_history_interrupt_check_tests", "check.py")
from history_schedule import (
    HISTORY,
    SEEDS,
    combined_statements,
    final_commit_query,
    publication_query_indices,
    query_stream_bytes,
    target_publication_query,
)


class HistoryScheduleTests(unittest.TestCase):
    def test_seed_histories_form_one_fresh_session_and_keep_idle_selects(self) -> None:
        statements = combined_statements()
        self.assertEqual(SEEDS, (3, 13, 29))
        self.assertEqual(sum(item.action == "create" for item in statements), 1)
        self.assertEqual(sum(item.action == "select-idle" for item in statements), 6)
        self.assertLessEqual(query_stream_bytes(statements), HISTORY.MAX_QUERY_STREAM_BYTES)
        self.assertEqual(publication_query_indices(statements)[:4], (1, 8, 24, 36))
        target = target_publication_query(statements)
        self.assertEqual(target, 36)
        self.assertEqual(statements[target - 1].action, "commit")
        self.assertIn("second-commit-inserts-commit", statements[target - 1].label)
        self.assertEqual(final_commit_query(statements), 99)
        self.assertEqual(statements[-1].action, "commit")

    def test_undelivered_commit_is_not_acknowledged(self) -> None:
        self.assertFalse(check._acknowledged_final_commit("after_marker_sync", 35, 99))
        self.assertFalse(check._acknowledged_final_commit("after_marker_write", 35, 99))
        self.assertTrue(check._acknowledged_final_commit("after_reply", 99, 99))
        with self.assertRaises(check.CheckError):
            check._acknowledged_final_commit("after_reply", 98, 99)

    def test_incomplete_or_extra_response_prefix_is_rejected(self) -> None:
        response = HISTORY.command_response("CREATE TABLE", "I")
        self.assertEqual(check.check_linux.split_at_ready(response, 1, "positive prefix"), (response,))
        with self.assertRaises(check.check_linux.CheckError):
            check.check_linux.split_at_ready(response[:-1], 1, "truncated prefix")
        with self.assertRaises(check.check_linux.CheckError):
            check.check_linux.split_at_ready(response + response, 1, "extra prefix")

    def test_full_state_select_rejects_a_partial_candidate(self) -> None:
        expected = {41: 410, 42: 420}
        partial_response = HISTORY.expected_rows_response({41: 410}, "I")
        with self.assertRaises(HISTORY.CheckError):
            HISTORY.expect_select(partial_response, expected, "I", "negative partial recovery")


class StagedInstrumentationTests(unittest.TestCase):
    def test_exact_hook_retarget_counts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-history-hook-test-") as temporary:
            stage = Path(temporary)
            publication = stage / "src/storage/linux_publish.blood"
            reply = stage / "tests/int4/linux.blood"
            publication.parent.mkdir(parents=True)
            reply.parent.mkdir(parents=True)
            publication.write_text("\n".join(["publication_number == 3"] * 12), encoding="utf-8")
            reply.write_text("\n".join(["reply_count == 7"] * 2), encoding="utf-8")

            staged_history_build.retarget_instrumentation(stage, 4, 99)

            self.assertEqual(publication.read_text(encoding="utf-8").count("publication_number == 4"), 12)
            self.assertEqual(reply.read_text(encoding="utf-8").count("reply_count == 99"), 2)

    def test_source_anchor_drift_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-history-hook-drift-") as temporary:
            stage = Path(temporary)
            publication = stage / "src/storage/linux_publish.blood"
            reply = stage / "tests/int4/linux.blood"
            publication.parent.mkdir(parents=True)
            reply.parent.mkdir(parents=True)
            publication.write_text("\n".join(["publication_number == 3"] * 11), encoding="utf-8")
            reply.write_text("\n".join(["reply_count == 7"] * 2), encoding="utf-8")

            with self.assertRaises(staged_history_build.BuildError):
                staged_history_build.retarget_instrumentation(stage, 4, 99)


class FailureArtifactTests(unittest.TestCase):
    def test_failure_artifacts_use_private_unique_child_and_keep_parent_mode(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-history-artifact-control-") as temporary:
            parent = Path(temporary) / "failures"
            parent.mkdir(mode=0o750)
            parent.chmod(0o750)
            parent_mode = stat.S_IMODE(parent.stat().st_mode)
            scenario = Path(temporary) / "scenario"
            scenario.mkdir(mode=0o700)
            trace = check.supervision.ScenarioTrace(
                kind="linux_history_interrupt",
                event="unit-artifact",
                root=Path(temporary) / "missing-root",
                scenario_dir=scenario,
                mount={},
            )
            prior = os.environ.get(check.FAILURE_ENVIRONMENT)
            try:
                os.environ[check.FAILURE_ENVIRONMENT] = str(parent)
                artifact = check.preserve_failure(
                    trace,
                    check.CheckError("artifact permission sentinel"),
                    combined_statements(),
                )
            finally:
                if prior is None:
                    os.environ.pop(check.FAILURE_ENVIRONMENT, None)
                else:
                    os.environ[check.FAILURE_ENVIRONMENT] = prior

            self.assertEqual(stat.S_IMODE(parent.stat().st_mode), parent_mode)
            self.assertEqual(stat.S_IMODE(artifact.parent.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE((artifact / "history-schedule.json").stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE((artifact / "history-evidence.json").stat().st_mode), 0o600)
            self.assertEqual((artifact / "failure.txt").read_text(encoding="utf-8"), "CheckError: artifact permission sentinel\n")


if __name__ == "__main__":
    unittest.main()
