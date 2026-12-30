"""Negative controls for the socket interruption acknowledgment boundary."""

from __future__ import annotations

import signal
import shutil
import stat
from pathlib import Path
import unittest

import check


class ReplyBoundaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.commit = check.socket_helpers.command_response(b"COMMIT", b"I")

    def test_accepts_exact_complete_commit_and_idle_status(self) -> None:
        check.require_exact_frames("commit", self.commit, self.commit)

    def test_rejects_partial_commit_without_ready(self) -> None:
        partial = self.commit[:1]
        with self.assertRaisesRegex(AssertionError, "expected"):
            check.require_exact_frames("partial commit", partial, self.commit)

    def test_rejects_wrong_ack_command(self) -> None:
        staged_update = check.socket_helpers.command_response(b"UPDATE 1", b"T")
        with self.assertRaisesRegex(AssertionError, "expected"):
            check.require_exact_frames("UPDATE is not COMMIT", staged_update, self.commit)

    def test_rejects_commit_with_transaction_ready_status(self) -> None:
        wrong_status = check.socket_helpers.command_response(b"COMMIT", b"T")
        with self.assertRaisesRegex(AssertionError, "expected"):
            check.require_exact_frames("wrong ReadyForQuery", wrong_status, self.commit)

    def test_accepts_only_direct_sigkill_exit_status(self) -> None:
        check.require_direct_sigkill(-signal.SIGKILL)
        with self.assertRaisesRegex(AssertionError, "expected -9"):
            check.require_direct_sigkill(0)
        with self.assertRaisesRegex(AssertionError, "expected -9"):
            check.require_direct_sigkill(-signal.SIGTERM)

    def test_failure_artifacts_are_private(self) -> None:
        scenario = check.Scenario(Path(check.__file__))
        try:
            artifacts = scenario.preserve_failure(AssertionError("controlled failure"))
            self.assertEqual(stat.S_IMODE(artifacts.stat().st_mode), 0o700)
            for path in (artifacts / "scenario.json", artifacts / "failure.txt"):
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            manifest = (artifacts / "scenario.json").read_text(encoding="utf-8")
            self.assertIn("controlled failure", manifest)
            self.assertNotIn("environ", manifest)
        finally:
            shutil.rmtree(scenario.workspace, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
