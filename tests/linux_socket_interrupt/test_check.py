"""Negative controls for the socket interruption acknowledgment boundary."""

from __future__ import annotations

import io
import json
import shutil
import signal
import socket
import stat
import subprocess
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock
import unittest

import check


class TimeoutChild:
    def __init__(self, *, reap_after_fallback: bool):
        self.pid = 12345
        self.returncode: int | None = None
        self.reap_after_fallback = reap_after_fallback
        self.communicate_calls = 0
        self.sent_signals: list[int] = []
        self.fallback_kill_calls = 0

    def poll(self) -> int | None:
        return self.returncode

    def send_signal(self, signal_number: int) -> None:
        self.sent_signals.append(signal_number)

    def kill(self) -> None:
        self.fallback_kill_calls += 1

    def communicate(self, timeout: int) -> tuple[bytes, bytes]:
        self.communicate_calls += 1
        if self.reap_after_fallback and self.fallback_kill_calls:
            self.returncode = -signal.SIGKILL
            return b"", b""
        raise subprocess.TimeoutExpired(
            ["mock-probe"], timeout, output=b"partial stdout", stderr=b"partial stderr"
        )


def scenario_with_child(child: TimeoutChild) -> tuple[check.Scenario, socket.socket]:
    scenario = check.Scenario(Path(check.__file__))
    peer, other_peer = socket.socketpair()
    scenario.sessions.append(
        check.ChildSession(
            label="mock-timeout",
            mode="reopen",
            root=scenario.root,
            peer=peer,
            child=child,
            request_bytes=bytearray(),
            response_bytes=bytearray(),
        )
    )
    return scenario, other_peer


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

    def test_killed_probe_must_have_empty_stdout_and_stderr(self) -> None:
        check.require_killed_probe(-signal.SIGKILL, b"", b"", "quiet child")
        for stdout, stderr in ((b"unexpected", b""), (b"", b"unexpected")):
            with self.subTest(stdout=stdout, stderr=stderr):
                with self.assertRaisesRegex(AssertionError, "wrote output"):
                    check.require_killed_probe(-signal.SIGKILL, stdout, stderr, "noisy child")

    def test_rejects_one_byte_repair_drift(self) -> None:
        expected = bytes(64)
        actual = bytearray(expected)
        actual[-1] = 1
        with self.assertRaisesRegex(AssertionError, "byte 63"):
            check.require_data_matches("repair image", bytes(actual), expected)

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

    def test_cleanup_timeout_uses_fallback_kill_and_is_recorded(self) -> None:
        child = TimeoutChild(reap_after_fallback=True)
        scenario, other_peer = scenario_with_child(child)
        try:
            artifacts = scenario.preserve_failure(AssertionError("original check failure"))
            self.assertEqual(child.communicate_calls, 2)
            self.assertEqual(child.fallback_kill_calls, 1)
            self.assertEqual(scenario.sessions[0].returncode, -signal.SIGKILL)
            self.assertTrue(
                any(item["stage"] == "initial_wait_timeout" for item in scenario.cleanup_failures)
            )
            manifest = json.loads((artifacts / "scenario.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["failure"]["message"], "original check failure")
            self.assertTrue(manifest["sessions"][0]["reaped"])
            self.assertTrue(manifest["cleanup_failures"])
        finally:
            other_peer.close()
            shutil.rmtree(scenario.workspace, ignore_errors=True)

    def test_unreaped_timeout_and_artifact_write_failures_preserve_original(self) -> None:
        child = TimeoutChild(reap_after_fallback=False)
        scenario, other_peer = scenario_with_child(child)
        original = AssertionError("original check failure")
        diagnostics = io.StringIO()
        try:
            with mock.patch.object(
                check, "write_private", side_effect=OSError("artifact disk full")
            ):
                with redirect_stderr(diagnostics):
                    scenario.report_failure(original)
            self.assertEqual(child.communicate_calls, 2)
            self.assertEqual(child.fallback_kill_calls, 1)
            self.assertIsNone(scenario.sessions[0].returncode)
            self.assertTrue(
                any(item["stage"] == "unreaped_child" for item in scenario.cleanup_failures)
            )
            self.assertTrue(scenario.artifact_failures)
            self.assertTrue(scenario.workspace.is_dir())
            self.assertIn(str(scenario.workspace), diagnostics.getvalue())
            self.assertIn("original check failure", diagnostics.getvalue())
            self.assertIn("artifact disk full", diagnostics.getvalue())
        finally:
            other_peer.close()
            shutil.rmtree(scenario.workspace, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
