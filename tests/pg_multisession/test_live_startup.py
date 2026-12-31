from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import check


PG_BIN_TEXT = os.environ.get("PG_BIN")


@unittest.skipUnless(PG_BIN_TEXT, "set PG_BIN to run private PostgreSQL startup cleanup controls")
class PrivateStartupCleanupTests(unittest.TestCase):
    def setUp(self) -> None:
        assert PG_BIN_TEXT is not None
        self.pg_bin = Path(PG_BIN_TEXT).expanduser().resolve()
        self.evidence_dir = Path(tempfile.mkdtemp(prefix="bloodpg-ms-startup-cleanup-"))
        self.evidence_dir.chmod(0o700)
        check.write_json(
            self.evidence_dir / "manifest.json",
            {
                "format_version": 1,
                "oracle": "PostgreSQL 18.6",
                "scope": "private startup cleanup regression only",
                "startup_backend_key_data": "discarded by Session",
            },
        )

    def run_with_controlled_start(self, wrapper: Any, expected_message: str) -> list[dict[str, Any]]:
        failure: Exception | None = None
        try:
            with mock.patch.object(check, "run_tool", side_effect=wrapper):
                check.run_live(self.pg_bin, self.evidence_dir)
        except Exception as error:
            failure = error
            check.write_failure(self.evidence_dir, error)
        self.assertIsNotNone(failure, "controlled pg_ctl start outcome unexpectedly returned success")
        self.assertIn(expected_message, str(failure))
        self.assertFalse((self.evidence_dir / "summary.json").exists())

        environment = check.clean_environment()
        pg_ctl = self.pg_bin / "pg_ctl"
        data_dir = self.evidence_dir / "data"
        self.assertFalse(check.pg_ctl_server_running(pg_ctl, data_dir, environment))
        self.assertFalse((data_dir / "postmaster.pid").exists())
        trace_path = self.evidence_dir / "trace.jsonl"
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
        stopped = [event for event in events if event["event"] == "server_stopped_verified"]
        self.assertEqual(len(stopped), 1)
        self.assertTrue(stopped[0]["details"]["postmaster_pid_file_absent"])
        self.assertTrue(events[-1]["event"] == "cleanup_complete")
        print(f"private startup cleanup evidence: {self.evidence_dir}", flush=True)
        return events

    def test_lost_pg_ctl_success_result_stops_the_started_cluster(self) -> None:
        real_run_tool = check.run_tool

        def lose_result(command: list[str], environment: dict[str, str], timeout: int) -> str:
            output = real_run_tool(command, environment, timeout)
            if Path(command[0]).name == "pg_ctl" and command[-1] == "start":
                raise check.HarnessError("injected lost pg_ctl startup result after real start")
            return output

        events = self.run_with_controlled_start(lose_result, "injected lost pg_ctl startup result")
        verified = next(event for event in events if event["event"] == "server_stopped_verified")
        self.assertFalse(verified["details"]["startup_result_received"])

    def test_late_start_after_timeout_is_stopped(self) -> None:
        real_run_tool = check.run_tool
        late_start_thread: threading.Thread | None = None
        late_start_done = threading.Event()
        late_start_outcome: list[str] = []

        def timeout_before_late_launch(command: list[str], environment: dict[str, str], timeout: int) -> str:
            nonlocal late_start_thread
            if Path(command[0]).name == "pg_ctl" and command[-1] == "start":
                def launch_owned_pg_ctl() -> None:
                    time.sleep(0.35)
                    try:
                        real_run_tool(command, environment, timeout)
                        late_start_outcome.append("pg_ctl start returned")
                    except Exception as error:
                        late_start_outcome.append(f"pg_ctl start error: {type(error).__name__}: {error}")
                    finally:
                        late_start_done.set()

                late_start_thread = threading.Thread(target=launch_owned_pg_ctl, name="late-private-pg-start")
                late_start_thread.start()
                raise check.HarnessError("injected pg_ctl startup timeout before late launch")
            return real_run_tool(command, environment, timeout)

        events = self.run_with_controlled_start(timeout_before_late_launch, "injected pg_ctl startup timeout")
        self.assertIsNotNone(late_start_thread)
        late_start_thread.join(timeout=10.0)
        self.assertFalse(late_start_thread.is_alive(), "late pg_ctl start thread did not finish")
        self.assertTrue(late_start_done.is_set())
        self.assertTrue(late_start_outcome)
        verified = next(event for event in events if event["event"] == "server_stopped_verified")
        self.assertFalse(verified["details"]["startup_result_received"])

    def test_success_summary_is_written_after_verified_shutdown(self) -> None:
        real_reconcile = check.reconcile_private_cluster
        summary_path = self.evidence_dir / "summary.json"
        summary_seen_during_shutdown: list[bool] = []

        def observe_shutdown(*args: Any, **kwargs: Any) -> None:
            real_reconcile(*args, **kwargs)
            summary_seen_during_shutdown.append(summary_path.exists())

        with mock.patch.object(check, "reconcile_private_cluster", side_effect=observe_shutdown):
            report = check.run_live(self.pg_bin, self.evidence_dir)

        self.assertEqual(summary_seen_during_shutdown, [False])
        self.assertTrue(summary_path.is_file())
        self.assertEqual(json.loads(summary_path.read_text(encoding="utf-8")), report)
        data_dir = self.evidence_dir / "data"
        self.assertFalse(
            check.pg_ctl_server_running(self.pg_bin / "pg_ctl", data_dir, check.clean_environment())
        )
        self.assertFalse((data_dir / "postmaster.pid").exists())
        print(f"verified summary evidence: {self.evidence_dir}", flush=True)


if __name__ == "__main__":
    unittest.main()
