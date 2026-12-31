from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import check


PG_BIN_TEXT = os.environ.get("PG_BIN")


@unittest.skipUnless(PG_BIN_TEXT, "set PG_BIN to run private PostgreSQL lifecycle controls")
class PrivateServerLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        assert PG_BIN_TEXT is not None
        self.pg_bin = Path(PG_BIN_TEXT).expanduser().resolve()
        self.evidence_dir = Path(tempfile.mkdtemp(prefix="bloodpg-ms-lifecycle-"))
        self.evidence_dir.chmod(0o700)
        self.processes: list[subprocess.Popen[bytes]] = []
        check.write_json(
            self.evidence_dir / "manifest.json",
            {
                "format_version": 1,
                "oracle": "PostgreSQL 18.6",
                "scope": "private PostgreSQL lifecycle regression only",
                "startup_backend_key_data": "discarded by Session",
            },
        )

    def track_started_processes(self) -> Any:
        real_start = check.start_postgres

        def capture(*args: Any, **kwargs: Any) -> tuple[subprocess.Popen[bytes], Any]:
            process, log_handle = real_start(*args, **kwargs)
            self.processes.append(process)
            return process, log_handle

        return mock.patch.object(check, "start_postgres", side_effect=capture)

    def reap_test_processes(self) -> None:
        for process in self.processes:
            if process.poll() is not None:
                continue
            try:
                process.send_signal(signal.SIGINT)
                process.wait(timeout=2.0)
                continue
            except subprocess.TimeoutExpired:
                pass
            except OSError:
                pass
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                process.kill()
            process.wait(timeout=5.0)

    def tearDown(self) -> None:
        cleanup_errors: list[str] = []
        try:
            self.reap_test_processes()
        except Exception as error:
            cleanup_errors.append(f"could not reap test process: {type(error).__name__}: {error}")

        data_dir = self.evidence_dir / "data"
        if (data_dir / "PG_VERSION").is_file():
            try:
                environment = check.clean_environment()
                pg_ctl = self.pg_bin / "pg_ctl"
                if check.pg_ctl_server_running(pg_ctl, data_dir, environment):
                    check.run_tool(
                        [
                            str(pg_ctl),
                            "--pgdata",
                            str(data_dir),
                            "--mode=immediate",
                            "--wait",
                            "stop",
                        ],
                        environment,
                        timeout=10,
                    )
                if check.pg_ctl_server_running(pg_ctl, data_dir, environment):
                    cleanup_errors.append("private PostgreSQL remained live after test cleanup")
                if (data_dir / "postmaster.pid").exists():
                    cleanup_errors.append("private postmaster.pid remained after test cleanup")
            except Exception as error:
                cleanup_errors.append(f"private test cluster cleanup failed: {type(error).__name__}: {error}")

        if cleanup_errors:
            self.fail("; ".join(cleanup_errors))

    def assert_private_shutdown(self) -> list[dict[str, Any]]:
        self.assertTrue(self.processes, "run_live did not return its owned process handle to the test")
        for process in self.processes:
            self.assertIsNotNone(process.poll(), f"owned PostgreSQL process {process.pid} is still running")

        environment = check.clean_environment()
        data_dir = self.evidence_dir / "data"
        self.assertFalse(check.pg_ctl_server_running(self.pg_bin / "pg_ctl", data_dir, environment))
        self.assertFalse((data_dir / "postmaster.pid").exists())

        trace_path = self.evidence_dir / "trace.jsonl"
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
        stopped = [event for event in events if event["event"] == "server_stopped_verified"]
        self.assertEqual(len(stopped), 1)
        self.assertTrue(stopped[0]["details"]["postmaster_pid_file_absent"])
        self.assertTrue(events[-1]["event"] == "cleanup_complete")
        self.assertEqual(events[-1]["details"]["cleanup_errors"], 0)
        self.assertNotIn("BackendKeyData", trace_path.read_text(encoding="utf-8"))
        return events

    def write_delayed_postgres_wrapper(self) -> Path:
        wrapper = self.evidence_dir / "delayed-postgres"
        actual_postgres = self.pg_bin / "postgres"
        wrapper.write_text(
            f"#!{sys.executable}\n"
            "import os\n"
            "import sys\n"
            "import time\n"
            "time.sleep(6.0)\n"
            f"postgres = {str(actual_postgres)!r}\n"
            "os.execv(postgres, [postgres, *sys.argv[1:]])\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o700)
        return wrapper

    def test_timeout_before_readiness_reaps_delayed_launcher(self) -> None:
        real_validate = check.validate_pg_bin
        wrapper = self.write_delayed_postgres_wrapper()

        def use_delayed_postgres(pg_bin: Path, environment: dict[str, str]) -> dict[str, Path]:
            tools = real_validate(pg_bin, environment)
            tools["postgres"] = wrapper
            return tools

        failure: Exception | None = None
        with (
            self.track_started_processes(),
            mock.patch.object(check, "validate_pg_bin", side_effect=use_delayed_postgres),
            mock.patch.object(check, "SERVER_STARTUP_TIMEOUT_SECONDS", 0.5),
        ):
            try:
                check.run_live(self.pg_bin, self.evidence_dir)
            except Exception as error:
                failure = error
                check.write_failure(self.evidence_dir, error)

        self.assertIsNotNone(failure, "delayed PostgreSQL launcher unexpectedly became ready")
        self.assertIn("did not become ready", str(failure))
        self.assertFalse((self.evidence_dir / "summary.json").exists())
        events = self.assert_private_shutdown()
        self.assertEqual(events[0]["event"], "server_process_spawned")
        print(f"delayed launcher cleanup evidence: {self.evidence_dir}", flush=True)

    def test_lost_readiness_confirmation_after_real_start_is_stopped(self) -> None:
        real_wait = check.wait_for_postgres_ready

        def lose_readiness(*args: Any, **kwargs: Any) -> check.Session:
            session = real_wait(*args, **kwargs)
            session.close()
            raise check.HarnessError("injected lost readiness confirmation after real startup")

        failure: Exception | None = None
        with self.track_started_processes(), mock.patch.object(
            check, "wait_for_postgres_ready", side_effect=lose_readiness
        ):
            try:
                check.run_live(self.pg_bin, self.evidence_dir)
            except Exception as error:
                failure = error
                check.write_failure(self.evidence_dir, error)

        self.assertIsNotNone(failure, "lost readiness confirmation unexpectedly returned success")
        self.assertIn("injected lost readiness confirmation", str(failure))
        self.assertFalse((self.evidence_dir / "summary.json").exists())
        self.assert_private_shutdown()
        print(f"lost readiness cleanup evidence: {self.evidence_dir}", flush=True)

    def test_success_summary_is_written_after_verified_shutdown(self) -> None:
        real_stop = check.stop_owned_postgres
        summary_path = self.evidence_dir / "summary.json"
        summary_seen_after_shutdown: list[bool] = []

        def observe_shutdown(*args: Any, **kwargs: Any) -> None:
            real_stop(*args, **kwargs)
            summary_seen_after_shutdown.append(summary_path.exists())

        with self.track_started_processes(), mock.patch.object(
            check, "stop_owned_postgres", side_effect=observe_shutdown
        ):
            report = check.run_live(self.pg_bin, self.evidence_dir)

        self.assertEqual(summary_seen_after_shutdown, [False])
        self.assertTrue(summary_path.is_file())
        self.assertEqual(json.loads(summary_path.read_text(encoding="utf-8")), report)
        self.assert_private_shutdown()
        print(f"verified summary evidence: {self.evidence_dir}", flush=True)


if __name__ == "__main__":
    unittest.main()
