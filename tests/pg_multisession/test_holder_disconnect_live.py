from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any

import check


PG_BIN_TEXT = os.environ.get("PG_BIN")
DISCONNECT_METHODS = ("terminate", "socket-close")
EXPECTED_PRECOMMIT_ROWS = [["1", "10"], ["2", "200"]]
EXPECTED_FINAL_ROWS = [["1", "20"], ["2", "200"]]


@unittest.skipUnless(PG_BIN_TEXT, "set PG_BIN to run private PostgreSQL holder-disconnect references")
class PrivateHolderDisconnectReferenceTests(unittest.TestCase):
    def run_disconnect_mode(self, method: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        assert PG_BIN_TEXT is not None
        pg_bin = Path(PG_BIN_TEXT).expanduser().resolve()
        evidence_dir = Path(tempfile.mkdtemp(prefix=f"bloodpg-ms-disconnect-{method}-"))
        evidence_dir.chmod(0o700)
        check.write_json(
            evidence_dir / "manifest.json",
            {
                "format_version": 1,
                "oracle": "PostgreSQL 18.6",
                "source_license": "PostgreSQL License",
                "scope": "private PostgreSQL holder-disconnect reference only; no BloodPG behavior claim",
                "disconnect_method": method,
                "startup_backend_key_data": "discarded by Session",
            },
        )

        try:
            report = check.run_live(
                pg_bin,
                evidence_dir,
                schedule_set="holder-disconnect",
                holder_disconnect=method,
            )
        except BaseException as error:
            check.write_failure(evidence_dir, error)
            print(f"private holder-disconnect failure evidence: {evidence_dir}", flush=True)
            raise

        summary_path = evidence_dir / "summary.json"
        self.assertTrue(summary_path.is_file())
        self.assertEqual(json.loads(summary_path.read_text(encoding="utf-8")), report)
        trace_path = evidence_dir / "trace.jsonl"
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
        return report, events

    def assert_disconnect_trace(self, method: str, report: dict[str, Any], events: list[dict[str, Any]]) -> None:
        self.assertEqual(report["reference_mode"], "holder-disconnect-only")
        self.assertEqual(report["holder_disconnect_case_count"], 1)
        self.assertEqual(report["holder_disconnect_method"], method)
        case = report["holder_disconnect"]
        self.assertEqual(case["method"], method)
        self.assertEqual(case["holder_last_ready_status_before_disconnect"], "T")
        self.assertIsNone(case["holder_ready_for_query_after_disconnect"])
        self.assertEqual(case["wait_samples_before_disconnect"], 2)
        self.assertEqual(case["waiter_update"], {"command": "UPDATE 1", "ready_status": "T"})
        self.assertEqual(case["waiter_commit"], {"command": "COMMIT", "ready_status": "I"})
        self.assertEqual(case["precommit_rows"], EXPECTED_PRECOMMIT_ROWS)
        self.assertEqual(case["final_rows"], EXPECTED_FINAL_ROWS)

        blocker_events = [event for event in events if event["event"] == "blocker_verified"]
        self.assertEqual(len(blocker_events), 2)
        holder_pid = case["holder_pid"]
        waiter_pid = case["waiter_pid"]
        expected_sql = f"UPDATE {check.TABLE} SET value = 20 WHERE id = 1 AND value = 10"
        self.assertEqual(
            [event["details"]["sample_name"] for event in blocker_events],
            ["before_disconnect_1", "negative_control_holder_still_connected"],
        )
        for event in blocker_events:
            self.assertEqual(event["details"]["holder_pid"], holder_pid)
            self.assertEqual(event["details"]["waiter_pid"], waiter_pid)
            self.assertEqual(event["details"]["blockers"], [holder_pid])
            self.assertEqual(event["details"]["query"], expected_sql)
            self.assertEqual(event["response"]["rows"], [[
                str(waiter_pid),
                "active",
                "Lock",
                event["details"]["wait_event"],
                expected_sql,
                f"{{{holder_pid}}}",
            ]])
            self.assertTrue(event["response"]["raw_backend_frames"])
            self.assertEqual(event["response"]["protocol"]["ready_status"], "I")

        intents = [event for event in events if event["event"] == "holder_disconnect_intent"]
        completions = [event for event in events if event["event"] == "holder_disconnect_complete"]
        failures = [event for event in events if event["event"] == "holder_disconnect_failed"]
        self.assertEqual(len(intents), 1)
        self.assertEqual(len(completions), 1)
        self.assertEqual(failures, [])
        intent = intents[0]
        complete = completions[0]
        self.assertLess(blocker_events[-1]["sequence"], intent["sequence"])
        self.assertLess(intent["sequence"], complete["sequence"])
        self.assertEqual(intent["details"]["method"], method)
        self.assertEqual(intent["details"]["last_ready_status"], "T")
        self.assertEqual(complete["details"]["method"], method)
        self.assertTrue(complete["details"]["local_socket_closed"])
        self.assertEqual(complete["details"]["terminate_frame_sent"], method == "terminate")
        self.assertEqual(
            complete["details"]["terminate_frame_hex"],
            check.TERMINATE_FRAME.hex() if method == "terminate" else None,
        )

        waiter_results = [
            event
            for event in events
            if event["event"] == "query_result"
            and event.get("session") == "B"
            and event.get("sql") == expected_sql
        ]
        self.assertEqual(len(waiter_results), 1)
        waiter_result = waiter_results[0]
        self.assertGreater(intent["sequence"], blocker_events[-1]["sequence"])
        self.assertGreater(waiter_result["sequence"], intent["sequence"])
        self.assertEqual(waiter_result["response"]["command"], "UPDATE 1")
        self.assertEqual(waiter_result["response"]["protocol"]["ready_status"], "T")
        self.assertTrue(waiter_result["response"]["raw_backend_frames"])

        absent_events = [event for event in events if event["event"] == "holder_backend_absent"]
        self.assertEqual(len(absent_events), 1)
        absent = absent_events[0]
        self.assertGreater(absent["sequence"], intent["sequence"])
        self.assertEqual(absent["details"]["disconnected_holder_pid"], holder_pid)
        self.assertEqual(absent["response"]["rows"], [])
        self.assertEqual(absent["response"]["protocol"]["ready_status"], "I")
        self.assertTrue(absent["response"]["raw_backend_frames"])

        precommit_events = [
            event for event in events if event["event"] == "holder_disconnect_precommit_baseline_verified"
        ]
        final_events = [event for event in events if event["event"] == "holder_disconnect_final_rows_verified"]
        self.assertEqual(len(precommit_events), 1)
        self.assertEqual(len(final_events), 1)
        self.assertGreater(precommit_events[0]["sequence"], waiter_result["sequence"])
        self.assertEqual(precommit_events[0]["details"]["rows"], EXPECTED_PRECOMMIT_ROWS)
        self.assertTrue(precommit_events[0]["response"]["raw_backend_frames"])
        self.assertEqual(final_events[0]["details"]["rows"], EXPECTED_FINAL_ROWS)
        self.assertTrue(final_events[0]["response"]["raw_backend_frames"])

        commits = [
            event
            for event in events
            if event["event"] == "query_result"
            and event.get("session") == "B"
            and event.get("sql") == "COMMIT"
        ]
        self.assertEqual(len(commits), 1)
        self.assertEqual(commits[0]["response"]["protocol"]["ready_status"], "I")
        self.assertGreater(final_events[0]["sequence"], commits[0]["sequence"])

        stopped = [event for event in events if event["event"] == "server_stopped_verified"]
        cleanup = [event for event in events if event["event"] == "cleanup_complete"]
        self.assertEqual(len(stopped), 1)
        self.assertTrue(stopped[0]["details"]["postmaster_pid_file_absent"])
        self.assertEqual(len(cleanup), 1)
        self.assertEqual(cleanup[0]["details"]["cleanup_errors"], 0)
        self.assertEqual(events[-1]["event"], "cleanup_complete")

    def test_holder_disconnect_rolls_back_for_terminate_and_socket_close(self) -> None:
        assert PG_BIN_TEXT is not None
        for method in DISCONNECT_METHODS:
            with self.subTest(method=method):
                report, events = self.run_disconnect_mode(method)
                self.assert_disconnect_trace(method, report, events)
                print(
                    f"private holder-disconnect reference method={method}: "
                    f"holder_pid={report['holder_disconnect']['holder_pid']} "
                    f"waiter_pid={report['holder_disconnect']['waiter_pid']} "
                    f"final_rows={report['holder_disconnect']['final_rows']} "
                    f"trace={report['trace']}",
                    flush=True,
                )


if __name__ == "__main__":
    unittest.main()
