from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any

import check


PG_BIN_TEXT = os.environ.get("PG_BIN")


@unittest.skipUnless(PG_BIN_TEXT, "set PG_BIN to run the private PostgreSQL deadlock reference")
class PrivateDeadlockReferenceTests(unittest.TestCase):
    def test_real_two_row_deadlock_failed_block_and_recovery(self) -> None:
        assert PG_BIN_TEXT is not None
        pg_bin = Path(PG_BIN_TEXT).expanduser().resolve()
        evidence_dir = Path(tempfile.mkdtemp(prefix="bloodpg-ms-deadlock-"))
        evidence_dir.chmod(0o700)
        check.write_json(
            evidence_dir / "manifest.json",
            {
                "format_version": 1,
                "oracle": "PostgreSQL 18.6",
                "source_license": "PostgreSQL License",
                "scope": "separate two-row deadlock reference only; no BloodPG behavior claim",
                "startup_backend_key_data": "discarded by Session",
            },
        )

        try:
            report = check.run_live(pg_bin, evidence_dir, schedule_set="deadlock")
        except BaseException as error:
            check.write_failure(evidence_dir, error)
            print(f"private deadlock failure evidence: {evidence_dir}", flush=True)
            raise

        self.assertEqual(report["reference_mode"], "deadlock-only")
        self.assertEqual(report["deadlock_case_count"], 1)
        deadlock: dict[str, Any] = report["deadlock"]
        self.assertIn(deadlock["victim"], {"A", "B"})
        self.assertNotEqual(deadlock["victim"], deadlock["survivor"])
        self.assertEqual(deadlock["deadlock_error_fields"]["sqlstate"], "40P01")
        self.assertEqual(deadlock["deadlock_error_fields"]["message"], "deadlock detected")
        self.assertEqual(deadlock["failed_block_error_fields"]["sqlstate"], "25P02")
        self.assertEqual(deadlock["recovered_rows_before_survivor_commit"], [["10"]])
        self.assertEqual(
            deadlock["final_rows"],
            [["1", "222"], ["2", "201"]]
            if deadlock["victim"] == "A"
            else [["1", "11"], ["2", "111"]],
        )
        self.assertTrue(deadlock["deadlock_raw_backend_frames"])
        self.assertTrue(deadlock["failed_block_raw_backend_frames"])

        trace_path = evidence_dir / "trace.jsonl"
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
        cycle_events = [event for event in events if event["event"] == "deadlock_cycle_verified"]
        outcome_events = [event for event in events if event["event"] == "deadlock_outcome_verified"]
        self.assertEqual(len(cycle_events), 1)
        self.assertEqual(len(outcome_events), 1)
        cycle = cycle_events[0]["details"]
        self.assertEqual(cycle["a"]["blockers"], [report["sessions"]["b_pid"]])
        self.assertEqual(cycle["b"]["blockers"], [report["sessions"]["a_pid"]])
        self.assertEqual(cycle["a"]["query"], check.DEADLOCK_SQL_A)
        self.assertEqual(cycle["b"]["query"], check.DEADLOCK_SQL_B)
        self.assertEqual(outcome_events[0]["details"]["victim"], deadlock["victim"])
        self.assertEqual(outcome_events[0]["details"]["final_rows"], deadlock["final_rows"])
        self.assertEqual(events[-1]["event"], "cleanup_complete")
        self.assertEqual(events[-1]["details"]["cleanup_errors"], 0)

        environment = check.clean_environment()
        data_dir = evidence_dir / "data"
        self.assertFalse(check.pg_ctl_server_running(pg_bin / "pg_ctl", data_dir, environment))
        self.assertFalse((data_dir / "postmaster.pid").exists())
        print(
            "private deadlock reference evidence: "
            f"{evidence_dir}; diagnostic fields="
            f"{','.join(sorted(deadlock['deadlock_error_fields']))}",
            flush=True,
        )


if __name__ == "__main__":
    unittest.main()
