"""Offline process and evidence controls for ``deadlock_process``.

These tests inject a synthetic comparator and scripted candidate process.
They cover wrapper mechanics only and make no live BloodPG comparison claim.
"""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

import deadlock_candidate
import deadlock_process
import deadlock_reference
import test_deadlock_reference as reference_fixtures


class DeadlockProcessTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-deadlock-process-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.trace = reference_fixtures._write_trace(
            self.base / "reference-trace.jsonl",
            deepcopy(reference_fixtures._synthetic_trace("A")),
        )
        self.certified_end = 12_472

    def _script(self, body: str, name: str = "server") -> Path:
        path = self.base / name
        path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
        path.chmod(0o700)
        return path

    def _server(
        self,
        *,
        marker_end: int | None = None,
        recovered_end: int | None = None,
        reopen_exit: int = 0,
        mutate_second_reopen: bool = False,
        candidate_exit: int = 0,
        start_descendant: bool = False,
        launch_marker: Path | None = None,
    ) -> Path:
        marker_end = self.certified_end if marker_end is None else marker_end
        recovered_end = self.certified_end if recovered_end is None else recovered_end
        descendant_code = (
            "import subprocess\n"
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            if start_descendant
            else ""
        )
        launch_code = (
            f"Path({str(launch_marker)!r}).touch()\n" if launch_marker is not None else ""
        )
        body = f"""
import os
from pathlib import Path
import sys

mode = sys.argv[1]
if mode == "deadlock":
    if len(sys.argv) != 6:
        raise SystemExit("deadlock command argument count differs")
    fd_a, fd_b, fd_event = (int(value) for value in sys.argv[2:5])
    if len({{fd_a, fd_b, fd_event}}) != 3:
        raise SystemExit("deadlock descriptors are not distinct")
    root = Path(sys.argv[5])
    {launch_code}
    database = root / "database"
    database.mkdir()
    for name in ("lock", "control", "wal", "data"):
        (database / name).write_bytes(("fixture-" + name).encode("ascii"))
    for descriptor in (fd_a, fd_b, fd_event):
        os.close(descriptor)
    {descendant_code}
    print("MSL_CERTIFIED_END={marker_end}", flush=True)
    raise SystemExit({candidate_exit})
if mode == "reopen-deadlock":
    if len(sys.argv) != 4:
        raise SystemExit("reopen-deadlock command argument count differs")
    root = Path(sys.argv[2])
    calls = root / "reopen-calls"
    previous = calls.read_text(encoding="ascii").splitlines() if calls.exists() else []
    calls.write_text(
        "\\n".join([*previous, sys.argv[1] + " " + sys.argv[3]]) + "\\n",
        encoding="ascii",
    )
    if {mutate_second_reopen!r} and len(previous) == 1:
        (root / "database" / "data").write_bytes(b"changed-after-first-reopen")
    print("MSL_RECOVERED_END={recovered_end}", flush=True)
    raise SystemExit({reopen_exit})
raise SystemExit("unknown mode")
"""
        return self._script(body)

    def _candidate(
        self,
        *,
        timeline: tuple[object, ...] = (),
    ) -> deadlock_candidate.DeadlockCandidateRun:
        return deadlock_candidate.DeadlockCandidateRun(
            victim="B",
            survivor="A",
            final_rows=(("1", "11"), ("2", "111")),
            certified_end=self.certified_end,
            captures=(),
            events=(),
            timeline=timeline,
            received_bytes={"A": 0, "B": 0, "event": 0},
            sent_bytes={"A": 0, "B": 0, "event": 0},
        )

    def _fake_comparator(
        self,
        reference: deadlock_reference.DeadlockReference,
        candidate: object,
    ) -> dict[str, object]:
        return {
            "fixture": "synthetic wrapper test",
            "reference_victim": reference.victim,
            "candidate_victim": getattr(candidate, "victim"),
        }

    def _run(
        self,
        server: Path,
        evidence: Path,
        *,
        comparator: object | None = None,
        trace: Path | None = None,
    ) -> deadlock_process.process_wrapper.ProcessOutcome:
        compare = self._fake_comparator if comparator is None else comparator
        with mock.patch.object(
            deadlock_process.deadlock_candidate,
            "run_deadlock_candidate",
            return_value=self._candidate(timeline=({"kind": "query_sent", "operation": "B7"},)),
        ) as driver:
            outcome = deadlock_process.run_deadlock_process(
                server,
                self.trace if trace is None else trace,
                evidence,
                compare_deadlock=compare,  # type: ignore[arg-type]
            )
        if outcome.process_id is not None:
            self.assertEqual(driver.call_count, 1)
        return outcome

    def _read_json(self, path: Path) -> dict[str, object]:
        return json.loads(path.read_text(encoding="utf-8"))

    def test_runs_deadlock_mode_reopens_twice_and_keeps_evidence_separate(self) -> None:
        server = self._server()
        evidence = self.base / "success-evidence"

        outcome = self._run(server, evidence)

        self.assertTrue(outcome.passed, outcome.error)
        self.assertEqual(outcome.return_code, 0)
        self.assertTrue((evidence / "reference.json").is_file())
        self.assertTrue((evidence / "candidate.json").is_file())
        self.assertTrue((evidence / "comparison.json").is_file())
        self.assertFalse((evidence / "reference-trace.jsonl").exists())
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["process"]["argv"][1], "deadlock")
        self.assertEqual(report["marker"]["end"], self.certified_end)
        self.assertEqual(report["reopens"]["command"], "reopen-deadlock")
        self.assertEqual(
            [attempt["recovered_end"] for attempt in report["reopens"]["attempts"]],
            [self.certified_end, self.certified_end],
        )
        comparison = self._read_json(evidence / "comparison.json")
        self.assertEqual(comparison["fixture"], "synthetic wrapper test")
        self.assertEqual(comparison["reference_victim"], "A")
        calls = (Path(report["process"]["root"]) / "reopen-calls").read_text(encoding="ascii")
        self.assertEqual(calls.splitlines(), [f"reopen-deadlock {self.certified_end}"] * 2)

    def test_invalid_reference_fails_before_launch_and_retains_report(self) -> None:
        invalid_trace = self.base / "invalid-trace.jsonl"
        invalid_trace.write_text("not-json\n", encoding="utf-8")
        launch_marker = self.base / "child-started"
        server = self._server(launch_marker=launch_marker)
        evidence = self.base / "invalid-evidence"

        outcome = self._run(server, evidence, trace=invalid_trace)

        self.assertFalse(outcome.passed)
        self.assertIsNone(outcome.process_id)
        self.assertFalse(launch_marker.exists())
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertIsNone(report["process"]["pid"])
        self.assertFalse((evidence / "candidate-root").exists())

    def test_driver_error_keeps_partial_timeline_and_skips_success_gates(self) -> None:
        server = self._server()
        evidence = self.base / "partial-evidence"
        partial = ({"kind": "startup_complete", "peer": "A"},)

        def fail_driver(*_sockets: object, **_options: object) -> object:
            raise deadlock_candidate.DeadlockCandidateError(
                "scripted driver failure", partial  # type: ignore[arg-type]
            )

        with mock.patch.object(
            deadlock_process.deadlock_candidate,
            "run_deadlock_candidate",
            side_effect=fail_driver,
        ):
            outcome = deadlock_process.run_deadlock_process(
                server,
                self.trace,
                evidence,
                compare_deadlock=self._fake_comparator,
            )

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        candidate_report = self._read_json(evidence / "candidate.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(candidate_report["partial_timeline"], list(partial))
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["reopens"]["status"], "not_run")
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_server_exit_status_overrides_candidate_and_marker_success(self) -> None:
        evidence = self.base / "nonzero-evidence"
        outcome = self._run(self._server(candidate_exit=23), evidence)

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["return_code"], 23)
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["reopens"]["status"], "not_run")

    def test_certified_marker_must_match_controller_end(self) -> None:
        evidence = self.base / "marker-mismatch-evidence"
        outcome = self._run(self._server(marker_end=self.certified_end + 1), evidence)

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["marker"]["status"], "failed")
        self.assertEqual(report["reopens"]["status"], "not_run")

    def test_reopen_marker_must_match_and_preserves_partial_attempt(self) -> None:
        evidence = self.base / "reopen-mismatch-evidence"
        outcome = self._run(
            self._server(recovered_end=self.certified_end + 1),
            evidence,
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["marker"]["status"], "passed")
        self.assertEqual(report["reopens"]["status"], "failed")
        self.assertEqual(report["reopens"]["attempts"][0]["recovered_end"], self.certified_end + 1)
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_reopen_file_images_must_remain_stable(self) -> None:
        evidence = self.base / "unstable-reopen-evidence"
        outcome = self._run(self._server(mutate_second_reopen=True), evidence)

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["reopens"]["status"], "failed")
        self.assertEqual(len(report["reopens"]["attempts"]), 2)
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_cleanup_error_prevents_marker_reopen_and_comparison(self) -> None:
        evidence = self.base / "cleanup-error-evidence"
        server = self._server()
        actual = deadlock_process.process_wrapper._run_owned_process

        def run_with_cleanup_error(*args: object, **kwargs: object) -> object:
            execution = actual(*args, **kwargs)  # type: ignore[arg-type]
            return deadlock_process.process_wrapper._OwnedProcessRun(
                root=execution.root,
                argv=execution.argv,
                process_id=execution.process_id,
                return_code=execution.return_code,
                result=execution.result,
                failure=execution.failure,
                partial_timeline=execution.partial_timeline,
                cleanup_errors=("scripted cleanup failure",),
                stdout_path=execution.stdout_path,
                stderr_path=execution.stderr_path,
            )

        with mock.patch.object(
            deadlock_process.process_wrapper,
            "_run_owned_process",
            side_effect=run_with_cleanup_error,
        ):
            outcome = self._run(server, evidence)

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["cleanup_errors"], ["scripted cleanup failure"])
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_comparator_exception_fails_after_candidate_and_reopen_evidence(self) -> None:
        evidence = self.base / "comparison-error-evidence"

        def fail_comparator(_reference: object, _candidate: object) -> dict[str, object]:
            raise ValueError("synthetic comparison mismatch")

        outcome = self._run(self._server(), evidence, comparator=fail_comparator)

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["reopens"]["status"], "passed")
        self.assertEqual(report["comparison"]["status"], "failed")
        self.assertIsNone(self._read_json(evidence / "candidate.json")["error"])
        self.assertFalse((evidence / "comparison.json").exists())

    def test_nonserializable_comparison_fails_and_fake_is_labeled(self) -> None:
        evidence = self.base / "nonserializable-comparison-evidence"
        outcome = self._run(
            self._server(),
            evidence,
            comparator=lambda _reference, _candidate: {"unsupported": object()},
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(evidence / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["reopens"]["status"], "passed")
        self.assertFalse((evidence / "comparison.json").exists())

    def test_comparator_is_mandatory_and_must_be_callable(self) -> None:
        evidence = self.base / "missing-comparator-evidence"
        server = self._server()

        with self.assertRaisesRegex(TypeError, "compare_deadlock"):
            deadlock_process.run_deadlock_process(
                server,
                self.trace,
                evidence,
                compare_deadlock=None,  # type: ignore[arg-type]
            )

        self.assertFalse(evidence.exists())


if __name__ == "__main__":
    unittest.main()
