"""Offline process and evidence controls for ``holder_disconnect_process``.

These tests use scripted child processes and a synthetic PostgreSQL trace.
They cover wrapper mechanics only and make no live BloodPG comparison claim.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import stat
import sys
import tempfile
from typing import Callable
import unittest
from unittest import mock

import holder_disconnect_candidate
import holder_disconnect_process
import holder_disconnect_reference
import test_holder_disconnect_reference as reference_fixtures


class HolderDisconnectProcessTests(unittest.TestCase):
    certified_end = 12_472

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-holder-disconnect-process-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.trace = self._trace("terminate")
        self.comparison_calls = 0

    def _trace(self, method: str, name: str | None = None) -> Path:
        trace_path = self.base / (name or f"{method}-trace.jsonl")
        return reference_fixtures._write_trace(
            trace_path,
            deepcopy(reference_fixtures._synthetic_trace(method=method)),
        )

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
        fail_second_reopen: bool = False,
        mutate_second_reopen: bool = False,
        candidate_exit: int = 0,
        launch_marker: Path | None = None,
    ) -> Path:
        marker_end = self.certified_end if marker_end is None else marker_end
        recovered_end = self.certified_end if recovered_end is None else recovered_end
        launch_code = (
            f"Path({str(launch_marker)!r}).touch()\n" if launch_marker is not None else ""
        )
        body = f"""
import os
from pathlib import Path
import sys

mode = sys.argv[1]
if mode == "holder-disconnect":
    if len(sys.argv) != 7:
        raise SystemExit("holder-disconnect command argument count differs")
    method = sys.argv[2]
    if method not in {{"terminate", "socket-close"}}:
        raise SystemExit("holder-disconnect method differs")
    fd_a, fd_b, fd_event = (int(value) for value in sys.argv[3:6])
    if len({{fd_a, fd_b, fd_event}}) != 3:
        raise SystemExit("holder-disconnect descriptors are not distinct")
    root = Path(sys.argv[6])
    {launch_code}
    database = root / "database"
    database.mkdir()
    for name in ("lock", "control", "wal", "data"):
        (database / name).write_bytes(("fixture-" + name).encode("ascii"))
    for descriptor in (fd_a, fd_b, fd_event):
        os.close(descriptor)
    print("MSL_CERTIFIED_END={marker_end}", flush=True)
    raise SystemExit({candidate_exit})
if mode == "reopen-holder-disconnect":
    if len(sys.argv) != 4:
        raise SystemExit("reopen-holder-disconnect command argument count differs")
    root = Path(sys.argv[2])
    calls = root / "reopen-calls"
    previous = calls.read_text(encoding="ascii").splitlines() if calls.exists() else []
    with calls.open("a", encoding="ascii") as handle:
        handle.write(sys.argv[1] + " " + sys.argv[3] + "\\n")
    if {fail_second_reopen!r} and len(previous) == 1:
        print("synthetic second reopen failure", file=sys.stderr)
        raise SystemExit(19)
    if {mutate_second_reopen!r} and len(previous) == 1:
        (root / "database" / "data").write_bytes(b"changed-after-first-reopen")
    print("MSL_RECOVERED_END={recovered_end}", flush=True)
    raise SystemExit({reopen_exit})
raise SystemExit("unknown mode")
"""
        return self._script(body)

    def _candidate(
        self,
        method: str,
        *,
        timeline: tuple[object, ...] = (),
    ) -> holder_disconnect_candidate.HolderDisconnectCandidateRun:
        return holder_disconnect_candidate.HolderDisconnectCandidateRun(
            expected_method=method,  # type: ignore[arg-type]
            final_rows=(("1", "20"), ("2", "200")),
            certified_end=self.certified_end,
            captures=(),
            events=(),
            timeline=timeline,  # type: ignore[arg-type]
            received_bytes={"A": 0, "B": 0, "events": 0},
            sent_bytes={"A": 0, "B": 0, "events": 0},
            holder_peer_eof_observed=method == "terminate",
            holder_descriptor_closed_locally=method == "socket-close",
        )

    def _fake_comparator(
        self,
        reference: holder_disconnect_reference.HolderDisconnectReference,
        candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
    ) -> dict[str, object]:
        self.comparison_calls += 1
        return {
            "fixture": "synthetic wrapper test",
            "reference_method": reference.expected_method,
            "candidate_method": candidate.expected_method,
        }

    def _run(
        self,
        server: Path,
        evidence_name: str,
        *,
        method: str = "terminate",
        trace: Path | None = None,
        comparator: object | None = None,
        driver: Callable[..., object] | None = None,
    ) -> holder_disconnect_process.process_wrapper.ProcessOutcome:
        evidence = self.base / evidence_name
        actual_new_evidence_dir = holder_disconnect_process.process_wrapper._new_evidence_dir

        def new_evidence_dir(_requested: Path | None, *, prefix: str) -> Path:
            return actual_new_evidence_dir(evidence, prefix=prefix)

        if driver is None:
            def drive(
                session_a: object,
                _session_b: object,
                _event_stream: object,
                *,
                expected_method: str,
            ) -> object:
                if expected_method == "socket-close":
                    session_a.close()  # type: ignore[attr-defined]
                return self._candidate(expected_method)

            driver = drive

        compare = self._fake_comparator if comparator is None else comparator
        with (
            mock.patch.object(
                holder_disconnect_process.process_wrapper,
                "_new_evidence_dir",
                side_effect=new_evidence_dir,
            ),
            mock.patch.object(
                holder_disconnect_process.holder_disconnect_candidate,
                "run_holder_disconnect_candidate",
                side_effect=driver,
            ) as driver_mock,
        ):
            outcome = holder_disconnect_process.run_holder_disconnect_process(
                server,
                self.trace if trace is None else trace,
                expected_method=method,  # type: ignore[arg-type]
                compare_holder_disconnect=compare,  # type: ignore[arg-type]
            )
        if outcome.process_id is not None:
            self.assertEqual(driver_mock.call_count, 1)
        return outcome

    def _read_json(self, path: Path) -> dict[str, object]:
        return json.loads(path.read_text(encoding="utf-8"))

    def test_runs_both_methods_with_exact_argv_and_two_stable_reopens(self) -> None:
        for method in ("terminate", "socket-close"):
            with self.subTest(method=method):
                trace = self._trace(method)
                outcome = self._run(
                    self._server(),
                    f"{method}-evidence",
                    method=method,
                    trace=trace,
                )

                self.assertTrue(outcome.passed, outcome.error)
                self.assertEqual(outcome.return_code, 0)
                self.assertEqual(self.comparison_calls, 1 if method == "terminate" else 2)
                evidence = outcome.evidence_dir
                self.assertTrue((evidence / "reference.json").is_file())
                self.assertTrue((evidence / "candidate.json").is_file())
                self.assertTrue((evidence / "comparison.json").is_file())
                self.assertFalse((evidence / trace.name).exists())
                report = self._read_json(evidence / "run.json")
                self.assertEqual(report["status"], "passed")
                self.assertEqual(report["process"]["argv"][1:3], ["holder-disconnect", method])
                self.assertEqual(report["process"]["cleanup_errors"], [])
                self.assertEqual(report["marker"]["end"], self.certified_end)
                self.assertEqual(report["reopens"]["command"], "reopen-holder-disconnect")
                self.assertEqual(
                    report["comparison"]["snapshot_integrity"]["status"],
                    "passed",
                )
                self.assertEqual(
                    [attempt["recovered_end"] for attempt in report["reopens"]["attempts"]],
                    [self.certified_end, self.certified_end],
                )
                calls = (Path(report["process"]["root"]) / "reopen-calls").read_text(
                    encoding="ascii"
                )
                self.assertEqual(
                    calls.splitlines(),
                    [f"reopen-holder-disconnect {self.certified_end}"] * 2,
                )
                comparison = self._read_json(evidence / "comparison.json")
                self.assertEqual(comparison["reference_method"], method)
                self.assertEqual(comparison["candidate_method"], method)

    def test_invalid_reference_fails_before_launch_and_retains_report(self) -> None:
        invalid_trace = self.base / "invalid-trace.jsonl"
        invalid_trace.write_text("not-json\n", encoding="utf-8")
        launch_marker = self.base / "child-started"
        server = self._server(launch_marker=launch_marker)

        outcome = self._run(server, "invalid-evidence", trace=invalid_trace)

        self.assertFalse(outcome.passed)
        self.assertIsNone(outcome.process_id)
        self.assertFalse(launch_marker.exists())
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertIsNone(report["process"]["pid"])
        self.assertFalse((outcome.evidence_dir / "candidate-root").exists())
        self.assertEqual(report["comparison"]["status"], "not_run")
        reference = report["reference"]
        snapshot_path = Path(reference["snapshot_path"])
        self.assertEqual(snapshot_path.read_bytes(), b"not-json\n")
        self.assertEqual(reference["status"], "validation_failed")
        self.assertEqual(reference["source_trace_path"], str(invalid_trace.resolve()))
        self.assertEqual(reference["trace_sha256"], hashlib.sha256(b"not-json\n").hexdigest())
        self.assertEqual(reference["snapshot_byte_count"], len(b"not-json\n"))

    def test_reference_hash_and_summary_use_retained_snapshot_after_source_changes(self) -> None:
        source_trace = self._trace("terminate", "mutable-source.jsonl")
        captured_bytes = source_trace.read_bytes()
        changed_trace = deepcopy(
            reference_fixtures._synthetic_trace(method="terminate")
        )
        for event in changed_trace:
            event["monotonic_ns"] += 100_000_000
        actual_extract = (
            holder_disconnect_process.holder_disconnect_reference.extract_holder_disconnect_reference
        )

        def mutate_source_then_extract(
            snapshot_path: Path,
            method: str,
        ) -> holder_disconnect_reference.HolderDisconnectReference:
            self.assertEqual(snapshot_path.read_bytes(), captured_bytes)
            source_trace.write_text(
                "".join(json.dumps(event, sort_keys=True) + "\n" for event in changed_trace),
                encoding="utf-8",
            )
            self.assertNotEqual(source_trace.read_bytes(), captured_bytes)
            return actual_extract(snapshot_path, method)  # type: ignore[arg-type]

        with mock.patch.object(
            holder_disconnect_process.holder_disconnect_reference,
            "extract_holder_disconnect_reference",
            side_effect=mutate_source_then_extract,
        ):
            outcome = self._run(
                self._server(),
                "snapshot-evidence",
                trace=source_trace,
            )

        self.assertTrue(outcome.passed, outcome.error)
        evidence = self._read_json(outcome.evidence_dir / "reference.json")
        snapshot_path = Path(evidence["snapshot_path"])
        self.assertEqual(snapshot_path, outcome.evidence_dir / "reference-trace.jsonl")
        self.assertEqual(stat.S_IMODE(snapshot_path.stat().st_mode), 0o600)
        self.assertEqual(snapshot_path.read_bytes(), captured_bytes)
        self.assertNotEqual(source_trace.read_bytes(), snapshot_path.read_bytes())
        expected_hash = hashlib.sha256(captured_bytes).hexdigest()
        self.assertEqual(evidence["trace_sha256"], expected_hash)
        self.assertEqual(evidence["snapshot_byte_count"], len(captured_bytes))
        self.assertEqual(evidence["summary"]["trace"], str(snapshot_path))
        self.assertEqual(evidence["summary"]["source_trace_path"], str(source_trace.resolve()))
        self.assertEqual(evidence["summary"]["trace_sha256"], expected_hash)
        self.assertEqual(evidence["summary"]["snapshot_byte_count"], len(captured_bytes))

        retained_reference = actual_extract(snapshot_path, "terminate")
        changed_reference = actual_extract(source_trace, "terminate")
        self.assertNotEqual(
            retained_reference.wait_samples[0].event["monotonic_ns"],
            changed_reference.wait_samples[0].event["monotonic_ns"],
        )
        self.assertEqual(
            evidence["summary"],
            {
                **retained_reference.as_dict(),
                "source_trace_path": str(source_trace.resolve()),
                "snapshot_path": str(snapshot_path),
                "trace_sha256": expected_hash,
                "snapshot_byte_count": len(captured_bytes),
            },
        )

    def test_driver_error_retains_partial_timeline_and_skips_success_gates(self) -> None:
        partial = ({"kind": "query_sent", "operation": "B2"},)

        def fail_driver(*_sockets: object, **_options: object) -> object:
            raise holder_disconnect_candidate.HolderDisconnectCandidateError(
                "scripted driver failure",
                partial,  # type: ignore[arg-type]
            )

        outcome = self._run(
            self._server(),
            "partial-evidence",
            driver=fail_driver,
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        candidate_report = self._read_json(outcome.evidence_dir / "candidate.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(candidate_report["partial_timeline"], list(partial))
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["reopens"]["status"], "not_run")
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_nonzero_server_exit_prevents_marker_reopens_and_comparison(self) -> None:
        outcome = self._run(
            self._server(candidate_exit=23),
            "nonzero-evidence",
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["return_code"], 23)
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["reopens"]["status"], "not_run")
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_certified_marker_must_match_candidate_end(self) -> None:
        outcome = self._run(
            self._server(marker_end=self.certified_end + 1),
            "marker-mismatch-evidence",
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["marker"]["status"], "failed")
        self.assertEqual(report["reopens"]["status"], "not_run")

    def test_cleanup_error_prevents_marker_reopens_and_comparison(self) -> None:
        actual_run_owned_process = holder_disconnect_process.process_wrapper._run_owned_process

        def run_with_cleanup_error(*args: object, **kwargs: object) -> object:
            execution = actual_run_owned_process(*args, **kwargs)  # type: ignore[arg-type]
            return replace(execution, cleanup_errors=("scripted cleanup failure",))

        with mock.patch.object(
            holder_disconnect_process.process_wrapper,
            "_run_owned_process",
            side_effect=run_with_cleanup_error,
        ):
            outcome = self._run(
                self._server(),
                "cleanup-error-evidence",
            )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["cleanup_errors"], ["scripted cleanup failure"])
        self.assertEqual(report["marker"]["status"], "not_run")
        self.assertEqual(report["reopens"]["status"], "not_run")
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_reopen_failure_retains_first_attempt_and_skips_comparison(self) -> None:
        outcome = self._run(
            self._server(recovered_end=self.certified_end + 1),
            "reopen-mismatch-evidence",
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["reopens"]["status"], "failed")
        self.assertEqual(
            report["reopens"]["attempts"][0]["recovered_end"],
            self.certified_end + 1,
        )
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_unstable_second_reopen_retains_both_attempts_and_skips_comparison(self) -> None:
        outcome = self._run(
            self._server(mutate_second_reopen=True),
            "unstable-reopen-evidence",
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["reopens"]["status"], "failed")
        self.assertEqual(len(report["reopens"]["attempts"]), 2)
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_failed_second_reopen_retains_both_attempts_and_skips_comparison(self) -> None:
        outcome = self._run(
            self._server(fail_second_reopen=True),
            "failed-second-reopen-evidence",
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(self.comparison_calls, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["reopens"]["status"], "failed")
        self.assertEqual(len(report["reopens"]["attempts"]), 2)
        self.assertEqual(report["reopens"]["attempts"][0]["recovered_end"], self.certified_end)
        self.assertNotIn("recovered_end", report["reopens"]["attempts"][1])
        self.assertEqual(report["reopens"]["attempts"][1]["number"], 2)
        self.assertEqual(report["comparison"]["status"], "not_run")

    def test_comparator_runs_after_both_reopens_and_comparator_failure_is_retained(self) -> None:
        evidence = self.base / "comparator-error-evidence"

        def comparator(
            reference: holder_disconnect_reference.HolderDisconnectReference,
            candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        ) -> dict[str, object]:
            calls = (evidence / "candidate-root" / "reopen-calls").read_text(encoding="ascii")
            self.assertEqual(
                calls.splitlines(),
                [f"reopen-holder-disconnect {self.certified_end}"] * 2,
            )
            self.assertEqual(reference.expected_method, candidate.expected_method)
            raise ValueError("synthetic comparison mismatch")

        outcome = self._run(
            self._server(),
            "comparator-error-evidence",
            comparator=comparator,
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(outcome.evidence_dir / "run.json")
        self.assertEqual(report["reopens"]["status"], "passed")
        self.assertEqual(report["comparison"]["status"], "failed")
        self.assertEqual(report["comparison"]["snapshot_integrity"]["status"], "passed")
        self.assertEqual(report["comparison"]["callback_error"]["type"], "ValueError")
        self.assertIsNone(self._read_json(outcome.evidence_dir / "candidate.json")["error"])
        self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_comparator_same_length_snapshot_mutation_fails_closed(self) -> None:
        def mutate_snapshot(
            reference: holder_disconnect_reference.HolderDisconnectReference,
            _candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        ) -> dict[str, object]:
            snapshot = reference.trace_path
            captured = snapshot.read_bytes()
            changed = bytearray(captured)
            changed[0] ^= 1
            snapshot.write_bytes(changed)
            self.assertEqual(len(snapshot.read_bytes()), len(captured))
            return {"matched": True}

        outcome = self._run(
            self._server(),
            "same-length-snapshot-mutation-evidence",
            comparator=mutate_snapshot,
        )

        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.return_code, 0)
        report = self._read_json(outcome.evidence_dir / "run.json")
        integrity = report["comparison"]["snapshot_integrity"]
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["comparison"]["status"], "failed")
        self.assertEqual(integrity["status"], "failed")
        self.assertIn("hash changed", integrity["error"]["message"])
        self.assertNotIn("callback_error", report["comparison"])
        self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_comparator_snapshot_length_change_fails_closed(self) -> None:
        def append_snapshot_byte(
            reference: holder_disconnect_reference.HolderDisconnectReference,
            _candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        ) -> dict[str, object]:
            with reference.trace_path.open("ab") as snapshot:
                snapshot.write(b"x")
            return {"matched": True}

        outcome = self._run(
            self._server(),
            "snapshot-length-change-evidence",
            comparator=append_snapshot_byte,
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(outcome.evidence_dir / "run.json")
        integrity = report["comparison"]["snapshot_integrity"]
        self.assertEqual(integrity["status"], "failed")
        self.assertIn("byte count changed", integrity["error"]["message"])
        self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_comparator_removed_snapshot_fails_closed(self) -> None:
        def remove_snapshot(
            reference: holder_disconnect_reference.HolderDisconnectReference,
            _candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        ) -> dict[str, object]:
            reference.trace_path.unlink()
            return {"matched": True}

        outcome = self._run(
            self._server(),
            "removed-snapshot-evidence",
            comparator=remove_snapshot,
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(outcome.evidence_dir / "run.json")
        integrity = report["comparison"]["snapshot_integrity"]
        self.assertEqual(report["comparison"]["status"], "failed")
        self.assertEqual(integrity["status"], "failed")
        self.assertIn("missing or unreadable", integrity["error"]["message"])
        self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_comparator_mutation_and_exception_preserve_both_failures(self) -> None:
        def mutate_then_raise(
            reference: holder_disconnect_reference.HolderDisconnectReference,
            _candidate: holder_disconnect_candidate.HolderDisconnectCandidateRun,
        ) -> dict[str, object]:
            snapshot = reference.trace_path
            captured = snapshot.read_bytes()
            changed = bytearray(captured)
            changed[-1] ^= 1
            snapshot.write_bytes(changed)
            self.assertEqual(len(snapshot.read_bytes()), len(captured))
            raise ValueError("synthetic callback failure")

        outcome = self._run(
            self._server(),
            "mutated-snapshot-callback-error-evidence",
            comparator=mutate_then_raise,
        )

        self.assertFalse(outcome.passed)
        report = self._read_json(outcome.evidence_dir / "run.json")
        comparison = report["comparison"]
        self.assertEqual(comparison["status"], "failed")
        self.assertEqual(comparison["snapshot_integrity"]["status"], "failed")
        self.assertEqual(comparison["callback_error"]["type"], "ValueError")
        self.assertEqual(comparison["callback_error"]["message"], "synthetic callback failure")
        self.assertIn("snapshot hash changed", report["error"]["message"])
        self.assertIn("comparator also raised ValueError", report["error"]["message"])
        self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_invalid_comparator_outputs_are_rejected_after_successful_gates(self) -> None:
        invalid_outputs: tuple[object, ...] = (
            ["not", "a", "dict"],
            {"unsupported": object()},
            {"not_finite": float("nan")},
        )
        for index, result in enumerate(invalid_outputs):
            with self.subTest(result_type=type(result).__name__, index=index):
                outcome = self._run(
                    self._server(),
                    f"invalid-comparison-{index}-evidence",
                    comparator=lambda _reference, _candidate, value=result: value,  # type: ignore[return-value]
                )

                self.assertFalse(outcome.passed)
                report = self._read_json(outcome.evidence_dir / "run.json")
                self.assertEqual(report["reopens"]["status"], "passed")
                self.assertEqual(report["comparison"]["status"], "failed")
                self.assertFalse((outcome.evidence_dir / "comparison.json").exists())

    def test_comparator_is_required_and_must_be_callable(self) -> None:
        with self.assertRaisesRegex(TypeError, "compare_holder_disconnect"):
            holder_disconnect_process.run_holder_disconnect_process(
                self._server(),
                self.trace,
                expected_method="terminate",
                compare_holder_disconnect=None,  # type: ignore[arg-type]
            )


if __name__ == "__main__":
    unittest.main()
