from __future__ import annotations

import copy
import io
import json
import sys
import tempfile
import unittest
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from contextlib import redirect_stderr

BENCHMARKS = Path(__file__).resolve().parents[1]
if str(BENCHMARKS) not in sys.path:
    sys.path.insert(0, str(BENCHMARKS))

import model
import sampler
import validate


def sample_record(
    index: int,
    started_at: int,
    captured_at: int,
    root_pid: int = 100,
    root_starttime: int = 1000,
    processes: list[dict[str, int]] | None = None,
) -> dict[str, object]:
    if processes is None:
        processes = [{"pid": root_pid, "starttime_ticks": root_starttime, "pss_kib": 4, "rss_kib": 8, "private_kib": 2}]
    return {
        "sample_index": index,
        "requested_samples": 2,
        "sample_started_at_monotonic_ns": started_at,
        "captured_at_monotonic_ns": captured_at,
        "captured_at_unix_ns": 1_800_000_000_000_000_000 + captured_at,
        "root_pid": root_pid,
        "root_starttime_ticks": root_starttime,
        "complete": True,
        "processes": processes,
        "pss_kib": sum(process["pss_kib"] for process in processes),
        "rss_kib": sum(process["rss_kib"] for process in processes),
        "private_kib": sum(process["private_kib"] for process in processes),
    }


class ManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = model.load_manifest(BENCHMARKS / "manifest.json")

    def test_manifest_and_full_fixture_are_valid(self) -> None:
        model.validate_manifest(self.manifest)

    def test_manifest_rejects_wrong_pgbench_version(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["authority"]["pgbench_version_output"] = "pgbench (PostgreSQL) 19.0"
        with self.assertRaisesRegex(model.ValidationError, "exact pgbench 18.6"):
            model.validate_manifest(changed)

    def test_manifest_rejects_a_weaker_pgbench_command(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["primary"]["run_argv"].remove("-l")
        with self.assertRaisesRegex(model.ValidationError, "run_argv"):
            model.validate_manifest(changed)

    def test_manifest_rejects_a_weaker_decision_gate(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["primary"]["decision_gates"]["pss_ratio_max"] = 0.75
        with self.assertRaisesRegex(model.ValidationError, "decision_gates"):
            model.validate_manifest(changed)

    def test_manifest_rejects_removed_required_observation(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["primary"]["required_observations"].pop()
        with self.assertRaisesRegex(model.ValidationError, "complete evidence list"):
            model.validate_manifest(changed)

    def test_manifest_rejects_a_different_workload_mix(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["workload_mix"]["intentional_rollbacks_percent"] = 0
        with self.assertRaisesRegex(model.ValidationError, "70/10/15/5"):
            model.validate_manifest(changed)

    def test_manifest_rejects_malformed_index_contract(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["synthetic_input"]["index_contracts"][0]["columns"] = None
        with self.assertRaisesRegex(model.ValidationError, "index contract fields"):
            model.validate_manifest(changed)

    def test_manifest_rejects_weakened_workload_ordering_and_operations(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["workload_mix"]["ordering"] = ["entity_id", "app_id"]
        with self.assertRaisesRegex(model.ValidationError, "workload ordering"):
            model.validate_manifest(changed)
        changed = copy.deepcopy(self.manifest)
        changed["workload_mix"]["operations"] = []
        with self.assertRaisesRegex(model.ValidationError, "workload operations"):
            model.validate_manifest(changed)

    def test_manifest_rejects_timed_run_cross_engine_final_state_requirement(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["primary"]["outcome_requirements"]["timed_pgbench"][
            "same_final_state_required"
        ] = True
        with self.assertRaisesRegex(model.ValidationError, "separate timed reconciliation"):
            model.validate_manifest(changed)

    def test_manifest_requires_exact_state_comparison_in_fixed_trace_replay(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["primary"]["outcome_requirements"]["fixed_trace_replay"][
            "require_exact_canonical_cross_engine_state"
        ] = False
        with self.assertRaisesRegex(model.ValidationError, "separate timed reconciliation"):
            model.validate_manifest(changed)

    def _versioned_pgbench(self, directory: str, version: str = "18.6") -> Path:
        path = Path(directory) / "pgbench"
        path.write_text(f"#!/bin/sh\nprintf '%s\\n' 'pgbench (PostgreSQL) {version}'\n", encoding="utf-8")
        path.chmod(0o755)
        return path

    def test_fixture_digest_mismatch_is_rejected(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["synthetic_input"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(model.ValidationError, "synthetic input SHA-256"):
            model.validate_manifest(changed)

    def test_pgbench_commands_have_pairable_seeds_and_distinct_logs(self) -> None:
        names = [f"db_{index:02d}" for index in range(16)]
        with tempfile.TemporaryDirectory() as temporary:
            binary = self._versioned_pgbench(temporary)
            commands = model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names, binary)
        self.assertEqual(len(commands), 16)
        self.assertEqual([entry["seed"] for entry in commands], list(range(42, 58)))
        self.assertEqual(len({entry["run_argv"][entry["run_argv"].index("--log-prefix") + 1] for entry in commands}), 16)
        self.assertEqual(commands[0]["initialize_argv"], [str(binary), "-i", "-s", "1", "db_00"])
        self.assertEqual(commands[0]["run_argv"][0], str(binary))

    def test_pgbench_render_rejects_duplicate_database_names(self) -> None:
        names = ["same"] * 16
        with tempfile.TemporaryDirectory() as temporary:
            binary = self._versioned_pgbench(temporary)
            with self.assertRaisesRegex(model.ValidationError, "unique"):
                model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names, binary)

    def test_pgbench_render_rejects_wrong_binary_version(self) -> None:
        names = [f"db_{index:02d}" for index in range(16)]
        with tempfile.TemporaryDirectory() as temporary:
            binary = self._versioned_pgbench(temporary, "12.22")
            with self.assertRaisesRegex(model.ValidationError, "must report PostgreSQL 18.6"):
                model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names, binary)

    def test_pgbench_render_requires_absolute_binary_path(self) -> None:
        names = [f"db_{index:02d}" for index in range(16)]
        with self.assertRaisesRegex(model.ValidationError, "absolute"):
            model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names, Path("pgbench"))


class SyntheticInputTests(unittest.TestCase):
    def test_small_input_rows_and_workload_are_repeatable(self) -> None:
        shape = model.SyntheticShape(seed=7, apps=2, attributes_per_app=8, entities_per_app=3, triples_per_entity=2)
        first_rows = list(model.iter_synthetic_rows(shape))
        second_rows = list(model.iter_synthetic_rows(shape))
        self.assertEqual(first_rows, second_rows)
        summary = model.synthetic_summary(shape)
        self.assertEqual(summary["rows"], {"apps": 2, "transactions": 2, "attrs": 16, "idents": 16, "triples": 12})
        self.assertEqual(summary, model.synthetic_summary(shape))

        events = list(model.iter_workload_events(shape, 100))
        self.assertEqual([event["event_index"] for event in events], list(range(100)))
        event_summary = model.summarize_workload_events(shape, 100)
        self.assertEqual(
            event_summary["events_by_kind"],
            {
                "ordered_live_triple_page": 70,
                "attribute_and_ident_read": 10,
                "snapshot_transaction": 15,
                "intentional_rollback": 5,
            },
        )
        self.assertEqual(event_summary, model.summarize_workload_events(shape, 100))
        write_events = [
            event for event in events if event["kind"] in {"snapshot_transaction", "intentional_rollback"}
        ]
        self.assertEqual(len(write_events), 20)
        for event in write_events:
            self.assertEqual([step["op"] for step in event["operations"][:4]], [
                "ensure_app",
                "insert_transaction_returning_id",
                "retract_one_value",
                "upsert_five_values_from_attribute_flags",
            ])
            upsert = event["operations"][3]
            self.assertEqual(sum(upsert["attribute_flags"]), 5)
            self.assertEqual(len(upsert["values"]), 5)
            expected_final_action = "rollback" if event["kind"] == "intentional_rollback" else "commit"
            self.assertEqual(event["final_action"], expected_final_action)

    def test_workload_window_must_preserve_exact_percentages(self) -> None:
        with self.assertRaisesRegex(model.ValidationError, "multiple of 100"):
            list(model.iter_workload_events(event_count=99))


class FootprintTests(unittest.TestCase):
    def _write_process(self, root: Path, pid: int, children: str, pss: int, rss: int) -> None:
        task = root / str(pid) / "task" / str(pid)
        task.mkdir(parents=True)
        (task / "children").write_text(children, encoding="ascii")
        stat_fields = ["S"] + ["0"] * 18 + [str(pid * 10)]
        (root / str(pid) / "stat").write_text(
            f"{pid} (synthetic ) process) " + " ".join(stat_fields) + "\n", encoding="ascii"
        )
        (root / str(pid) / "smaps_rollup").write_text(
            f"Rss: {rss} kB\nPss: {pss} kB\nPrivate_Clean: 10 kB\nPrivate_Dirty: 20 kB\n",
            encoding="ascii",
        )

    def test_sampler_includes_stable_process_tree_totals(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write_process(root, 100, "101\n", 70, 100)
            self._write_process(root, 101, "", 25, 50)
            sample = sampler.collect_process_sample(100, 0, root)
        model.validate_process_sample(sample)
        self.assertEqual(sample["processes"][0]["pid"], 100)
        self.assertEqual(sample["pss_kib"], 95)
        self.assertEqual(sample["rss_kib"], 150)
        self.assertEqual(sample["private_kib"], 60)

    def test_sampler_rejects_tree_changes_during_collection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write_process(root, 100, "", 70, 100)
            self._write_process(root, 101, "", 30, 50)
            with patch.object(sampler, "discover_process_tree", side_effect=[{100}, {100, 101}]):
                with self.assertRaisesRegex(model.ValidationError, "changed during sampling"):
                    sampler.collect_process_sample(100, 0, root)

    def test_sampler_rejects_reused_pid_during_collection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._write_process(root, 100, "", 70, 100)
            with patch.object(sampler, "read_process_start_time", side_effect=[111, 222]):
                with self.assertRaisesRegex(model.ValidationError, "changed during sampling"):
                    sampler.collect_process_sample(100, 0, root)

    def test_sampler_rejects_root_replacement_between_samples(self) -> None:
        def fake_sample(index: int, starttime: int) -> dict[str, object]:
            started = time.monotonic_ns()
            captured = time.monotonic_ns()
            return {
                "sample_index": index,
                "sample_started_at_monotonic_ns": started,
                "captured_at_monotonic_ns": captured,
                "captured_at_unix_ns": time.time_ns(),
                "root_pid": 100,
                "root_starttime_ticks": starttime,
                "complete": True,
                "processes": [{
                    "pid": 100,
                    "starttime_ticks": starttime,
                    "pss_kib": 4,
                    "rss_kib": 8,
                    "private_kib": 2,
                }],
                "pss_kib": 4,
                "rss_kib": 8,
                "private_kib": 2,
            }

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "samples.jsonl"
            with patch.object(
                sampler,
                "collect_process_sample",
                side_effect=[fake_sample(0, 1000), fake_sample(1, 2000)],
            ), redirect_stderr(io.StringIO()):
                result = sampler.main(["--pid", "100", "--interval", "0.001", "--samples", "2", "--output", str(output)])
            self.assertEqual(result, 2)
            lines = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(lines[-1]["complete"], False)
            self.assertIn("root process identity changed", lines[-1]["error"])

    def test_smaps_parser_rejects_missing_private_fields(self) -> None:
        with self.assertRaisesRegex(model.ValidationError, "missing Private_Dirty"):
            model.parse_smaps_rollup("Rss: 50 kB\nPss: 40 kB\nPrivate_Clean: 10 kB\n")

    def test_process_validator_rejects_incomplete_or_inconsistent_sample(self) -> None:
        with self.assertRaisesRegex(model.ValidationError, "incomplete"):
            model.validate_process_sample({"complete": False})
        sample = {
            "complete": True,
            "root_pid": 10,
            "root_starttime_ticks": 100,
            "processes": [{"pid": 10, "starttime_ticks": 100, "pss_kib": 20, "rss_kib": 10, "private_kib": 5}],
            "pss_kib": 20,
            "rss_kib": 10,
            "private_kib": 5,
        }
        with self.assertRaisesRegex(model.ValidationError, "PSS cannot exceed RSS"):
            model.validate_process_sample(sample)

    def test_sample_file_rejects_incomplete_record(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text(
                json.dumps(
                    {"sample_index": 0, "requested_samples": 1, "root_pid": 10, "complete": False}
                )
                + "\n"
            )
            with self.assertRaisesRegex(model.ValidationError, "incomplete"):
                validate.validate_sample_file(path)

    def test_sample_file_rejects_truncated_collection(self) -> None:
        sample = sample_record(0, 100, 200)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text(json.dumps(sample) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, "truncated"):
                validate.validate_sample_file(path)

    def test_sample_file_rejects_changed_root_pid_even_when_child_is_present(self) -> None:
        processes = [
            {"pid": 100, "starttime_ticks": 1000, "pss_kib": 4, "rss_kib": 8, "private_kib": 2},
            {"pid": 101, "starttime_ticks": 1010, "pss_kib": 3, "rss_kib": 6, "private_kib": 2},
        ]
        first = sample_record(0, 100, 200, processes=processes)
        second = sample_record(1, 300, 400, root_pid=101, root_starttime=1010, processes=processes)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text("\n".join(json.dumps(sample) for sample in (first, second)) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, r"changed root \(PID, starttime\)"):
                validate.validate_sample_file(path)

    def test_sample_file_rejects_reused_child_pid(self) -> None:
        first_processes = [
            {"pid": 100, "starttime_ticks": 1000, "pss_kib": 4, "rss_kib": 8, "private_kib": 2},
            {"pid": 101, "starttime_ticks": 1010, "pss_kib": 3, "rss_kib": 6, "private_kib": 2},
        ]
        second_processes = [
            {"pid": 100, "starttime_ticks": 1000, "pss_kib": 4, "rss_kib": 8, "private_kib": 2},
            {"pid": 101, "starttime_ticks": 2010, "pss_kib": 3, "rss_kib": 6, "private_kib": 2},
        ]
        first = sample_record(0, 100, 200, processes=first_processes)
        second = sample_record(1, 300, 400, processes=second_processes)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text("\n".join(json.dumps(sample) for sample in (first, second)) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, "changed starttime for reused PID 101"):
                validate.validate_sample_file(path)

    def test_sample_file_requires_timestamp_fields(self) -> None:
        sample = sample_record(0, 100, 200)
        sample.pop("captured_at_unix_ns")
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text(json.dumps(sample) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, "captured_at_unix_ns"):
                validate.validate_sample_file(path)

    def test_sample_file_rejects_non_monotonic_timestamps(self) -> None:
        first = sample_record(0, 100, 200)
        second = sample_record(1, 120, 150)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text("\n".join(json.dumps(sample) for sample in (first, second)) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, "strictly increase"):
                validate.validate_sample_file(path)


class PgbenchVersionTests(unittest.TestCase):
    def _executable(self, directory: str) -> Path:
        path = Path(directory) / "pgbench"
        path.write_text("stub", encoding="utf-8")
        path.chmod(0o755)
        return path

    def test_exact_local_version_banner_is_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = self._executable(temporary)
            result = SimpleNamespace(returncode=0, stdout="pgbench (PostgreSQL) 18.6\n", stderr="")
            with patch("model.subprocess.run", return_value=result) as run:
                self.assertEqual(model.verify_pgbench(path), "pgbench (PostgreSQL) 18.6")
                run.assert_called_once_with(
                    [str(path), "--version"], check=False, capture_output=True, text=True, timeout=10
                )

    def test_wrong_local_version_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = self._executable(temporary)
            result = SimpleNamespace(returncode=0, stdout="pgbench (PostgreSQL) 17.0\n", stderr="")
            with patch("model.subprocess.run", return_value=result):
                with self.assertRaisesRegex(model.ValidationError, "must report PostgreSQL 18.6"):
                    model.verify_pgbench(path)


if __name__ == "__main__":
    unittest.main()
