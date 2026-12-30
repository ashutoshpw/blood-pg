from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

BENCHMARKS = Path(__file__).resolve().parents[1]
if str(BENCHMARKS) not in sys.path:
    sys.path.insert(0, str(BENCHMARKS))

import model
import sampler
import validate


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

    def test_fixture_digest_mismatch_is_rejected(self) -> None:
        changed = copy.deepcopy(self.manifest)
        changed["synthetic_input"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(model.ValidationError, "synthetic input SHA-256"):
            model.validate_manifest(changed)

    def test_pgbench_commands_have_pairable_seeds_and_distinct_logs(self) -> None:
        names = [f"db_{index:02d}" for index in range(16)]
        commands = model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names)
        self.assertEqual(len(commands), 16)
        self.assertEqual([entry["seed"] for entry in commands], list(range(42, 58)))
        self.assertEqual(len({entry["run_argv"][entry["run_argv"].index("--log-prefix") + 1] for entry in commands}), 16)
        self.assertEqual(commands[0]["initialize_argv"], ["pgbench", "-i", "-s", "1", "db_00"])

    def test_pgbench_render_rejects_duplicate_database_names(self) -> None:
        names = ["same"] * 16
        with self.assertRaisesRegex(model.ValidationError, "unique"):
            model.render_pgbench_commands(self.manifest, "postgres", "trial-01", names)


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

    def test_smaps_parser_rejects_missing_private_fields(self) -> None:
        with self.assertRaisesRegex(model.ValidationError, "missing Private_Dirty"):
            model.parse_smaps_rollup("Rss: 50 kB\nPss: 40 kB\nPrivate_Clean: 10 kB\n")

    def test_process_validator_rejects_incomplete_or_inconsistent_sample(self) -> None:
        with self.assertRaisesRegex(model.ValidationError, "incomplete"):
            model.validate_process_sample({"complete": False})
        sample = {
            "complete": True,
            "root_pid": 10,
            "processes": [{"pid": 10, "pss_kib": 20, "rss_kib": 10, "private_kib": 5}],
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
        sample = {
            "sample_index": 0,
            "requested_samples": 2,
            "root_pid": 10,
            "complete": True,
            "processes": [{"pid": 10, "pss_kib": 4, "rss_kib": 8, "private_kib": 2}],
            "pss_kib": 4,
            "rss_kib": 8,
            "private_kib": 2,
        }
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "samples.jsonl"
            path.write_text(json.dumps(sample) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(model.ValidationError, "truncated"):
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
