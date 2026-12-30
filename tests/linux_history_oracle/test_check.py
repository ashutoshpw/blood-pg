"""Offline regression tests for the seeded PostgreSQL differential comparator."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
from pathlib import Path
import stat
import struct
import sys
import tempfile
import unittest
from unittest.mock import patch


CHECK_PATH = Path(__file__).with_name("check.py")
loader = importlib.machinery.SourceFileLoader("bloodpg_linux_history_oracle_test_check", str(CHECK_PATH))
spec = importlib.util.spec_from_loader("bloodpg_linux_history_oracle_test_check", loader)
if spec is None:
    raise RuntimeError(f"cannot load differential check at {CHECK_PATH}")
check = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = check
loader.exec_module(check)


class LinuxHistoryOracleCheckTests(unittest.TestCase):
    def test_allowed_normalizations_and_negative_drift_controls(self) -> None:
        self.assertEqual(check.run_negative_controls(), (2, 8))

    def test_relation_oid_normalization_is_scoped_to_table_selects(self) -> None:
        self.assertEqual(check.MIN_USER_RELATION_OID, 16_384)
        self.assertEqual(check.CANONICAL_RELATION_OID, 16_384)
        postgres = _literal_select(table_oid=0)
        probe = _literal_select(table_oid=16_384)
        with self.assertRaises(check.DifferentialMismatch):
            check.compare_query_responses(
                postgres,
                probe,
                table_select=False,
                oid_state={"PostgreSQL": None, "Linux probe": None},
                context="test literal OID remains exact",
            )

    def test_final_read_schedule_matches_three_separate_reopens(self) -> None:
        self.assertEqual(check.RECOVERY_PASSES, 3)
        self.assertEqual(len(check.FINAL_READ_QUERIES), 2)
        self.assertEqual(check.FINAL_READ_QUERIES[0], check.FINAL_READ_QUERIES[1])

    def test_truncated_writer_reply_preserves_schedule_and_reference_replies(self) -> None:
        statements = (
            check.history.Statement("begin", "BEGIN", "begin"),
            check.history.Statement("insert", "INSERT INTO history (id, amount) VALUES (1, 10)", "insert"),
        )
        postgres = (
            check.history.command_response("BEGIN", "T"),
            check.history.command_response("INSERT 0 1", "T"),
        )
        probe_output = check.history.command_response("BEGIN", "T")[:-1]
        artifact = self._assert_failure_evidence(
            name="fresh-writer",
            mode="fresh",
            statements=statements,
            postgres=postgres,
            probe_output=probe_output,
            expected_error="only",
        )
        self.assertEqual(artifact["probe"]["raw_stdout_hex"], probe_output.hex())

    def test_missing_final_read_reply_preserves_completed_reference_replies(self) -> None:
        statements = tuple(
            check.history.Statement(f"final-read-{index}", query, "select-idle")
            for index, query in enumerate(check.FINAL_READ_QUERIES, start=1)
        )
        postgres = (
            check.history.rows_response(((1, 10),), "I"),
            check.history.rows_response(((1, 10),), "I"),
        )
        probe_output = check.history.rows_response(((1, 10),), "I")
        artifact = self._assert_failure_evidence(
            name="final-read-1",
            mode="reopen",
            statements=statements,
            postgres=postgres,
            probe_output=probe_output,
            expected_error="ReadyForQuery responses, got 1",
        )
        self.assertEqual(artifact["probe"]["reply_count"], None)

    def test_failure_evidence_caps_probe_output_and_records_truncation(self) -> None:
        statements = (
            check.history.Statement("final-read-1", check.FINAL_READ_QUERIES[0], "select-idle"),
            check.history.Statement("final-read-2", check.FINAL_READ_QUERIES[1], "select-idle"),
        )
        postgres = (
            check.history.rows_response(((1, 10),), "I"),
            check.history.rows_response(((1, 10),), "I"),
        )
        raw_limit = 2 * check.MAX_RESPONSE_BYTES
        probe_output = bytes(raw_limit + 101)
        artifact = self._assert_failure_evidence(
            name="final-read-2",
            mode="reopen",
            statements=statements,
            postgres=postgres,
            probe_output=probe_output,
            expected_error="stdout exceeds the bounded response size",
        )
        self.assertEqual(artifact["probe"]["raw_stdout_total_bytes"], raw_limit + 101)
        self.assertEqual(artifact["probe"]["raw_stdout_truncated"], True)
        self.assertEqual(len(bytes.fromhex(artifact["probe"]["raw_stdout_hex"])), raw_limit)

    def _assert_failure_evidence(
        self,
        *,
        name: str,
        mode: str,
        statements: tuple[object, ...],
        postgres: tuple[bytes, ...],
        probe_output: bytes,
        expected_error: str,
    ) -> dict[str, object]:
        with tempfile.TemporaryDirectory(prefix="bloodpg-history-evidence-test-") as temporary:
            evidence_dir = Path(temporary) / "evidence"
            evidence_dir.mkdir(mode=0o700)
            execution = check.ProbeExecution(
                raw_output=probe_output,
                returncode=0,
                stderr=b"",
                execution_error=None,
            )
            with patch.object(check, "capture_probe_execution", return_value=execution):
                with self.assertRaises(check.DifferentialMismatch) as raised:
                    check.split_probe_session_and_preserve(
                        Path("/usr/bin/true"),
                        mode,
                        Path(temporary) / "probe-root",
                        tuple(statement.sql for statement in statements),
                        evidence_dir=evidence_dir,
                        seed=3,
                        name=name,
                        statements=statements,
                        postgres_responses=postgres,
                    )
            self.assertIn(expected_error, str(raised.exception))
            evidence_path = evidence_dir / f"seed-3-{name}.json"
            self.assertEqual(stat.S_IMODE(evidence_path.stat().st_mode), 0o600)
            artifact = json.loads(evidence_path.read_text(encoding="utf-8"))
            self.assertEqual(artifact["seed"], 3)
            self.assertEqual(artifact["session"], name)
            self.assertEqual([item["sql"] for item in artifact["statements"]], [s.sql for s in statements])
            self.assertEqual(
                [item["postgres_raw_reply_hex"] for item in artifact["statements"]],
                [reply.hex() for reply in postgres],
            )
            self.assertIn(artifact["probe"]["validation_error"], str(raised.exception))
            return artifact


def _literal_select(*, table_oid: int) -> bytes:
    descriptor = struct.pack("!H", 1) + b"?column?\0" + struct.pack("!IhIhih", table_oid, 0, 23, 4, -1, 0)
    row = struct.pack("!Hi", 1, 2) + b"42"
    return (
        check.history.frame(b"T", descriptor)
        + check.history.frame(b"D", row)
        + check.history.frame(b"C", b"SELECT 1\0")
        + check.history.frame(b"Z", b"I")
    )


if __name__ == "__main__":
    unittest.main()
