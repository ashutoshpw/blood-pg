"""Offline regression tests for the seeded PostgreSQL differential comparator."""

from __future__ import annotations

import importlib.machinery
import importlib.util
from pathlib import Path
import sys
import struct
import unittest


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
