"""Small independent checks for direct partial-file evidence matching."""

from __future__ import annotations

import unittest

from check import CheckError, append_prefix_length, in_place_prefix_lengths


class PartialPrefixTests(unittest.TestCase):
    def test_append_prefix_requires_a_strict_direct_prefix(self) -> None:
        previous = b"old-wal"
        complete = previous + b"complete third record"
        observed = previous + b"com"
        self.assertEqual(append_prefix_length(previous, complete, observed, 4, "wal"), 3)

    def test_append_prefix_rejects_no_write_complete_write_and_mismatch(self) -> None:
        previous = b"old"
        complete = previous + b"transaction"
        for observed in (previous, complete, previous + b"x"):
            with self.subTest(observed=observed), self.assertRaises(CheckError):
                append_prefix_length(previous, complete, observed, 4, "wal")

    def test_in_place_prefix_accepts_only_a_nonempty_capped_prefix(self) -> None:
        old = bytes(32)
        complete = bytes(range(1, 33))
        observed = complete[:7] + old[7:]
        self.assertEqual(in_place_prefix_lengths(old, complete, observed, 11, "body"), (7,))

    def test_control_slot_with_equal_bytes_reports_all_possible_write_counts(self) -> None:
        old = bytes(32)
        complete = bytes.fromhex("00000003000061500000000000000009000000000000000384ab91030aa8e4bb")
        self.assertEqual(len(complete), 32)
        observed = complete[:11] + old[11:]
        self.assertEqual(
            in_place_prefix_lengths(old, complete, observed, 11, "control body"),
            (8, 9, 10, 11),
        )

    def test_in_place_prefix_rejects_no_write_complete_write_and_holes(self) -> None:
        old = bytes(32)
        complete = bytes(range(1, 33))
        for observed in (old, complete, complete[:4] + b"x" + old[5:]):
            with self.subTest(observed=observed), self.assertRaises(CheckError):
                in_place_prefix_lengths(old, complete, observed, 11, "body")


if __name__ == "__main__":
    unittest.main()
