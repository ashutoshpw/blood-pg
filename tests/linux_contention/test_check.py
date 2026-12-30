"""Deterministic controls for the unmodified BloodPG refusal contract."""

from __future__ import annotations

import unittest

from check import CheckError, ProcessResult, require_specific_lock_refusal


EXPECTED_DIAGNOSTIC = b"blood failure: std.sys.IoError\n"


class LockRefusalTests(unittest.TestCase):
    def test_exact_normal_lock_refusal_is_accepted(self) -> None:
        require_specific_lock_refusal(
            ProcessResult(1, b"", EXPECTED_DIAGNOSTIC, 52, 0.01),
            "accepted control",
        )

    def test_signalled_exit_is_not_accepted_as_lock_refusal(self) -> None:
        result = ProcessResult(-9, b"", EXPECTED_DIAGNOSTIC, 52, 0.01)
        with self.assertRaisesRegex(CheckError, "normal BloodPG failure status 1"):
            require_specific_lock_refusal(result, "signalled control")

    def test_unexpected_stdout_is_rejected(self) -> None:
        result = ProcessResult(1, b"partial response", EXPECTED_DIAGNOSTIC, 52, 0.01)
        with self.assertRaisesRegex(CheckError, "emitted stdout"):
            require_specific_lock_refusal(result, "stdout control")

    def test_unexpected_exit_status_is_rejected(self) -> None:
        result = ProcessResult(2, b"", EXPECTED_DIAGNOSTIC, 52, 0.01)
        with self.assertRaisesRegex(CheckError, "normal BloodPG failure status 1"):
            require_specific_lock_refusal(result, "status control")

    def test_unexpected_error_diagnostic_is_rejected(self) -> None:
        result = ProcessResult(1, b"", b"blood failure: other error\n", 52, 0.01)
        with self.assertRaisesRegex(CheckError, "expected lock I/O error type"):
            require_specific_lock_refusal(result, "diagnostic control")


if __name__ == "__main__":
    unittest.main()
