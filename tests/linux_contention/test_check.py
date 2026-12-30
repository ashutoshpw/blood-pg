"""Deterministic controls for the unmodified BloodPG refusal contract."""

from __future__ import annotations

from contextlib import redirect_stderr
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import check as check_module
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

    def test_import_mode_uses_merged_interrupt_reply_parser(self) -> None:
        self.assertIsNot(check_module.interrupt_check, check_module)
        self.assertEqual(check_module.interrupt_check.__name__, "linux_interrupt.check")
        with self.assertRaises(check_module.interrupt_check.CheckError):
            check_module.operation_responses(b"", 6, "invalid reply control")

    def test_trace_preservation_failure_reports_both_errors_and_path(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            case_dir = Path(temporary) / "case"
            stderr = io.StringIO()
            with (
                patch.object(
                    check_module.check_linux,
                    "_create_empty_root",
                    side_effect=RuntimeError("original setup failure"),
                ),
                patch.object(check_module, "_write_trace", side_effect=OSError("trace disk full")),
                redirect_stderr(stderr),
                self.assertRaises(CheckError) as raised,
            ):
                check_module.run_case(
                    case_dir,
                    Path("/tmp/staged-probe"),
                    Path("/tmp/clean-probe"),
                    label="artifact preservation control",
                    mode="fresh",
                    event="before_marker_write",
                    expected_outcome=check_module.Outcome.PRE_MARKER,
                    reply_count=6,
                    reference_replies=(),
                )
            self.assertIn("original setup failure", str(raised.exception))
            self.assertIn("trace disk full", str(raised.exception))
            self.assertIn(str(case_dir), stderr.getvalue())
            self.assertIn("original setup failure", stderr.getvalue())
            self.assertIn("trace disk full", stderr.getvalue())

    def test_reference_setup_failure_reports_private_workspace(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary) / "private-workspace"

            def create_workspace(prefix: str) -> str:
                workspace.mkdir(mode=0o700)
                return str(workspace)

            stderr = io.StringIO()
            with (
                patch.object(check_module.tempfile, "mkdtemp", side_effect=create_workspace),
                patch.object(
                    check_module.check_linux,
                    "_create_empty_root",
                    side_effect=RuntimeError("reference setup failure"),
                ),
                redirect_stderr(stderr),
                self.assertRaisesRegex(RuntimeError, "reference setup failure"),
            ):
                check_module.check(Path("/tmp/staged-probe"), Path("/tmp/clean-probe"))
            self.assertIn(str(workspace), stderr.getvalue())
            self.assertIn("reference setup failure", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
