"""Negative controls for the Linux corruption failure envelope."""

import signal
import subprocess
import unittest

import check as corruption_check


class FailureEnvelopeTests(unittest.TestCase):
    def test_exact_failure_bytes_with_newline_are_accepted(self) -> None:
        result = subprocess.CompletedProcess(
            ["probe"],
            1,
            stdout=b"",
            stderr=corruption_check.FAILURE_DIAGNOSTIC,
        )
        corruption_check.require_failure_envelope(result, "exact control")

    def test_extra_stderr_bytes_are_rejected(self) -> None:
        result = subprocess.CompletedProcess(
            ["probe"],
            1,
            stdout=b"",
            stderr=corruption_check.FAILURE_DIAGNOSTIC + b"unexpected\n",
        )
        with self.assertRaisesRegex(corruption_check.CheckError, "complete diagnostic bytes"):
            corruption_check.require_failure_envelope(result, "extra-stderr negative control")

    def test_signal_exit_is_rejected(self) -> None:
        result = subprocess.CompletedProcess(
            ["probe"],
            -signal.SIGSEGV,
            stdout=b"",
            stderr=corruption_check.FAILURE_DIAGNOSTIC,
        )
        with self.assertRaisesRegex(corruption_check.CheckError, "normal failure status 1"):
            corruption_check.require_failure_envelope(result, "signal negative control")


if __name__ == "__main__":
    unittest.main()
