"""Offline controls for the Linux COMMIT send-failure controller."""

from __future__ import annotations

import unittest

import check


def trace_send(payload: bytes, result: str) -> str:
    encoded = "".join(f"\\x{byte:02x}" for byte in payload)
    return (
        f' sendto(0<UNIX-STREAM:[1]>, "{encoded}", {len(payload)}, '
        f"MSG_NOSIGNAL, NULL, 0) = {result}\n"
    )


def trace_control_sync() -> str:
    raw = b"/tmp/root/database/control"
    escaped = "".join(f"\\x{byte:02x}" for byte in raw)
    return f" fsync(4<{escaped}>) = 0\n"


def trace_wal_sync() -> str:
    raw = b"/tmp/root/database/wal"
    escaped = "".join(f"\\x{byte:02x}" for byte in raw)
    return f" fsync(5<{escaped}>) = 0\n"


def valid_trace(target_result: str) -> str:
    commit = check.expected_commit_bytes()
    update = b"".join(
        check.reply_loss._backend_frame_bytes(frame)
        for frame in check.socket_helpers.command_response(b"UPDATE 1", b"T")
    )
    return (
        trace_send(update, str(len(update)))
        + trace_send(commit, str(len(commit)))
        + trace_send(update, str(len(update)))
        + trace_wal_sync()
        + trace_control_sync()
        + trace_control_sync()
        + trace_send(commit, target_result)
    )


class TraceControls(unittest.TestCase):
    def test_strace_hex_buffer_is_decoded(self) -> None:
        expected = check.expected_commit_bytes()
        parsed = check.parse_trace(trace_send(expected, str(len(expected))))
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0].payloads, (expected,))
        self.assertEqual(parsed[0].errno, None)

    def test_clean_control_requires_two_successful_commit_sends(self) -> None:
        check.verify_clean_send_trace(valid_trace(str(len(check.expected_commit_bytes()))))

    def test_clean_control_rejects_an_epipe_send(self) -> None:
        with self.assertRaises(check.CheckError):
            check.verify_clean_send_trace(valid_trace("-1 EPIPE (Broken pipe)"))

    def test_failed_case_requires_exact_target_epipe_after_baseline(self) -> None:
        self.assertIs(
            check.verify_failed_send_trace(
                valid_trace("-1 EPIPE (Broken pipe)"), returncode=1, stdout=b""
            ),
            check.SendOutcome.EPIPE,
        )

    def test_successful_target_send_is_a_blocker(self) -> None:
        with self.assertRaises(check.CheckBlocked):
            check.verify_failed_send_trace(
                valid_trace(str(len(check.expected_commit_bytes()))),
                returncode=0,
                stdout=b"",
            )

    def test_failed_send_with_zero_exit_is_rejected_as_false_success(self) -> None:
        with self.assertRaises(check.CheckError):
            check.verify_failed_send_trace(
                valid_trace("-1 EPIPE (Broken pipe)"), returncode=0, stdout=b""
            )

    def test_sigpipe_is_reported_without_masking(self) -> None:
        trace = valid_trace("? ERESTARTSYS (To be restarted if SA_RESTART is set)")
        trace += "--- SIGPIPE {si_signo=SIGPIPE, si_code=SI_USER} ---\n"
        self.assertIs(
            check.verify_failed_send_trace(trace, returncode=141, stdout=b""),
            check.SendOutcome.SIGPIPE,
        )

    def test_client_ledger_counts_only_complete_client_bytes(self) -> None:
        complete = check.expected_commit_bytes()
        ledger = check.ClientLedger(()).record(
            "baseline", complete, read_shutdown_before_request=False
        )
        ledger = ledger.record(
            "target", None, read_shutdown_before_request=True
        )
        check.expect_client_ledger(
            ledger,
            target_acknowledged=False,
            expected_acknowledgments=1,
            context="unit ledger control",
        )
        self.assertIsNone(ledger.entries[1].raw)

    def test_offline_negative_controls_pass(self) -> None:
        self.assertEqual(check.negative_controls(), 8)


if __name__ == "__main__":
    unittest.main()
