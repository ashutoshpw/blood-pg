"""Offline controls for the Linux COMMIT send-failure controller."""

from __future__ import annotations

from pathlib import Path
import unittest

import check


DATABASE_ROOT = Path("/tmp/root")


def trace_send(payload: bytes, result: str) -> str:
    encoded = "".join(f"\\x{byte:02x}" for byte in payload)
    return (
        f' sendto(0<UNIX-STREAM:[1]>, "{encoded}", {len(payload)}, '
        f"MSG_NOSIGNAL, NULL, 0) = {result}\n"
    )


def trace_database_call(syscall: str, path: bytes, result: str) -> str:
    return f" {syscall}(4<{path.decode('ascii')}>) = {result}\n"


def trace_control_sync() -> str:
    return trace_database_call("fsync", b"/tmp/root/database/control", "0")


def trace_wal_sync() -> str:
    return trace_database_call("fsync", b"/tmp/root/database/wal", "0")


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
    def failed(self, trace: str, *, returncode: int = 1, stderr: bytes | None = None):
        return check.verify_failed_send_trace(
            trace,
            database_root=DATABASE_ROOT,
            returncode=returncode,
            stdout=b"",
            stderr=check.EXPECTED_EPIPE_STDERR if stderr is None else stderr,
        )

    def test_strace_hex_buffer_and_plain_fd_path_are_decoded(self) -> None:
        expected = check.expected_commit_bytes()
        path = b"/tmp/root/database/control"
        parsed = check.parse_trace(
            trace_send(expected, str(len(expected))) + trace_control_sync()
        )
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0].payloads, (expected,))
        self.assertEqual(parsed[0].errno, None)
        self.assertEqual(parsed[1].fd_paths, (path,))
        encoded_path = "".join(f"\\x{byte:02x}" for byte in path)
        encoded = check.parse_trace(f" fsync(4<{encoded_path}>) = 0\n")
        self.assertEqual(encoded[0].fd_paths, (path,))

    def test_clean_control_requires_two_successful_commit_sends(self) -> None:
        result = valid_trace(str(len(check.expected_commit_bytes())))
        self.assertIs(
            check.verify_clean_send_trace(result, database_root=DATABASE_ROOT),
            check.SendOutcome.SUCCESS,
        )

    def test_clean_control_rejects_an_epipe_send(self) -> None:
        with self.assertRaises(check.CheckError):
            check.verify_clean_send_trace(
                valid_trace("-1 EPIPE (Broken pipe)"), database_root=DATABASE_ROOT
            )

    def test_failed_case_requires_exact_target_epipe_after_baseline(self) -> None:
        self.assertIs(
            self.failed(valid_trace("-1 EPIPE (Broken pipe)")),
            check.SendOutcome.EPIPE,
        )

    def test_successful_target_send_is_a_blocker(self) -> None:
        with self.assertRaises(check.CheckBlocked):
            self.failed(valid_trace(str(len(check.expected_commit_bytes()))))

    def test_failed_send_with_zero_exit_is_rejected_as_false_success(self) -> None:
        with self.assertRaises(check.CheckError):
            self.failed(valid_trace("-1 EPIPE (Broken pipe)"), returncode=0)

    def test_negative_signal_returncode_is_a_blocker_without_trace_signal_line(self) -> None:
        with self.assertRaises(check.CheckBlocked):
            self.failed(valid_trace("-1 EPIPE (Broken pipe)"), returncode=-11)

    def test_strace_signal_event_is_a_blocker(self) -> None:
        trace = valid_trace("-1 EPIPE (Broken pipe)") + "+++ killed by SIGPIPE +++\n"
        with self.assertRaises(check.CheckBlocked):
            self.failed(trace)

    def test_unexpected_epipe_diagnostic_is_rejected(self) -> None:
        with self.assertRaises(check.CheckError):
            self.failed(
                valid_trace("-1 EPIPE (Broken pipe)"),
                stderr=b"blood failure: std.os.Errno\nunexpected\n",
            )

    def test_failed_database_fsync_is_rejected_even_before_later_success(self) -> None:
        failed_sync = trace_database_call(
            "fsync", b"/tmp/root/database/control", "-1 EIO (Input/output error)"
        )
        trace = valid_trace("-1 EPIPE (Broken pipe)").replace(
            trace_wal_sync(), failed_sync + trace_wal_sync(), 1
        )
        with self.assertRaisesRegex(check.CheckError, "fsync failed with EIO"):
            self.failed(trace)

    def test_failed_database_mutation_is_rejected(self) -> None:
        failed_write = trace_database_call(
            "pwrite64", b"/tmp/root/database/wal", "-1 EIO (Input/output error)"
        )
        trace = valid_trace("-1 EPIPE (Broken pipe)").replace(
            trace_wal_sync(), failed_write + trace_wal_sync(), 1
        )
        with self.assertRaisesRegex(check.CheckError, "pwrite64 failed with EIO"):
            self.failed(trace)

    def test_failed_database_close_is_rejected(self) -> None:
        failed_close = trace_database_call(
            "close", b"/tmp/root/database/control", "-1 EIO (Input/output error)"
        )
        trace = valid_trace("-1 EPIPE (Broken pipe)").replace(
            trace_wal_sync(), failed_close + trace_wal_sync(), 1
        )
        with self.assertRaisesRegex(check.CheckError, "close failed with EIO"):
            self.failed(trace)

    def test_swapped_final_barrier_order_is_rejected(self) -> None:
        trace = valid_trace("-1 EPIPE (Broken pipe)").replace(
            trace_wal_sync() + trace_control_sync(),
            trace_control_sync() + trace_wal_sync(),
            1,
        )
        with self.assertRaisesRegex(check.CheckError, "final WAL/control/control barriers"):
            self.failed(trace)

    def test_rejected_trace_never_enters_recovery(self) -> None:
        failed_sync = trace_database_call(
            "fsync", b"/tmp/root/database/control", "-1 EIO (Input/output error)"
        )
        trace = valid_trace("-1 EPIPE (Broken pipe)").replace(
            trace_wal_sync(), failed_sync + trace_wal_sync(), 1
        )
        recovery_calls: list[str] = []
        with self.assertRaises(check.CheckError):
            check.verify_trace_then_recover(
                trace,
                check.verify_failed_send_trace,
                lambda: recovery_calls.append("snapshot and SQL reopen"),
                database_root=DATABASE_ROOT,
                returncode=1,
                stdout=b"",
                stderr=check.EXPECTED_EPIPE_STDERR,
            )
        self.assertEqual(recovery_calls, [])

    def test_client_ledger_counts_only_complete_client_bytes(self) -> None:
        complete = check.expected_commit_bytes()
        ledger = check.ClientLedger(()).record(
            "baseline", complete, read_shutdown_before_request=False
        )
        ledger = ledger.record("target", None, read_shutdown_before_request=True)
        check.expect_client_ledger(
            ledger,
            target_acknowledged=False,
            expected_acknowledgments=1,
            context="unit ledger control",
        )
        self.assertIsNone(ledger.entries[1].raw)

    def test_offline_negative_controls_pass(self) -> None:
        self.assertGreaterEqual(check.negative_controls(), 14)


if __name__ == "__main__":
    unittest.main()
