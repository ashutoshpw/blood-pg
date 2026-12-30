"""Parser and negative-control coverage for the Linux I/O error runner."""

from __future__ import annotations

from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from check import (  # type: ignore[import-not-found]
    CONTROL_BYTES,
    DATA_BYTES,
    FILE_NAMES,
    MAX_WAL_BYTES,
    PUBLISH_ERROR_STDERR,
    ChildRun,
    CheckError,
    EventTarget,
    MisidentifiedInjection,
    _assert_failed_child,
    _assert_no_post_error_mutation,
    _communicate_bounded,
    _injected_event,
    _parse_trace,
    _require_errno,
    _require_target,
    _record_failure_report,
    _snapshot_root,
    _terminate_process_group,
)


class TraceTargetTests(unittest.TestCase):
    def test_parses_strace_fork_pid_prefix(self) -> None:
        trace = "39124 fsync(5</tmp/private-run/database/wal>) = 0\n"

        events = _parse_trace(trace)

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].syscall, "fsync")
        self.assertEqual(events[0].path, "/tmp/private-run/database/wal")

    def test_exact_injected_positional_write_matches_baseline_target(self) -> None:
        root = Path("/tmp/private-run")
        trace = (
            'pwrite64(7</tmp/private-run/database/wal>, "\\0\\0\\0\\0", 4, 512) '
            '= -1 EIO (Input/output error) (INJECTED)\n'
        )
        events = _parse_trace(trace)
        event = _injected_event(events, "exact match")
        target = EventTarget(
            phase="final transaction WAL write",
            syscall="pwrite64",
            ordinal=1,
            file_name="wal",
            offset=512,
            count=4,
            baseline_line_index=18,
            baseline_fd=7,
        )

        _require_target(event, target, root)

    def test_requires_exact_injected_errno(self) -> None:
        trace = (
            'pwrite64(7</tmp/private-run/database/wal>, "x", 1, 512) '
            '= -1 ENOSPC (No space left on device) (INJECTED)\n'
        )
        event = _injected_event(_parse_trace(trace), "ENOSPC injection")

        _require_errno(event, "ENOSPC", "ENOSPC injection")
        with self.assertRaisesRegex(MisidentifiedInjection, "errno expected EIO, got 'ENOSPC'"):
            _require_errno(event, "EIO", "wrong-errno control")

    def test_rejects_misidentified_file_path(self) -> None:
        root = Path("/tmp/private-run")
        trace = (
            'pwrite64(7</tmp/private-run/database/control>, "x", 1, 551) '
            '= -1 EIO (Input/output error) (INJECTED)\n'
        )
        event = _injected_event(_parse_trace(trace), "wrong file")
        target = EventTarget("marker write", "pwrite64", 1, "wal", 512, 4, 18, 7)

        with self.assertRaisesRegex(MisidentifiedInjection, "path expected"):
            _require_target(event, target, root)

    def test_rejects_misidentified_offset(self) -> None:
        root = Path("/tmp/private-run")
        trace = (
            'pwrite64(7</tmp/private-run/database/wal>, "xxxx", 4, 0) '
            '= -1 EIO (Input/output error) (INJECTED)\n'
        )
        event = _injected_event(_parse_trace(trace), "wrong phase offset")
        target = EventTarget("final transaction WAL write", "pwrite64", 3, "wal", 512, 4, 18, 7)

        with self.assertRaisesRegex(MisidentifiedInjection, "ordinal expected 3.*offset expected 512"):
            _require_target(event, target, root)

    def test_rejects_wrong_control_sync_phase_on_same_file(self) -> None:
        root = Path("/tmp/private-run")
        trace = (
            'fsync(5</tmp/private-run/database/control>) = -1 EIO '
            '(Input/output error) (INJECTED)\n'
        )
        event = _injected_event(_parse_trace(trace), "wrong control barrier")
        target = EventTarget("final marker sync", "fsync", 4, "control", None, None, 47, 5)

        with self.assertRaisesRegex(MisidentifiedInjection, "ordinal expected 4"):
            _require_target(event, target, root)

    def test_rejects_trace_without_strace_injected_marker(self) -> None:
        trace = 'fsync(5</tmp/private-run/database/control>) = -1 EIO (Input/output error)\n'

        with self.assertRaisesRegex(CheckError, "expected exactly one strace-injected syscall"):
            _injected_event(_parse_trace(trace), "missing injection marker")

    def test_rejects_more_than_one_injected_syscall(self) -> None:
        trace = (
            'fsync(5</tmp/private-run/database/wal>) = -1 EIO (Input/output error) (INJECTED)\n'
            'fsync(6</tmp/private-run/database/control>) = -1 EIO (Input/output error) (INJECTED)\n'
        )

        with self.assertRaisesRegex(CheckError, "found 2"):
            _injected_event(_parse_trace(trace), "duplicate injection")


class FailedChildTests(unittest.TestCase):
    def test_requires_exact_exit_one_and_expected_diagnostic(self) -> None:
        successful_error = ChildRun(1, b"", PUBLISH_ERROR_STDERR, "", ())
        _assert_failed_child(successful_error, "publish", PUBLISH_ERROR_STDERR)

        signal_crash = ChildRun(-signal.SIGSEGV, b"", PUBLISH_ERROR_STDERR, "", ())
        with self.assertRaisesRegex(CheckError, "expected exit 1"):
            _assert_failed_child(signal_crash, "signal crash", PUBLISH_ERROR_STDERR)

        unrelated_failure = ChildRun(1, b"", b"blood failure: unrelated.Error\n", "", ())
        with self.assertRaisesRegex(CheckError, "unexpected diagnostic"):
            _assert_failed_child(unrelated_failure, "wrong error", PUBLISH_ERROR_STDERR)

    def test_rejects_database_mutation_after_injected_error(self) -> None:
        root = Path("/tmp/private-run")
        events = _parse_trace(
            'pwrite64(7</tmp/private-run/database/wal>, "x", 1, 512) '
            '= -1 EIO (Input/output error) (INJECTED)\n'
            'fsync(7</tmp/private-run/database/wal>) = 0\n'
        )
        with self.assertRaisesRegex(CheckError, "mutation or barrier happened after injected error"):
            _assert_no_post_error_mutation(events, events[0], root, "post-error mutation")

    def test_failure_report_write_error_is_combined_with_original_error(self) -> None:
        evidence = Path("/tmp/private-evidence")
        with mock.patch("check._write_json", side_effect=CheckError("disk full")):
            description = _record_failure_report(evidence, "original failure")
        self.assertIn("original failure", description)
        self.assertIn("could not preserve failure.json: disk full", description)


class SnapshotBoundsTests(unittest.TestCase):
    def _create_root(self, root: Path, wal_size: int) -> Path:
        database = root / "database"
        database.mkdir(mode=0o700)
        sizes = {
            "control": CONTROL_BYTES,
            "data": DATA_BYTES,
            "lock": 0,
            "wal": wal_size,
        }
        self.assertEqual(set(FILE_NAMES), set(sizes))
        for name in FILE_NAMES:
            path = database / name
            with path.open("wb") as handle:
                handle.truncate(sizes[name])
            path.chmod(0o600)
        return database

    def test_rejects_oversized_wal_before_reading_any_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-snapshot-test-") as temporary:
            root = Path(temporary)
            self._create_root(root, MAX_WAL_BYTES + 1)

            with mock.patch("check.os.read") as read_file:
                with self.assertRaisesRegex(CheckError, "file image size .*wal is outside"):
                    _snapshot_root(root)
                read_file.assert_not_called()

    def test_rejects_non_regular_file_before_reading_any_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-snapshot-test-") as temporary:
            root = Path(temporary)
            database = self._create_root(root, 0)
            (database / "wal").unlink()
            (database / "wal").symlink_to("/dev/null")

            with mock.patch("check.os.read") as read_file:
                with self.assertRaisesRegex(CheckError, "unexpected file kind or owner"):
                    _snapshot_root(root)
                read_file.assert_not_called()


class ProcessGroupCleanupTests(unittest.TestCase):
    def _start_private_group(self, directory: Path) -> tuple[subprocess.Popen[bytes], Path, Path]:
        marker = directory / "grandchild-survived"
        pid_file = directory / "grandchild.pid"
        grandchild_code = (
            "import pathlib,time; time.sleep(0.6); "
            f"pathlib.Path({str(marker)!r}).write_text('survived')"
        )
        parent_code = (
            "import pathlib,subprocess,sys,time; "
            f"child=subprocess.Popen([sys.executable,'-c',{grandchild_code!r}]); "
            f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid)); "
            "time.sleep(30)"
        )
        process = subprocess.Popen(
            [sys.executable, "-c", parent_code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            umask=0o077,
        )
        deadline = time.monotonic() + 2
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(pid_file.exists(), "private test child did not launch its grandchild")
        return process, marker, pid_file

    def test_timeout_kills_entire_private_group(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-timeout-test-") as temporary:
            process, marker, _ = self._start_private_group(Path(temporary))
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    _communicate_bounded(process, None, 0.1)
                _communicate_bounded(process, None, 2)
                time.sleep(0.7)
                self.assertFalse(marker.exists(), "grandchild survived timeout process-group cleanup")
            finally:
                _terminate_process_group(process)

    def test_interruption_kills_entire_private_group(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-interrupt-test-") as temporary:
            process, marker, _ = self._start_private_group(Path(temporary))
            try:
                with mock.patch.object(process, "communicate", side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        _communicate_bounded(process, None, 2)
                _communicate_bounded(process, None, 2)
                time.sleep(0.7)
                self.assertFalse(marker.exists(), "grandchild survived interruption process-group cleanup")
            finally:
                _terminate_process_group(process)


if __name__ == "__main__":
    unittest.main()
