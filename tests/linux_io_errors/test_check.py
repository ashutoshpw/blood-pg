"""Parser and negative-control coverage for the Linux EIO runner."""

from __future__ import annotations

from pathlib import Path
import unittest

from check import (  # type: ignore[import-not-found]
    CheckError,
    EventTarget,
    MisidentifiedInjection,
    _injected_event,
    _parse_trace,
    _require_target,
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


if __name__ == "__main__":
    unittest.main()
