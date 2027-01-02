"""Offline controls for the startup-time partial-repair controller."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path
import signal
import sys
import tempfile
import unittest
from unittest import mock


TEST_DIR = Path(__file__).resolve().parent
if str(TEST_DIR) not in sys.path:
    sys.path.insert(0, str(TEST_DIR))

import multisession_startup_repair_check as startup_repair  # noqa: E402


def _make_root(root: Path, data: bytes | None = None) -> None:
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)
    database = root / startup_repair.check_linux.DATABASE_NAME
    database.mkdir(mode=0o700)
    os.chmod(database, 0o700)
    if data is None:
        data = bytes(index % 256 for index in range(startup_repair.repair_build.DATA_FILE_BYTES))
    files = {
        "lock": b"",
        "control": b"BPGCTL01"
        + bytes(startup_repair.check_linux.CONTROL_BYTES - len(b"BPGCTL01")),
        "wal": b"test-wal",
        "data": data,
    }
    for name, image in files.items():
        path = database / name
        path.write_bytes(image)
        os.chmod(path, 0o600)


def _executable(path: Path, source: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + source, encoding="utf-8")
    path.chmod(0o700)
    return path


def _trace(parent: Path) -> startup_repair.check.ControllerTrace:
    trace = startup_repair.check.ControllerTrace(
        startup_repair.check.Boundary.MARKER_SYNCED_REPLY_LOST,
        "after_marker_sync",
        private_root=parent,
    )
    return trace


def _reference_snapshot() -> startup_repair.check_linux.FileSnapshot:
    data = bytes(index % 256 for index in range(startup_repair.repair_build.DATA_FILE_BYTES))
    control = b"BPGCTL01" + bytes(startup_repair.check_linux.CONTROL_BYTES - 8)
    return startup_repair.check_linux.FileSnapshot(control, b"test-wal", data)


def _packet_reader_source() -> str:
    return (
        "import os, select, sys, time\n"
        "a_fd, b_fd, event_fd = map(int, sys.argv[1:4])\n"
        "def exact(fd, count, timeout=1.0):\n"
        "    data = bytearray()\n"
        "    deadline = time.monotonic() + timeout\n"
        "    while len(data) < count:\n"
        "        remaining = deadline - time.monotonic()\n"
        "        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:\n"
        "            return None\n"
        "        chunk = os.read(fd, count - len(data))\n"
        "        if not chunk:\n"
        "            return None\n"
        "        data.extend(chunk)\n"
        "    return bytes(data)\n"
        "def startup(fd, timeout=1.0):\n"
        "    header = exact(fd, 4, timeout)\n"
        "    if header is None:\n"
        "        return False\n"
        "    size = int.from_bytes(header, 'big')\n"
        "    if size < 8 or size > 65536:\n"
        "        return False\n"
        "    body = exact(fd, size - 4, timeout)\n"
        "    return body is not None\n"
    )


class ImageValidationTests(unittest.TestCase):
    def test_partial_image_rejects_noop_and_changed_tail(self) -> None:
        reference = _reference_snapshot()
        dirty = startup_repair.repair_build.dirty_complement(reference.data)
        written = startup_repair.repair_build.DATA_WRITE_REQUEST_CAP
        partial_data = reference.data[:written] + dirty[written:]
        partial = startup_repair.check_linux.FileSnapshot(
            reference.control,
            reference.wal,
            partial_data,
        )
        startup_repair._assert_partial_repair_image(
            reference,
            dirty,
            partial,
            written,
            "test",
        )

        changed_tail = bytearray(partial_data)
        changed_tail[written + 1] = reference.data[written + 1]
        for observed in (dirty, bytes(changed_tail)):
            with self.subTest(observed=observed[:8]), self.assertRaises(
                startup_repair.repair_build.publication_build.BuildError
            ):
                startup_repair._assert_partial_repair_image(
                    reference,
                    dirty,
                    startup_repair.check_linux.FileSnapshot(
                        reference.control,
                        reference.wal,
                        observed,
                    ),
                    written,
                    "test-negative",
                )

    def test_clean_reopen_validator_rejects_wrong_marker_end_and_image(self) -> None:
        reference = _reference_snapshot()
        dirty = startup_repair.repair_build.dirty_complement(reference.data)
        partial = startup_repair.check_linux.FileSnapshot(
            reference.control,
            reference.wal,
            reference.data[:1021] + dirty[1021:],
        )
        command = ("recovery-probe", "reopen-interrupt", "/tmp/private")

        def capture(raw: bytes) -> startup_repair.check.CommandCapture:
            return startup_repair.check.CommandCapture(command, raw, b"", 0)

        good = (capture(b"MSL_RECOVERED_END=12472\n"), reference)
        self.assertEqual(
            startup_repair.validate_clean_reopens(reference, partial, (good, good)),
            (12472, 12472),
        )

        bad_marker = (capture(b"MSL_RECOVERED_END=12472\nextra\n"), reference)
        with self.assertRaisesRegex(startup_repair.check.CheckError, "exact recovered-end"):
            startup_repair.validate_clean_reopens(reference, partial, (bad_marker, good))

        old_end = (capture(b"MSL_RECOVERED_END=8304\n"), reference)
        with self.assertRaisesRegex(startup_repair.StartupRepairCheckError, "expected 12472"):
            startup_repair.validate_clean_reopens(reference, partial, (old_end, good))

        changed_data = bytearray(reference.data)
        changed_data[3000] ^= 0x01
        mismatched = startup_repair.check_linux.FileSnapshot(
            reference.control,
            reference.wal,
            bytes(changed_data),
        )
        with self.assertRaisesRegex(startup_repair.StartupRepairCheckError, "differs from the clean reference"):
            startup_repair.validate_clean_reopens(
                reference,
                partial,
                (good, (capture(b"MSL_RECOVERED_END=12472\n"), mismatched)),
            )


class StartupStopNegativeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-startup-repair-test-")
        self.parent = Path(self.temporary.name)
        self.reference_root = self.parent / "reference"
        _make_root(self.reference_root)
        self.recovery_probe = _executable(self.parent / "recovery-probe", "raise SystemExit(1)\n")

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_incomplete_second_startup_never_reaches_p_and_is_reaped(self) -> None:
        source = (
            _packet_reader_source()
            + "if not startup(a_fd):\n    raise SystemExit(2)\n"
            + "if not startup(b_fd, 0.05):\n    raise SystemExit(3)\n"
            + "os.write(event_fd, b'P')\n"
        )
        candidate = _executable(self.parent / "startup-incomplete", source)
        trace = _trace(self.parent)
        packet = startup_repair.socket_wire.startup()

        with self.assertRaisesRegex(startup_repair.StartupRepairCheckError, "sideband closed before marker"):
            startup_repair.run_stopped_startup_repair(
                candidate,
                self.recovery_probe,
                self.reference_root,
                trace.boundary,
                trace,
                startup_a=packet,
                startup_b=packet[:-1],
                marker_timeout=0.5,
                stop_timeout=0.05,
                kill_timeout=1.0,
            )

        run = trace.post_kill_metadata["startup_repair_runs"]["startup-repair-after_marker_sync"]
        self.assertEqual(run["events_hex"], "")
        self.assertEqual(run["peer_received_hex"], {"A": "", "B": ""})
        self.assertEqual(run["reaped"], True)
        self.assertEqual(run["pipe_drain_status"], "complete")
        self.assertEqual(run["returncode"], 3)

    def test_stop_timeout_kills_reaps_and_drains_child(self) -> None:
        source = (
            _packet_reader_source()
            + "if not startup(a_fd) or not startup(b_fd):\n    raise SystemExit(2)\n"
            + "import fcntl\n"
            + "lock = os.open(os.path.join(sys.argv[4], 'database', 'lock'), os.O_RDWR)\n"
            + "fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            + "os.write(event_fd, b'P')\n"
            + "if os.read(event_fd, 1) != b'p':\n    raise SystemExit(4)\n"
            + f"os.write(2, {startup_repair.STARTUP_REPAIR_STOP_MARKER!r})\n"
            + "time.sleep(10)\n"
        )
        candidate = _executable(self.parent / "startup-no-stop", source)
        trace = _trace(self.parent)

        with self.assertRaisesRegex(startup_repair.check.CheckError, "did not enter SIGSTOP"):
            startup_repair.run_stopped_startup_repair(
                candidate,
                self.recovery_probe,
                self.reference_root,
                trace.boundary,
                trace,
                marker_timeout=0.5,
                stop_timeout=0.05,
                kill_timeout=1.0,
            )

        run = trace.post_kill_metadata["startup_repair_runs"]["startup-repair-after_marker_sync"]
        self.assertEqual(run["killed"], True)
        self.assertEqual(run["reaped"], True)
        self.assertEqual(run["returncode"], -signal.SIGKILL)
        self.assertEqual(run["pipe_drain_status"], "complete")
        self.assertEqual(run["stderr_hex"], startup_repair.STARTUP_REPAIR_STOP_MARKER.hex())
        self.assertEqual(run["events_hex"], "50")

    def test_cleanup_failure_is_reported_after_bounded_reap_and_capture(self) -> None:
        source = (
            _packet_reader_source()
            + "if not startup(a_fd) or not startup(b_fd):\n    raise SystemExit(2)\n"
            + "import fcntl\n"
            + "lock = os.open(os.path.join(sys.argv[4], 'database', 'lock'), os.O_RDWR)\n"
            + "fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            + "os.write(event_fd, b'P')\n"
            + "if os.read(event_fd, 1) != b'p':\n    raise SystemExit(4)\n"
            + "time.sleep(10)\n"
        )
        candidate = _executable(self.parent / "startup-cleanup-failure", source)
        trace = _trace(self.parent)
        original_cleanup = startup_repair.startup_check._cleanup_candidate_process

        def cleanup_with_injected_error(*args: object, **kwargs: object) -> object:
            evidence = original_cleanup(*args, **kwargs)
            return type(evidence)(
                wait_returncode=evidence.wait_returncode,
                reaped=evidence.reaped,
                pipe_drain_status="failed",
                kill_attempts=evidence.kill_attempts,
                errors=(*evidence.errors, "injected cleanup pipe drain failure"),
                stdout=evidence.stdout,
                stderr=evidence.stderr,
            )

        with mock.patch.object(
            startup_repair.startup_check,
            "_cleanup_candidate_process",
            side_effect=cleanup_with_injected_error,
        ):
            with self.assertRaisesRegex(
                startup_repair.StartupRepairCheckError,
                "injected cleanup pipe drain failure",
            ):
                startup_repair.run_stopped_startup_repair(
                    candidate,
                    self.recovery_probe,
                    self.reference_root,
                    trace.boundary,
                    trace,
                    marker_timeout=0.5,
                    stop_timeout=0.05,
                    kill_timeout=1.0,
                )

        run = trace.post_kill_metadata["startup_repair_runs"]["startup-repair-after_marker_sync"]
        self.assertEqual(run["reaped"], True)
        self.assertIn("injected cleanup pipe drain failure", run["cleanup_errors"])
        self.assertEqual(run["returncode"], -signal.SIGKILL)


if __name__ == "__main__":
    unittest.main()
