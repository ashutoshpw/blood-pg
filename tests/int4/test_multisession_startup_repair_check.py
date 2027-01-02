"""Offline controls for the startup-time partial-repair controller."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path
import signal
import sys
import tempfile
from types import SimpleNamespace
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


class RoutingAndCaptureTests(unittest.TestCase):
    def test_premature_sideband_and_peer_bytes_are_preserved(self) -> None:
        event_reader, event_writer = startup_repair.socket.socketpair()
        peer_reader, peer_writer = startup_repair.socket.socketpair()
        try:
            event_reader.setblocking(False)
            peer_reader.setblocking(False)
            event_writer.sendall(b"R")
            event_capture = bytearray(b"P")
            with self.assertRaisesRegex(
                startup_repair.StartupRepairCheckError,
                "unexpected sideband bytes",
            ):
                startup_repair._assert_event_quiet(
                    event_reader,
                    event_capture,
                    "test premature R",
                )
            self.assertEqual(bytes(event_capture), b"PR")

            received = {"A": bytearray(), "B": bytearray()}
            peer_writer.sendall(b"R")
            with self.assertRaisesRegex(
                startup_repair.StartupRepairCheckError,
                "A received bytes before R",
            ):
                startup_repair._assert_no_peer_bytes_captured(
                    (("A", peer_reader), ("B", peer_reader)),
                    received,
                    "test premature peer response",
                )
            self.assertEqual(bytes(received["A"]), b"R")
        finally:
            event_reader.close()
            event_writer.close()
            peer_reader.close()
            peer_writer.close()

    def test_run_boundary_routes_three_distinct_probes_by_role(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-startup-repair-routing-") as temporary:
            parent = Path(temporary)
            probes = tuple(_executable(parent / name, "raise SystemExit(0)\n") for name in (
                "publication-probe",
                "recovery-only-probe",
                "startup-repair-probe",
            ))
            publication, recovery, startup_probe = probes
            reference = parent / "clean-reference"
            reference.mkdir(mode=0o700)
            published_root = parent / "published-root"
            published_root.mkdir(mode=0o700)
            boundary = startup_repair.check.Boundary.MARKER_SYNCED_REPLY_LOST
            trace = _trace(parent)
            calls: dict[str, object] = {}

            def fake_run_controller(
                executable: Path,
                selected: startup_repair.check.Boundary,
                *,
                post_kill_repair: object,
            ) -> object:
                calls["controller"] = (executable, selected)
                return post_kill_repair(executable, published_root, selected, trace)

            def fake_post_kill_repair(
                publication_arg: Path,
                recovery_arg: Path,
                root_arg: Path,
                selected: startup_repair.check.Boundary,
                observed_trace: startup_repair.check.ControllerTrace,
            ) -> Path:
                calls["repair"] = (publication_arg, recovery_arg, root_arg, selected, observed_trace)
                return reference

            def fake_startup_repair(
                startup_arg: Path,
                reopen_arg: Path,
                reference_arg: Path,
                selected: startup_repair.check.Boundary,
                observed_trace: startup_repair.check.ControllerTrace,
            ) -> tuple[int, ...]:
                calls["startup"] = (
                    startup_arg,
                    reopen_arg,
                    reference_arg,
                    selected,
                    observed_trace,
                )
                return (12472, 12472)

            with (
                mock.patch.object(
                    startup_repair.check,
                    "run_controller",
                    side_effect=fake_run_controller,
                ),
                mock.patch.object(
                    startup_repair.repair_check,
                    "run_post_kill_repair",
                    side_effect=fake_post_kill_repair,
                ),
                mock.patch.object(
                    startup_repair,
                    "run_stopped_startup_repair",
                    side_effect=fake_startup_repair,
                ),
            ):
                result = startup_repair.run_boundary(
                    publication,
                    recovery,
                    startup_probe,
                    boundary,
                )

            self.assertEqual(result, reference)
            self.assertEqual(calls["controller"], (publication, boundary))
            repair_call = calls["repair"]
            self.assertEqual(repair_call[:4], (publication, recovery, published_root, boundary))
            startup_call = calls["startup"]
            self.assertEqual(
                startup_call[:4],
                (startup_probe, publication, reference, boundary),
            )
            self.assertIs(startup_call[4], trace)
            self.assertEqual(len(set(probes)), 3)

    def test_both_new_clean_reopens_use_the_supplied_publication_probe(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-startup-repair-reopens-") as temporary:
            parent = Path(temporary)
            publication = _executable(parent / "clean-publication", "raise SystemExit(0)\n")
            root = parent / "startup-repair-root"
            root.mkdir(mode=0o700)
            reference = _reference_snapshot()
            dirty = startup_repair.repair_build.dirty_complement(reference.data)
            partial = startup_repair.check_linux.FileSnapshot(
                reference.control,
                reference.wal,
                reference.data[:1021] + dirty[1021:],
            )
            trace = _trace(parent)
            commands: list[tuple[str, ...]] = []

            def clean_reopen(
                command: tuple[str, ...],
                _root: Path,
                _timeout: float,
                _trace: startup_repair.check.ControllerTrace,
            ) -> startup_repair.check.CommandCapture:
                commands.append(command)
                return startup_repair.check.CommandCapture(
                    command,
                    b"MSL_RECOVERED_END=12472\n",
                    b"",
                    0,
                )

            with (
                mock.patch.object(
                    startup_repair.check,
                    "_run_bounded_command",
                    side_effect=clean_reopen,
                ),
                mock.patch.object(
                    startup_repair.check.check_linux,
                    "read_layout",
                    return_value=reference,
                ),
            ):
                ends = startup_repair._run_two_clean_reopens(
                    publication,
                    root,
                    reference,
                    partial,
                    trace,
                    "route-check",
                )

            self.assertEqual(ends, (12472, 12472))
            self.assertEqual(len(commands), 2)
            self.assertTrue(
                all(command[0] == str(publication) for command in commands)
            )
            self.assertTrue(all(command[1] == "reopen-interrupt" for command in commands))


class StartupStopNegativeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-startup-repair-test-")
        self.parent = Path(self.temporary.name)
        self.reference_root = self.parent / "reference"
        _make_root(self.reference_root)
        self.reopen_probe = _executable(self.parent / "publication-probe", "raise SystemExit(1)\n")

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
                self.reopen_probe,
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
                self.reopen_probe,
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

    def test_wrong_stop_signal_is_rejected(self) -> None:
        status = SimpleNamespace(
            si_pid=123,
            si_code=os.CLD_STOPPED,
            si_status=signal.SIGTSTP,
        )
        with self.assertRaisesRegex(startup_repair.check.CheckError, "expected SIGSTOP"):
            startup_repair.check._wait_status_state(status, "synthetic-boundary")

    def test_premature_peer_response_is_recorded_on_failure(self) -> None:
        source = (
            _packet_reader_source()
            + "if not startup(a_fd) or not startup(b_fd):\n    raise SystemExit(2)\n"
            + "import fcntl, signal\n"
            + "lock = os.open(os.path.join(sys.argv[4], 'database', 'lock'), os.O_RDWR)\n"
            + "fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            + "os.write(event_fd, b'P')\n"
            + "if os.read(event_fd, 1) != b'p':\n    raise SystemExit(4)\n"
            + "os.write(a_fd, b'R')\n"
            + f"os.write(2, {startup_repair.STARTUP_REPAIR_STOP_MARKER!r})\n"
            + "os.kill(os.getpid(), signal.SIGSTOP)\n"
            + "time.sleep(10)\n"
        )
        candidate = _executable(self.parent / "startup-early-peer", source)
        trace = _trace(self.parent)

        with self.assertRaisesRegex(startup_repair.StartupRepairCheckError, "A received bytes before R"):
            startup_repair.run_stopped_startup_repair(
                candidate,
                self.reopen_probe,
                self.reference_root,
                trace.boundary,
                trace,
                marker_timeout=0.5,
                stop_timeout=0.5,
                kill_timeout=1.0,
            )

        run = trace.post_kill_metadata["startup_repair_runs"]["startup-repair-after_marker_sync"]
        self.assertEqual(run["peer_received_hex"], {"A": "52", "B": ""})
        self.assertEqual(run["events_hex"], "50")
        self.assertEqual(run["reaped"], True)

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
                    self.reopen_probe,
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
