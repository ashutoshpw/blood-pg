"""Offline controls for the publication-to-repair Linux handoff."""

from __future__ import annotations

import inspect
import os
from pathlib import Path
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock


import check
import repair_build
import repair_check


def _make_root(root: Path, data_byte: int = 0x11) -> None:
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)
    database = root / check.check_linux.DATABASE_NAME
    database.mkdir(mode=0o700)
    os.chmod(database, 0o700)
    images = {
        "lock": b"",
        "control": b"BPGCTL01" + bytes(check.check_linux.CONTROL_BYTES - 8),
        "wal": b"test-wal",
        "data": bytes((data_byte,)) * check.check_linux.DATA_BYTES,
    }
    for name, image in images.items():
        path = database / name
        path.write_bytes(image)
        os.chmod(path, 0o600)


def _repair_child(path: Path, body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + body, encoding="utf-8")
    path.chmod(0o700)
    return path


class ReferenceRootTests(unittest.TestCase):
    def test_reference_copy_has_exact_bytes_private_modes_and_disjoint_inodes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="msi-repair-copy-test-") as temporary:
            parent = Path(temporary)
            original = parent / "original"
            reference = parent / "reference"
            _make_root(original)

            repair_check.copy_reference_root(original, reference)

            original_snapshot = check.check_linux.read_layout(original)
            reference_snapshot = check.check_linux.read_layout(reference)
            self.assertEqual(reference_snapshot, original_snapshot)
            original_ids = {
                repair_check._file_identity(path)
                for path in repair_check._file_paths(original).values()
            }
            reference_ids = {
                repair_check._file_identity(path)
                for path in repair_check._file_paths(reference).values()
            }
            self.assertTrue(original_ids.isdisjoint(reference_ids))
            self.assertEqual(reference.stat().st_mode & 0o777, 0o700)
            self.assertEqual((reference / "database").stat().st_mode & 0o777, 0o700)

    def test_reference_copy_rejects_bad_modes_hardlinks_and_existing_destination(self) -> None:
        with tempfile.TemporaryDirectory(prefix="msi-repair-copy-negative-") as temporary:
            parent = Path(temporary)
            original = parent / "original"
            _make_root(original)
            data = original / "database" / "data"
            outside_link = parent / "outside-data-link"
            os.link(data, outside_link)
            with self.assertRaisesRegex(check.check_linux.CheckError, "hard links"):
                repair_check.copy_reference_root(original, parent / "reference-hardlink")
            outside_link.unlink()

            os.chmod(data, 0o644)
            with self.assertRaisesRegex(check.check_linux.CheckError, "mode"):
                repair_check.copy_reference_root(original, parent / "reference-mode")
            os.chmod(data, 0o600)

            for directory in (original, original / "database"):
                os.chmod(directory, 0o755)
                with self.assertRaisesRegex(check.CheckError, "directory has mode"):
                    repair_check.copy_reference_root(
                        original, parent / "reference-directory-mode"
                    )
                os.chmod(directory, 0o700)

            existing = parent / "existing"
            _make_root(existing, data_byte=0x22)
            with self.assertRaisesRegex(check.CheckError, "overwrite"):
                repair_check.copy_reference_root(original, existing)

    def test_dirty_seed_preserves_inode_and_reads_back_all_bytes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="msi-repair-dirty-test-") as temporary:
            root = Path(temporary) / "root"
            _make_root(root)
            path = root / "database" / "data"
            identity_before = repair_check._file_identity(path)
            expected = bytes((index % 256 for index in range(repair_build.DATA_FILE_BYTES)))
            dirty = repair_build.dirty_complement(expected)

            repair_check.write_dirty_data(root, dirty)

            self.assertEqual(path.read_bytes(), dirty)
            self.assertEqual(repair_check._file_identity(path), identity_before)


class PostKillHandoffTests(unittest.TestCase):
    def test_run_controller_handoff_is_after_event_validation_before_two_reopens(self) -> None:
        source = inspect.getsource(check.run_controller)
        reaped = source.index("trace.publication_child_reaped = True")
        prefix_validated = source.index("trace.owner_prefix_validated = True")
        hook = source.index("_invoke_post_kill_repair(", prefix_validated)
        first_reopen = source.index("for pass_number in (1, 2):", hook)
        self.assertLess(reaped, prefix_validated)
        self.assertLess(prefix_validated, hook)
        self.assertLess(hook, first_reopen)

    def test_hook_waits_for_reaped_publication_and_validated_owner_prefix(self) -> None:
        with tempfile.TemporaryDirectory(prefix="msi-repair-hook-order-") as temporary:
            parent = Path(temporary)
            original = parent / "original"
            reference = parent / "reference"
            _make_root(original, data_byte=0x11)
            _make_root(reference, data_byte=0x22)
            trace = check.ControllerTrace(
                check.Boundary.MARKER_SYNCED_REPLY_LOST,
                "after_marker_sync",
                private_root=parent,
                snapshots={"stopped-child": check.check_linux.read_layout(original)},
            )
            calls: list[tuple[Path, Path, check.Boundary]] = []

            def hook(
                executable: Path,
                root: Path,
                boundary: check.Boundary,
                observed_trace: check.ControllerTrace,
            ) -> Path:
                self.assertIs(observed_trace, trace)
                calls.append((executable, root, boundary))
                return reference

            executable = parent / "probe"
            executable.write_bytes(b"probe")
            with self.assertRaisesRegex(check.CheckError, "before the publication child is reaped"):
                check._invoke_post_kill_repair(
                    hook, executable, original, trace.boundary, trace
                )
            self.assertEqual(calls, [])

            trace.publication_child_reaped = True
            with self.assertRaisesRegex(check.CheckError, "before the owner prefix is validated"):
                check._invoke_post_kill_repair(
                    hook, executable, original, trace.boundary, trace
                )
            self.assertEqual(calls, [])

            trace.owner_prefix_validated = True
            snapshot = check._invoke_post_kill_repair(
                hook, executable, original, trace.boundary, trace
            )
            self.assertEqual(snapshot, check.check_linux.read_layout(reference))
            self.assertEqual(calls, [(executable, original, trace.boundary)])
            self.assertIn("independent-reference", trace.snapshots)

    def test_hook_rejects_original_root_as_its_reference(self) -> None:
        with tempfile.TemporaryDirectory(prefix="msi-repair-hook-root-") as temporary:
            parent = Path(temporary)
            original = parent / "original"
            _make_root(original)
            trace = check.ControllerTrace(
                check.Boundary.COMMIT_ACKNOWLEDGED,
                "post_reply",
                private_root=parent,
                publication_child_reaped=True,
                owner_prefix_validated=True,
                snapshots={"stopped-child": check.check_linux.read_layout(original)},
            )
            executable = parent / "probe"
            executable.write_bytes(b"probe")
            with self.assertRaisesRegex(check.CheckError, "separate child"):
                check._invoke_post_kill_repair(
                    lambda *_args: original,
                    executable,
                    original,
                    trace.boundary,
                    trace,
                )

    def test_both_real_reopen_images_must_match_independent_reference(self) -> None:
        reference = check.check_linux.FileSnapshot(
            b"BPGCTL01" + bytes(check.check_linux.CONTROL_BYTES - 8),
            b"ref-wal",
            bytes((0x31,)) * check.check_linux.DATA_BYTES,
        )
        matching = check.check_linux.FileSnapshot(
            reference.control, reference.wal, reference.data
        )
        check.validate_independent_reference_reopens(reference, matching, matching)

        changed = check.check_linux.FileSnapshot(
            reference.control, reference.wal, bytes((0x32,)) * check.check_linux.DATA_BYTES
        )
        with self.assertRaisesRegex(check.CheckError, "reopen 2 differs"):
            check.validate_independent_reference_reopens(reference, matching, changed)


class RepairChildSupervisionTests(unittest.TestCase):
    def test_exact_stop_is_killed_and_reaped_once(self) -> None:
        marker = "MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\\n"
        body = (
            "import os, signal, time\n"
            f"os.write(2, b'{marker}')\n"
            "os.kill(os.getpid(), signal.SIGSTOP)\n"
            "time.sleep(20)\n"
        )
        with tempfile.TemporaryDirectory(prefix="msi-repair-child-ok-") as temporary:
            parent = Path(temporary)
            root = parent / "root"
            root.mkdir(mode=0o700)
            executable = _repair_child(parent / "fake-repair-probe", body)
            trace = check.ControllerTrace(
                check.Boundary.MARKER_SYNCED_REPLY_LOST,
                "after_marker_sync",
            )
            held: list[bool] = []
            written = repair_check.run_stopped_repair_probe(
                executable,
                root,
                trace,
                while_stopped=lambda: held.append(True),
                stop_timeout=1.0,
                kill_timeout=2.0,
            )
        self.assertEqual(written, 1021)
        self.assertEqual(held, [True])
        self.assertEqual(trace.post_kill_metadata["repair_returncode"], -signal.SIGKILL)
        self.assertTrue(trace.post_kill_metadata["repair_reaped"])
        self.assertEqual(len(trace.post_kill_captures), 1)
        self.assertEqual(
            trace.post_kill_captures[0][1].stderr,
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n",
        )

    def test_wrong_marker_timeout_and_wrong_stop_all_clean_up_child(self) -> None:
        cases = (
            (
                "wrong-marker",
                "import os, signal\n"
                "os.write(2, b'MSR_STOP=wrong\\n')\n"
                "os.kill(os.getpid(), signal.SIGSTOP)\n",
                1.0,
            ),
            (
                "early-exit",
                "import os\n"
                "os.write(2, b'MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\\n')\n",
                1.0,
            ),
            (
                "no-stop",
                "import os, time\n"
                "os.write(2, b'MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\\n')\n"
                "time.sleep(20)\n",
                0.03,
            ),
        )
        for label, body, timeout in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory(
                prefix="msi-repair-child-negative-"
            ) as temporary:
                parent = Path(temporary)
                root = parent / "root"
                root.mkdir(mode=0o700)
                executable = _repair_child(parent / "fake-repair-probe", body)
                trace = check.ControllerTrace(
                    check.Boundary.MARKER_SYNCED_REPLY_LOST,
                    "after_marker_sync",
                )
                with self.assertRaises(check.CheckError):
                    repair_check.run_stopped_repair_probe(
                        executable,
                        root,
                        trace,
                        while_stopped=lambda: None,
                        stop_timeout=timeout,
                        kill_timeout=2.0,
                    )
                self.assertTrue(trace.post_kill_metadata.get("repair_reaped"))
                expected_returncode = {
                    "early-exit": 0,
                    "wrong-marker": -signal.SIGKILL,
                    "no-stop": -signal.SIGKILL,
                }[label]
                self.assertEqual(
                    trace.post_kill_metadata.get("repair_returncode"), expected_returncode
                )
                self.assertEqual(len(trace.post_kill_captures), 1)

    def test_wrong_stop_signal_cleans_up_repair_child(self) -> None:
        marker = "MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\\n"
        body = (
            "import os, signal, time\n"
            f"os.write(2, b'{marker}')\n"
            "os.kill(os.getpid(), signal.SIGSTOP)\n"
            "time.sleep(20)\n"
        )
        with tempfile.TemporaryDirectory(prefix="msi-repair-child-wrong-stop-") as temporary:
            parent = Path(temporary)
            root = parent / "root"
            _make_root(root)
            expected_snapshot = check.check_linux.read_layout(root)
            executable = _repair_child(parent / "fake-repair-probe", body)
            trace = check.ControllerTrace(
                check.Boundary.MARKER_SYNCED_REPLY_LOST,
                "after_marker_sync",
            )
            original_state_check = repair_check.check._wait_status_state

            def reject_as_wrong_stop(status: object, event: str) -> str | None:
                if status is not None and getattr(status, "si_pid", 0):
                    status = SimpleNamespace(
                        si_pid=status.si_pid,
                        si_code=os.CLD_STOPPED,
                        si_status=signal.SIGTSTP,
                    )
                return original_state_check(status, event)

            with mock.patch.object(
                repair_check.check,
                "_wait_status_state",
                side_effect=reject_as_wrong_stop,
            ):
                with self.assertRaisesRegex(check.CheckError, "expected SIGSTOP"):
                    repair_check.run_stopped_repair_probe(
                        executable,
                        root,
                        trace,
                        while_stopped=lambda: self.fail("wrong stop signal reached callback"),
                        stop_timeout=1.0,
                        kill_timeout=2.0,
                    )
        self.assertEqual(trace.post_kill_metadata.get("repair_returncode"), -signal.SIGKILL)
        self.assertTrue(trace.post_kill_metadata.get("repair_reaped"))
        self.assertEqual(
            trace.post_kill_metadata["repair_waitid"]["si_status"], signal.SIGSTOP
        )
        self.assertEqual(
            trace.snapshots["repair-failure-root"],
            expected_snapshot,
        )
        self.assertEqual(len(trace.post_kill_captures), 1)


if __name__ == "__main__":
    unittest.main()
