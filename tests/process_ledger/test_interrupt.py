"""Synthetic interrupt-controller checks using a local controlled executable."""

from __future__ import annotations

import os
from pathlib import Path
import signal
import sys
import tempfile
import unittest

import check_interrupt
import check_linux
from ledger import Outcome, RecoveryState
from test_ledger import command_response, missing_created_response, select_response


OPERATIONS = (
    command_response("CREATE TABLE", "I"),
    command_response("INSERT 0 1", "I"),
    command_response("BEGIN", "T"),
    command_response("UPDATE 1", "T"),
    command_response("CREATE TABLE", "T"),
    command_response("INSERT 0 1", "T"),
    command_response("COMMIT", "I"),
)
PUBLISHED_RECOVERY = (
    select_response(16_384, 7, 80),
    select_response(16_385, 9, 90),
)
UNPUBLISHED_RECOVERY = (
    select_response(16_384, 7, 70),
    missing_created_response(),
)
def controlled_program(behavior: str = "normal") -> bytes:
    source = f'''#!{sys.executable}
import fcntl
import os
from pathlib import Path
import sys
import time

BEHAVIOR = {behavior!r}
OPERATIONS = {OPERATIONS!r}
PUBLISHED = {PUBLISHED_RECOVERY!r}
UNPUBLISHED = {UNPUBLISHED_RECOVERY!r}
REPAIR_IMAGE = bytes(index % 251 for index in range(65_536))

mode, root = sys.argv[1:3]
event = sys.argv[3] if len(sys.argv) == 4 else None
database = Path(root) / "database"
input_bytes = sys.stdin.buffer.read()
sys.stderr.buffer.flush()

def write_new(path, data):
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        view = memoryview(data)
        while view:
            count = os.write(descriptor, view)
            view = view[count:]
    finally:
        os.close(descriptor)

def write_data(data):
    with open(database / "data", "r+b", buffering=0) as handle:
        handle.seek(0)
        handle.write(data)

def acquire_lock():
    descriptor = os.open(database / "lock", os.O_RDWR)
    if BEHAVIOR != "no_lock":
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return descriptor

def stop_and_block():
    if BEHAVIOR == "no_stop":
        while True:
            time.sleep(3600)
    if BEHAVIOR == "wrong_stop":
        os.write(2, b"STOP wrong_event\\n")
    else:
        os.write(2, b"STOP " + event.encode("ascii") + b"\\n")
    if BEHAVIOR == "extra_stderr":
        os.write(2, b"extra\\n")
    if BEHAVIOR == "exit_after_stop":
        return
    while True:
        time.sleep(3600)

if mode == "fresh":
    database.mkdir(mode=0o700)
    control = b"BPGCTL01" + bytes(65_536 - 8)
    if event is None or event in ("before_marker_sync", "after_marker_sync", "before_reply", "after_reply"):
        control = control[:-1] + b"\\x01"
    write_new(database / "lock", b"")
    write_new(database / "control", control)
    write_new(database / "wal", b"controlled synthetic WAL")
    write_new(database / "data", bytes(65_536))
    if event is None:
        os.write(1, b"".join(OPERATIONS))
    else:
        lock_descriptor = acquire_lock()
        count = 7 if event == "after_reply" else 6
        os.write(1, b"".join(OPERATIONS[:count]))
        stop_and_block()
elif mode == "reopen":
    if event is not None:
        lock_descriptor = acquire_lock()
        if event == "after_repair_write":
            write_data(REPAIR_IMAGE[: len(REPAIR_IMAGE) // 2] + bytes(len(REPAIR_IMAGE) // 2))
        elif event in ("before_repair_sync", "after_repair_sync"):
            write_data(REPAIR_IMAGE)
        if BEHAVIOR == "repair_stdout":
            os.write(1, b"unexpected")
        stop_and_block()
    else:
        write_data(REPAIR_IMAGE)
        selected = PUBLISHED if (database / "control").read_bytes()[-1] else UNPUBLISHED
        os.write(1, b"".join(selected))
else:
    raise SystemExit(29)
'''
    return source.encode()


def make_executable(directory: Path, behavior: str = "normal") -> Path:
    executable = directory / "controlled-bloodpg"
    executable.write_bytes(controlled_program(behavior))
    executable.chmod(0o700)
    return executable.resolve(strict=True)


class InterruptControllerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="process-interrupt-double-")
        self.workspace = Path(self.temporary.name).resolve(strict=True)
        self.binary = make_executable(self.workspace)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def scenario(self, kind: str, event: str, binary: Path | None = None):
        return check_interrupt.check_scenario(
            binary or self.binary,
            self.binary,
            self.workspace,
            kind,
            event,
        )

    def test_publication_event_order_and_ledger_classification(self) -> None:
        self.assertEqual(
            check_interrupt.PUBLICATION_EVENTS,
            (
                "before_wal_write",
                "after_wal_write",
                "before_wal_sync",
                "after_wal_sync",
                "before_body_write",
                "after_body_write",
                "before_body_sync",
                "after_body_sync",
                "before_marker_write",
                "after_marker_write",
                "before_marker_sync",
                "after_marker_sync",
                "before_reply",
                "after_reply",
            ),
        )
        for event in check_interrupt.PUBLICATION_EVENTS:
            with self.subTest(event=event):
                report = self.scenario("publication", event)
                outcome = check_interrupt.outcome_for_publication_event(event)
                self.assertIs(report.outcome, outcome)
                expected = (
                    RecoveryState.UNPUBLISHED
                    if outcome is Outcome.PRE_MARKER or event == "after_marker_write"
                    else RecoveryState.PUBLISHED
                )
                self.assertIs(report.recovered_state, expected)
                self.assertEqual(report.recovery_pass_count, 2)
                self.assertEqual(report.commit_acknowledged, event == "after_reply")

    def test_all_repair_interrupts_reopen_twice_and_keep_commit_acknowledged(self) -> None:
        self.assertEqual(
            check_interrupt.REPAIR_EVENTS,
            (
                "before_repair_write",
                "after_repair_write",
                "before_repair_sync",
                "after_repair_sync",
            ),
        )
        for event in check_interrupt.REPAIR_EVENTS:
            with self.subTest(event=event):
                report = self.scenario("repair", event)
                self.assertIs(report.outcome, Outcome.CLEAN)
                self.assertIs(report.recovered_state, RecoveryState.PUBLISHED)
                self.assertTrue(report.commit_acknowledged)
                self.assertEqual(report.recovery_pass_count, 2)

    def test_supervisor_uses_exact_argv_stdin_and_requires_sigkill(self) -> None:
        root = self.workspace / "direct-root"
        root.mkdir(mode=0o700)
        capture = check_interrupt.supervise_interruption(
            self.binary,
            "fresh",
            root,
            "before_wal_write",
            check_linux.QUERY_PREFIX + ("COMMIT",),
        )
        self.assertEqual(capture.command, (str(self.binary), "fresh", str(root), "before_wal_write"))
        self.assertEqual(capture.stdin, check_linux.query_stream(check_linux.QUERY_PREFIX + ("COMMIT",)))
        self.assertEqual(capture.returncode, -signal.SIGKILL)
        self.assertTrue(capture.stop_verified)
        self.assertTrue(capture.lock_contended)
        self.assertEqual(capture.stderr, b"STOP before_wal_write\n")
        self.assertEqual(len(check_linux.split_at_ready(capture.stdout, 6, "controlled stop")), 6)

    def test_rejects_wrong_stop_event(self) -> None:
        binary = make_executable(self.workspace, "wrong_stop")
        root = self.workspace / "wrong-stop-root"
        root.mkdir(mode=0o700)
        with self.assertRaisesRegex(check_interrupt.CheckError, "stop event mismatch"):
            check_interrupt.supervise_interruption(
                binary,
                "fresh",
                root,
                "before_wal_write",
                check_linux.QUERY_PREFIX + ("COMMIT",),
            )

    def test_rejects_extra_stderr_after_stop(self) -> None:
        binary = make_executable(self.workspace, "extra_stderr")
        root = self.workspace / "extra-stderr-root"
        root.mkdir(mode=0o700)
        with self.assertRaisesRegex(check_interrupt.CheckError, "stderr was not exactly"):
            check_interrupt.supervise_interruption(
                binary,
                "fresh",
                root,
                "before_wal_write",
                check_linux.QUERY_PREFIX + ("COMMIT",),
            )

    def test_rejects_a_child_that_does_not_hold_the_lock(self) -> None:
        binary = make_executable(self.workspace, "no_lock")
        root = self.workspace / "unlocked-root"
        root.mkdir(mode=0o700)
        with self.assertRaisesRegex(check_interrupt.CheckError, "did not retain the exclusive lock"):
            check_interrupt.supervise_interruption(
                binary,
                "fresh",
                root,
                "before_wal_write",
                check_linux.QUERY_PREFIX + ("COMMIT",),
            )

    def test_rejects_a_child_that_exits_instead_of_blocking(self) -> None:
        binary = make_executable(self.workspace, "exit_after_stop")
        root = self.workspace / "early-exit-root"
        root.mkdir(mode=0o700)
        with self.assertRaisesRegex(
            check_interrupt.CheckError,
            "exited instead of blocking|did not retain the exclusive lock|not reaped with SIGKILL",
        ):
            check_interrupt.supervise_interruption(
                binary,
                "fresh",
                root,
                "before_wal_write",
                check_linux.QUERY_PREFIX + ("COMMIT",),
            )

    def test_rejects_timeout_before_stop(self) -> None:
        binary = make_executable(self.workspace, "no_stop")
        root = self.workspace / "timeout-root"
        root.mkdir(mode=0o700)
        with self.assertRaisesRegex(check_interrupt.CheckError, "deadline waiting"):
            check_interrupt.supervise_interruption(
                binary,
                "fresh",
                root,
                "before_wal_write",
                check_linux.QUERY_PREFIX + ("COMMIT",),
                timeout_seconds=0.05,
            )

    def test_rejects_stdout_from_interrupted_repair(self) -> None:
        binary = make_executable(self.workspace, "repair_stdout")
        with self.assertRaisesRegex(check_interrupt.CheckError, "interrupted repair emitted stdout"):
            self.scenario("repair", "before_repair_write", binary)

    def test_failure_artifacts_keep_mount_images_and_actual_ledger(self) -> None:
        scenario_parent = self.workspace / "preserved"
        scenario_parent.mkdir(mode=0o700)
        binary = make_executable(self.workspace, "repair_stdout")
        with self.assertRaisesRegex(check_interrupt.CheckError, "interrupted repair emitted stdout"):
            check_interrupt.check_scenario(
                binary,
                self.binary,
                scenario_parent,
                "repair",
                "before_repair_write",
                preserve_failures=True,
            )
        evidence = scenario_parent / "repair-before_repair_write" / "failure-artifacts"
        self.assertTrue((evidence / "schedule.json").is_file())
        self.assertTrue((evidence / "ledger.json").is_file())
        self.assertTrue((evidence / "captures").is_dir())
        self.assertTrue((evidence / "images" / "after-interrupted-repair" / "data.bin").is_file())
        self.assertEqual(evidence.stat().st_mode & 0o777, 0o700)


if __name__ == "__main__":
    unittest.main()
