"""Synthetic controller controls using an independent, controlled child double."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import check_linux
from test_ledger import command_response, missing_created_response, select_response


class ControlledChild:
    """Produce local files and wire replies without running a Blood executable."""

    def __init__(
        self,
        terminal: str = "COMMIT",
        *,
        nonzero_mode: str | None = None,
        stderr_mode: str | None = None,
        timeout_mode: str | None = None,
        malformed_reopen: int | None = None,
        extra_file: bool = False,
        oversize_wal: bool = False,
        mutate_wal_on_reopen: int | None = None,
        mutate_control_on_reopen: int | None = None,
        bad_file_mode: bool = False,
        repair_reopens: tuple[int, ...] = (1, 2),
        change_reopen_data: int | None = None,
        all_zero_repair_on: int | None = None,
        initial_data: bytes | None = None,
    ) -> None:
        self.terminal = terminal
        self.nonzero_mode = nonzero_mode
        self.stderr_mode = stderr_mode
        self.timeout_mode = timeout_mode
        self.malformed_reopen = malformed_reopen
        self.extra_file = extra_file
        self.oversize_wal = oversize_wal
        self.mutate_wal_on_reopen = mutate_wal_on_reopen
        self.mutate_control_on_reopen = mutate_control_on_reopen
        self.bad_file_mode = bad_file_mode
        self.repair_reopens = repair_reopens
        self.change_reopen_data = change_reopen_data
        self.all_zero_repair_on = all_zero_repair_on
        self.calls: list[tuple[str, Path, bytes, int]] = []
        self.reopen_count = 0
        self.initial_data = initial_data if initial_data is not None else bytes(check_linux.DATA_BYTES)
        self.repaired_data = bytes(index % 251 for index in range(check_linux.DATA_BYTES))

    def __call__(self, command: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        mode = command[1]
        root = Path(command[2])
        input_bytes = kwargs["input"]
        assert isinstance(input_bytes, bytes)
        assert kwargs["umask"] == 0
        assert kwargs["timeout"] == check_linux.PROCESS_TIMEOUT_SECONDS
        assert kwargs["capture_output"] is True
        assert kwargs["check"] is False
        self.calls.append((mode, root, input_bytes, kwargs["umask"]))

        if mode == self.timeout_mode:
            raise subprocess.TimeoutExpired(command, check_linux.PROCESS_TIMEOUT_SECONDS)

        if mode == "fresh":
            self._create_layout(root)
            stdout = self._operation_replies()
            if self.extra_file:
                (root / check_linux.DATABASE_NAME / "unexpected").write_bytes(b"extra")
        elif mode == "reopen":
            self.reopen_count += 1
            data_path = root / check_linux.DATABASE_NAME / "data"
            wal_path = root / check_linux.DATABASE_NAME / "wal"
            control_path = root / check_linux.DATABASE_NAME / "control"
            if self.reopen_count == self.mutate_wal_on_reopen:
                wal_path.write_bytes(wal_path.read_bytes() + b"mutation")
            if self.reopen_count == self.mutate_control_on_reopen:
                control = bytearray(control_path.read_bytes())
                control[8] ^= 0x01
                control_path.write_bytes(control)
            if self.reopen_count in self.repair_reopens:
                data = self.repaired_data
                if self.reopen_count == self.all_zero_repair_on:
                    data = bytes(check_linux.DATA_BYTES)
                if self.reopen_count == self.change_reopen_data:
                    data = bytes([data[0] ^ 1]) + data[1:]
                data_path.write_bytes(data)
            stdout = self._recovery_replies()
            if self.reopen_count == self.malformed_reopen:
                stdout += b"bad"
        else:
            raise AssertionError(f"unexpected mode {mode!r}")

        returncode = 9 if mode == self.nonzero_mode else 0
        stderr = b"synthetic child stderr" if mode == self.stderr_mode else b""
        return subprocess.CompletedProcess(command, returncode, stdout, stderr)

    def _create_layout(self, root: Path) -> None:
        database = root / check_linux.DATABASE_NAME
        database.mkdir(mode=0o700)
        database.chmod(0o700)
        images = {
            "lock": b"",
            "control": b"BPGCTL01" + bytes(check_linux.CONTROL_BYTES - 8),
            "wal": (
                b"W" * (check_linux.MAX_WAL_BYTES + 1)
                if self.oversize_wal
                else b"synthetic committed WAL bytes"
            ),
            "data": self.initial_data,
        }
        for name, image in images.items():
            path = database / name
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(image)
            path.chmod(0o600)
        if self.bad_file_mode:
            (database / "control").chmod(0o644)

    def _operation_replies(self) -> bytes:
        operations = (
            command_response("CREATE TABLE", "I"),
            command_response("INSERT 0 1", "I"),
            command_response("BEGIN", "T"),
            command_response("UPDATE 1", "T"),
            command_response("CREATE TABLE", "T"),
            command_response("INSERT 0 1", "T"),
            command_response(self.terminal, "I"),
        )
        return b"".join(operations)

    def _recovery_replies(self) -> bytes:
        if self.terminal == "COMMIT":
            return select_response(16_384, 7, 80) + select_response(16_385, 9, 90)
        return select_response(16_384, 7, 70) + missing_created_response()


class LinuxProcessControllerTests(unittest.TestCase):
    def run_scenario(self, terminal: str, child: ControlledChild | None = None) -> str:
        with tempfile.TemporaryDirectory(prefix="process-ledger-double-") as temporary:
            workspace = Path(temporary).resolve(strict=True)
            executable = workspace / "controlled-child"
            return check_linux.check_scenario(
                executable,
                workspace,
                terminal,
                spawn=child or ControlledChild(terminal),
            )

    def test_controlled_commit_and_rollback_run_fresh_then_two_reopens(self) -> None:
        for terminal, expected in (("COMMIT", "published"), ("ROLLBACK", "unpublished")):
            with self.subTest(terminal=terminal):
                child = ControlledChild(terminal)
                state = self.run_scenario(terminal, child)
                self.assertEqual(state, expected)
                self.assertEqual([mode for mode, _, _, _ in child.calls], ["fresh", "reopen", "reopen"])
                self.assertEqual(len({root for _, root, _, _ in child.calls}), 1)
                self.assertTrue(all(call[2].endswith(b"X\0\0\0\x04") for call in child.calls))
                self.assertTrue(all(call[3] == 0 for call in child.calls))

    def test_repairs_zero_initialized_data(self) -> None:
        child = ControlledChild(initial_data=bytes(check_linux.DATA_BYTES))
        self.assertEqual(self.run_scenario("COMMIT", child), "published")

    def test_repairs_stale_nonzero_initial_data(self) -> None:
        stale = bytes([0x5A]) * check_linux.DATA_BYTES
        child = ControlledChild(initial_data=stale)
        self.assertEqual(self.run_scenario("COMMIT", child), "published")

    def test_rejects_nonzero_child_exit(self) -> None:
        child = ControlledChild(nonzero_mode="fresh")
        with self.assertRaisesRegex(check_linux.CheckError, "exited 9"):
            self.run_scenario("COMMIT", child)

    def test_rejects_stderr_from_successful_child(self) -> None:
        child = ControlledChild(stderr_mode="fresh")
        with self.assertRaisesRegex(check_linux.CheckError, "wrote to stderr"):
            self.run_scenario("COMMIT", child)

    def test_rejects_child_timeout(self) -> None:
        child = ControlledChild(timeout_mode="reopen")
        with self.assertRaisesRegex(check_linux.CheckError, "exceeded 10s timeout"):
            self.run_scenario("COMMIT", child)

    def test_rejects_malformed_stdout_from_reopen(self) -> None:
        child = ControlledChild(malformed_reopen=1)
        with self.assertRaisesRegex(check_linux.CheckError, "truncated backend frame header"):
            self.run_scenario("COMMIT", child)

    def test_rejects_unexpected_database_entry(self) -> None:
        child = ControlledChild(extra_file=True)
        with self.assertRaisesRegex(check_linux.CheckError, "database file set differs"):
            self.run_scenario("COMMIT", child)

    def test_rejects_oversize_wal_from_stat_before_read(self) -> None:
        child = ControlledChild(oversize_wal=True)
        with self.assertRaisesRegex(check_linux.CheckError, "wal file stat size"):
            self.run_scenario("COMMIT", child)

    def test_rejects_non_private_file_mode(self) -> None:
        child = ControlledChild(bad_file_mode=True)
        with self.assertRaisesRegex(check_linux.CheckError, "file mode.*expected 0600"):
            self.run_scenario("COMMIT", child)

    def test_rejects_wal_change_across_reopen(self) -> None:
        child = ControlledChild(mutate_wal_on_reopen=1)
        with self.assertRaisesRegex(check_linux.CheckError, "WAL bytes changed"):
            self.run_scenario("COMMIT", child)

    def test_rejects_control_change_across_reopen(self) -> None:
        child = ControlledChild(mutate_control_on_reopen=1)
        with self.assertRaisesRegex(check_linux.CheckError, "control bytes changed"):
            self.run_scenario("COMMIT", child)

    def test_rejects_unrepaired_derived_bytes(self) -> None:
        child = ControlledChild(repair_reopens=())
        with self.assertRaisesRegex(check_linux.CheckError, "did not replace the known dirty"):
            self.run_scenario("COMMIT", child)

    def test_rejects_all_zero_repaired_data(self) -> None:
        child = ControlledChild(all_zero_repair_on=1)
        with self.assertRaisesRegex(check_linux.CheckError, "all-zero derived data"):
            self.run_scenario("COMMIT", child)

    def test_rejects_data_drift_on_second_reopen(self) -> None:
        child = ControlledChild(change_reopen_data=2)
        with self.assertRaisesRegex(check_linux.CheckError, "bytes changed across the second"):
            self.run_scenario("COMMIT", child)


if __name__ == "__main__":
    unittest.main()
