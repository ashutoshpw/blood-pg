"""Focused checks for the Linux interrupt smoke harness response validation."""

from __future__ import annotations

import os
import struct
import unittest

from check import (
    EXPECTED_COMMAND_STATUS,
    MAX_CAPTURE_BYTES,
    CheckError,
    drain_available,
    parse_operation_replies,
    require_empty_stdout,
)


def command_complete(tag: str) -> bytes:
    payload = tag.encode("ascii") + b"\0"
    return b"C" + struct.pack("!I", len(payload) + 4) + payload


def ready_for_query(status: bytes) -> bytes:
    return b"Z" + struct.pack("!I", 5) + status


def operation_reply(index: int) -> bytes:
    tag, status = EXPECTED_COMMAND_STATUS[index]
    return command_complete(tag) + ready_for_query(status)


def operation_stream(count: int) -> bytes:
    return b"".join(operation_reply(index) for index in range(count))


class OperationReplyTests(unittest.TestCase):
    def test_six_reply_prefix_is_valid_without_commit(self) -> None:
        replies = parse_operation_replies(operation_stream(6), 6, "six reply prefix")

        self.assertEqual(len(replies), 6)
        self.assertEqual(replies, tuple(operation_reply(index) for index in range(6)))

    def test_seventh_reply_is_commit(self) -> None:
        replies = parse_operation_replies(operation_stream(7), 7, "complete COMMIT schedule")

        self.assertEqual(len(replies), 7)
        self.assertEqual(replies[:6], tuple(operation_reply(index) for index in range(6)))
        self.assertEqual(replies[6], operation_reply(6))

    def test_command_complete_without_ready_for_query_is_rejected(self) -> None:
        with self.assertRaisesRegex(CheckError, "bytes after its last complete ReadyForQuery"):
            parse_operation_replies(command_complete("CREATE TABLE"), 1, "missing ready")

    def test_command_complete_after_six_replies_is_rejected(self) -> None:
        raw = operation_stream(6) + command_complete("COMMIT")

        with self.assertRaisesRegex(CheckError, "bytes after its last complete ReadyForQuery"):
            parse_operation_replies(raw, 6, "trailing command")

    def test_statusless_ready_for_query_is_rejected(self) -> None:
        raw = b"Z" + struct.pack("!I", 4)

        with self.assertRaisesRegex(CheckError, "exactly one status byte"):
            parse_operation_replies(raw, 1, "statusless ready")

    def test_commit_cannot_appear_before_reply_seven(self) -> None:
        raw = operation_stream(5) + operation_reply(6) + operation_reply(5)

        with self.assertRaisesRegex(CheckError, "reply 6 expected 'INSERT 0 1'"):
            parse_operation_replies(raw, 7, "early commit")

    def test_repair_output_must_be_empty(self) -> None:
        require_empty_stdout(b"", "repair")

        with self.assertRaisesRegex(CheckError, "expected empty stdout"):
            require_empty_stdout(command_complete("COMMIT"), "repair")

    def test_pipe_drain_rejects_output_over_capture_bound(self) -> None:
        read_fd, write_fd = os.pipe()
        try:
            os.set_blocking(read_fd, False)
            os.write(write_fd, b"x")

            class PipeReader:
                def fileno(self) -> int:
                    return read_fd

            with self.assertRaisesRegex(CheckError, "captured output exceeds"):
                drain_available(
                    PipeReader(),
                    bytearray(MAX_CAPTURE_BYTES),
                    "overflow test",
                    float("inf"),
                )
        finally:
            os.close(read_fd)
            os.close(write_fd)

    def test_pipe_drain_checks_deadline(self) -> None:
        read_fd, write_fd = os.pipe()
        try:

            class PipeReader:
                def fileno(self) -> int:
                    return read_fd

            with self.assertRaisesRegex(CheckError, "output drain exceeded its deadline"):
                drain_available(PipeReader(), bytearray(), "deadline test", 0.0)
        finally:
            os.close(read_fd)
            os.close(write_fd)


if __name__ == "__main__":
    unittest.main()
