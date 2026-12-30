"""Offline negative controls for Linux half-close and acknowledgment checks."""

from __future__ import annotations

import struct
import unittest

import check


class BackendStreamTests(unittest.TestCase):
    def test_decodes_complete_frames_from_bytes_drained_to_eof(self) -> None:
        frames = check.socket_helpers.command_response(b"COMMIT", b"I")
        raw = b"".join(
            tag + struct.pack("!I", len(body) + 4) + body for tag, body in frames
        )
        self.assertEqual(check.parse_backend_stream(raw), frames)

    def test_rejects_partial_header(self) -> None:
        with self.assertRaisesRegex(AssertionError, "inside a frame header"):
            check.parse_backend_stream(b"C\x00\x00")

    def test_rejects_partial_body(self) -> None:
        with self.assertRaisesRegex(AssertionError, "inside frame"):
            check.parse_backend_stream(b"C\x00\x00\x00\x0bCOM")

    def test_rejects_invalid_length(self) -> None:
        with self.assertRaisesRegex(AssertionError, "invalid backend frame length 3"):
            check.parse_backend_stream(b"C\x00\x00\x00\x03")


class ProcessOutcomeTests(unittest.TestCase):
    def test_accepts_exact_protocol_eof_exit(self) -> None:
        check.require_protocol_eof_exit(1, b"", check.EOF_FAILURE, "expected EOF")

    def test_rejects_clean_or_signal_exit_as_protocol_eof(self) -> None:
        for returncode in (0, -15):
            with self.subTest(returncode=returncode):
                with self.assertRaisesRegex(AssertionError, "expected 1"):
                    check.require_protocol_eof_exit(
                        returncode, b"", check.EOF_FAILURE, "wrong process outcome"
                    )

    def test_rejects_storage_error_as_protocol_eof(self) -> None:
        with self.assertRaisesRegex(AssertionError, "storage or I/O failure"):
            check.require_protocol_eof_exit(
                1,
                b"",
                b"blood failure: storage.linux_files.Error\n",
                "storage failure must not be accepted as EOF",
            )

    def test_rejects_output_from_protocol_eof_exit(self) -> None:
        with self.assertRaisesRegex(AssertionError, "wrote stdout"):
            check.require_protocol_eof_exit(
                1, b"unexpected", check.EOF_FAILURE, "no output expected"
            )


class StableImageTests(unittest.TestCase):
    def test_compares_the_complete_data_image(self) -> None:
        expected = check.interrupt_helpers.Layout(
            control=b"control", wal=b"wal", data=bytes(check.interrupt_helpers.DATA_BYTES)
        )
        changed_data = bytearray(expected.data)
        changed_data[-1] = 1
        actual = check.interrupt_helpers.Layout(
            control=expected.control, wal=expected.wal, data=bytes(changed_data)
        )
        with self.assertRaisesRegex(AssertionError, "byte 65535"):
            check.require_same_layout("full data image", actual, expected)

    def test_rejects_control_or_wal_drift(self) -> None:
        expected = check.interrupt_helpers.Layout(
            control=b"control", wal=b"wal", data=bytes(check.interrupt_helpers.DATA_BYTES)
        )
        for label, actual in (
            (
                "control",
                check.interrupt_helpers.Layout(
                    control=b"changed", wal=expected.wal, data=expected.data
                ),
            ),
            (
                "WAL",
                check.interrupt_helpers.Layout(
                    control=expected.control, wal=b"changed", data=expected.data
                ),
            ),
        ):
            with self.subTest(label=label):
                with self.assertRaisesRegex(AssertionError, f"{label} bytes changed"):
                    check.require_same_layout("certified bytes", actual, expected)

    def test_eight_negative_controls_run_in_controller(self) -> None:
        self.assertEqual(check.negative_controls(), 8)


if __name__ == "__main__":
    unittest.main()
