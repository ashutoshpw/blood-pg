"""Offline negative controls for the relay and client-only COMMIT ledger."""

from __future__ import annotations

import unittest

import check


class ClientLedgerTests(unittest.TestCase):
    def setUp(self) -> None:
        frames = check.socket_helpers.command_response(b"COMMIT", b"I")
        self.full = b"".join(check._backend_frame_bytes(frame) for frame in frames)
        self.command_only = check._backend_frame_bytes(frames[0])

    def test_full_command_and_ready_are_acknowledged_from_client_bytes(self) -> None:
        ledger = check.client_commit_ledger(self.full, eof=True)
        self.assertEqual(ledger.state, check.ClientTerminalState.ACKNOWLEDGED)
        self.assertTrue(ledger.acknowledged)
        self.assertFalse(ledger.ambiguous)

    def test_empty_eof_stays_unacknowledged_and_ambiguous(self) -> None:
        ledger = check.client_commit_ledger(b"", eof=True)
        self.assertEqual(ledger.state, check.ClientTerminalState.NO_BYTES_EOF)
        self.assertFalse(ledger.acknowledged)
        self.assertTrue(ledger.ambiguous)

    def test_command_complete_without_ready_is_incomplete_and_ambiguous(self) -> None:
        ledger = check.client_commit_ledger(self.command_only, eof=True)
        self.assertEqual(ledger.state, check.ClientTerminalState.INCOMPLETE_EOF)
        self.assertFalse(ledger.acknowledged)
        self.assertTrue(ledger.ambiguous)

    def test_partial_ready_header_remains_incomplete(self) -> None:
        ledger = check.client_commit_ledger(self.command_only + b"Z\x00", eof=True)
        self.assertEqual(ledger.state, check.ClientTerminalState.INCOMPLETE_EOF)
        self.assertTrue(ledger.ambiguous)

    def test_wrong_ready_status_is_not_an_acknowledgment(self) -> None:
        wrong = b"".join(
            check._backend_frame_bytes(frame)
            for frame in check.socket_helpers.command_response(b"COMMIT", b"T")
        )
        ledger = check.client_commit_ledger(wrong, eof=True)
        self.assertEqual(ledger.state, check.ClientTerminalState.INVALID_EOF)
        self.assertFalse(ledger.acknowledged)
        self.assertTrue(ledger.ambiguous)

    def test_open_empty_client_stream_is_pending(self) -> None:
        ledger = check.client_commit_ledger(b"", eof=False)
        self.assertEqual(ledger.state, check.ClientTerminalState.PENDING)
        self.assertFalse(ledger.acknowledged)


class RelayObservationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.frames = check.socket_helpers.command_response(b"COMMIT", b"I")
        self.raw = b"".join(check._backend_frame_bytes(frame) for frame in self.frames)

    def test_relay_requires_complete_backend_commit_before_selecting_delivery(self) -> None:
        check.observe_backend_commit(self.raw)
        with self.assertRaisesRegex(AssertionError, "complete backend COMMIT reply"):
            check.observe_backend_commit(self.raw[:-1])

    def test_zero_delivery_drops_every_client_byte_after_backend_observation(self) -> None:
        self.assertEqual(check.select_delivery(self.raw, check.Delivery.ZERO), b"")

    def test_command_only_delivery_withholds_ready_for_query(self) -> None:
        command = check._backend_frame_bytes(self.frames[0])
        delivered = check.select_delivery(self.raw, check.Delivery.COMMAND_ONLY)
        self.assertEqual(delivered, command)
        self.assertEqual(self.raw[: len(command)], command)
        self.assertNotEqual(delivered, self.raw)

    def test_exact_delivery_validator_rejects_command_tag_only(self) -> None:
        with self.assertRaisesRegex(AssertionError, "client bytes differ"):
            check.require_exact_client_delivery(
                self.raw,
                b"C",
                eof=True,
                delivery=check.Delivery.COMMAND_ONLY,
            )

    def test_exact_delivery_validator_rejects_ready_tag_without_body(self) -> None:
        command = check._backend_frame_bytes(self.frames[0])
        with self.assertRaisesRegex(AssertionError, "client bytes differ"):
            check.require_exact_client_delivery(
                self.raw,
                command + b"Z",
                eof=True,
                delivery=check.Delivery.COMMAND_ONLY,
            )

    def test_exact_delivery_validator_requires_eof_for_full_control(self) -> None:
        with self.assertRaisesRegex(AssertionError, "did not observe EOF"):
            check.require_exact_client_delivery(
                self.raw,
                self.raw,
                eof=False,
                delivery=check.Delivery.FULL,
            )

    def test_exact_delivery_validator_accepts_scheduled_zero_delivery_and_eof(self) -> None:
        check.require_exact_client_delivery(
            self.raw,
            b"",
            eof=True,
            delivery=check.Delivery.ZERO,
        )

    def test_full_control_delivers_the_exact_complete_reply(self) -> None:
        self.assertEqual(check.select_delivery(self.raw, check.Delivery.FULL), self.raw)

    def test_relay_rejects_wrong_ready_status_as_complete_observation(self) -> None:
        wrong = b"".join(
            check._backend_frame_bytes(frame)
            for frame in check.socket_helpers.command_response(b"COMMIT", b"T")
        )
        with self.assertRaisesRegex(AssertionError, "complete backend COMMIT reply"):
            check.select_delivery(wrong, check.Delivery.FULL)


class RepairedDataReferenceTests(unittest.TestCase):
    def test_repeated_last_byte_drift_is_rejected_against_clean_reference(self) -> None:
        reference = bytes((index % 251) + 1 for index in range(check.DATA_BYTES))
        changed = bytearray(reference)
        changed[65_535] ^= 0x01
        for label in ("first repair", "second repair"):
            with self.subTest(label=label):
                with self.assertRaisesRegex(AssertionError, "byte 65535"):
                    check.require_repaired_data_matches_reference(label, bytes(changed), reference)


if __name__ == "__main__":
    unittest.main()
