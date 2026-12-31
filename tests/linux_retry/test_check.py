"""Offline controls for the real Linux SQL retry evidence checker."""

from __future__ import annotations

import hashlib
import signal
import unittest


import check as retry_check
import check_interrupt as supervision
import check_linux


class StoppedPublicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.baseline = check_linux.FileSnapshot(
            control=retry_check._fixture_control((20, 40)),
            wal=b"P" * 40,
            data=b"D" * check_linux.DATA_BYTES,
        )
        self.stopped = check_linux.FileSnapshot(
            control=retry_check._fixture_control((20, 40), staged=True),
            wal=b"P" * 40 + b"L" * 30,
            data=self.baseline.data,
        )

    def test_published_boundary_ignores_staged_body(self) -> None:
        self.assertEqual(retry_check.published_boundary(self.stopped.control), (2, 40))

    def test_stopped_snapshot_has_real_suffix_after_old_certified_end(self) -> None:
        self.assertEqual(retry_check.validate_stopped_snapshot(self.baseline, self.stopped), 40)

    def test_stopped_snapshot_rejects_marker_that_was_written(self) -> None:
        control = bytearray(self.stopped.control)
        control[retry_check._slot_offset(2) + 39] = retry_check.PUBLICATION_MARKER
        changed = check_linux.FileSnapshot(bytes(control), self.stopped.wal, self.stopped.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_stopped_snapshot(self.baseline, changed)

    def test_stopped_snapshot_rejects_missing_stale_suffix(self) -> None:
        short = check_linux.FileSnapshot(self.stopped.control, self.baseline.wal, self.stopped.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_stopped_snapshot(self.baseline, short)

    def test_stopped_snapshot_rejects_changed_certified_prefix(self) -> None:
        changed_wal = b"X" + self.stopped.wal[1:]
        changed = check_linux.FileSnapshot(self.stopped.control, changed_wal, self.stopped.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_stopped_snapshot(self.baseline, changed)

    def test_control_boundary_rejects_marker_hole(self) -> None:
        control = bytearray(self.stopped.control)
        control[retry_check._slot_offset(0) + 39] = 0
        with self.assertRaises(retry_check.CheckError):
            retry_check.published_boundary(bytes(control))

    def test_control_boundary_rejects_nonzero_padding(self) -> None:
        control = bytearray(self.stopped.control)
        control[-1] = 1
        with self.assertRaises(retry_check.CheckError):
            retry_check.published_boundary(bytes(control))


class RetryAppendTests(unittest.TestCase):
    def setUp(self) -> None:
        self.stale = check_linux.FileSnapshot(
            control=retry_check._fixture_control((20, 40), staged=True),
            wal=b"P" * 40 + b"L" * 30,
            data=b"D" * check_linux.DATA_BYTES,
        )
        self.clean = check_linux.FileSnapshot(
            control=retry_check._fixture_control((20, 40, 50)),
            wal=b"P" * 40 + b"S" * 10,
            data=b"R" * check_linux.DATA_BYTES,
        )
        self.retried = check_linux.FileSnapshot(
            control=self.clean.control,
            wal=self.clean.wal + self.stale.wal[50:],
            data=self.clean.data,
        )

    def test_retry_replaces_from_old_end_and_preserves_trailing_bytes(self) -> None:
        self.assertEqual(
            retry_check.validate_retry_publication(self.stale, self.retried, self.clean, 40),
            (30, 10, 20),
        )

    def test_retry_rejects_append_at_stale_eof(self) -> None:
        appended_at_eof = check_linux.FileSnapshot(
            self.clean.control,
            self.stale.wal + self.clean.wal[40:],
            self.clean.data,
        )
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_publication(self.stale, appended_at_eof, self.clean, 40)

    def test_retry_rejects_truncation_at_new_end(self) -> None:
        truncated = check_linux.FileSnapshot(self.clean.control, self.clean.wal, self.clean.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_publication(self.stale, truncated, self.clean, 40)

    def test_retry_rejects_changed_stale_trailing_byte(self) -> None:
        wal = bytearray(self.retried.wal)
        wal[-1] ^= 1
        changed = check_linux.FileSnapshot(self.retried.control, bytes(wal), self.retried.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_publication(self.stale, changed, self.clean, 40)

    def test_retry_rejects_control_mismatch(self) -> None:
        changed = check_linux.FileSnapshot(self.stale.control, self.retried.wal, self.retried.data)
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_publication(self.stale, changed, self.clean, 40)

    def test_retry_rejects_data_mismatch(self) -> None:
        changed = check_linux.FileSnapshot(
            self.retried.control,
            self.retried.wal,
            b"X" * check_linux.DATA_BYTES,
        )
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_publication(self.stale, changed, self.clean, 40)


class ReplyEvidenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.prefix = tuple(
            retry_check.history_check.command_response(command, status)
            for command, status in retry_check.EXPECTED_PREFIX
        )
        self.retry = tuple(
            retry_check.history_check.command_response(command, status)
            for command, status in retry_check.EXPECTED_RETRY
        )
        self.capture = supervision.ProcessCapture(
            command=("probe", "fresh", "/tmp/private", retry_check.EVENT),
            stdin=check_linux.query_stream(retry_check.BASE_QUERIES + ("COMMIT",)),
            stdout=b"".join(self.prefix),
            stderr=b"STOP before_marker_write\n",
            returncode=-signal.SIGKILL,
            stop_verified=True,
            lock_contended=True,
            killed_by_supervisor=True,
        )

    def test_exact_stopped_prefix_has_no_commit_reply(self) -> None:
        self.assertEqual(
            retry_check.require_interrupted_commit(self.capture, self.prefix, "test stop"), self.prefix
        )

    def test_stopped_prefix_rejects_any_complete_commit_reply(self) -> None:
        self.capture.stdout += self.retry[-1]
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_interrupted_commit(self.capture, self.prefix, "test stop")

    def test_stopped_prefix_rejects_wrong_stop_marker(self) -> None:
        self.capture.stderr = b"STOP after_marker_write\n"
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_interrupted_commit(self.capture, self.prefix, "test stop")

    def test_retry_reply_requires_complete_commit(self) -> None:
        self.assertEqual(retry_check.require_retry_responses(b"".join(self.retry), "test retry"), self.retry)
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_retry_responses(b"".join(self.retry[:-1]), "missing commit")

    def test_retry_reply_requires_idle_ready_status(self) -> None:
        bad = self.retry[:-1] + (retry_check.history_check.command_response("COMMIT", "T"),)
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_retry_responses(b"".join(bad), "wrong commit status")

    def test_retry_state_rejects_stale_effects(self) -> None:
        missing_created = retry_check.EXPECTED_MISSING_CREATED
        retry_check.validate_retry_recovery(
            (retry_check.history_check.expected_rows_response({7: 71}, "I"), missing_created),
            missing_created,
            "valid retry",
        )
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_recovery(
                (retry_check.history_check.expected_rows_response({7: 80}, "I"), missing_created),
                missing_created,
                "old long effect",
            )
        with self.assertRaises(retry_check.CheckError):
            retry_check.validate_retry_recovery(
                (
                    retry_check.history_check.expected_rows_response({7: 71}, "I"),
                    retry_check.history_check.expected_rows_response({9: 90}, "I"),
                ),
                missing_created,
                "created table leaked",
            )

    def test_checker_negative_control_set_is_live(self) -> None:
        self.assertEqual(retry_check.run_negative_controls(), 14)


class DerivedImageTests(unittest.TestCase):
    def test_digest_helper_accepts_the_exact_complete_image(self) -> None:
        image = b"D" * check_linux.DATA_BYTES
        digest = hashlib.sha256(image).hexdigest()
        self.assertEqual(retry_check.require_data_digest(image, digest, "positive image"), digest)

    def test_identical_stale_images_on_both_roots_are_rejected(self) -> None:
        stale = b"O" * check_linux.DATA_BYTES
        self.assertEqual(stale, bytes(stale))
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_retry_data_pair(stale, bytes(stale), "identical stale images")

    def test_identical_stable_wrong_byte_on_both_roots_is_rejected(self) -> None:
        wrong = bytearray(b"R" * check_linux.DATA_BYTES)
        wrong[271] ^= 0x01
        stable_wrong = bytes(wrong)
        self.assertEqual(stable_wrong, bytes(stable_wrong))
        with self.assertRaises(retry_check.CheckError):
            retry_check.require_retry_data_pair(stable_wrong, bytes(stable_wrong), "identical wrong byte")


if __name__ == "__main__":
    unittest.main()
