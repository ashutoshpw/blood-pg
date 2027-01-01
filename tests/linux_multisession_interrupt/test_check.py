"""Offline controls for the fixed two-peer publication response ledger."""

from __future__ import annotations

import struct
import unittest

import check


def command_complete(tag: str) -> bytes:
    payload = tag.encode("ascii") + b"\0"
    return b"C" + struct.pack("!I", len(payload) + 4) + payload


def ready_for_query(status: bytes) -> bytes:
    return b"Z" + struct.pack("!I", 5) + status


def response(tag: str, status: bytes) -> bytes:
    return command_complete(tag) + ready_for_query(status)


def ack(operation: str, peer: str) -> check.Acknowledgment:
    tag, status = check.REPLY_SPECS[operation]
    return check.Acknowledgment(operation, peer, response(tag, status))


def acknowledged_prefix() -> tuple[check.Acknowledgment, ...]:
    return tuple(
        ack(operation, peer)
        for operation, peer in check.PREFIX_OPERATIONS
    )


def reopen(
    rows: check.Rows,
    certified_end: int,
    *,
    control: bytes = b"control-image",
    wal: bytes = b"wal-image",
    data: bytes = b"data-image",
) -> check.VerifiedReopenObservation:
    return check.VerifiedReopenObservation(rows, certified_end, control, wal, data)


def evaluate(
    boundary: check.Boundary,
    rows: check.Rows,
    certified_end: int,
    *,
    commit_bytes: bytes = b"",
    acknowledgments: tuple[check.Acknowledgment, ...] | None = None,
    reopens: tuple[check.VerifiedReopenObservation, ...] | None = None,
    wal_ends: check.WalEnds | None = None,
) -> check.ValidationReport:
    if reopens is None:
        reopens = (reopen(rows, certified_end), reopen(rows, certified_end))
    return check.validate_scenario(
        boundary,
        acknowledged_prefix() if acknowledgments is None else acknowledgments,
        commit_bytes,
        reopens,
        check.WalEnds(17, 91) if wal_ends is None else wal_ends,
    )


class ScheduleContractTests(unittest.TestCase):
    def test_fixed_prefix_tracks_both_reset_acknowledgments(self) -> None:
        self.assertEqual(
            check.PREFIX_OPERATIONS,
            (
                ("A1", "A"),
                ("A2", "A"),
                ("A3", "A"),
                ("A4", "A"),
                ("B1", "B"),
                ("B2", "B"),
            ),
        )
        self.assertEqual(check.baseline_rows(), ((1, 10), (2, 200)))
        self.assertEqual(check.REPLY_SPECS["A1"], ("UPDATE 1", b"I"))
        self.assertEqual(check.REPLY_SPECS["A2"], ("UPDATE 1", b"I"))
        self.assertEqual(check.REPLY_SPECS["A3"], ("BEGIN", b"T"))
        self.assertEqual(check.REPLY_SPECS["A4"], ("UPDATE 1", b"T"))
        self.assertEqual(check.REPLY_SPECS["B1"], ("BEGIN", b"T"))
        self.assertEqual(check.REPLY_SPECS["B2"], ("UPDATE 1", b"T"))

    def test_all_four_boundaries_accept_only_their_whole_states(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        old_end, new_end = 17, 91

        pre_marker = evaluate(check.Boundary.PRE_MARKER, baseline, old_end)
        self.assertEqual(pre_marker.recovered_rows, baseline)
        self.assertFalse(pre_marker.commit_acknowledged)
        self.assertEqual(pre_marker.certified_wal_end, old_end)

        uncertain_old = evaluate(check.Boundary.MARKER_UNCERTAIN, baseline, old_end)
        self.assertEqual(uncertain_old.recovered_rows, baseline)
        self.assertEqual(uncertain_old.certified_wal_end, old_end)
        uncertain_new = evaluate(check.Boundary.MARKER_UNCERTAIN, committed, new_end)
        self.assertEqual(uncertain_new.recovered_rows, committed)
        self.assertEqual(uncertain_new.certified_wal_end, new_end)

        synced = evaluate(check.Boundary.MARKER_SYNCED_REPLY_LOST, committed, new_end)
        self.assertEqual(synced.recovered_rows, committed)
        self.assertFalse(synced.commit_acknowledged)
        acknowledged = evaluate(
            check.Boundary.COMMIT_ACKNOWLEDGED,
            committed,
            new_end,
            commit_bytes=response("COMMIT", b"I"),
        )
        self.assertTrue(acknowledged.commit_acknowledged)

    def test_reset_acknowledgments_are_required_without_inventing_publications(self) -> None:
        prefix = acknowledged_prefix()
        report = evaluate(check.Boundary.PRE_MARKER, check.baseline_rows(), 17)
        self.assertEqual(report.acknowledged_operations, ("A1", "A2", "A3", "A4", "B1", "B2"))
        self.assertEqual(len(prefix), 6)
        self.assertEqual(prefix[0].operation, "A1")
        self.assertEqual(prefix[1].operation, "A2")

        with self.assertRaisesRegex(check.CheckError, "operation order"):
            evaluate(check.Boundary.PRE_MARKER, check.baseline_rows(), 17, acknowledgments=prefix[1:])
        with self.assertRaisesRegex(check.CheckError, "operation order"):
            evaluate(
                check.Boundary.PRE_MARKER,
                check.baseline_rows(),
                17,
                acknowledgments=(prefix[1], prefix[0], *prefix[2:]),
            )


class ExactResponseTests(unittest.TestCase):
    def test_partial_or_extra_pre_b3_response_frames_are_rejected(self) -> None:
        prefix = acknowledged_prefix()
        expected_a1 = prefix[0].raw_response
        for raw in (
            expected_a1[:4],
            expected_a1[:-1],
            expected_a1 + ready_for_query(b"I"),
        ):
            with self.subTest(raw=raw):
                changed = (check.Acknowledgment("A1", "A", raw), *prefix[1:])
                with self.assertRaisesRegex(check.CheckError, "exactly the expected"):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        17,
                        acknowledgments=changed,
                    )

    def test_wrong_peer_tag_or_transaction_status_is_rejected(self) -> None:
        prefix = acknowledged_prefix()
        mutations = (
            (check.Acknowledgment("A1", "B", prefix[0].raw_response), *prefix[1:]),
            (check.Acknowledgment("A4", "A", response("UPDATE 0", b"T")), *prefix[1:]),
            (*prefix[:3], check.Acknowledgment("A4", "A", response("UPDATE 1", b"I")), *prefix[4:]),
            (*prefix[:4], check.Acknowledgment("B1", "B", response("BEGIN", b"I")), *prefix[5:]),
        )
        for changed in mutations:
            with self.subTest(changed=changed[0]):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        17,
                        acknowledgments=changed,
                    )

    def test_pre_reply_stops_reject_every_b3_byte(self) -> None:
        for boundary in (
            check.Boundary.PRE_MARKER,
            check.Boundary.MARKER_UNCERTAIN,
            check.Boundary.MARKER_SYNCED_REPLY_LOST,
        ):
            for partial in (b"C", command_complete("COMMIT"), response("COMMIT", b"I")):
                with self.subTest(boundary=boundary, partial=partial):
                    with self.assertRaisesRegex(check.CheckError, "B3 bytes"):
                        evaluate(
                            boundary,
                            check.baseline_rows() if boundary is check.Boundary.PRE_MARKER else ((1, 10), (2, 201)),
                            17 if boundary is not check.Boundary.MARKER_SYNCED_REPLY_LOST else 91,
                            commit_bytes=partial,
                        )

    def test_acknowledged_boundary_requires_complete_commit_and_idle_status(self) -> None:
        for raw in (b"", b"C", command_complete("COMMIT"), response("COMMIT", b"T")):
            with self.subTest(raw=raw):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.COMMIT_ACKNOWLEDGED,
                        ((1, 10), (2, 201)),
                        91,
                        commit_bytes=raw,
                    )


class ReopenStateTests(unittest.TestCase):
    def test_staged_a_effect_and_hybrid_rows_are_rejected(self) -> None:
        for rows in (
            ((1, 11), (2, 200)),
            ((1, 11), (2, 201)),
            ((1, 10), (2, 199)),
            ((1, 10), (2, 200), (3, 300)),
        ):
            with self.subTest(rows=rows):
                with self.assertRaisesRegex(check.CheckError, "whole permitted state"):
                    evaluate(check.Boundary.MARKER_UNCERTAIN, rows, 17)

    def test_boundary_does_not_accept_the_wrong_publication_state(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        cases = (
            (check.Boundary.PRE_MARKER, committed, 91),
            (check.Boundary.MARKER_SYNCED_REPLY_LOST, baseline, 17),
            (check.Boundary.COMMIT_ACKNOWLEDGED, baseline, 17),
        )
        for boundary, rows, end in cases:
            with self.subTest(boundary=boundary, rows=rows):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        boundary,
                        rows,
                        end,
                        commit_bytes=(response("COMMIT", b"I") if boundary is check.Boundary.COMMIT_ACKNOWLEDGED else b""),
                    )

    def test_uncertain_marker_rows_must_match_their_certified_end(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        for rows, end in ((baseline, 91), (committed, 17)):
            with self.subTest(rows=rows, end=end):
                with self.assertRaisesRegex(check.CheckError, "whole permitted state"):
                    evaluate(check.Boundary.MARKER_UNCERTAIN, rows, end)

    def test_requires_two_matching_reopen_observations_and_stable_images(self) -> None:
        rows = check.baseline_rows()
        one = (reopen(rows, 17),)
        three = (reopen(rows, 17), reopen(rows, 17), reopen(rows, 17))
        changed_rows = (reopen(rows, 17), reopen(((1, 10), (2, 201)), 17))
        changed_control = (reopen(rows, 17), reopen(rows, 17, control=b"changed"))
        changed_wal = (reopen(rows, 17), reopen(rows, 17, wal=b"changed"))
        changed_data = (reopen(rows, 17), reopen(rows, 17, data=b"changed"))
        for pair in (one, three, changed_rows, changed_control, changed_wal, changed_data):
            with self.subTest(pair=pair):
                with self.assertRaises(check.CheckError):
                    evaluate(check.Boundary.PRE_MARKER, rows, 17, reopens=pair)

    def test_wal_ends_are_parameterized_and_must_match_boundary(self) -> None:
        bounds = check.WalEnds(4096, 12544)
        report = evaluate(
            check.Boundary.MARKER_SYNCED_REPLY_LOST,
            ((1, 10), (2, 201)),
            12544,
            wal_ends=bounds,
        )
        self.assertEqual(report.certified_wal_end, 12544)

        for invalid in (check.WalEnds(12544, 4096), check.WalEnds(9, 9), check.WalEnds(True, 12)):
            with self.subTest(invalid=invalid):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        9,
                        wal_ends=invalid,
                    )


if __name__ == "__main__":
    unittest.main()
