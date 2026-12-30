"""Synthetic controls for raw-response process restart ledger decisions."""

from __future__ import annotations

from dataclasses import replace
import struct
import unittest

from ledger import (
    LedgerMismatch,
    OperationResponse,
    Outcome,
    ProcessRun,
    RecoveryObservation,
    RecoveryState,
    evaluate_process_run,
)


def frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def command_response(command: str, status: str) -> bytes:
    return frame(b"C", command.encode("ascii") + b"\0") + frame(b"Z", status.encode("ascii"))


def row_description(table_oid: int, first_attribute: int = 1, second_attribute: int = 2) -> bytes:
    payload = bytearray(struct.pack("!H", 2))
    for name, attribute in ((b"id", first_attribute), (b"amount", second_attribute)):
        payload.extend(name + b"\0")
        payload.extend(struct.pack("!IhIhih", table_oid, attribute, 23, 4, -1, 0))
    return frame(b"T", bytes(payload))


def data_row(first: int, second: int) -> bytes:
    payload = bytearray(struct.pack("!H", 2))
    for value in (str(first).encode("ascii"), str(second).encode("ascii")):
        payload.extend(struct.pack("!i", len(value)))
        payload.extend(value)
    return frame(b"D", bytes(payload))


def select_response(table_oid: int, first: int, second: int, status: str = "I") -> bytes:
    return (
        row_description(table_oid)
        + data_row(first, second)
        + frame(b"C", b"SELECT 1\0")
        + frame(b"Z", status.encode("ascii"))
    )


def missing_created_response(sqlstate: str = "42P01") -> bytes:
    payload = (
        b"SERROR\0"
        b"VERROR\0"
        + b"C"
        + sqlstate.encode("ascii")
        + b"\0"
        + b'Mrelation "created" does not exist\0'
        + b"P15\0\0"
    )
    return frame(b"E", payload) + frame(b"Z", b"I")


def recovery(state: RecoveryState) -> RecoveryObservation:
    if state is RecoveryState.PUBLISHED:
        return RecoveryObservation(
            items=select_response(16_384, 7, 80),
            created=select_response(16_385, 9, 90),
        )
    return RecoveryObservation(
        items=select_response(16_384, 7, 70),
        created=missing_created_response(),
    )


def build_run(
    outcome: Outcome,
    states: tuple[RecoveryState, ...],
    *,
    terminal_raw: bytes | None = None,
    terminal_disconnected: bool | None = None,
) -> ProcessRun:
    prefix = (
        OperationResponse("create_items", command_response("CREATE TABLE", "I")),
        OperationResponse("insert_items", command_response("INSERT 0 1", "I")),
        OperationResponse("begin", command_response("BEGIN", "T")),
        OperationResponse("update_items", command_response("UPDATE 1", "T")),
        OperationResponse("create_created", command_response("CREATE TABLE", "T")),
        OperationResponse("insert_created", command_response("INSERT 0 1", "T")),
    )
    terminal_name = "rollback" if outcome is Outcome.ROLLED_BACK else "commit"
    if terminal_raw is None:
        if outcome is Outcome.CLEAN:
            terminal_raw = command_response("COMMIT", "I")
        elif outcome is Outcome.ROLLED_BACK:
            terminal_raw = command_response("ROLLBACK", "I")
        else:
            terminal_raw = b""
    if terminal_disconnected is None:
        terminal_disconnected = outcome in (
            Outcome.PRE_MARKER,
            Outcome.MARKER_UNCERTAIN,
            Outcome.MARKER_SYNCED_REPLY_LOST,
        )
    terminal = OperationResponse(terminal_name, terminal_raw, terminal_disconnected)
    return ProcessRun(
        outcome=outcome,
        operations=prefix + (terminal,),
        recovery_passes=tuple(recovery(state) for state in states),
    )


class ProcessRestartLedgerTests(unittest.TestCase):
    def test_clean_commit_ack_survives_disconnect_after_complete_response(self) -> None:
        report = evaluate_process_run(
            build_run(Outcome.CLEAN, (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED), terminal_disconnected=True)
        )
        self.assertTrue(report.commit_acknowledged)
        self.assertTrue(report.terminal_acknowledged)
        self.assertEqual(report.recovered_state, RecoveryState.PUBLISHED)

    def test_known_pre_marker_requires_old_catalog_and_heaps(self) -> None:
        report = evaluate_process_run(
            build_run(Outcome.PRE_MARKER, (RecoveryState.UNPUBLISHED, RecoveryState.UNPUBLISHED))
        )
        self.assertFalse(report.commit_acknowledged)
        self.assertEqual(report.recovered_state, RecoveryState.UNPUBLISHED)

    def test_uncertain_marker_accepts_either_wholly_old_or_wholly_new(self) -> None:
        for state in (RecoveryState.UNPUBLISHED, RecoveryState.PUBLISHED):
            with self.subTest(state=state):
                report = evaluate_process_run(build_run(Outcome.MARKER_UNCERTAIN, (state, state)))
                self.assertFalse(report.commit_acknowledged)
                self.assertEqual(report.recovered_state, state)

    def test_successful_marker_sync_before_lost_reply_requires_new_rows(self) -> None:
        report = evaluate_process_run(
            build_run(
                Outcome.MARKER_SYNCED_REPLY_LOST,
                (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED),
            )
        )
        self.assertFalse(report.commit_acknowledged)
        self.assertEqual(report.recovered_state, RecoveryState.PUBLISHED)

    def test_rollback_ack_requires_old_rows(self) -> None:
        report = evaluate_process_run(
            build_run(Outcome.ROLLED_BACK, (RecoveryState.UNPUBLISHED, RecoveryState.UNPUBLISHED))
        )
        self.assertFalse(report.commit_acknowledged)
        self.assertTrue(report.terminal_acknowledged)
        self.assertEqual(report.recovered_state, RecoveryState.UNPUBLISHED)

    def test_rejects_whole_state_contradicting_known_outcome(self) -> None:
        for outcome, wrong in (
            (Outcome.CLEAN, RecoveryState.UNPUBLISHED),
            (Outcome.MARKER_SYNCED_REPLY_LOST, RecoveryState.UNPUBLISHED),
            (Outcome.PRE_MARKER, RecoveryState.PUBLISHED),
            (Outcome.ROLLED_BACK, RecoveryState.PUBLISHED),
        ):
            with self.subTest(outcome=outcome):
                run = build_run(outcome, (wrong, wrong), terminal_disconnected=True)
                with self.assertRaisesRegex(LedgerMismatch, "expected .* recovery"):
                    evaluate_process_run(run)

    def test_rejects_lost_commit_ack_for_clean_outcome(self) -> None:
        run = build_run(
            Outcome.CLEAN,
            (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED),
            terminal_raw=b"",
            terminal_disconnected=True,
        )
        with self.assertRaisesRegex(LedgerMismatch, "response is empty"):
            evaluate_process_run(run)

    def test_rejects_commit_bytes_at_a_known_pre_marker_boundary(self) -> None:
        run = build_run(
            Outcome.PRE_MARKER,
            (RecoveryState.UNPUBLISHED, RecoveryState.UNPUBLISHED),
            terminal_raw=command_response("COMMIT", "I"),
        )
        with self.assertRaisesRegex(LedgerMismatch, "must have no delivered response bytes"):
            evaluate_process_run(run)

    def test_rejects_missing_disconnect_evidence_for_interrupted_commit(self) -> None:
        run = build_run(
            Outcome.MARKER_SYNCED_REPLY_LOST,
            (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED),
            terminal_disconnected=False,
        )
        with self.assertRaisesRegex(LedgerMismatch, "must end in connection loss"):
            evaluate_process_run(run)

    def test_rejects_partial_cross_table_visibility_in_both_directions(self) -> None:
        partial_runs = (
            RecoveryObservation(
                items=select_response(16_384, 7, 80),
                created=missing_created_response(),
            ),
            RecoveryObservation(
                items=select_response(16_384, 7, 70),
                created=select_response(16_385, 9, 90),
            ),
        )
        for partial in partial_runs:
            with self.subTest(items=partial.items, created=partial.created):
                run = build_run(
                    Outcome.MARKER_UNCERTAIN,
                    (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED),
                )
                run = replace(run, recovery_passes=(partial, partial))
                with self.assertRaisesRegex(LedgerMismatch, "partial cross-table visibility"):
                    evaluate_process_run(run)

    def test_rejects_wrong_row_and_descriptor(self) -> None:
        wrong_row = RecoveryObservation(
            items=select_response(16_384, 7, 79),
            created=select_response(16_385, 9, 90),
        )
        wrong_descriptor = RecoveryObservation(
            items=row_description(16_399) + data_row(7, 80) + frame(b"C", b"SELECT 1\0") + frame(b"Z", b"I"),
            created=select_response(16_385, 9, 90),
        )
        for observation in (wrong_row, wrong_descriptor):
            with self.subTest(observation=observation):
                run = build_run(Outcome.CLEAN, (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED))
                run = replace(run, recovery_passes=(observation, observation))
                with self.assertRaisesRegex(LedgerMismatch, "matches neither allowed row/descriptor/status"):
                    evaluate_process_run(run)

    def test_rejects_wrong_ready_status_and_missing_relation_error(self) -> None:
        wrong_status = RecoveryObservation(
            items=select_response(16_384, 7, 80, status="T"),
            created=select_response(16_385, 9, 90),
        )
        wrong_error = RecoveryObservation(
            items=select_response(16_384, 7, 70),
            created=missing_created_response("42P02"),
        )
        for observation in (wrong_status, wrong_error):
            with self.subTest(observation=observation):
                run = build_run(Outcome.MARKER_UNCERTAIN, (RecoveryState.UNPUBLISHED, RecoveryState.UNPUBLISHED))
                run = replace(run, recovery_passes=(observation, observation))
                with self.assertRaises(LedgerMismatch):
                    evaluate_process_run(run)

    def test_rejects_malformed_and_truncated_raw_response(self) -> None:
        malformed = (
            b"T\0\0\0\x03",
            select_response(16_384, 7, 80)[:-1],
            select_response(16_384, 7, 80) + b"x",
        )
        for raw in malformed:
            with self.subTest(raw=raw):
                observation = RecoveryObservation(
                    items=raw,
                    created=select_response(16_385, 9, 90),
                )
                run = build_run(Outcome.CLEAN, (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED))
                run = replace(run, recovery_passes=(observation, observation))
                with self.assertRaises(LedgerMismatch):
                    evaluate_process_run(run)

    def test_rejects_inconsistent_repeated_recovery(self) -> None:
        run = build_run(
            Outcome.MARKER_UNCERTAIN,
            (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED),
        )
        run = replace(
            run,
            recovery_passes=(recovery(RecoveryState.PUBLISHED), recovery(RecoveryState.UNPUBLISHED)),
        )
        with self.assertRaisesRegex(LedgerMismatch, "repeated recovery changed"):
            evaluate_process_run(run)

    def test_requires_at_least_two_bounded_recovery_passes(self) -> None:
        run = build_run(Outcome.CLEAN, (RecoveryState.PUBLISHED, RecoveryState.PUBLISHED))
        with self.assertRaisesRegex(LedgerMismatch, "recovery pass count"):
            evaluate_process_run(replace(run, recovery_passes=(recovery(RecoveryState.PUBLISHED),)))


if __name__ == "__main__":
    unittest.main()
