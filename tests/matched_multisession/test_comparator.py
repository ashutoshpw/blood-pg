"""Offline mutation tests for the paired multi-session response comparator."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
import struct
import unittest

from comparator import (
    CandidateMismatch,
    WorkloadResponse,
    _OPERATION_SPECS,
    compare_paired_workloads,
)


_FIELD_CODES = {
    "severity": b"S",
    "severity_nonlocalized": b"V",
    "sqlstate": b"C",
    "message": b"M",
    "file": b"F",
    "line": b"L",
    "routine": b"R",
    "detail": b"D",
}


def _frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _encode_diagnostic(fields: dict[str, str]) -> bytes:
    payload = bytearray()
    for name, value in fields.items():
        code = _FIELD_CODES.get(name)
        if code is None:
            code = name.encode("ascii")
        payload.extend(code)
        payload.extend(value.encode("utf-8"))
        payload.append(0)
    payload.append(0)
    return bytes(payload)


def _encode_capture(capture: dict[str, object]) -> list[str]:
    frames: list[bytes] = []
    descriptor = capture["descriptor"]
    rows = capture["rows"]
    for kind in capture["protocol"]["message_kinds"]:
        if kind == "T":
            payload = bytearray(struct.pack("!H", len(descriptor)))
            for field in descriptor:
                payload.extend(field["name"].encode("utf-8"))
                payload.append(0)
                payload.extend(
                    struct.pack(
                        "!IhIhih",
                        field["table_oid"],
                        field["attribute_number"],
                        field["type_oid"],
                        field["type_size"],
                        field["type_modifier"],
                        field["format_code"],
                    )
                )
            frames.append(_frame(b"T", payload))
        elif kind == "D":
            row_index = sum(frame[:1] == b"D" for frame in frames)
            row = rows[row_index]
            payload = bytearray(struct.pack("!H", len(row)))
            for value in row:
                if value is None:
                    payload.extend(struct.pack("!i", -1))
                else:
                    raw = value.encode("utf-8")
                    payload.extend(struct.pack("!i", len(raw)))
                    payload.extend(raw)
            frames.append(_frame(b"D", payload))
        elif kind == "C":
            frames.append(_frame(b"C", capture["command"].encode("utf-8") + b"\0"))
        elif kind == "E":
            frames.append(_frame(b"E", _encode_diagnostic(capture["error"])))
        elif kind == "N":
            notice_index = sum(frame[:1] == b"N" for frame in frames)
            frames.append(_frame(b"N", _encode_diagnostic(capture["notices"][notice_index])))
        elif kind == "Z":
            frames.append(_frame(b"Z", capture["protocol"]["ready_status"].encode("ascii")))
        else:
            raise AssertionError(f"unsupported test frame kind {kind!r}")
    return [frame.hex() for frame in frames]


def _workload(
    relation_oid: int,
    *,
    side: str,
    reference_source_fields: bool = False,
) -> list[WorkloadResponse]:
    responses: list[WorkloadResponse] = []
    for index, spec in enumerate(_OPERATION_SPECS):
        capture = deepcopy(spec.expected)
        for field in capture["descriptor"]:
            if field["table_oid"] == 0:
                field["table_oid"] = relation_oid
        if reference_source_fields and isinstance(capture["error"], dict):
            capture["error"]["file"] = "nodeModifyTable.c"
            capture["error"]["line"] = "2602"
            capture["error"]["routine"] = "ExecUpdate"
        capture["raw_backend_frames"] = _encode_capture(capture)
        physical_session = spec.session
        if side == "candidate" and spec.candidate_session is not None:
            physical_session = spec.candidate_session
        dispatch_sequence = 1000 + (index * 2)
        responses.append(
            WorkloadResponse(
                spec.operation,
                spec.session,
                physical_session,
                dispatch_sequence,
                dispatch_sequence + 1,
                spec.sql,
                capture,
            )
        )
    return _with_cross_session_chronology(responses, release_response_first=True)


def _refresh(response: WorkloadResponse) -> WorkloadResponse:
    capture = deepcopy(dict(response.capture))
    capture["raw_backend_frames"] = _encode_capture(capture)
    return replace(response, capture=capture)


def _changed(
    workload: list[WorkloadResponse],
    operation: str,
    change,
) -> list[WorkloadResponse]:
    changed = list(workload)
    index = next(i for i, response in enumerate(changed) if response.operation == operation)
    capture = deepcopy(dict(changed[index].capture))
    change(capture)
    changed[index] = _refresh(replace(changed[index], capture=capture))
    return changed


def _with_cross_session_chronology(
    workload: list[WorkloadResponse],
    *,
    release_response_first: bool,
    dispatch_waiter_first: bool = True,
    recheck_completes_after_release_dispatch: bool = True,
) -> list[WorkloadResponse]:
    """Build a unique event chronology with both RC blocker/recheck races."""
    rechecks = {
        "rc_commit_recheck.a_commit": "rc_commit_recheck.b_recheck",
        "rc_rollback_recheck.a_rollback": "rc_rollback_recheck.b_recheck",
    }
    sequences: dict[str, tuple[int, int]] = {}
    sequence = 1
    index = 0
    while index < len(workload):
        response = workload[index]
        waiter_operation = rechecks.get(response.operation)
        if waiter_operation is not None:
            waiter = workload[index + 1]
            if waiter.operation != waiter_operation:
                raise AssertionError(f"{waiter_operation} must follow {response.operation}")

            if not dispatch_waiter_first:
                # Negative control: serialize the waiter after the holder release.
                release_dispatch = sequence
                release_completion = sequence + 1
                waiter_dispatch = sequence + 2
                waiter_completion = sequence + 3
                sequence += 4
            elif not recheck_completes_after_release_dispatch:
                # Negative control: a waiter response appears before its blocker is released.
                waiter_dispatch = sequence
                waiter_completion = sequence + 1
                release_dispatch = sequence + 2
                release_completion = sequence + 3
                sequence += 4
            else:
                # B has dispatched its blocked recheck before A's release.
                waiter_dispatch = sequence
                release_dispatch = sequence + 1
                sequence += 2
                if release_response_first:
                    release_completion = sequence
                    waiter_completion = sequence + 1
                else:
                    waiter_completion = sequence
                    release_completion = sequence + 1
                sequence += 2
            sequences[response.operation] = (release_dispatch, release_completion)
            sequences[waiter_operation] = (waiter_dispatch, waiter_completion)
            index += 2
            continue

        sequences[response.operation] = (sequence, sequence + 1)
        sequence += 2
        index += 1

    return [
        replace(
            response,
            dispatch_sequence=sequences[response.operation][0],
            completion_sequence=sequences[response.operation][1],
        )
        for response in workload
    ]


def _swap_adjacent_barrier_events(
    workload: list[WorkloadResponse],
    before_operation: str,
    after_operation: str,
) -> list[WorkloadResponse]:
    changed = list(workload)
    before_index = next(i for i, item in enumerate(changed) if item.operation == before_operation)
    after_index = next(i for i, item in enumerate(changed) if item.operation == after_operation)
    if after_index != before_index + 1:
        raise AssertionError(f"{after_operation} must immediately follow {before_operation}")
    before = changed[before_index]
    after = changed[after_index]
    changed[before_index] = replace(before, completion_sequence=after.dispatch_sequence)
    changed[after_index] = replace(after, dispatch_sequence=before.completion_sequence)
    return changed


class MatchedMultisessionComparatorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.reference = _workload(16385, side="reference", reference_source_fields=True)
        self.candidate = _workload(49152, side="candidate")

    def assert_rejected(self, reference=None, candidate=None, message: str | None = None) -> None:
        with self.assertRaises(CandidateMismatch) as raised:
            compare_paired_workloads(
                self.reference if reference is None else reference,
                self.candidate if candidate is None else candidate,
            )
        if message is not None:
            self.assertIn(message, str(raised.exception))

    def test_matches_five_schedules_and_normalizes_only_mapped_fields(self) -> None:
        original_reference = deepcopy(self.reference)
        original_candidate = deepcopy(self.candidate)
        report = compare_paired_workloads(self.reference, self.candidate)
        self.assertEqual(report.schedule_count, 5)
        self.assertEqual(report.operation_count, 47)
        self.assertEqual(report.reference_relation_oid, 16385)
        self.assertEqual(report.candidate_relation_oid, 49152)
        self.assertEqual(self.reference, original_reference)
        self.assertEqual(self.candidate, original_candidate)

    def test_reference_build_fields_may_be_present_or_absent(self) -> None:
        reference_without_source_fields = _workload(16385, side="reference")
        report = compare_paired_workloads(reference_without_source_fields, self.candidate)
        self.assertEqual(report.operation_count, 47)

    def test_default_fixtures_encode_the_blocked_recheck_dispatch_window(self) -> None:
        for workload in (self.reference, self.candidate):
            for release, recheck, b_commit_name in (
                (
                    "rc_commit_recheck.a_commit",
                    "rc_commit_recheck.b_recheck",
                    "rc_commit_recheck.b_commit",
                ),
                (
                    "rc_rollback_recheck.a_rollback",
                    "rc_rollback_recheck.b_recheck",
                    "rc_rollback_recheck.b_commit",
                ),
            ):
                release_item = next(item for item in workload if item.operation == release)
                recheck_item = next(item for item in workload if item.operation == recheck)
                b_commit = next(item for item in workload if item.operation == b_commit_name)
                self.assertLess(recheck_item.dispatch_sequence, release_item.dispatch_sequence)
                self.assertLess(release_item.dispatch_sequence, recheck_item.completion_sequence)
                self.assertLess(release_item.completion_sequence, b_commit.dispatch_sequence)
                self.assertLess(recheck_item.completion_sequence, b_commit.dispatch_sequence)

    def test_rejects_missing_extra_and_reordered_operations(self) -> None:
        self.assert_rejected(candidate=self.candidate[:-1], message="expected 47")
        self.assert_rejected(candidate=self.candidate + [self.candidate[-1]], message="expected 47")
        reordered = self.candidate.copy()
        reordered[4], reordered[5] = reordered[5], reordered[4]
        self.assert_rejected(candidate=reordered, message="expected 'disjoint.b_commit'")

    def test_rejects_wrong_session_or_sql_for_a_named_operation(self) -> None:
        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = replace(item, session="B")
        self.assert_rejected(candidate=changed, message="physical session 'A'")

        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = replace(item, sql="ROLLBACK")
        self.assert_rejected(candidate=changed, message="SQL 'BEGIN ISOLATION LEVEL READ COMMITTED'")

        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = replace(item, role="B")
        self.assert_rejected(candidate=changed, message="logical role 'A'")

    def test_candidate_maps_only_named_verification_role_to_idle_physical_b(self) -> None:
        verify = next(item for item in self.candidate if item.operation == "disjoint.verify_during_a")
        self.assertEqual((verify.role, verify.session), ("O", "B"))

        changed = self.candidate.copy()
        index = next(i for i, item in enumerate(changed) if item.operation == verify.operation)
        changed[index] = replace(verify, session="A")
        self.assert_rejected(candidate=changed, message="physical session 'B'")

        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = replace(item, role="O", session="B")
        self.assert_rejected(candidate=changed, message="logical role 'A'")

        changed = self.candidate.copy()
        index = next(i for i, item in enumerate(changed) if item.operation == verify.operation)
        changed[index] = replace(changed[index], dispatch_sequence=998, completion_sequence=999)
        self.assert_rejected(candidate=changed, message="previous completion sequence")

    def test_out_of_order_cross_session_completions_keep_declared_operation_order(self) -> None:
        commit = "rc_commit_recheck.a_commit"
        commit_recheck = "rc_commit_recheck.b_recheck"
        rollback = "rc_rollback_recheck.a_rollback"
        rollback_recheck = "rc_rollback_recheck.b_recheck"

        # The contract list remains A release then B recheck. Trace one records
        # each release response first; trace two records each B response first.
        reference_one = _with_cross_session_chronology(self.reference, release_response_first=True)
        candidate_two = _with_cross_session_chronology(self.candidate, release_response_first=False)
        report = compare_paired_workloads(reference_one, candidate_two)
        self.assertEqual(report.operation_count, 47)
        for workload, release_first in ((reference_one, True), (candidate_two, False)):
            for release, recheck in ((commit, commit_recheck), (rollback, rollback_recheck)):
                release_item = next(item for item in workload if item.operation == release)
                recheck_item = next(item for item in workload if item.operation == recheck)
                self.assertLess(recheck_item.dispatch_sequence, release_item.dispatch_sequence)
                if release_first:
                    self.assertLess(release_item.completion_sequence, recheck_item.completion_sequence)
                else:
                    self.assertLess(recheck_item.completion_sequence, release_item.completion_sequence)

        # Sorting by completion would violate the declared contract and must fail.
        arrival_ordered = candidate_two.copy()
        release_index = next(i for i, item in enumerate(arrival_ordered) if item.operation == commit)
        waiter_index = next(i for i, item in enumerate(arrival_ordered) if item.operation == commit_recheck)
        arrival_ordered[release_index], arrival_ordered[waiter_index] = (
            arrival_ordered[waiter_index],
            arrival_ordered[release_index],
        )
        self.assert_rejected(candidate=arrival_ordered, message="expected 'rc_commit_recheck.a_commit'")

    def test_rejects_reversed_or_overlapping_same_session_dispatches_on_both_sides(self) -> None:
        for side in ("reference", "candidate"):
            original = self.reference if side == "reference" else self.candidate
            prior_operation = "disjoint.a_begin"
            next_operation = "disjoint.a_update_row1"
            prior_index = next(i for i, item in enumerate(original) if item.operation == prior_operation)
            next_index = next(i for i, item in enumerate(original) if item.operation == next_operation)

            reversed_dispatch = original.copy()
            reversed_dispatch[prior_index] = replace(
                reversed_dispatch[prior_index], dispatch_sequence=10, completion_sequence=20
            )
            reversed_dispatch[next_index] = replace(
                reversed_dispatch[next_index], dispatch_sequence=1, completion_sequence=2
            )

            overlapping_dispatch = original.copy()
            overlapping_dispatch[prior_index] = replace(
                overlapping_dispatch[prior_index], dispatch_sequence=10, completion_sequence=20
            )
            overlapping_dispatch[next_index] = replace(
                overlapping_dispatch[next_index], dispatch_sequence=15, completion_sequence=21
            )

            with self.subTest(side=side, chronology="reversed"):
                if side == "reference":
                    self.assert_rejected(reference=reversed_dispatch, message="previous completion sequence")
                else:
                    self.assert_rejected(candidate=reversed_dispatch, message="previous completion sequence")
            with self.subTest(side=side, chronology="overlapping"):
                if side == "reference":
                    self.assert_rejected(reference=overlapping_dispatch, message="previous completion sequence")
                else:
                    self.assert_rejected(candidate=overlapping_dispatch, message="previous completion sequence")

    def test_rejects_serialized_or_premature_rc_rechecks_on_both_sides(self) -> None:
        for side in ("reference", "candidate"):
            original = self.reference if side == "reference" else self.candidate
            serialized = _with_cross_session_chronology(
                original,
                release_response_first=True,
                dispatch_waiter_first=False,
            )
            premature = _with_cross_session_chronology(
                original,
                release_response_first=True,
                recheck_completes_after_release_dispatch=False,
            )

            with self.subTest(side=side, chronology="serialized_wait"):
                if side == "reference":
                    self.assert_rejected(reference=serialized, message="dispatch before holder release")
                else:
                    self.assert_rejected(candidate=serialized, message="dispatch before holder release")
            with self.subTest(side=side, chronology="premature_recheck_completion"):
                if side == "reference":
                    self.assert_rejected(reference=premature, message="complete after holder release")
                else:
                    self.assert_rejected(candidate=premature, message="complete after holder release")

    def test_rejects_disjoint_dirty_read_repeatable_read_and_schedule_boundary_misorders(self) -> None:
        barriers = (
            ("disjoint.b_commit", "disjoint.verify_during_a"),
            ("no_dirty_reads.no_dirty_ru_a_commit", "no_dirty_reads.no_dirty_ru_read_after"),
            ("repeatable_read_conflict.b_commit", "repeatable_read_conflict.a_read_snapshot"),
            ("disjoint.verify_final", "rc_commit_recheck.a_begin"),
        )
        for side in ("reference", "candidate"):
            original = self.reference if side == "reference" else self.candidate
            for before, after in barriers:
                changed = _swap_adjacent_barrier_events(original, before, after)
                with self.subTest(side=side, barrier=f"{before}->{after}"):
                    if side == "reference":
                        self.assert_rejected(reference=changed)
                    else:
                        self.assert_rejected(candidate=changed)

    def test_rejects_duplicate_or_impossible_trace_sequences(self) -> None:
        changed = self.candidate.copy()
        changed[1] = replace(changed[1], dispatch_sequence=changed[0].dispatch_sequence)
        self.assert_rejected(candidate=changed, message="is reused")

        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = replace(item, dispatch_sequence=200, completion_sequence=199)
        self.assert_rejected(candidate=changed, message="completion sequence must follow")

    def test_requires_both_sides_to_match_the_fixed_outcomes(self) -> None:
        def wrong_both(workload):
            return _changed(
                workload,
                "rc_commit_recheck.b_recheck",
                lambda capture: capture.__setitem__("command", "UPDATE 1"),
            )

        self.assert_rejected(reference=wrong_both(self.reference), candidate=wrong_both(self.candidate))

    def test_checks_read_uncommitted_and_read_committed_pre_and_post_commit_rows(self) -> None:
        for operation, expected_status in (
            ("no_dirty_reads.no_dirty_ru_read_before", "T"),
            ("no_dirty_reads.no_dirty_ru_read_after", "T"),
            ("no_dirty_reads.no_dirty_rc_read_before", "T"),
            ("no_dirty_reads.no_dirty_rc_read_after", "T"),
        ):
            response = next(item for item in self.candidate if item.operation == operation)
            self.assertEqual(response.capture["protocol"]["ready_status"], expected_status)

        wrong_ru = _changed(
            self.candidate,
            "no_dirty_reads.no_dirty_ru_read_before",
            lambda capture: capture["rows"][0].__setitem__(0, "77"),
        )
        self.assert_rejected(candidate=wrong_ru, message="no_dirty_ru_read_before")

    def test_checks_both_read_committed_rechecks(self) -> None:
        wrong_commit = _changed(
            self.candidate,
            "rc_commit_recheck.b_recheck",
            lambda capture: capture.__setitem__("command", "UPDATE 1"),
        )
        self.assert_rejected(candidate=wrong_commit, message="UPDATE 0")
        wrong_rollback = _changed(
            self.candidate,
            "rc_rollback_recheck.b_recheck",
            lambda capture: capture.__setitem__("command", "UPDATE 0"),
        )
        self.assert_rejected(candidate=wrong_rollback, message="UPDATE 1")

    def test_checks_repeatable_read_snapshot_and_serialization_error(self) -> None:
        wrong_snapshot = _changed(
            self.candidate,
            "repeatable_read_conflict.a_read_snapshot",
            lambda capture: capture["rows"][0].__setitem__(0, "11"),
        )
        self.assert_rejected(candidate=wrong_snapshot, message="a_read_snapshot")

        wrong_sqlstate = _changed(
            self.candidate,
            "repeatable_read_conflict.a_update_conflict",
            lambda capture: capture["error"].__setitem__("sqlstate", "23505"),
        )
        self.assert_rejected(candidate=wrong_sqlstate, message="sqlstate")

        wrong_message = _changed(
            self.candidate,
            "repeatable_read_conflict.a_update_conflict",
            lambda capture: capture["error"].__setitem__("message", "serialization failed"),
        )
        self.assert_rejected(candidate=wrong_message, message="message")

    def test_rejects_invalid_or_inconsistent_relation_oids(self) -> None:
        self.assert_rejected(candidate=_workload(16383, side="candidate"), message="below 16384")
        inconsistent = _changed(
            self.candidate,
            "disjoint.verify_during_a",
            lambda capture: capture["descriptor"][1].__setitem__("table_oid", 49153),
        )
        self.assert_rejected(candidate=inconsistent, message="different relation OIDs")

        def change_all_descriptor_oids(capture):
            for field in capture["descriptor"]:
                field["table_oid"] = 49153

        changed_later = _changed(
            self.candidate,
            "disjoint.verify_final",
            change_all_descriptor_oids,
        )
        self.assert_rejected(candidate=changed_later, message="relation OID changed")

    def test_rejects_descriptor_attribute_and_unmapped_metadata_drift(self) -> None:
        wrong_attribute = _changed(
            self.candidate,
            "disjoint.verify_during_a",
            lambda capture: capture["descriptor"][0].__setitem__("attribute_number", 2),
        )
        self.assert_rejected(candidate=wrong_attribute, message="attribute_number")

        wrong_type = _changed(
            self.candidate,
            "disjoint.verify_during_a",
            lambda capture: capture["descriptor"][0].__setitem__("type_oid", 20),
        )
        self.assert_rejected(candidate=wrong_type, message="type_oid")

    def test_rejects_command_tag_ordered_rows_and_transaction_status_drift(self) -> None:
        wrong_tag = _changed(
            self.candidate,
            "disjoint.a_update_row1",
            lambda capture: capture.__setitem__("command", "UPDATE 0"),
        )
        self.assert_rejected(candidate=wrong_tag, message="command")

        wrong_rows = _changed(
            self.candidate,
            "disjoint.verify_during_a",
            lambda capture: capture["rows"][0].__setitem__(1, "12"),
        )
        self.assert_rejected(candidate=wrong_rows, message="rows")

        reordered_rows = _changed(
            self.candidate,
            "disjoint.verify_during_a",
            lambda capture: capture["rows"].reverse(),
        )
        self.assert_rejected(candidate=reordered_rows, message="rows")

        wrong_status = _changed(
            self.candidate,
            "disjoint.a_begin",
            lambda capture: capture["protocol"].__setitem__("ready_status", "I"),
        )
        self.assert_rejected(candidate=wrong_status, message="ready_status")

    def test_rejects_notices_and_unmapped_error_fields(self) -> None:
        def add_notice(capture):
            capture["notices"] = [{"severity": "NOTICE", "message": "unexpected"}]
            kinds = capture["protocol"]["message_kinds"]
            kinds.insert(-1, "N")

        with_notice = _changed(self.candidate, "disjoint.a_begin", add_notice)
        self.assert_rejected(candidate=with_notice, message="notices")

        extra_error_field = _changed(
            self.candidate,
            "repeatable_read_conflict.a_update_conflict",
            lambda capture: capture["error"].__setitem__("detail", "unexpected detail"),
        )
        self.assert_rejected(candidate=extra_error_field, message="detail")

        def reorder_error_fields(capture):
            error = capture["error"]
            capture["error"] = {
                "message": error["message"],
                "sqlstate": error["sqlstate"],
                "severity_nonlocalized": error["severity_nonlocalized"],
                "severity": error["severity"],
            }

        reordered_error = _changed(
            self.candidate,
            "repeatable_read_conflict.a_update_conflict",
            reorder_error_fields,
        )
        self.assert_rejected(candidate=reordered_error, message="paired normalized responses differ")

    def test_rejects_candidate_build_fields_even_when_they_match_reference(self) -> None:
        operation = "repeatable_read_conflict.a_update_conflict"
        reference_error = next(item for item in self.reference if item.operation == operation).capture["error"]
        source_fields = {name: reference_error[name] for name in ("file", "line", "routine")}

        for field, value in source_fields.items():
            changed = _changed(
                self.candidate,
                operation,
                lambda capture, field=field, value=value: capture["error"].__setitem__(field, value),
            )
            with self.subTest(field=field):
                self.assert_rejected(candidate=changed, message=field)

        together = _changed(
            self.candidate,
            operation,
            lambda capture: capture["error"].update(source_fields),
        )
        self.assert_rejected(candidate=together, message="file")

    def test_rejects_protocol_message_reordering_and_inconsistent_parsed_fields(self) -> None:
        changed = self.candidate.copy()
        item = changed[5]
        capture = deepcopy(dict(item.capture))
        frames = capture["raw_backend_frames"]
        frames[0], frames[1] = frames[1], frames[0]
        changed[5] = replace(item, capture=capture)
        self.assert_rejected(candidate=changed, message="malformed backend response")

        mismatched_capture = self.candidate.copy()
        item = mismatched_capture[5]
        capture = deepcopy(dict(item.capture))
        capture["command"] = "UPDATE 0"
        mismatched_capture[5] = replace(item, capture=capture)
        self.assert_rejected(candidate=mismatched_capture, message="do not match preserved raw frames")

    def test_rejects_capture_shape_drift(self) -> None:
        changed = self.candidate.copy()
        item = changed[0]
        capture = deepcopy(dict(item.capture))
        capture["ignored"] = True
        changed[0] = replace(item, capture=capture)
        self.assert_rejected(candidate=changed, message="must contain exactly")


if __name__ == "__main__":
    unittest.main()
