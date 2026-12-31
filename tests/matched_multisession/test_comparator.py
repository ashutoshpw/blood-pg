"""Offline mutation tests for the paired multi-session response comparator."""

from __future__ import annotations

from copy import deepcopy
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


def _workload(relation_oid: int, *, reference_source_fields: bool = False) -> list[WorkloadResponse]:
    responses: list[WorkloadResponse] = []
    for spec in _OPERATION_SPECS:
        capture = deepcopy(spec.expected)
        for field in capture["descriptor"]:
            if field["table_oid"] == 0:
                field["table_oid"] = relation_oid
        if reference_source_fields and isinstance(capture["error"], dict):
            capture["error"]["file"] = "nodeModifyTable.c"
            capture["error"]["line"] = "2602"
            capture["error"]["routine"] = "ExecUpdate"
        capture["raw_backend_frames"] = _encode_capture(capture)
        responses.append(WorkloadResponse(spec.operation, spec.session, spec.sql, capture))
    return responses


def _refresh(response: WorkloadResponse) -> WorkloadResponse:
    capture = deepcopy(dict(response.capture))
    capture["raw_backend_frames"] = _encode_capture(capture)
    return WorkloadResponse(response.operation, response.session, response.sql, capture)


def _changed(
    workload: list[WorkloadResponse],
    operation: str,
    change,
) -> list[WorkloadResponse]:
    changed = list(workload)
    index = next(i for i, response in enumerate(changed) if response.operation == operation)
    capture = deepcopy(dict(changed[index].capture))
    change(capture)
    changed[index] = _refresh(
        WorkloadResponse(operation, changed[index].session, changed[index].sql, capture)
    )
    return changed


class MatchedMultisessionComparatorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.reference = _workload(16385, reference_source_fields=True)
        self.candidate = _workload(49152)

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

    def test_rejects_missing_extra_and_reordered_operations(self) -> None:
        self.assert_rejected(candidate=self.candidate[:-1], message="expected 47")
        self.assert_rejected(candidate=self.candidate + [self.candidate[-1]], message="expected 47")
        reordered = self.candidate.copy()
        reordered[4], reordered[5] = reordered[5], reordered[4]
        self.assert_rejected(candidate=reordered, message="expected 'disjoint.b_commit'")

    def test_rejects_wrong_session_or_sql_for_a_named_operation(self) -> None:
        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = WorkloadResponse(item.operation, "B", item.sql, item.capture)
        self.assert_rejected(candidate=changed, message="expected session 'A'")

        changed = self.candidate.copy()
        item = changed[0]
        changed[0] = WorkloadResponse(item.operation, item.session, "ROLLBACK", item.capture)
        self.assert_rejected(candidate=changed, message="expected session 'A'")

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
        self.assert_rejected(candidate=_workload(16383), message="below 16384")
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

    def test_rejects_protocol_message_reordering_and_inconsistent_parsed_fields(self) -> None:
        changed = self.candidate.copy()
        item = changed[5]
        capture = deepcopy(dict(item.capture))
        frames = capture["raw_backend_frames"]
        frames[0], frames[1] = frames[1], frames[0]
        changed[5] = WorkloadResponse(item.operation, item.session, item.sql, capture)
        self.assert_rejected(candidate=changed, message="malformed backend response")

        mismatched_capture = self.candidate.copy()
        item = mismatched_capture[5]
        capture = deepcopy(dict(item.capture))
        capture["command"] = "UPDATE 0"
        mismatched_capture[5] = WorkloadResponse(item.operation, item.session, item.sql, capture)
        self.assert_rejected(candidate=mismatched_capture, message="do not match preserved raw frames")

    def test_rejects_capture_shape_drift(self) -> None:
        changed = self.candidate.copy()
        item = changed[0]
        capture = deepcopy(dict(item.capture))
        capture["ignored"] = True
        changed[0] = WorkloadResponse(item.operation, item.session, item.sql, capture)
        self.assert_rejected(candidate=changed, message="must contain exactly")


if __name__ == "__main__":
    unittest.main()
