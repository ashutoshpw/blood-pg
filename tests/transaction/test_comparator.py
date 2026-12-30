"""Synthetic offline tests for the transaction response comparator."""

from __future__ import annotations

import json
from pathlib import Path
import struct
import unittest

from comparator import CandidateMismatch, compare_candidate_responses


ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = ROOT / "tests" / "oracle" / "transaction_query_fixtures.json"
FIXTURES = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
MAPPED_CASES = set(FIXTURES["relation_oid_mapping"]["case_ids"])
FIXTURE_OID = FIXTURES["relation_oid_mapping"]["fixture_oid"]


def split_frames(stream: bytes) -> list[bytes]:
    frames = []
    offset = 0
    while offset < len(stream):
        length = struct.unpack_from("!I", stream, offset + 1)[0]
        end = offset + 1 + length
        frames.append(stream[offset:end])
        offset = end
    return frames


def frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def replace_field_oids(row_description: bytes, indexes: set[int], source: int, replacement: int) -> bytes:
    payload = bytearray(row_description[5:])
    field_count = struct.unpack_from("!H", payload)[0]
    offset = 2
    for index in range(field_count):
        end = payload.index(0, offset)
        offset = end + 1
        if index in indexes:
            actual = struct.unpack_from("!I", payload, offset)[0]
            if actual != source:
                raise AssertionError(f"synthetic RowDescription had table OID {actual}, expected {source}")
            struct.pack_into("!I", payload, offset, replacement)
        offset += 18
    if offset != len(payload):
        raise AssertionError("synthetic RowDescription had unexpected trailing bytes")
    return frame(b"T", payload)


def strip_reference_source_fields(error_frame: bytes) -> bytes:
    """Independently synthesize Blood-style errors without PostgreSQL F/L/R fields."""
    payload = error_frame[5:]
    kept = bytearray()
    offset = 0
    while payload[offset] != 0:
        field = payload[offset]
        offset += 1
        end = payload.index(0, offset)
        if field not in b"FLR":
            kept.extend((field,))
            kept.extend(payload[offset:end + 1])
        offset = end + 1
    if offset != len(payload) - 1:
        raise AssertionError("synthetic ErrorResponse had unexpected trailing bytes")
    kept.append(0)
    return frame(b"E", kept)


def synthetic_candidate(relation_oid: int = 49152, keep_reference_error_fields: bool = False) -> list[bytes]:
    """Build a candidate trace from fixture bytes using test-local transformations."""
    responses = []
    for case in FIXTURES["cases"]:
        frames = [bytes.fromhex(value) for value in case["expected"]["raw_backend_frames"]]
        if case["id"] in MAPPED_CASES:
            frames = [
                replace_field_oids(value, {0, 1}, FIXTURE_OID, relation_oid)
                if value[:1] == b"T"
                else value
                for value in frames
            ]
        if not keep_reference_error_fields:
            frames = [strip_reference_source_fields(value) if value[:1] == b"E" else value for value in frames]
        responses.append(b"".join(frames))
    return responses


class TransactionCandidateComparatorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.responses = synthetic_candidate()

    def assert_rejected(self, responses: list[bytes], message: str | None = None) -> None:
        with self.assertRaises(CandidateMismatch) as raised:
            compare_candidate_responses(responses)
        if message is not None:
            self.assertIn(message, str(raised.exception))

    def test_synthetic_candidate_matches_all_cases_and_one_user_oid(self) -> None:
        report = compare_candidate_responses(self.responses)
        self.assertEqual(report.query_count, 20)
        self.assertEqual(report.case_count, 20)
        self.assertEqual(report.relation_oid, 49152)

    def test_rejects_missing_or_extra_query_streams(self) -> None:
        self.assert_rejected(self.responses[:-1], "expected 20")
        self.assert_rejected(self.responses + [self.responses[-1]], "expected 20")

    def test_rejects_malformed_and_truncated_frame_lengths(self) -> None:
        malformed = self.responses.copy()
        malformed[0] = malformed[0][:1] + struct.pack("!I", 3) + malformed[0][5:]
        self.assert_rejected(malformed, "invalid backend frame length")

        truncated = self.responses.copy()
        truncated[0] = truncated[0][:-1]
        self.assert_rejected(truncated, "declares")

    def test_rejects_missing_or_extra_complete_backend_frames(self) -> None:
        missing = self.responses.copy()
        frames = split_frames(missing[0])
        missing[0] = b"".join(frames[:-1])
        self.assert_rejected(missing)

        extra = self.responses.copy()
        extra[0] += split_frames(extra[0])[0]
        self.assert_rejected(extra)

    def test_rejects_frame_order_drift(self) -> None:
        changed = self.responses.copy()
        frames = split_frames(changed[3])
        frames[0], frames[1] = frames[1], frames[0]
        changed[3] = b"".join(frames)
        self.assert_rejected(changed)

    def test_rejects_changed_command_tag_and_row_value(self) -> None:
        changed_tag = self.responses.copy()
        frames = split_frames(changed_tag[0])
        frames[0] = frame(b"C", b"CREATE TABLE 0\0")
        changed_tag[0] = b"".join(frames)
        self.assert_rejected(changed_tag)

        changed_row = self.responses.copy()
        frames = split_frames(changed_row[3])
        data_row = next(index for index, value in enumerate(frames) if value[:1] == b"D")
        frames[data_row] = frames[data_row].replace(b"\0\0\0\x011", b"\0\0\0\x012", 1)
        changed_row[3] = b"".join(frames)
        self.assert_rejected(changed_row)

    def test_rejects_error_severity_and_position_drift(self) -> None:
        changed_severity = self.responses.copy()
        case_index = FIXTURES["session"]["case_ids"].index("tx-missing-relation-error")
        frames = split_frames(changed_severity[case_index])
        frames[0] = frames[0].replace(b"SERROR\0", b"SFATAL\0", 1)
        changed_severity[case_index] = b"".join(frames)
        self.assert_rejected(changed_severity)

        changed_position = self.responses.copy()
        frames = split_frames(changed_position[case_index])
        frames[0] = frames[0].replace(b"P15\0", b"P16\0", 1)
        changed_position[case_index] = b"".join(frames)
        self.assert_rejected(changed_position)

    def test_rejects_candidate_error_fields_that_oracle_normalization_removes(self) -> None:
        self.assert_rejected(synthetic_candidate(keep_reference_error_fields=True))

    def test_rejects_ready_status_drift(self) -> None:
        changed = self.responses.copy()
        case_index = FIXTURES["session"]["case_ids"].index("tx-failed-transaction-error")
        frames = split_frames(changed[case_index])
        frames[-1] = frames[-1][:-1] + b"I"
        changed[case_index] = b"".join(frames)
        self.assert_rejected(changed)

    def test_rejects_relation_oid_below_user_range(self) -> None:
        self.assert_rejected(synthetic_candidate(relation_oid=16383), "below 16384")

    def test_rejects_inconsistent_oid_between_mapped_fields(self) -> None:
        changed = self.responses.copy()
        case_index = FIXTURES["session"]["case_ids"].index("tx-select-after-insert")
        frames = split_frames(changed[case_index])
        frames[0] = replace_field_oids(frames[0], {1}, 49152, 49153)
        changed[case_index] = b"".join(frames)
        self.assert_rejected(changed, "different relation OIDs")

    def test_rejects_relation_oid_changes_between_queries(self) -> None:
        changed = self.responses.copy()
        case_index = FIXTURES["session"]["case_ids"].index("tx-select-after-update")
        frames = split_frames(changed[case_index])
        frames[0] = replace_field_oids(frames[0], {0, 1}, 49152, 49153)
        changed[case_index] = b"".join(frames)
        self.assert_rejected(changed, "relation OID changed")

    def test_rejects_oid_drift_outside_explicit_mapping(self) -> None:
        changed = self.responses.copy()
        case_index = FIXTURES["session"]["case_ids"].index("tx-recovery-after-rollback")
        frames = split_frames(changed[case_index])
        frames[0] = replace_field_oids(frames[0], {0}, 0, 49152)
        changed[case_index] = b"".join(frames)
        self.assert_rejected(changed)


if __name__ == "__main__":
    unittest.main()
