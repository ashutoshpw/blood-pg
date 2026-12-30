"""Compare offline candidate transaction responses with the PostgreSQL oracle."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
import struct
import sys
from types import ModuleType


_ORACLE_CHECK = Path(__file__).resolve().parents[1] / "oracle" / "check"
_ORACLE_MODULE_NAME = "_bloodpg_transaction_oracle_check"
_PG_SOURCE_ERROR_FIELDS = {ord("F"), ord("L"), ord("R")}
_MIN_USER_RELATION_OID = 16384


class CandidateMismatch(ValueError):
    """The candidate response sequence does not satisfy the transaction oracle."""


@dataclass(frozen=True)
class ComparisonReport:
    query_count: int
    case_count: int
    relation_oid: int


def _oracle_module() -> ModuleType:
    loaded = sys.modules.get(_ORACLE_MODULE_NAME)
    if loaded is not None:
        return loaded

    oracle_directory = str(_ORACLE_CHECK.parent)
    inserted_path = oracle_directory not in sys.path
    if inserted_path:
        sys.path.insert(0, oracle_directory)
    try:
        loader = SourceFileLoader(_ORACLE_MODULE_NAME, str(_ORACLE_CHECK))
        spec = spec_from_loader(_ORACLE_MODULE_NAME, loader)
        if spec is None:
            raise CandidateMismatch(f"cannot load oracle validator at {_ORACLE_CHECK}")
        module = module_from_spec(spec)
        loader.exec_module(module)
        sys.modules[_ORACLE_MODULE_NAME] = module
        return module
    finally:
        if inserted_path:
            sys.path.remove(oracle_directory)


def _split_frames(stream: bytes, case_id: str, max_message_size: int) -> list[bytes]:
    if type(stream) is not bytes:
        raise CandidateMismatch(f"case {case_id}: response must be bytes")

    frames: list[bytes] = []
    offset = 0
    while offset < len(stream):
        remaining = len(stream) - offset
        if remaining < 5:
            raise CandidateMismatch(f"case {case_id}: truncated backend frame header at byte {offset}")
        length = struct.unpack_from("!I", stream, offset + 1)[0]
        if length < 4 or length > max_message_size:
            raise CandidateMismatch(f"case {case_id}: invalid backend frame length {length} at byte {offset}")
        frame_end = offset + 1 + length
        if frame_end > len(stream):
            raise CandidateMismatch(
                f"case {case_id}: backend frame at byte {offset} declares {length} bytes, "
                f"only {remaining - 1} remain"
            )
        frames.append(stream[offset:frame_end])
        offset = frame_end
    return frames


def _without_postgres_source_fields(frame: bytes, case_id: str) -> bytes:
    """Remove only ErrorResponse F/L/R fields while retaining all other wire bytes."""
    if frame[:1] != b"E":
        return frame
    if len(frame) < 6 or struct.unpack_from("!I", frame, 1)[0] != len(frame) - 1:
        raise CandidateMismatch(f"case {case_id}: malformed oracle ErrorResponse frame")

    payload = frame[5:]
    normalized = bytearray()
    offset = 0
    while offset < len(payload) and payload[offset] != 0:
        field = payload[offset]
        offset += 1
        end = payload.find(b"\0", offset)
        if end < 0:
            raise CandidateMismatch(f"case {case_id}: unterminated oracle ErrorResponse field")
        if field not in _PG_SOURCE_ERROR_FIELDS:
            normalized.extend((field,))
            normalized.extend(payload[offset:end])
            normalized.append(0)
        offset = end + 1

    if offset != len(payload) - 1 or payload[offset:offset + 1] != b"\0":
        raise CandidateMismatch(f"case {case_id}: malformed oracle ErrorResponse terminator")
    normalized.append(0)
    return b"E" + struct.pack("!I", len(normalized) + 4) + normalized


def _normalized_expected(case: dict[str, object]) -> dict[str, object]:
    import copy

    expected = copy.deepcopy(case["expected"])
    error = expected["error"]
    if isinstance(error, dict):
        for field in ("file", "line", "routine"):
            error.pop(field, None)
    expected["raw_backend_frames"] = [
        _without_postgres_source_fields(bytes.fromhex(frame), str(case["id"]))
        .hex()
        for frame in expected["raw_backend_frames"]
    ]
    return expected


def compare_candidate_responses(response_streams: Sequence[bytes]) -> ComparisonReport:
    """Compare one concatenated backend frame stream for each of the 20 Query cases.

    The fixture is loaded and validated by ``tests/oracle/check``. Candidate bytes
    remain unchanged during comparison. The only accepted differences are the
    fixture's explicitly mapped ``t`` table OIDs and the PostgreSQL-only ErrorResponse
    fields F, L, and R removed from the reference frames.
    """
    if isinstance(response_streams, (str, bytes, bytearray)) or not isinstance(response_streams, Sequence):
        raise CandidateMismatch("candidate responses must be an ordered sequence of 20 byte strings")

    oracle = _oracle_module()
    try:
        fixtures = oracle.read_transaction_query_fixtures()
    except oracle.OracleError as error:
        raise CandidateMismatch(f"invalid transaction oracle fixture: {error}") from error

    cases = fixtures["cases"]
    if len(response_streams) != len(cases):
        raise CandidateMismatch(f"expected {len(cases)} ordered response streams, got {len(response_streams)}")

    mapping = fixtures["relation_oid_mapping"]
    oid_state = {
        "fixture_oid": mapping["fixture_oid"],
        "case_ids": mapping["case_ids"],
        "field_indexes": mapping["field_indexes"],
        "actual_oid": None,
    }

    for case, response_stream in zip(cases, response_streams, strict=True):
        case_id = case["id"]
        frames = _split_frames(response_stream, case_id, oracle.MAX_MESSAGE_SIZE)
        try:
            actual = oracle.parse_simple_query_response(
                oracle.decode_backend_frames([frame.hex() for frame in frames])
            )
        except oracle.OracleError as error:
            raise CandidateMismatch(f"case {case_id}: malformed candidate response: {error}") from error

        if case_id in mapping["case_ids"]:
            field_indexes = mapping["field_indexes"]
            descriptor = actual["descriptor"]
            if any(index >= len(descriptor) for index in field_indexes):
                raise CandidateMismatch(f"case {case_id}: mapped relation fields are missing")
            candidate_oids = [descriptor[index]["table_oid"] for index in field_indexes]
            candidate_oid = candidate_oids[0]
            if type(candidate_oid) is not int or candidate_oid < _MIN_USER_RELATION_OID:
                raise CandidateMismatch(
                    f"case {case_id}: candidate relation OID {candidate_oid!r} is below {_MIN_USER_RELATION_OID}"
                )
            if any(oid != candidate_oid for oid in candidate_oids[1:]):
                raise CandidateMismatch(f"case {case_id}: mapped RowDescription fields use different relation OIDs")
            if oid_state["actual_oid"] is not None and oid_state["actual_oid"] != candidate_oid:
                raise CandidateMismatch(
                    f"case {case_id}: relation OID changed from {oid_state['actual_oid']} to {candidate_oid}"
                )

        expected = _normalized_expected(case)
        try:
            oracle.assert_transaction_capture_matches(expected, actual, case_id, oid_state)
        except oracle.OracleError as error:
            raise CandidateMismatch(f"case {case_id}: {error}") from error

    if oid_state["actual_oid"] is None:
        raise CandidateMismatch("candidate transaction trace did not report the mapped relation OID")
    return ComparisonReport(query_count=len(response_streams), case_count=len(cases), relation_oid=oid_state["actual_oid"])
