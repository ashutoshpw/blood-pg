"""Fail-closed comparison for the five matched multi-session schedules."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
import struct
import sys
from types import ModuleType


_ORACLE_CHECK = Path(__file__).resolve().parents[1] / "oracle" / "check"
_ORACLE_MODULE_NAME = "_bloodpg_matched_multisession_oracle_check"
_PG_SOURCE_ERROR_FIELDS = {ord("F"), ord("L"), ord("R")}
_MIN_USER_RELATION_OID = 16384
_NORMALIZED_RELATION_OID = 0
_CAPTURE_KEYS = {
    "command",
    "descriptor",
    "rows",
    "error",
    "notices",
    "protocol",
    "raw_backend_frames",
}


class CandidateMismatch(ValueError):
    """One or both ordered workload captures violate the oracle contract."""


@dataclass(frozen=True)
class WorkloadResponse:
    """One dispatched operation, stable physical session, and response evidence."""

    operation: str
    role: str
    session: str
    dispatch_sequence: int
    completion_sequence: int
    sql: str
    capture: Mapping[str, object]


@dataclass(frozen=True)
class ComparisonReport:
    """Summary of two independently validated, semantically equal traces."""

    schedule_count: int
    operation_count: int
    reference_relation_oid: int
    candidate_relation_oid: int


@dataclass(frozen=True)
class _OperationSpec:
    operation: str
    schedule: str
    session: str
    sql: str
    expected: dict[str, object]
    mapped_relation_fields: tuple[int, ...] = ()
    candidate_session: str | None = None


def _command(
    operation: str,
    schedule: str,
    session: str,
    sql: str,
    tag: str,
    status: str,
) -> _OperationSpec:
    return _OperationSpec(
        operation,
        schedule,
        session,
        sql,
        {
            "command": tag,
            "descriptor": [],
            "rows": [],
            "error": None,
            "notices": [],
            "protocol": {"message_kinds": ["C", "Z"], "ready_status": status},
        },
    )


def _select(
    operation: str,
    schedule: str,
    session: str,
    sql: str,
    field_numbers: tuple[int, ...],
    rows: list[list[str | None]],
    status: str,
    candidate_session: str | None = None,
) -> _OperationSpec:
    descriptor = [
        {
            "name": name,
            "table_oid": _NORMALIZED_RELATION_OID,
            "attribute_number": attribute_number,
            "type_oid": 23,
            "type_size": 4,
            "type_modifier": -1,
            "format_code": 0,
        }
        for name, attribute_number in zip(
            ("id", "value") if field_numbers == (1, 2) else ("value",),
            field_numbers,
            strict=True,
        )
    ]
    return _OperationSpec(
        operation,
        schedule,
        session,
        sql,
        {
            "command": f"SELECT {len(rows)}",
            "descriptor": descriptor,
            "rows": rows,
            "error": None,
            "notices": [],
            "protocol": {
                "message_kinds": ["T", *("D" for _ in rows), "C", "Z"],
                "ready_status": status,
            },
        },
        tuple(range(len(field_numbers))),
        candidate_session,
    )


def _error(
    operation: str,
    schedule: str,
    session: str,
    sql: str,
    sqlstate: str,
    message: str,
) -> _OperationSpec:
    return _OperationSpec(
        operation,
        schedule,
        session,
        sql,
        {
            "command": None,
            "descriptor": [],
            "rows": [],
            "error": {
                "severity": "ERROR",
                "severity_nonlocalized": "ERROR",
                "sqlstate": sqlstate,
                "message": message,
            },
            "notices": [],
            "protocol": {"message_kinds": ["E", "Z"], "ready_status": "E"},
        },
    )


_TABLE = "bloodpg_multisession.items"
_VERIFY_SQL = f"SELECT id, value FROM {_TABLE} ORDER BY id"
_VALUE_SQL = f"SELECT value FROM {_TABLE} WHERE id = 1"
_UPDATE_11_SQL = f"UPDATE {_TABLE} SET value = 11 WHERE id = 1"
_UPDATE_PREDICATE_SQL = f"UPDATE {_TABLE} SET value = 20 WHERE id = 1 AND value = 10"
_CANDIDATE_OBSERVER_REUSE = frozenset(
    {
        "disjoint.verify_during_a",
        "disjoint.verify_final",
        "rc_commit_recheck.verify_final",
        "rc_rollback_recheck.verify_final",
        "no_dirty_reads.no_dirty_ru_verify_final",
        "no_dirty_reads.no_dirty_rc_verify_final",
        "repeatable_read_conflict.verify_final",
    }
)


def _schedule_specs() -> tuple[_OperationSpec, ...]:
    specs: list[_OperationSpec] = []

    def command(schedule: str, suffix: str, session: str, sql: str, tag: str, status: str) -> None:
        specs.append(_command(f"{schedule}.{suffix}", schedule, session, sql, tag, status))

    def select(
        schedule: str,
        suffix: str,
        session: str,
        sql: str,
        field_numbers: tuple[int, ...],
        rows: list[list[str | None]],
        status: str,
    ) -> None:
        operation = f"{schedule}.{suffix}"
        candidate_session = "B" if operation in _CANDIDATE_OBSERVER_REUSE else None
        specs.append(
            _select(
                operation,
                schedule,
                session,
                sql,
                field_numbers,
                rows,
                status,
                candidate_session,
            )
        )

    # 1. The disjoint update completes and is verified while A remains open.
    schedule = "disjoint"
    command(schedule, "a_begin", "A", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "a_update_row1", "A", f"UPDATE {_TABLE} SET value = 11 WHERE id = 1", "UPDATE 1", "T")
    command(schedule, "b_begin", "B", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "b_update_row2", "B", f"UPDATE {_TABLE} SET value = 201 WHERE id = 2", "UPDATE 1", "T")
    command(schedule, "b_commit", "B", "COMMIT", "COMMIT", "I")
    select(schedule, "verify_during_a", "O", _VERIFY_SQL, (1, 2), [["1", "10"], ["2", "201"]], "I")
    command(schedule, "a_rollback", "A", "ROLLBACK", "ROLLBACK", "I")
    select(schedule, "verify_final", "O", _VERIFY_SQL, (1, 2), [["1", "10"], ["2", "201"]], "I")

    # 2. Read Committed rechecks a predicate after the holder commits.
    schedule = "rc_commit_recheck"
    command(schedule, "a_begin", "A", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "a_update", "A", _UPDATE_11_SQL, "UPDATE 1", "T")
    command(schedule, "b_begin", "B", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "a_commit", "A", "COMMIT", "COMMIT", "I")
    command(schedule, "b_recheck", "B", _UPDATE_PREDICATE_SQL, "UPDATE 0", "T")
    command(schedule, "b_commit", "B", "COMMIT", "COMMIT", "I")
    select(schedule, "verify_final", "O", _VERIFY_SQL, (1, 2), [["1", "11"], ["2", "200"]], "I")

    # 3. Read Committed rechecks the predicate after the holder rolls back.
    schedule = "rc_rollback_recheck"
    command(schedule, "a_begin", "A", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "a_update", "A", _UPDATE_11_SQL, "UPDATE 1", "T")
    command(schedule, "b_begin", "B", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "a_rollback", "A", "ROLLBACK", "ROLLBACK", "I")
    command(schedule, "b_recheck", "B", _UPDATE_PREDICATE_SQL, "UPDATE 1", "T")
    command(schedule, "b_commit", "B", "COMMIT", "COMMIT", "I")
    select(schedule, "verify_final", "O", _VERIFY_SQL, (1, 2), [["1", "20"], ["2", "200"]], "I")

    # 4. Both explicitly requested isolation levels must hide uncommitted data,
    # then see a later commit on the next Read Committed statement.
    for level, staged_value in (("READ UNCOMMITTED", "77"), ("READ COMMITTED", "88")):
        variant = "no_dirty_ru" if level == "READ UNCOMMITTED" else "no_dirty_rc"
        schedule = "no_dirty_reads"
        command(schedule, f"{variant}_a_begin", "A", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
        command(
            schedule,
            f"{variant}_a_update",
            "A",
            f"UPDATE {_TABLE} SET value = {staged_value} WHERE id = 1",
            "UPDATE 1",
            "T",
        )
        command(schedule, f"{variant}_b_begin", "B", f"BEGIN ISOLATION LEVEL {level}", "BEGIN", "T")
        select(schedule, f"{variant}_read_before", "B", _VALUE_SQL, (2,), [["10"]], "T")
        command(schedule, f"{variant}_a_commit", "A", "COMMIT", "COMMIT", "I")
        select(schedule, f"{variant}_read_after", "B", _VALUE_SQL, (2,), [[staged_value]], "T")
        command(schedule, f"{variant}_b_commit", "B", "COMMIT", "COMMIT", "I")
        select(
            schedule,
            f"{variant}_verify_final",
            "O",
            _VERIFY_SQL,
            (1, 2),
            [["1", staged_value], ["2", "200"]],
            "I",
        )

    # 5. Repeatable Read retains its snapshot and rejects the concurrent update.
    schedule = "repeatable_read_conflict"
    command(schedule, "a_begin", "A", "BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN", "T")
    select(schedule, "a_read_initial", "A", _VALUE_SQL, (2,), [["10"]], "T")
    command(schedule, "b_begin", "B", "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN", "T")
    command(schedule, "b_update", "B", _UPDATE_11_SQL, "UPDATE 1", "T")
    command(schedule, "b_commit", "B", "COMMIT", "COMMIT", "I")
    select(schedule, "a_read_snapshot", "A", _VALUE_SQL, (2,), [["10"]], "T")
    specs.append(
        _error(
            f"{schedule}.a_update_conflict",
            schedule,
            "A",
            f"UPDATE {_TABLE} SET value = 12 WHERE id = 1",
            "40001",
            "could not serialize access due to concurrent update",
        )
    )
    command(schedule, "a_rollback", "A", "ROLLBACK", "ROLLBACK", "I")
    select(schedule, "verify_final", "O", _VERIFY_SQL, (1, 2), [["1", "11"], ["2", "200"]], "I")
    mapped_operations = {spec.operation for spec in specs if spec.candidate_session is not None}
    if mapped_operations != _CANDIDATE_OBSERVER_REUSE:
        raise RuntimeError("candidate observer reuse map must cover exactly the fixed verification reads")
    return tuple(specs)


_OPERATION_SPECS = _schedule_specs()
_RC_RELEASE_RECHECK_PAIRS = (
    ("rc_commit_recheck.a_commit", "rc_commit_recheck.b_recheck"),
    ("rc_rollback_recheck.a_rollback", "rc_rollback_recheck.b_recheck"),
)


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
            raise CandidateMismatch(f"cannot load PostgreSQL response parser at {_ORACLE_CHECK}")
        module = module_from_spec(spec)
        loader.exec_module(module)
        sys.modules[_ORACLE_MODULE_NAME] = module
        return module
    finally:
        if inserted_path:
            sys.path.remove(oracle_directory)


def _strict_differences(expected: object, actual: object, path: str = "$") -> list[str]:
    if type(expected) is not type(actual):
        return [f"{path}: expected {type(expected).__name__}, got {type(actual).__name__}"]
    if isinstance(expected, dict) and isinstance(actual, dict):
        found: list[str] = []
        for key in sorted(expected.keys() | actual.keys(), key=repr):
            if key not in expected:
                found.append(f"{path}.{key}: unexpected {actual[key]!r}")
            elif key not in actual:
                found.append(f"{path}.{key}: missing (expected {expected[key]!r})")
            else:
                found.extend(_strict_differences(expected[key], actual[key], f"{path}.{key}"))
        return found
    if isinstance(expected, list) and isinstance(actual, list):
        found = []
        for index in range(max(len(expected), len(actual))):
            if index >= len(expected):
                found.append(f"{path}[{index}]: unexpected {actual[index]!r}")
            elif index >= len(actual):
                found.append(f"{path}[{index}]: missing (expected {expected[index]!r})")
            else:
                found.extend(_strict_differences(expected[index], actual[index], f"{path}[{index}]"))
        return found
    if expected != actual:
        return [f"{path}: expected {expected!r}, got {actual!r}"]
    return []


def _parse_capture(capture: Mapping[str, object], operation: str) -> dict[str, object]:
    if not isinstance(capture, Mapping) or set(capture) != _CAPTURE_KEYS:
        raise CandidateMismatch(f"{operation}: response capture must contain exactly {_CAPTURE_KEYS!r}")
    raw_frames = capture.get("raw_backend_frames")
    if not isinstance(raw_frames, list) or not raw_frames:
        raise CandidateMismatch(f"{operation}: raw backend frames must be a non-empty ordered list")
    oracle = _oracle_module()
    try:
        parsed = oracle.parse_simple_query_response(oracle.decode_backend_frames(raw_frames))
    except oracle.OracleError as error:
        raise CandidateMismatch(f"{operation}: malformed backend response: {error}") from error
    differences = _strict_differences(parsed, dict(capture))
    if differences:
        raise CandidateMismatch(
            f"{operation}: parsed response fields do not match preserved raw frames: " + "; ".join(differences)
        )
    return parsed


def _mapped_relation_oid(
    parsed: Mapping[str, object],
    indexes: tuple[int, ...],
    operation: str,
    current_oid: int | None,
) -> int:
    descriptor = parsed["descriptor"]
    if not isinstance(descriptor, list) or not indexes:
        raise CandidateMismatch(f"{operation}: explicit relation OID mapping has no descriptor fields")
    if len(set(indexes)) != len(indexes) or any(type(index) is not int or index < 0 or index >= len(descriptor) for index in indexes):
        raise CandidateMismatch(f"{operation}: relation OID mapping field indexes are outside the descriptor")
    oids = [descriptor[index].get("table_oid") for index in indexes]
    oid = oids[0]
    if type(oid) is not int or oid < _MIN_USER_RELATION_OID:
        raise CandidateMismatch(f"{operation}: mapped relation OID {oid!r} is below {_MIN_USER_RELATION_OID}")
    if any(field_oid != oid for field_oid in oids[1:]):
        raise CandidateMismatch(f"{operation}: mapped descriptor fields use different relation OIDs")
    if current_oid is not None and current_oid != oid:
        raise CandidateMismatch(f"{operation}: mapped relation OID changed from {current_oid} to {oid}")
    return oid


def _normalize_diagnostic_frame(
    frame: bytes,
    operation: str,
    *,
    normalize_build_fields: bool,
) -> bytes:
    if not normalize_build_fields or frame[:1] not in (b"E", b"N"):
        return frame
    if len(frame) < 6 or struct.unpack_from("!I", frame, 1)[0] != len(frame) - 1:
        raise CandidateMismatch(f"{operation}: malformed ErrorResponse or NoticeResponse frame")
    payload = frame[5:]
    kept = bytearray()
    offset = 0
    while offset < len(payload):
        field = payload[offset]
        offset += 1
        if field == 0:
            if offset != len(payload):
                raise CandidateMismatch(f"{operation}: trailing bytes in diagnostic frame")
            kept.append(0)
            break
        end = payload.find(b"\0", offset)
        if end < 0:
            raise CandidateMismatch(f"{operation}: unterminated diagnostic field")
        if field not in _PG_SOURCE_ERROR_FIELDS:
            kept.extend((field,))
            kept.extend(payload[offset : end + 1])
        offset = end + 1
    if not kept or kept[-1] != 0:
        raise CandidateMismatch(f"{operation}: diagnostic frame has no field terminator")
    return frame[:1] + struct.pack("!I", len(kept) + 4) + kept


def _normalize_row_description(
    frame: bytes,
    indexes: tuple[int, ...],
    relation_oid: int,
    operation: str,
) -> bytes:
    if len(frame) < 7 or frame[:1] != b"T" or struct.unpack_from("!I", frame, 1)[0] != len(frame) - 1:
        raise CandidateMismatch(f"{operation}: mapped relation requires one complete RowDescription frame")
    payload = bytearray(frame[5:])
    count = struct.unpack_from("!H", payload)[0]
    if any(index >= count for index in indexes):
        raise CandidateMismatch(f"{operation}: mapped RowDescription field is missing")
    offset = 2
    normalized_indexes: set[int] = set()
    for index in range(count):
        end = payload.find(b"\0", offset)
        if end < 0:
            raise CandidateMismatch(f"{operation}: unterminated RowDescription field name")
        offset = end + 1
        if offset + 18 > len(payload):
            raise CandidateMismatch(f"{operation}: truncated RowDescription field metadata")
        if index in indexes:
            actual_oid = struct.unpack_from("!I", payload, offset)[0]
            if actual_oid != relation_oid:
                raise CandidateMismatch(
                    f"{operation}: RowDescription field {index} has relation OID {actual_oid}, expected {relation_oid}"
                )
            struct.pack_into("!I", payload, offset, _NORMALIZED_RELATION_OID)
            normalized_indexes.add(index)
        offset += 18
    if offset != len(payload) or normalized_indexes != set(indexes):
        raise CandidateMismatch(f"{operation}: relation OID mapping did not cover exactly its declared fields")
    return b"T" + struct.pack("!I", len(payload) + 4) + payload


def _normalized_capture(
    parsed: Mapping[str, object],
    spec: _OperationSpec,
    relation_oid: int | None,
    *,
    normalize_build_fields: bool,
) -> dict[str, object]:
    normalized = deepcopy(dict(parsed))
    if spec.mapped_relation_fields:
        if relation_oid is None:
            raise CandidateMismatch(f"{spec.operation}: relation OID mapping was not established")
        descriptor = normalized["descriptor"]
        for index in spec.mapped_relation_fields:
            descriptor[index]["table_oid"] = _NORMALIZED_RELATION_OID

    if normalize_build_fields:
        for diagnostic in [normalized["error"], *normalized["notices"]]:
            if isinstance(diagnostic, dict):
                for name in ("file", "line", "routine"):
                    diagnostic.pop(name, None)

    frames: list[bytes] = []
    row_descriptions = 0
    for frame_hex in normalized["raw_backend_frames"]:
        frame = bytes.fromhex(frame_hex)
        if spec.mapped_relation_fields and frame[:1] == b"T":
            row_descriptions += 1
            frame = _normalize_row_description(
                frame,
                spec.mapped_relation_fields,
                relation_oid or 0,
                spec.operation,
            )
        frames.append(
            _normalize_diagnostic_frame(
                frame,
                spec.operation,
                normalize_build_fields=normalize_build_fields,
            )
        )
    if spec.mapped_relation_fields and row_descriptions != 1:
        raise CandidateMismatch(
            f"{spec.operation}: expected exactly one mapped RowDescription frame, got {row_descriptions}"
        )
    normalized["raw_backend_frames"] = [frame.hex() for frame in frames]
    return normalized


def _validate_schedule_chronology(side: str, responses: Sequence[WorkloadResponse]) -> None:
    """Check observable barriers between the named operations on both sides."""
    release_to_recheck = dict(_RC_RELEASE_RECHECK_PAIRS)
    recheck_names = {recheck for _release, recheck in _RC_RELEASE_RECHECK_PAIRS}

    for index, (current, following) in enumerate(zip(responses, responses[1:])):
        recheck_name = release_to_recheck.get(current.operation)
        if recheck_name is not None:
            if following.operation != recheck_name or index == 0 or index + 2 >= len(responses):
                raise CandidateMismatch(f"{side}: malformed fixed RC release/recheck operation group")
            previous = responses[index - 1]
            if min(current.dispatch_sequence, following.dispatch_sequence) <= previous.completion_sequence:
                raise CandidateMismatch(
                    f"{side}: {previous.operation} must complete before both {current.operation} and "
                    f"{following.operation} dispatch"
                )
            if following.dispatch_sequence >= current.dispatch_sequence:
                raise CandidateMismatch(
                    f"{side}: blocked B recheck {following.operation} must dispatch before holder release "
                    f"{current.operation}"
                )
            if following.completion_sequence <= current.dispatch_sequence:
                raise CandidateMismatch(
                    f"{side}: blocked B recheck {following.operation} must complete after holder release "
                    f"{current.operation} dispatch"
                )
            next_operation = responses[index + 2]
            if next_operation.dispatch_sequence <= max(
                current.completion_sequence, following.completion_sequence
            ):
                raise CandidateMismatch(
                    f"{side}: both {current.operation} and {following.operation} must complete before "
                    f"{next_operation.operation} dispatch"
                )
            continue

        if current.operation in recheck_names:
            continue
        if following.dispatch_sequence <= current.completion_sequence:
            raise CandidateMismatch(
                f"{side}: {current.operation} must complete before {following.operation} dispatch "
                "at the fixed schedule barrier"
            )


def _validate_side(
    side: str,
    responses: Sequence[WorkloadResponse],
) -> tuple[list[dict[str, object]], int | None]:
    if isinstance(responses, (str, bytes, bytearray)) or not isinstance(responses, Sequence):
        raise CandidateMismatch(f"{side} responses must be an ordered sequence of WorkloadResponse values")
    if len(responses) != len(_OPERATION_SPECS):
        raise CandidateMismatch(
            f"{side}: expected {len(_OPERATION_SPECS)} ordered operations across five schedules, got {len(responses)}"
        )

    normalized_responses: list[dict[str, object]] = []
    relation_oid: int | None = None
    used_trace_sequences: set[int] = set()
    physical_status = {"A": "I", "B": "I", "O": "I"}
    physical_completion = {"A": 0, "B": 0, "O": 0}
    for spec, entry in zip(_OPERATION_SPECS, responses, strict=True):
        if not isinstance(entry, WorkloadResponse):
            raise CandidateMismatch(f"{side}: operation entries must be WorkloadResponse values")
        if entry.operation != spec.operation:
            raise CandidateMismatch(
                f"{side}: operation {len(normalized_responses)} is {entry.operation!r}, expected {spec.operation!r}"
            )
        expected_session = spec.session
        if side == "candidate" and spec.candidate_session is not None:
            expected_session = spec.candidate_session
        if entry.role != spec.session or entry.session != expected_session or entry.sql != spec.sql:
            raise CandidateMismatch(
                f"{side} {spec.operation}: expected logical role {spec.session!r}, physical session "
                f"{expected_session!r}, and SQL {spec.sql!r}; got role {entry.role!r}, physical "
                f"session {entry.session!r}, and SQL {entry.sql!r}"
            )
        for label, sequence in (
            ("dispatch", entry.dispatch_sequence),
            ("completion", entry.completion_sequence),
        ):
            if type(sequence) is not int or sequence <= 0:
                raise CandidateMismatch(f"{side} {spec.operation}: {label} sequence must be a positive integer")
            if sequence in used_trace_sequences:
                raise CandidateMismatch(f"{side} {spec.operation}: trace sequence {sequence} is reused")
            used_trace_sequences.add(sequence)
        if entry.dispatch_sequence >= entry.completion_sequence:
            raise CandidateMismatch(
                f"{side} {spec.operation}: completion sequence must follow its dispatch sequence"
            )
        previous_completion = physical_completion[entry.session]
        if entry.dispatch_sequence <= previous_completion:
            raise CandidateMismatch(
                f"{side} {spec.operation}: dispatch sequence {entry.dispatch_sequence} must follow "
                f"previous completion sequence {previous_completion} on physical session {entry.session!r}"
            )
        if spec.candidate_session is not None and side == "candidate":
            if physical_status[entry.session] != "I":
                raise CandidateMismatch(
                    f"{side} {spec.operation}: logical observer role can reuse physical B only while B is idle"
                )
        parsed = _parse_capture(entry.capture, f"{side} {spec.operation}")
        if spec.mapped_relation_fields:
            relation_oid = _mapped_relation_oid(
                parsed,
                spec.mapped_relation_fields,
                f"{side} {spec.operation}",
                relation_oid,
            )
        normalized = _normalized_capture(
            parsed,
            spec,
            relation_oid,
            normalize_build_fields=side == "reference",
        )
        expected_differences = _strict_differences(spec.expected, {
            key: value for key, value in normalized.items() if key != "raw_backend_frames"
        })
        if expected_differences:
            raise CandidateMismatch(
                f"{side} {spec.operation}: response outcome differs from the required schedule: "
                + "; ".join(expected_differences)
            )
        physical_status[entry.session] = normalized["protocol"]["ready_status"]
        physical_completion[entry.session] = entry.completion_sequence
        normalized_responses.append(normalized)

    _validate_schedule_chronology(side, responses)
    if relation_oid is None:
        raise CandidateMismatch(f"{side}: no explicitly mapped fixture relation OID was observed")
    return normalized_responses, relation_oid


def compare_paired_workloads(
    reference: Sequence[WorkloadResponse],
    candidate: Sequence[WorkloadResponse],
) -> ComparisonReport:
    """Validate both ordered workloads against five fixed PostgreSQL schedules.

    Each side supplies all 47 operations in contract order, with operation IDs
    attached at dispatch. Completion sequence values retain trace chronology and
    may be out of order across sessions. Dispatches on one physical session must
    follow that session's prior response completion. The operation IDs and exact
    outcomes are checked independently before normalized raw protocol frames are compared.

    On the candidate side only, the logical observer role for the seven fixed
    verification reads may use physical session B. The B session must be idle
    according to its prior ReadyForQuery result for each such read.
    """
    reference_normalized, reference_oid = _validate_side("reference", reference)
    candidate_normalized, candidate_oid = _validate_side("candidate", candidate)
    for spec, reference_response, candidate_response in zip(
        _OPERATION_SPECS, reference_normalized, candidate_normalized, strict=True
    ):
        differences = _strict_differences(reference_response, candidate_response)
        if differences:
            raise CandidateMismatch(
                f"{spec.operation}: paired normalized responses differ: " + "; ".join(differences)
            )
    return ComparisonReport(
        schedule_count=len({spec.schedule for spec in _OPERATION_SPECS}),
        operation_count=len(_OPERATION_SPECS),
        reference_relation_oid=reference_oid,
        candidate_relation_oid=candidate_oid,
    )
