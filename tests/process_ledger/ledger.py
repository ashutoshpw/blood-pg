"""Independent parent-side ledger for the bounded items/created restart case.

The ledger consumes raw simple-query response bytes. It does not drive or infer
the storage implementation and it receives no expected rows from the child.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
import struct
import sys
from types import ModuleType
from typing import Any


_ORACLE_CHECK = Path(__file__).resolve().parents[1] / "oracle" / "check"
_ORACLE_MODULE_NAME = "_bloodpg_process_ledger_oracle_wire_parser"
MAX_RESPONSE_BYTES = 64 * 1024
MIN_RECOVERY_PASSES = 2
MAX_RECOVERY_PASSES = 4
OPERATION_PREFIX = (
    "create_items",
    "insert_items",
    "begin",
    "update_items",
    "create_created",
    "insert_created",
)


class LedgerMismatch(ValueError):
    """Raw operation or recovery evidence does not satisfy the ledger."""


class Outcome(str, Enum):
    CLEAN = "clean"
    PRE_MARKER = "pre_marker"
    MARKER_UNCERTAIN = "marker_uncertain"
    MARKER_SYNCED_REPLY_LOST = "marker_synced_reply_lost"
    ROLLED_BACK = "rolled_back"


class RecoveryState(str, Enum):
    UNPUBLISHED = "unpublished"
    PUBLISHED = "published"


@dataclass(frozen=True)
class OperationResponse:
    """One raw simple-query response, in the fixed cross-table query order."""

    operation: str
    raw: bytes
    disconnected_after: bool = False


@dataclass(frozen=True)
class RecoveryObservation:
    """Actual post-restart SELECT bytes for both tables in one recovery pass."""

    items: bytes
    created: bytes


@dataclass(frozen=True)
class ProcessRun:
    outcome: Outcome
    operations: tuple[OperationResponse, ...]
    recovery_passes: tuple[RecoveryObservation, ...]


@dataclass(frozen=True)
class LedgerReport:
    outcome: Outcome
    recovered_state: RecoveryState
    commit_acknowledged: bool
    terminal_acknowledged: bool
    recovery_pass_count: int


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
            raise LedgerMismatch(f"cannot load simple-query parser at {_ORACLE_CHECK}")
        module = module_from_spec(spec)
        loader.exec_module(module)
        sys.modules[_ORACLE_MODULE_NAME] = module
        return module
    finally:
        if inserted_path:
            sys.path.remove(oracle_directory)


def _parse_response(raw: bytes, context: str) -> dict[str, Any]:
    if type(raw) is not bytes:
        raise LedgerMismatch(f"{context}: raw response must be bytes")
    if not raw:
        raise LedgerMismatch(f"{context}: response is empty")
    if len(raw) > MAX_RESPONSE_BYTES:
        raise LedgerMismatch(f"{context}: response exceeds {MAX_RESPONSE_BYTES} bytes")

    frames: list[bytes] = []
    offset = 0
    while offset < len(raw):
        remaining = len(raw) - offset
        if remaining < 5:
            raise LedgerMismatch(f"{context}: truncated backend frame header at byte {offset}")
        length = struct.unpack_from("!I", raw, offset + 1)[0]
        if length < 4 or length > MAX_RESPONSE_BYTES:
            raise LedgerMismatch(f"{context}: invalid backend frame length {length} at byte {offset}")
        end = offset + 1 + length
        if end > len(raw):
            raise LedgerMismatch(
                f"{context}: backend frame at byte {offset} declares {length} bytes, "
                f"only {remaining - 1} remain"
            )
        frames.append(raw[offset:end])
        offset = end

    oracle = _oracle_module()
    try:
        return oracle.parse_simple_query_response(
            oracle.decode_backend_frames([frame.hex() for frame in frames])
        )
    except oracle.OracleError as error:
        raise LedgerMismatch(f"{context}: malformed simple-query response: {error}") from error


def _expected_success(
    command: str,
    status: str,
    *,
    descriptor: list[dict[str, Any]] | None = None,
    rows: list[list[str | None]] | None = None,
) -> dict[str, Any]:
    kinds = ["C", "Z"]
    if descriptor is not None:
        kinds.insert(0, "T")
        if rows:
            kinds[1:1] = ["D"] * len(rows)
    return {
        "command": command,
        "descriptor": descriptor or [],
        "rows": rows or [],
        "error": None,
        "notices": [],
        "protocol": {"message_kinds": kinds, "ready_status": status},
    }


def _expected_missing_created() -> dict[str, Any]:
    return {
        "command": None,
        "descriptor": [],
        "rows": [],
        "error": {
            "severity": "ERROR",
            "severity_nonlocalized": "ERROR",
            "sqlstate": "42P01",
            "message": 'relation "created" does not exist',
            "position": "15",
        },
        "notices": [],
        "protocol": {"message_kinds": ["E", "Z"], "ready_status": "I"},
    }


def _response_differences(actual: dict[str, Any], expected: dict[str, Any]) -> list[str]:
    return [
        f"{key}: expected {expected[key]!r}, got {actual[key]!r}"
        for key in expected
        if actual.get(key) != expected[key]
    ]


def _expect_response(raw: bytes, context: str, expected: dict[str, Any]) -> None:
    actual = _parse_response(raw, context)
    differences = _response_differences(actual, expected)
    if differences:
        raise LedgerMismatch(f"{context}: " + "; ".join(differences))


def _int4_pair_descriptor(table_oid: int) -> list[dict[str, Any]]:
    common = {
        "table_oid": table_oid,
        "type_oid": 23,
        "type_size": 4,
        "type_modifier": -1,
        "format_code": 0,
    }
    return [
        {"name": "id", "attribute_number": 1, **common},
        {"name": "amount", "attribute_number": 2, **common},
    ]


def _items_response(amount: int) -> dict[str, Any]:
    return _expected_success(
        "SELECT 1",
        "I",
        descriptor=_int4_pair_descriptor(16_384),
        rows=[["7", str(amount)]],
    )


def _created_response(amount: int) -> dict[str, Any]:
    return _expected_success(
        "SELECT 1",
        "I",
        descriptor=_int4_pair_descriptor(16_385),
        rows=[["9", str(amount)]],
    )


def _classify_items(raw: bytes) -> RecoveryState:
    context = "recovery SELECT items"
    actual = _parse_response(raw, context)
    old = _response_differences(actual, _items_response(70))
    committed = _response_differences(actual, _items_response(80))
    if not old:
        return RecoveryState.UNPUBLISHED
    if not committed:
        return RecoveryState.PUBLISHED
    raise LedgerMismatch(
        f"{context}: response matches neither allowed row/descriptor/status; "
        + "; ".join(old[:2])
    )


def _classify_created(raw: bytes) -> RecoveryState:
    context = "recovery SELECT created"
    actual = _parse_response(raw, context)
    absent = _response_differences(actual, _expected_missing_created())
    committed = _response_differences(actual, _created_response(90))
    if not absent:
        return RecoveryState.UNPUBLISHED
    if not committed:
        return RecoveryState.PUBLISHED
    raise LedgerMismatch(
        f"{context}: response matches neither allowed row/descriptor/status/error; "
        + "; ".join(absent[:2])
    )


def _validate_operation_prefix(operations: Sequence[OperationResponse]) -> None:
    if len(operations) != len(OPERATION_PREFIX) + 1:
        raise LedgerMismatch(
            f"operation list must contain exactly {len(OPERATION_PREFIX) + 1} responses, got {len(operations)}"
        )
    terminal_name = operations[-1].operation
    if terminal_name not in ("commit", "rollback"):
        raise LedgerMismatch(f"terminal operation must be commit or rollback, got {terminal_name!r}")
    expected_names = (*OPERATION_PREFIX, terminal_name)
    actual_names = tuple(operation.operation for operation in operations)
    if actual_names != expected_names:
        raise LedgerMismatch(f"operation order mismatch: expected {expected_names!r}, got {actual_names!r}")

    for operation in operations:
        if type(operation.raw) is not bytes:
            raise LedgerMismatch(f"{operation.operation}: raw response must be bytes")
        if type(operation.disconnected_after) is not bool:
            raise LedgerMismatch(f"{operation.operation}: disconnected_after must be bool")

    expected_prefix = (
        ("CREATE TABLE", "I"),
        ("INSERT 0 1", "I"),
        ("BEGIN", "T"),
        ("UPDATE 1", "T"),
        ("CREATE TABLE", "T"),
        ("INSERT 0 1", "T"),
    )
    for operation, (command, status) in zip(operations[:-1], expected_prefix, strict=True):
        if operation.disconnected_after:
            raise LedgerMismatch(f"{operation.operation}: disconnect occurred before the terminal response")
        _expect_response(operation.raw, operation.operation, _expected_success(command, status))


def evaluate_process_run(run: ProcessRun) -> LedgerReport:
    """Validate one bounded child schedule against actual raw response bytes.

    Every accepted recovery pass contains both SELECT responses. The uncertain
    marker case may recover wholly old or wholly new, but all repeated passes
    must agree. Known pre-marker and explicit rollback are old; successful
    marker sync before a lost reply and acknowledged COMMIT are new.
    """
    if not isinstance(run, ProcessRun):
        raise LedgerMismatch("run must be a ProcessRun")
    if type(run.outcome) is not Outcome:
        raise LedgerMismatch("outcome must be an Outcome value")
    if type(run.operations) is not tuple or any(type(item) is not OperationResponse for item in run.operations):
        raise LedgerMismatch("operations must be a tuple of OperationResponse values")
    if type(run.recovery_passes) is not tuple or any(
        type(item) is not RecoveryObservation for item in run.recovery_passes
    ):
        raise LedgerMismatch("recovery_passes must be a tuple of RecoveryObservation values")
    if not MIN_RECOVERY_PASSES <= len(run.recovery_passes) <= MAX_RECOVERY_PASSES:
        raise LedgerMismatch(
            f"recovery pass count must be between {MIN_RECOVERY_PASSES} and {MAX_RECOVERY_PASSES}"
        )

    _validate_operation_prefix(run.operations)
    terminal = run.operations[-1]
    is_rollback = run.outcome is Outcome.ROLLED_BACK
    expected_terminal_name = "rollback" if is_rollback else "commit"
    if terminal.operation != expected_terminal_name:
        raise LedgerMismatch(
            f"{run.outcome.value}: terminal operation must be {expected_terminal_name}, got {terminal.operation}"
        )

    if run.outcome in (Outcome.PRE_MARKER, Outcome.MARKER_UNCERTAIN, Outcome.MARKER_SYNCED_REPLY_LOST):
        if terminal.raw != b"":
            raise LedgerMismatch(
                f"{run.outcome.value}: interrupted COMMIT must have no delivered response bytes"
            )
        if not terminal.disconnected_after:
            raise LedgerMismatch(f"{run.outcome.value}: interrupted COMMIT must end in connection loss")
        terminal_acknowledged = False
        commit_acknowledged = False
    elif is_rollback:
        _expect_response(terminal.raw, "rollback", _expected_success("ROLLBACK", "I"))
        terminal_acknowledged = True
        commit_acknowledged = False
    else:
        _expect_response(terminal.raw, "commit", _expected_success("COMMIT", "I"))
        # A complete C+Z response remains acknowledgment evidence even if EOF
        # was observed immediately afterward.
        terminal_acknowledged = True
        commit_acknowledged = True

    observed_states: list[RecoveryState] = []
    for index, recovery in enumerate(run.recovery_passes, start=1):
        items_state = _classify_items(recovery.items)
        created_state = _classify_created(recovery.created)
        if items_state is not created_state:
            raise LedgerMismatch(
                f"recovery pass {index}: partial cross-table visibility "
                f"(items={items_state.value}, created={created_state.value})"
            )
        observed_states.append(items_state)

    first_state = observed_states[0]
    if any(state is not first_state for state in observed_states[1:]):
        rendered = ", ".join(state.value for state in observed_states)
        raise LedgerMismatch(f"repeated recovery changed cross-table state: {rendered}")

    required_state = {
        Outcome.CLEAN: RecoveryState.PUBLISHED,
        Outcome.PRE_MARKER: RecoveryState.UNPUBLISHED,
        Outcome.MARKER_UNCERTAIN: None,
        Outcome.MARKER_SYNCED_REPLY_LOST: RecoveryState.PUBLISHED,
        Outcome.ROLLED_BACK: RecoveryState.UNPUBLISHED,
    }[run.outcome]
    if required_state is not None and first_state is not required_state:
        raise LedgerMismatch(
            f"{run.outcome.value}: expected {required_state.value} recovery, got {first_state.value}"
        )

    return LedgerReport(
        outcome=run.outcome,
        recovered_state=first_state,
        commit_acknowledged=commit_acknowledged,
        terminal_acknowledged=terminal_acknowledged,
        recovery_pass_count=len(observed_states),
    )
