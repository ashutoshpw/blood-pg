"""Offline response and recovery-state ledger for one disjoint two-peer prefix.

This module validates captures supplied by a future Linux process controller.
It does not launch a server, create sockets, select a stop hook, or produce
reopen or lock evidence itself.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Final, Sequence, TypeAlias


Rows: TypeAlias = tuple[tuple[int, int], ...]


class CheckError(ValueError):
    """The captured response ledger or recovery evidence is inconsistent."""


class Boundary(str, Enum):
    """Semantic publication boundaries; these are not child hook names."""

    PRE_MARKER = "pre-marker"
    MARKER_UNCERTAIN = "marker-uncertain"
    MARKER_SYNCED_REPLY_LOST = "marker-synced-reply-lost"
    COMMIT_ACKNOWLEDGED = "commit-acknowledged"


PREFIX_OPERATIONS: Final = (
    ("A1", "A"),
    ("A2", "A"),
    ("A3", "A"),
    ("A4", "A"),
    ("B1", "B"),
    ("B2", "B"),
)
REPLY_SPECS: Final = {
    "A1": ("UPDATE 1", b"I"),
    "A2": ("UPDATE 1", b"I"),
    "A3": ("BEGIN", b"T"),
    "A4": ("UPDATE 1", b"T"),
    "B1": ("BEGIN", b"T"),
    "B2": ("UPDATE 1", b"T"),
    "B3": ("COMMIT", b"I"),
}
_PRE_REPLY_BOUNDARIES = frozenset(
    (
        Boundary.PRE_MARKER,
        Boundary.MARKER_UNCERTAIN,
        Boundary.MARKER_SYNCED_REPLY_LOST,
    )
)


def baseline_rows() -> Rows:
    """Return the known initial and reset row values in canonical order."""

    return ((1, 10), (2, 200))


def _frame(kind: bytes, payload: bytes) -> bytes:
    if type(kind) is not bytes or len(kind) != 1:
        raise CheckError("backend frame kind must be exactly one byte")
    if type(payload) is not bytes:
        raise CheckError("backend frame payload must be bytes")
    return kind + (len(payload) + 4).to_bytes(4, "big") + payload


def expected_response(operation: str) -> bytes:
    """Build the exact two-frame success reply for a fixed operation."""

    try:
        command, status = REPLY_SPECS[operation]
    except KeyError as error:
        raise CheckError(f"unknown operation {operation!r}") from error
    command_payload = command.encode("ascii") + b"\0"
    return _frame(b"C", command_payload) + _frame(b"Z", status)


@dataclass(frozen=True)
class Acknowledgment:
    """One completed SQL response, kept as the exact captured wire bytes."""

    operation: str
    peer: str
    raw_response: bytes


@dataclass(frozen=True)
class WalEnds:
    """Run-specific certified ends supplied by the staged builder evidence."""

    before_commit: int
    after_commit: int


@dataclass(frozen=True)
class VerifiedReopenObservation:
    """One already-verified reopen result and its exact file images.

    Phase 2b must construct these only after real locked catalog/heap
    verification. This value intentionally has no self-reported ``locked``
    flag, and this offline module does not invent a query or lock probe.
    """

    rows: Rows
    certified_wal_end: int
    control_image: bytes
    wal_image: bytes
    data_image: bytes


@dataclass(frozen=True)
class ValidationReport:
    """Validated state summary for one semantic interruption boundary."""

    boundary: Boundary
    acknowledged_operations: tuple[str, ...]
    commit_acknowledged: bool
    recovered_rows: Rows
    certified_wal_end: int
    reopen_count: int


def _validate_wal_ends(wal_ends: WalEnds) -> None:
    if type(wal_ends) is not WalEnds:
        raise CheckError("WAL ends must be supplied as WalEnds")
    if type(wal_ends.before_commit) is not int or type(wal_ends.after_commit) is not int:
        raise CheckError("WAL ends must be exact integers")
    if wal_ends.before_commit < 0 or wal_ends.after_commit <= wal_ends.before_commit:
        raise CheckError(
            "run-specific WAL ends must be nonnegative and advance across B3 publication"
        )


def _validate_prefix(acknowledgments: Sequence[Acknowledgment]) -> tuple[str, ...]:
    if not isinstance(acknowledgments, (tuple, list)):
        raise CheckError("acknowledgments must be an ordered sequence")
    if len(acknowledgments) != len(PREFIX_OPERATIONS):
        raise CheckError(
            f"operation order must contain exactly {len(PREFIX_OPERATIONS)} pre-B3 acknowledgments"
        )

    accepted: list[str] = []
    for index, (actual, expected) in enumerate(
        zip(acknowledgments, PREFIX_OPERATIONS, strict=True), start=1
    ):
        operation, peer = expected
        if type(actual) is not Acknowledgment:
            raise CheckError(f"acknowledgment {index} is not an Acknowledgment")
        if (actual.operation, actual.peer) != (operation, peer):
            raise CheckError(
                f"operation order entry {index} must be {operation} on peer {peer}, "
                f"got {actual.operation} on peer {actual.peer}"
            )
        if type(actual.raw_response) is not bytes:
            raise CheckError(f"{operation} raw response must be bytes")
        expected_raw = expected_response(operation)
        if actual.raw_response != expected_raw:
            raise CheckError(
                f"{operation} response must be exactly the expected CommandComplete "
                "and ReadyForQuery frames"
            )
        accepted.append(operation)
    return tuple(accepted)


def _allowed_recovery_pairs(
    boundary: Boundary,
    wal_ends: WalEnds,
) -> tuple[tuple[Rows, int], ...]:
    baseline = baseline_rows()
    committed = ((1, 10), (2, 201))
    if boundary is Boundary.PRE_MARKER:
        return ((baseline, wal_ends.before_commit),)
    if boundary is Boundary.MARKER_UNCERTAIN:
        return (
            (baseline, wal_ends.before_commit),
            (committed, wal_ends.after_commit),
        )
    if boundary in (Boundary.MARKER_SYNCED_REPLY_LOST, Boundary.COMMIT_ACKNOWLEDGED):
        return ((committed, wal_ends.after_commit),)
    raise CheckError(f"unsupported semantic boundary {boundary!r}")


def _validate_rows(rows: Rows, context: str) -> None:
    if type(rows) is not tuple:
        raise CheckError(f"{context}: rows must be a canonical tuple")
    if any(
        type(row) is not tuple
        or len(row) != 2
        or type(row[0]) is not int
        or type(row[1]) is not int
        for row in rows
    ):
        raise CheckError(f"{context}: rows must contain exact integer id/value pairs")
    if tuple(sorted(rows)) != rows or len({row[0] for row in rows}) != len(rows):
        raise CheckError(f"{context}: rows must be sorted by unique row id")


def _validate_reopens(
    boundary: Boundary,
    reopens: Sequence[VerifiedReopenObservation],
    wal_ends: WalEnds,
) -> tuple[Rows, int]:
    if not isinstance(reopens, (tuple, list)) or len(reopens) != 2:
        raise CheckError("exactly two verified reopen observations are required")

    allowed_pairs = _allowed_recovery_pairs(boundary, wal_ends)
    first = reopens[0]
    for index, observation in enumerate(reopens, start=1):
        context = f"verified reopen {index}"
        if type(observation) is not VerifiedReopenObservation:
            raise CheckError(f"{context}: expected VerifiedReopenObservation")
        _validate_rows(observation.rows, context)
        if (observation.rows, observation.certified_wal_end) not in allowed_pairs:
            raise CheckError(
                f"{context}: rows and certified end are not a whole permitted state "
                f"for {boundary.value}"
            )
        if type(observation.certified_wal_end) is not int:
            raise CheckError(f"{context}: certified WAL end must be an exact integer")
        for name in ("control_image", "wal_image", "data_image"):
            if type(getattr(observation, name)) is not bytes:
                raise CheckError(f"{context}: {name} must be exact captured bytes")

    second = reopens[1]
    if first.rows != second.rows:
        raise CheckError("two verified reopens recovered different whole row states")
    if first.certified_wal_end != second.certified_wal_end:
        raise CheckError("two verified reopens reported different certified WAL ends")
    if first.control_image != second.control_image:
        raise CheckError("control image changed across the two verified reopens")
    if first.wal_image != second.wal_image:
        raise CheckError("WAL image changed across the two verified reopens")
    if first.data_image != second.data_image:
        raise CheckError("data image changed across the two verified reopens")
    return first.rows, first.certified_wal_end


def validate_scenario(
    boundary: Boundary,
    acknowledgments: Sequence[Acknowledgment],
    b3_bytes: bytes,
    reopens: Sequence[VerifiedReopenObservation],
    wal_ends: WalEnds,
) -> ValidationReport:
    """Validate complete replies and two whole, stable reopen observations.

    The six prior operations are always required. ``b3_bytes`` is the exact
    raw capture after dispatching B3: it must be empty at the first three
    boundaries and the full COMMIT/ReadyForQuery-I response at the acknowledged
    boundary. WAL ends are run inputs, never fixed test constants.
    """

    if type(boundary) is not Boundary:
        raise CheckError("boundary must be a supported Boundary value")
    prefix = _validate_prefix(acknowledgments)
    _validate_wal_ends(wal_ends)
    if type(b3_bytes) is not bytes:
        raise CheckError("B3 raw bytes must be bytes")

    commit_acknowledged = boundary is Boundary.COMMIT_ACKNOWLEDGED
    if boundary in _PRE_REPLY_BOUNDARIES:
        if b3_bytes:
            raise CheckError(f"B3 bytes must be absent at the {boundary.value} boundary")
    elif b3_bytes != expected_response("B3"):
        raise CheckError(
            "acknowledged B3 must contain the complete COMMIT and ReadyForQuery-I frames"
        )

    rows, certified_end = _validate_reopens(boundary, reopens, wal_ends)
    operations = prefix + (("B3",) if commit_acknowledged else ())
    return ValidationReport(
        boundary=boundary,
        acknowledged_operations=operations,
        commit_acknowledged=commit_acknowledged,
        recovered_rows=rows,
        certified_wal_end=certified_end,
        reopen_count=2,
    )
