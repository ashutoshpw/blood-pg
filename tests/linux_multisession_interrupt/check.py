"""Bounded Linux controller and recovery-state ledger for one two-peer prefix.

Live process launch accepts only the staged builder's exact stdout and stderr
diagnostics recorded in this module and an explicit staged executable path.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import select
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from typing import Final, Sequence, TypeAlias


REPO_ROOT = Path(__file__).resolve().parents[2]
_PROCESS_LEDGER_DIR = REPO_ROOT / "tests" / "process_ledger"
_INT4_TEST_DIR = REPO_ROOT / "tests" / "int4"
_LIVE_MULTISESSION_DIR = REPO_ROOT / "tests" / "live_multisession"
for _directory in reversed((_PROCESS_LEDGER_DIR, _INT4_TEST_DIR, _LIVE_MULTISESSION_DIR)):
    if str(_directory) not in sys.path:
        sys.path.insert(0, str(_directory))

import check_interrupt as process_supervision  # noqa: E402
import check_linux  # noqa: E402
import events as owner_events  # noqa: E402
import linux_socket_check as socket_wire  # noqa: E402


Rows: TypeAlias = tuple[tuple[int, int], ...]


class CheckError(ValueError):
    """The captured response ledger or recovery evidence is inconsistent."""


class BuilderDiagnosticContractPending(CheckError):
    """Live interruption is gated until exact builder output is documented."""


class Boundary(str, Enum):
    """Semantic publication boundaries; these are not child hook names."""

    PRE_MARKER = "pre-marker"
    MARKER_UNCERTAIN = "marker-uncertain"
    MARKER_SYNCED_REPLY_LOST = "marker-synced-reply-lost"
    COMMIT_ACKNOWLEDGED = "commit-acknowledged"


EVENT_FOR_BOUNDARY: Final = {
    Boundary.PRE_MARKER: "before_marker_write",
    Boundary.MARKER_UNCERTAIN: "after_marker_write",
    Boundary.MARKER_SYNCED_REPLY_LOST: "after_marker_sync",
    Boundary.COMMIT_ACKNOWLEDGED: "post_reply",
}
INTERRUPT_TIMEOUT_SECONDS: Final = 60.0
STARTUP_TIMEOUT_SECONDS: Final = 10.0
QUERY_TIMEOUT_SECONDS: Final = 15.0
STOP_TIMEOUT_SECONDS: Final = 10.0
REOPEN_TIMEOUT_SECONDS: Final = 20.0
OWNER_PREFIX_TIMEOUT_SECONDS: Final = 10.0
MAX_SOCKET_READ_BYTES: Final = 4096
MAX_CHILD_OUTPUT_BYTES: Final = 65_536
MAX_PEER_CAPTURE_BYTES: Final = 1_048_576

SQL_BY_OPERATION: Final = {
    "A1": "UPDATE bloodpg_multisession.items SET value = 10 WHERE id = 1",
    "A2": "UPDATE bloodpg_multisession.items SET value = 200 WHERE id = 2",
    "A3": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "A4": "UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1",
    "B1": "BEGIN ISOLATION LEVEL READ COMMITTED",
    "B2": "UPDATE bloodpg_multisession.items SET value = 201 WHERE id = 2",
    "B3": "COMMIT",
}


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
_REPAIR_HANDOFF_BOUNDARIES = frozenset(
    (Boundary.MARKER_SYNCED_REPLY_LOST, Boundary.COMMIT_ACKNOWLEDGED)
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


INTERRUPT_WAL_ENDS: Final = WalEnds(before_commit=8304, after_commit=12472)


@dataclass(frozen=True)
class BuilderDiagnosticContract:
    """Exact child output required before accepting a live event boundary."""

    stdout_by_event: Mapping[str, bytes]
    stderr_by_event: Mapping[str, bytes]


_PENDING_DIAGNOSTIC: Final = (
    b"MSI_PENDING A=Active xid=4 B=PublicationPending xid=5 "
    b"pending_token_xid=5 pending_token_matches=true prepared_token_matches=true "
    b"certified_start=8304 wal_transaction=2 terminal_lsn=5 end=12472 bytes=4168\n"
)
HELD_LOCK_REFUSAL_STDERR: Final = b"blood failure: std.sys.IoError\n"
BUILDER_DIAGNOSTICS: Final = BuilderDiagnosticContract(
    stdout_by_event={event: b"" for event in EVENT_FOR_BOUNDARY.values()},
    stderr_by_event={
        "before_marker_write": _PENDING_DIAGNOSTIC + b"MSI_STOP=before_marker_write\n",
        "after_marker_write": _PENDING_DIAGNOSTIC + b"MSI_STOP=after_marker_write\n",
        "after_marker_sync": _PENDING_DIAGNOSTIC + b"MSI_STOP=after_marker_sync\n",
        "post_reply": _PENDING_DIAGNOSTIC
        + b"MSI_POST_REPLY A=Active xid=4 B=Idle xid=none certified_end=12472\n",
    },
)


@dataclass(frozen=True)
class VerifiedReopenObservation:
    """One real locked reopen result and its exact post-recovery file images.

    The controller constructs this only after the staged reopener has checked
    catalog and heap under its file lock. It has no self-reported ``locked``
    flag and does not invent a SQL query or a second lock probe.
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


@dataclass(frozen=True)
class CommandCapture:
    command: tuple[str, ...]
    stdout: bytes
    stderr: bytes
    returncode: int


@dataclass(frozen=True)
class WaitObservation:
    child_pid: int
    si_code: int
    si_status: int


@dataclass
class ControllerTrace:
    boundary: Boundary
    event: str
    peer_sent: dict[str, bytearray] = field(
        default_factory=lambda: {"A": bytearray(), "B": bytearray()}
    )
    peer_received: dict[str, bytearray] = field(
        default_factory=lambda: {"A": bytearray(), "B": bytearray()}
    )
    event_bytes: bytearray = field(default_factory=bytearray)
    child_stdout: bytearray = field(default_factory=bytearray)
    child_stderr: bytearray = field(default_factory=bytearray)
    reopen_captures: list[CommandCapture] = field(default_factory=list)
    snapshots: dict[str, check_linux.FileSnapshot] = field(default_factory=dict)
    stop_signal: int | None = None
    stop_source: str | None = None
    waitid_observation: WaitObservation | None = None
    child_pid: int | None = None
    child_command: tuple[str, ...] | None = None
    child_returncode: int | None = None
    failure: str | None = None
    evidence_dir: Path | None = None
    private_root: Path | None = None
    private_root_preserved: bool = False
    publication_child_reaped: bool = False
    owner_prefix_validated: bool = False
    post_kill_captures: list[tuple[str, CommandCapture]] = field(default_factory=list)
    post_kill_metadata: dict[str, object] = field(default_factory=dict)


PostKillRepairHook: TypeAlias = Callable[[Path, Path, Boundary, ControllerTrace], Path]


@dataclass(frozen=True)
class ControllerResult:
    report: ValidationReport
    evidence_dir: Path
    owner_events: tuple[owner_events.Event, ...]
    trace: ControllerTrace


class _PipeCollector:
    """Drain bounded child stdout/stderr without blocking a stopped child."""

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self._handles: dict[int, tuple[str, object]] = {}
        self.stdout = bytearray()
        self.stderr = bytearray()
        for name, handle in (("stdout", process.stdout), ("stderr", process.stderr)):
            if handle is None:
                continue
            descriptor = handle.fileno()
            os.set_blocking(descriptor, False)
            self._handles[descriptor] = (name, handle)

    @property
    def complete(self) -> bool:
        return not self._handles

    def drain(self, timeout: float = 0.0) -> None:
        if not self._handles:
            return
        ready, _, _ = select.select(list(self._handles), [], [], max(0.0, timeout))
        for descriptor in ready:
            name, handle = self._handles[descriptor]
            target = self.stdout if name == "stdout" else self.stderr
            while True:
                try:
                    chunk = os.read(descriptor, 4096)
                except BlockingIOError:
                    break
                except OSError as error:
                    raise CheckError(f"could not capture child {name}: {error}") from error
                if not chunk:
                    del self._handles[descriptor]
                    try:
                        handle.close()
                    except OSError as error:
                        raise CheckError(f"could not close child {name}: {error}") from error
                    break
                if len(target) + len(chunk) > MAX_CHILD_OUTPUT_BYTES:
                    raise CheckError(f"child {name} exceeded {MAX_CHILD_OUTPUT_BYTES} bytes")
                target.extend(chunk)

    def finish(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while self._handles:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise CheckError("child output pipes did not close before the deadline")
            self.drain(min(remaining, 0.05))

    def close(self) -> None:
        for _, handle in self._handles.values():
            try:
                handle.close()
            except OSError:
                pass
        self._handles.clear()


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


def _wire_backend_frames(frames: Sequence[tuple[bytes, bytes]]) -> bytes:
    raw = bytearray()
    for kind, body in frames:
        if type(kind) is not bytes or len(kind) != 1 or type(body) is not bytes:
            raise CheckError("backend frame fixtures must contain one-byte tags and byte bodies")
        raw.extend(kind)
        raw.extend((len(body) + 4).to_bytes(4, "big"))
        raw.extend(body)
    return bytes(raw)


def _backend_response_complete(raw: bytes, context: str) -> bool:
    """Return whether one complete response is present, rejecting malformed frames."""

    if type(raw) is not bytes:
        raise CheckError(f"{context}: backend capture must be bytes")
    if len(raw) > MAX_PEER_CAPTURE_BYTES:
        raise CheckError(f"{context}: backend capture exceeded its byte bound")
    offset = 0
    while offset < len(raw):
        remaining = len(raw) - offset
        if remaining < 5:
            return False
        kind = raw[offset : offset + 1]
        length = int.from_bytes(raw[offset + 1 : offset + 5], "big")
        if length < 4 or length > socket_wire.MAX_BACKEND_FRAME:
            raise CheckError(f"{context}: invalid backend frame length {length}")
        end = offset + length + 1
        if end > len(raw):
            return False
        if kind == b"Z":
            if length != 5:
                raise CheckError(f"{context}: ReadyForQuery frame must have a one-byte body")
            if end != len(raw):
                raise CheckError(f"{context}: unsolicited bytes trail ReadyForQuery")
            return True
        offset = end
    return False


def validate_backend_response(raw: bytes, context: str) -> tuple[tuple[bytes, bytes], ...]:
    """Split one exact response and reject partial frames or bytes after Ready."""

    if not _backend_response_complete(raw, context):
        raise CheckError(f"{context}: response ended before a complete ReadyForQuery frame")
    frames: list[tuple[bytes, bytes]] = []
    offset = 0
    while offset < len(raw):
        kind = raw[offset : offset + 1]
        length = int.from_bytes(raw[offset + 1 : offset + 5], "big")
        end = offset + length + 1
        frames.append((kind, raw[offset + 5 : end]))
        offset = end
    return tuple(frames)


def _read_ready_response(
    peer: socket.socket,
    timeout: float,
    context: str,
    *,
    capture: bytearray | None = None,
    pump: Callable[[], None] | None = None,
) -> bytes:
    deadline = time.monotonic() + timeout
    raw = bytearray()
    while True:
        if pump is not None:
            pump()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CheckError(f"{context}: timed out waiting for ReadyForQuery")
        readable, _, _ = select.select([peer], [], [], remaining)
        if not readable:
            raise CheckError(f"{context}: timed out waiting for ReadyForQuery")
        chunk = peer.recv(MAX_SOCKET_READ_BYTES)
        if not chunk:
            raise CheckError(f"{context}: peer closed before ReadyForQuery")
        if len(raw) + len(chunk) > MAX_PEER_CAPTURE_BYTES:
            raise CheckError(f"{context}: peer response exceeded its byte bound")
        raw.extend(chunk)
        if capture is not None:
            if len(capture) + len(chunk) > MAX_PEER_CAPTURE_BYTES:
                raise CheckError(f"{context}: exact wire evidence exceeded its byte bound")
            capture.extend(chunk)
        captured = bytes(raw)
        if _backend_response_complete(captured, context):
            validate_backend_response(captured, context)
            return captured


def _send_bytes(
    peer: socket.socket,
    payload: bytes,
    timeout: float,
    context: str,
    *,
    capture: bytearray | None = None,
    pump: Callable[[], None] | None = None,
) -> None:
    deadline = time.monotonic() + timeout
    view = memoryview(payload)
    while view:
        if pump is not None:
            pump()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CheckError(f"{context}: timed out writing to private socket")
        _, writable, _ = select.select([], [peer], [], remaining)
        if not writable:
            raise CheckError(f"{context}: timed out writing to private socket")
        count = peer.send(view)
        if count <= 0:
            raise CheckError(f"{context}: private socket write made no progress")
        if capture is not None:
            if len(capture) + count > MAX_PEER_CAPTURE_BYTES:
                raise CheckError(f"{context}: exact wire evidence exceeded its byte bound")
            capture.extend(view[:count])
        view = view[count:]


def _assert_no_pending_bytes(
    peer: socket.socket,
    context: str,
    capture: bytearray | None = None,
) -> None:
    readable, _, _ = select.select([peer], [], [], 0.02)
    if not readable:
        return
    captured = bytearray()
    while True:
        data = peer.recv(MAX_SOCKET_READ_BYTES)
        if not data:
            if not captured:
                raise CheckError(f"{context}: peer closed unexpectedly")
            break
        if capture is not None:
            if len(capture) + len(data) > MAX_PEER_CAPTURE_BYTES:
                raise CheckError(f"{context}: unsolicited bytes exceeded their capture bound")
            capture.extend(data)
        captured.extend(data)
        readable, _, _ = select.select([peer], [], [], 0)
        if not readable:
            break
    raise CheckError(f"{context}: unsolicited backend bytes {bytes(captured).hex()}")


def _drain_event_socket(peer: socket.socket, target: bytearray, *, require_eof: bool = False) -> bool:
    eof = False
    while True:
        readable, _, _ = select.select([peer], [], [], 0)
        if not readable:
            break
        remaining = owner_events.MAX_STREAM_BYTES - len(target)
        if remaining <= 0:
            if not peer.recv(1):
                eof = True
                break
            raise CheckError("owner event stream exceeded its v1 byte budget")
        chunk = peer.recv(min(MAX_SOCKET_READ_BYTES, remaining))
        if not chunk:
            eof = True
            break
        if len(target) + len(chunk) > owner_events.MAX_STREAM_BYTES:
            raise CheckError("owner event stream exceeded its v1 byte budget")
        target.extend(chunk)
    if require_eof and not eof:
        raise CheckError("owner event socket did not reach EOF after the child was reaped")
    return eof


def validate_owner_prefix(
    raw: bytes,
    boundary: Boundary,
) -> tuple[owner_events.Event, ...]:
    """Validate the v1 prefix visible at a selected hook, without requiring RUN_END."""

    if type(raw) is not bytes:
        raise CheckError("owner event capture must be exact bytes")
    if type(boundary) is not Boundary:
        raise CheckError("owner prefix boundary must be a supported Boundary value")
    if not raw or len(raw) > owner_events.MAX_STREAM_BYTES:
        raise CheckError("owner event prefix is empty or exceeds the v1 byte budget")

    decoder = owner_events.EventDecoder()
    validator = owner_events.EventValidator()
    decoded: list[owner_events.Event] = []
    offset = 0
    try:
        while offset < len(raw):
            if len(raw) - offset < 4:
                raise CheckError("owner event prefix ends in a partial frame length")
            body_length = int.from_bytes(raw[offset : offset + 4], "big")
            if body_length > owner_events.MAX_BODY_LENGTH:
                raise CheckError("owner event frame exceeds the v1 maximum")
            end = offset + 4 + body_length
            if end > len(raw):
                raise CheckError("owner event prefix ends in a partial frame body")
            events = decoder.feed(raw[offset:end])
            if len(events) != 1:
                raise CheckError("one complete owner event frame did not decode to one event")
            event = events[0]
            validator.accept(event)
            decoded.append(event)
            offset = end
    except owner_events.EventError as error:
        raise CheckError(f"invalid v1 owner event prefix: {error}") from error

    _, expected_next_dispatch = _expected_owner_prefix(boundary)
    _validate_owner_event_identities(decoded, boundary, complete=True)
    if validator.progress.next_dispatch_operation != expected_next_dispatch:
        raise CheckError("owner validator ended at the wrong dispatch boundary")
    if validator.progress.complete:
        raise CheckError("owner event prefix unexpectedly claims a complete run")
    return tuple(decoded)


def _expected_owner_prefix(
    boundary: Boundary,
) -> tuple[tuple[tuple[owner_events.Kind, owner_events.Peer, int], ...], str]:
    expected = (
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.A, 1),
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.A, 2),
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.A, 3),
        (owner_events.Kind.TXN_BEGIN, owner_events.Peer.A, 3),
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.A, 4),
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.B, 1),
        (owner_events.Kind.TXN_BEGIN, owner_events.Peer.B, 1),
        (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.B, 2),
    )
    expected_next_dispatch = "disjoint.b_commit"
    if boundary is Boundary.COMMIT_ACKNOWLEDGED:
        expected = (*expected, (owner_events.Kind.QUERY_DISPATCH, owner_events.Peer.B, 3))
        expected_next_dispatch = "disjoint.verify_during_a"
    return expected, expected_next_dispatch


def _validate_owner_event_identities(
    decoded: Sequence[owner_events.Event],
    boundary: Boundary,
    *,
    complete: bool,
) -> None:
    expected, _ = _expected_owner_prefix(boundary)
    if len(decoded) > len(expected):
        raise CheckError(f"owner event prefix contains more than {len(expected)} records")
    if complete and len(decoded) != len(expected):
        raise CheckError(f"owner event prefix must contain exactly {len(expected)} records")
    for index, (event, wanted) in enumerate(zip(decoded, expected), start=1):
        actual = (event.kind, event.actor_peer, event.actor_query_ordinal)
        if actual != wanted:
            raise CheckError(
                f"owner event {index} identity differs: expected {wanted!r}, got {actual!r}"
            )
    if len(decoded) >= 7:
        begin_a, begin_b = decoded[3], decoded[6]
        if (begin_a.actor_xid, begin_b.actor_xid) != (4, 5):
            raise CheckError(
                f"owner BEGIN identities must be A xid 4 and B xid 5; got "
                f"A xid {begin_a.actor_xid}, B xid {begin_b.actor_xid}"
            )
        if begin_a.actor_book_id == 0 or begin_a.actor_book_id != begin_b.actor_book_id:
            raise CheckError("A and B BEGIN identities must use the same nonzero owner book")


def parse_recovered_end(raw: bytes) -> int:
    """Parse only the reopener's single, exact machine-readable end marker."""

    if type(raw) is not bytes:
        raise CheckError("reopener stdout must be exact bytes")
    match = re.fullmatch(rb"MSL_RECOVERED_END=(0|[1-9][0-9]*)\n", raw)
    if match is None:
        raise CheckError(f"reopener stdout is not the exact recovered-end record: {raw!r}")
    try:
        return int(match.group(1))
    except ValueError as error:
        raise CheckError("reopener end marker is outside the supported integer range") from error


def rows_for_verified_end(end: int, wal_ends: WalEnds) -> Rows:
    """Use only the reopener's certified end to map its contractually checked rows."""

    _validate_wal_ends(wal_ends)
    if type(end) is not int:
        raise CheckError("verified recovered end must be an exact integer")
    if end == wal_ends.before_commit:
        return baseline_rows()
    if end == wal_ends.after_commit:
        return ((1, 10), (2, 201))
    raise CheckError(f"reopener reported an uncertified WAL end {end}")


def validate_post_interrupt_images(
    stopped_child: check_linux.FileSnapshot,
    first_reopen: check_linux.FileSnapshot,
    second_reopen: check_linux.FileSnapshot,
) -> None:
    """Require real-sized images, unchanged control/WAL, and stable repaired data."""

    snapshots = (stopped_child, first_reopen, second_reopen)
    for index, snapshot in enumerate(snapshots, start=1):
        if type(snapshot) is not check_linux.FileSnapshot:
            raise CheckError(f"file image observation {index} is not a FileSnapshot")
        if (
            type(snapshot.control) is not bytes
            or len(snapshot.control) != check_linux.CONTROL_BYTES
        ):
            raise CheckError(f"file image observation {index} has an invalid control image")
        if (
            type(snapshot.wal) is not bytes
            or not 0 < len(snapshot.wal) <= check_linux.MAX_WAL_BYTES
        ):
            raise CheckError(f"file image observation {index} has an invalid WAL image")
        if type(snapshot.data) is not bytes or len(snapshot.data) != check_linux.DATA_BYTES:
            raise CheckError(f"file image observation {index} has an invalid data image")
        if not snapshot.control.startswith(b"BPGCTL01"):
            raise CheckError(f"file image observation {index} has an invalid control header")
    if not (stopped_child.control == first_reopen.control == second_reopen.control):
        raise CheckError("control image changed across interrupted child and clean reopens")
    if not (stopped_child.wal == first_reopen.wal == second_reopen.wal):
        raise CheckError("WAL image changed across interrupted child and clean reopens")
    if first_reopen.data != second_reopen.data:
        raise CheckError("repaired data image changed across the two clean reopens")


def validate_independent_reference_reopens(
    reference: check_linux.FileSnapshot,
    first_reopen: check_linux.FileSnapshot,
    second_reopen: check_linux.FileSnapshot,
) -> None:
    """Require both real original-root reopens to match a separate clean image."""

    if type(reference) is not check_linux.FileSnapshot:
        raise CheckError("independent repair reference is not a FileSnapshot")
    if type(reference.data) is not bytes or len(reference.data) != check_linux.DATA_BYTES:
        raise CheckError("independent repair reference has an invalid data image")
    for pass_number, snapshot in ((1, first_reopen), (2, second_reopen)):
        if type(snapshot) is not check_linux.FileSnapshot:
            raise CheckError(f"original-root reopen {pass_number} is not a FileSnapshot")
        if snapshot.data != reference.data:
            raise CheckError(
                f"original-root reopen {pass_number} differs from the independent clean reference image"
            )


def _invoke_post_kill_repair(
    hook: PostKillRepairHook,
    executable: Path,
    root: Path,
    boundary: Boundary,
    trace: ControllerTrace,
) -> check_linux.FileSnapshot:
    """Run the repair handoff only after kill/reap and validated event EOF."""

    if not trace.publication_child_reaped:
        raise CheckError("post-kill repair hook cannot run before the publication child is reaped")
    if not trace.owner_prefix_validated:
        raise CheckError("post-kill repair hook cannot run before the owner prefix is validated")
    if trace.private_root is None:
        raise CheckError("post-kill repair hook has no private run root")

    reference_root = hook(executable, root, boundary, trace)
    if not isinstance(reference_root, Path) or not reference_root.is_absolute():
        raise CheckError("post-kill repair hook must return an absolute independent reference root")
    try:
        resolved_reference = reference_root.resolve(strict=True)
        resolved_private_root = trace.private_root.resolve(strict=True)
        resolved_original_root = root.resolve(strict=True)
    except OSError as error:
        raise CheckError(f"post-kill repair reference root is unavailable: {error}") from error
    if resolved_reference.parent != resolved_private_root or resolved_reference == resolved_original_root:
        raise CheckError("post-kill repair reference root must be a separate child of the private run root")

    reference = check_linux.read_layout(resolved_reference)
    stopped = trace.snapshots.get("stopped-child")
    if type(stopped) is not check_linux.FileSnapshot:
        raise CheckError("publication stopped-child snapshot is missing before repair handoff")
    if reference.control != stopped.control:
        raise CheckError("independent reference control differs from the published original root")
    if reference.wal != stopped.wal:
        raise CheckError("independent reference WAL differs from the published original root")
    trace.snapshots["independent-reference"] = reference
    return reference


def validate_builder_output(
    event: str,
    stdout: bytes,
    stderr: bytes,
    contract: BuilderDiagnosticContract,
) -> None:
    """Compare child output against the builder's exact, reviewed records."""

    if type(contract) is not BuilderDiagnosticContract:
        raise CheckError("builder diagnostic contract has the wrong type")
    expected_events = set(EVENT_FOR_BOUNDARY.values())
    for stream_name, observations in (
        ("stdout", contract.stdout_by_event),
        ("stderr", contract.stderr_by_event),
    ):
        if not isinstance(observations, Mapping) or set(observations) != expected_events:
            raise CheckError(f"builder {stream_name} contract must cover exactly the four events")
        if any(type(value) is not bytes for value in observations.values()):
            raise CheckError(f"builder {stream_name} contract entries must be exact bytes")
        if any(len(value) > MAX_CHILD_OUTPUT_BYTES for value in observations.values()):
            raise CheckError(f"builder {stream_name} contract exceeds the child-output bound")
    self_stop_events = tuple(EVENT_FOR_BOUNDARY[boundary] for boundary in _PRE_REPLY_BOUNDARIES)
    stop_records = tuple(contract.stderr_by_event[event] for event in self_stop_events)
    if any(not record for record in stop_records) or len(set(stop_records)) != len(stop_records):
        raise CheckError("builder self-stop stderr records must be nonempty and event-specific")
    if event not in expected_events:
        raise CheckError(f"unsupported builder stop event {event!r}")
    if type(stdout) is not bytes or stdout != contract.stdout_by_event[event]:
        raise CheckError(f"child stdout differs from the exact builder contract at {event}")
    if type(stderr) is not bytes or stderr != contract.stderr_by_event[event]:
        raise CheckError(f"child stderr differs from the exact builder contract at {event}")


def _require_builder_diagnostics() -> BuilderDiagnosticContract:
    if BUILDER_DIAGNOSTICS is None:
        raise BuilderDiagnosticContractPending(
            "live interruption is gated until the builder's exact stdout/stderr "
            "diagnostics are recorded in check.py"
        )
    if type(BUILDER_DIAGNOSTICS) is not BuilderDiagnosticContract:
        raise BuilderDiagnosticContractPending("builder diagnostics have an unsupported shape")
    expected_events = set(EVENT_FOR_BOUNDARY.values())
    for stream_name, observations in (
        ("stdout", BUILDER_DIAGNOSTICS.stdout_by_event),
        ("stderr", BUILDER_DIAGNOSTICS.stderr_by_event),
    ):
        if not isinstance(observations, Mapping) or set(observations) != expected_events:
            raise BuilderDiagnosticContractPending(
                f"builder {stream_name} diagnostics must cover all four hook events"
            )
        if any(type(value) is not bytes for value in observations.values()):
            raise BuilderDiagnosticContractPending(
                f"builder {stream_name} diagnostics must be exact byte strings"
            )
        if any(len(value) > MAX_CHILD_OUTPUT_BYTES for value in observations.values()):
            raise BuilderDiagnosticContractPending(
                f"builder {stream_name} diagnostics exceed the child-output bound"
            )
    self_stop_events = tuple(EVENT_FOR_BOUNDARY[boundary] for boundary in _PRE_REPLY_BOUNDARIES)
    stop_records = tuple(BUILDER_DIAGNOSTICS.stderr_by_event[event] for event in self_stop_events)
    if any(not record for record in stop_records) or len(set(stop_records)) != len(stop_records):
        raise BuilderDiagnosticContractPending(
            "builder self-stop stderr records must be nonempty and event-specific"
        )
    return BUILDER_DIAGNOSTICS


def _wait_status_state(status: object, event: str) -> str | None:
    if status is None or not getattr(status, "si_pid", 0):
        return None
    if status.si_code == os.CLD_STOPPED:
        if status.si_status != signal.SIGSTOP:
            raise CheckError(
                f"child stopped with signal {status.si_status} at {event}; "
                f"expected SIGSTOP ({signal.SIGSTOP})"
            )
        return "stopped"
    if status.si_code == os.CLD_EXITED:
        raise CheckError(f"child exited with status {status.si_status} before stopping at {event}")
    raise CheckError(
        f"child changed state before the expected stop at {event}: "
        f"si_code={status.si_code}, si_status={status.si_status}"
    )


def _wait_for_kernel_sigstop(
    process: subprocess.Popen[bytes],
    pipes: _PipeCollector,
    event: str,
    timeout: float,
) -> WaitObservation:
    required = ("waitid", "P_PID", "WSTOPPED", "WEXITED", "WNOHANG", "WNOWAIT", "CLD_STOPPED", "CLD_EXITED")
    missing = tuple(name for name in required if not hasattr(os, name))
    if missing:
        raise CheckError(f"Linux Python runtime lacks waitid support: {', '.join(missing)}")
    deadline = time.monotonic() + timeout
    flags = os.WSTOPPED | os.WEXITED | os.WNOHANG | os.WNOWAIT
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CheckError(f"direct child did not enter SIGSTOP at {event} before the deadline")
        try:
            status = os.waitid(os.P_PID, process.pid, flags)
        except ChildProcessError as error:
            raise CheckError(f"direct child status was consumed before SIGSTOP at {event}: {error}") from error
        if _wait_status_state(status, event) == "stopped":
            pipes.drain(0)
            return WaitObservation(status.si_pid, status.si_code, status.si_status)
        pipes.drain(min(remaining, 0.005))


def _wait_for_builder_output(
    process: subprocess.Popen[bytes],
    pipes: _PipeCollector,
    event: str,
    contract: BuilderDiagnosticContract,
    timeout: float,
) -> None:
    expected_stdout = contract.stdout_by_event[event]
    expected_stderr = contract.stderr_by_event[event]
    deadline = time.monotonic() + timeout
    while True:
        actual_stdout = bytes(pipes.stdout)
        actual_stderr = bytes(pipes.stderr)
        if not expected_stdout.startswith(actual_stdout):
            raise CheckError(f"child stdout diverged from builder evidence at {event}")
        if not expected_stderr.startswith(actual_stderr):
            raise CheckError(f"child stderr diverged from builder evidence at {event}")
        if actual_stdout == expected_stdout and actual_stderr == expected_stderr:
            return
        if process.poll() is not None:
            raise CheckError(f"direct child exited before complete builder evidence at {event}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CheckError(f"builder evidence did not arrive before the deadline at {event}")
        pipes.drain(min(remaining, 0.01))


def _wait_for_owner_prefix(
    peer: socket.socket,
    target: bytearray,
    boundary: Boundary,
    process: subprocess.Popen[bytes],
    pipes: _PipeCollector,
    timeout: float,
) -> tuple[owner_events.Event, ...]:
    """Wait for the exact owner prefix, preserving incomplete stream frames."""

    expected, _ = _expected_owner_prefix(boundary)
    decoder = owner_events.EventDecoder()
    validator = owner_events.EventValidator()
    decoded: list[owner_events.Event] = []
    try:
        for event in decoder.feed(target):
            validator.accept(event)
            decoded.append(event)
        _validate_owner_event_identities(decoded, boundary, complete=False)
    except owner_events.EventError as error:
        raise CheckError(f"invalid v1 owner event prefix before barrier: {error}") from error

    if len(decoded) == len(expected):
        return validate_owner_prefix(bytes(target), boundary)

    deadline = time.monotonic() + timeout
    while True:
        if process.poll() is not None:
            raise CheckError(
                f"direct child exited before the complete {len(expected)}-record owner prefix"
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CheckError(
                f"owner event prefix did not reach {len(expected)} records before the deadline"
            )
        readable, _, _ = select.select([peer], [], [], min(remaining, 0.01))
        if not readable:
            pipes.drain(0)
            continue
        remaining_bytes = owner_events.MAX_STREAM_BYTES - len(target)
        try:
            chunk = peer.recv(min(MAX_SOCKET_READ_BYTES, remaining_bytes + 1))
        except BlockingIOError:
            continue
        if not chunk:
            raise CheckError(
                f"owner event socket reached EOF before the complete {len(expected)}-record prefix"
            )
        if len(target) + len(chunk) > owner_events.MAX_STREAM_BYTES:
            raise CheckError("owner event stream exceeded its v1 byte budget before the stop")
        target.extend(chunk)
        try:
            batch = decoder.feed(chunk)
            for event in batch:
                validator.accept(event)
                decoded.append(event)
            _validate_owner_event_identities(decoded, boundary, complete=False)
        except owner_events.EventError as error:
            raise CheckError(f"invalid v1 owner event prefix before barrier: {error}") from error

        if len(decoded) == len(expected):
            return validate_owner_prefix(bytes(target), boundary)


def _kill_and_reap(
    process: subprocess.Popen[bytes],
    pipes: _PipeCollector,
    timeout: float,
) -> tuple[int, bool]:
    killed = False
    if process.poll() is None:
        try:
            os.kill(process.pid, signal.SIGKILL)
            killed = True
        except ProcessLookupError:
            pass
    try:
        returncode = process.wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise CheckError(f"direct child did not reap within {timeout:g}s after SIGKILL") from error
    pipes.finish(timeout)
    return returncode, killed


def _run_bounded_command(
    command: tuple[str, ...],
    root: Path,
    timeout: float,
    trace: ControllerTrace,
) -> CommandCapture:
    process: subprocess.Popen[bytes] | None = None
    pipes: _PipeCollector | None = None
    returncode = -signal.SIGKILL
    try:
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=check_linux._environment(root.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            umask=0,
        )
        pipes = _PipeCollector(process)
        deadline = time.monotonic() + timeout
        while process.poll() is None or not pipes.complete:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise CheckError(f"reopener exceeded its {timeout:g}s deadline")
            pipes.drain(min(remaining, 0.05))
        returncode = process.wait(timeout=max(0.1, deadline - time.monotonic()))
    except BaseException:
        if process is not None and pipes is not None:
            if process.poll() is None:
                try:
                    os.kill(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            try:
                returncode = process.wait(timeout=max(timeout, 1.0))
            except subprocess.TimeoutExpired:
                pass
            try:
                pipes.finish(max(timeout, 1.0))
            except CheckError:
                pass
        raise
    finally:
        if pipes is not None:
            trace.reopen_captures.append(
                CommandCapture(command, bytes(pipes.stdout), bytes(pipes.stderr), returncode)
            )
            pipes.close()
        if process is not None:
            for handle in (process.stdout, process.stderr):
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass
    return trace.reopen_captures[-1]


def _write_private_file(directory: Path, name: str, data: bytes) -> None:
    if "/" in name or name in ("", ".", ".."):
        raise CheckError(f"invalid private evidence file name {name!r}")
    path = directory / name
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb", closefd=True) as handle:
            handle.write(data)
            handle.flush()
    except BaseException:
        try:
            path.unlink()
        except OSError:
            pass
        raise


def _trace_manifest(trace: ControllerTrace, files: Mapping[str, bytes]) -> dict[str, object]:
    return {
        "boundary": trace.boundary.value,
        "event": trace.event,
        "private_root": str(trace.private_root) if trace.private_root is not None else None,
        "private_root_preserved": trace.private_root_preserved,
        "publication_child_reaped": trace.publication_child_reaped,
        "owner_prefix_validated": trace.owner_prefix_validated,
        "evidence_dir": str(trace.evidence_dir) if trace.evidence_dir is not None else None,
        "stop_signal": trace.stop_signal,
        "stop_source": trace.stop_source,
        "waitid_observation": (
            {
                "child_pid": trace.waitid_observation.child_pid,
                "si_code": trace.waitid_observation.si_code,
                "si_status": trace.waitid_observation.si_status,
            }
            if trace.waitid_observation is not None
            else None
        ),
        "child_pid": trace.child_pid,
        "child_command": list(trace.child_command) if trace.child_command is not None else None,
        "child_returncode": trace.child_returncode,
        "failure": trace.failure,
        "files": {
            name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
            for name, data in sorted(files.items())
        },
        "reopen_commands": [
            {
                "command": list(capture.command),
                "returncode": capture.returncode,
            }
            for capture in trace.reopen_captures
        ],
        "post_kill_commands": [
            {
                "label": label,
                "command": list(capture.command),
                "returncode": capture.returncode,
            }
            for label, capture in trace.post_kill_captures
        ],
        "post_kill_metadata": trace.post_kill_metadata,
    }


def _write_private_manifest(directory: Path, manifest: Mapping[str, object]) -> None:
    path = directory / "manifest.json"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "wb", closefd=True) as handle:
        handle.write((json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8"))
        handle.flush()


def _persist_trace(trace: ControllerTrace) -> Path:
    directory = Path(tempfile.mkdtemp(prefix="bloodpg-multisession-interrupt-"))
    directory.chmod(0o700)
    trace.evidence_dir = directory
    files: dict[str, bytes] = {
        "peer-A-frontend.bin": bytes(trace.peer_sent["A"]),
        "peer-A-backend.bin": bytes(trace.peer_received["A"]),
        "peer-B-frontend.bin": bytes(trace.peer_sent["B"]),
        "peer-B-backend.bin": bytes(trace.peer_received["B"]),
        "owner-events.bin": bytes(trace.event_bytes),
        "child-stdout.bin": bytes(trace.child_stdout),
        "child-stderr.bin": bytes(trace.child_stderr),
    }
    for index, capture in enumerate(trace.reopen_captures, start=1):
        files[f"reopen-{index}-stdout.bin"] = capture.stdout
        files[f"reopen-{index}-stderr.bin"] = capture.stderr
    for label, capture in trace.post_kill_captures:
        files[f"{label}-stdout.bin"] = capture.stdout
        files[f"{label}-stderr.bin"] = capture.stderr
    for label, snapshot in trace.snapshots.items():
        for component in ("control", "wal", "data"):
            files[f"{label}-{component}.bin"] = getattr(snapshot, component)
    for name, data in files.items():
        _write_private_file(directory, name, data)
    _write_private_manifest(directory, _trace_manifest(trace, files))
    return directory


def _validate_binary_path(binary: Path) -> Path:
    if not isinstance(binary, Path) or not binary.is_absolute():
        raise CheckError("Blood binary path must be absolute")
    try:
        info = binary.stat()
    except OSError as error:
        raise CheckError(f"cannot stat Blood binary {binary}: {error}") from error
    if not stat.S_ISREG(info.st_mode) or not os.access(binary, os.X_OK):
        raise CheckError(f"Blood binary is not an executable regular file: {binary}")
    return binary.resolve(strict=True)


def _verify_held_lock_rejection(
    executable: Path,
    root: Path,
    trace: ControllerTrace,
    *,
    snapshot_prefix: str = "",
) -> None:
    prefix = f"{snapshot_prefix}-" if snapshot_prefix else ""
    before = check_linux.read_layout(root)
    trace.snapshots[f"{prefix}before-refused-reopen"] = before
    command = (str(executable), "reopen-interrupt", str(root))
    capture = _run_bounded_command(command, root, REOPEN_TIMEOUT_SECONDS, trace)
    if capture.returncode == 0:
        raise CheckError("reopen-interrupt succeeded while the stopped owner held its lock")
    if capture.stdout:
        raise CheckError(
            f"refused reopen emitted unexpected stdout bytes: {capture.stdout!r}"
        )
    if capture.stderr != HELD_LOCK_REFUSAL_STDERR:
        raise CheckError(
            "refused reopen stderr differs from the exact staged lock-refusal output: "
            f"{capture.stderr!r}"
        )
    after = check_linux.read_layout(root)
    trace.snapshots[f"{prefix}after-refused-reopen"] = after
    if not snapshot_prefix:
        trace.snapshots["stopped-child"] = after
    if before != after:
        raise CheckError("database file images changed across the refused locked reopen")


def run_controller(
    binary: Path,
    boundary: Boundary,
    *,
    post_kill_repair: PostKillRepairHook | None = None,
) -> ControllerResult:
    """Run one bounded Linux two-peer interruption scenario.

    The staged executable is an input and is never built or modified here.
    Each call runs exactly one event with its one permitted recovered state set.
    An optional post-kill hook may run a repair experiment and return a separate
    reference root. The controller still performs both original-root reopens.
    """

    contract = _require_builder_diagnostics()
    if type(boundary) is not Boundary:
        raise CheckError("boundary must be a supported Boundary value")
    if post_kill_repair is not None:
        if not callable(post_kill_repair):
            raise CheckError("post-kill repair hook must be callable")
        if boundary not in _REPAIR_HANDOFF_BOUNDARIES:
            raise CheckError("post-kill repair hook supports only after-marker-sync and post-reply")
    if platform.system() != "Linux":
        raise CheckError("two-peer interruption controller requires Linux waitid semantics")
    executable = _validate_binary_path(binary)
    event = EVENT_FOR_BOUNDARY[boundary]
    trace = ControllerTrace(boundary, event)
    private_parent = Path(tempfile.mkdtemp(prefix="bloodpg-multisession-run-"))
    trace.private_root = private_parent
    root = private_parent / "empty-root"
    client_a: socket.socket | None = None
    child_a: socket.socket | None = None
    client_b: socket.socket | None = None
    child_b: socket.socket | None = None
    controller_events: socket.socket | None = None
    child_events: socket.socket | None = None
    process: subprocess.Popen[bytes] | None = None
    pipes: _PipeCollector | None = None
    child_reaped = False
    try:
        private_parent.chmod(0o700)
        root.mkdir(mode=0o700)
        root.chmod(0o700)
        if any(root.iterdir()):
            raise CheckError("private empty root contains entries before the child starts")
        client_a, child_a = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        client_b, child_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        controller_events, child_events = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        command = (
            str(executable),
            "interrupt",
            event,
            str(child_a.fileno()),
            str(child_b.fileno()),
            str(child_events.fileno()),
            str(root),
        )
        trace.child_command = command
        process = subprocess.Popen(
            command,
            cwd=private_parent,
            env=check_linux._environment(private_parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=(child_a.fileno(), child_b.fileno(), child_events.fileno()),
            bufsize=0,
            umask=0,
        )
        trace.child_pid = process.pid
        pipes = _PipeCollector(process)
        child_a.close()
        child_b.close()
        child_events.close()
        for peer in (client_a, client_b, controller_events):
            peer.setblocking(False)

        def pump_child_output() -> None:
            if pipes is not None:
                pipes.drain(0)

        startup_packet = socket_wire.startup()
        startup_expected = _wire_backend_frames(socket_wire.startup_response())
        _send_bytes(
            client_a,
            startup_packet,
            STARTUP_TIMEOUT_SECONDS,
            "A startup",
            capture=trace.peer_sent["A"],
            pump=pump_child_output,
        )
        startup_a = _read_ready_response(
            client_a,
            STARTUP_TIMEOUT_SECONDS,
            "A startup",
            capture=trace.peer_received["A"],
            pump=pump_child_output,
        )
        if startup_a != startup_expected:
            raise CheckError("A startup response differs from the exact expected wire frames")
        _assert_no_pending_bytes(client_a, "A startup", trace.peer_received["A"])

        _send_bytes(
            client_b,
            startup_packet,
            STARTUP_TIMEOUT_SECONDS,
            "B startup",
            capture=trace.peer_sent["B"],
            pump=pump_child_output,
        )
        startup_b = _read_ready_response(
            client_b,
            STARTUP_TIMEOUT_SECONDS,
            "B startup",
            capture=trace.peer_received["B"],
            pump=pump_child_output,
        )
        if startup_b != startup_expected:
            raise CheckError("B startup response differs from the exact expected wire frames")
        _assert_no_pending_bytes(client_b, "B startup", trace.peer_received["B"])
        _assert_no_pending_bytes(client_a, "A after B startup", trace.peer_received["A"])
        pump_child_output()
        _drain_event_socket(controller_events, trace.event_bytes)

        acknowledgments: list[Acknowledgment] = []
        peers = {"A": client_a, "B": client_b}
        for operation, peer_name in PREFIX_OPERATIONS:
            peer = peers[peer_name]
            packet = socket_wire.frontend_query(SQL_BY_OPERATION[operation])
            _send_bytes(
                peer,
                packet,
                QUERY_TIMEOUT_SECONDS,
                f"{operation} query",
                capture=trace.peer_sent[peer_name],
                pump=pump_child_output,
            )
            response_bytes = _read_ready_response(
                peer,
                QUERY_TIMEOUT_SECONDS,
                operation,
                capture=trace.peer_received[peer_name],
                pump=pump_child_output,
            )
            if response_bytes != expected_response(operation):
                raise CheckError(f"{operation} reply differs from its exact CommandComplete/Ready frames")
            acknowledgments.append(Acknowledgment(operation, peer_name, response_bytes))
            for other_name, other_peer in peers.items():
                _assert_no_pending_bytes(
                    other_peer,
                    f"after {operation} on {other_name}",
                    trace.peer_received[other_name],
                )
            pump_child_output()
            _drain_event_socket(controller_events, trace.event_bytes)

        commit_packet = socket_wire.frontend_query(SQL_BY_OPERATION["B3"])
        _send_bytes(
            client_b,
            commit_packet,
            QUERY_TIMEOUT_SECONDS,
            "B3 query",
            capture=trace.peer_sent["B"],
            pump=pump_child_output,
        )
        commit_bytes = b""

        if boundary is Boundary.COMMIT_ACKNOWLEDGED:
            commit_bytes = _read_ready_response(
                client_b,
                QUERY_TIMEOUT_SECONDS,
                "B3 COMMIT",
                capture=trace.peer_received["B"],
                pump=pump_child_output,
            )
            if commit_bytes != expected_response("B3"):
                raise CheckError("B3 reply differs from exact COMMIT and ReadyForQuery-I frames")
            _wait_for_builder_output(process, pipes, event, contract, STOP_TIMEOUT_SECONDS)
            _wait_for_owner_prefix(
                controller_events,
                trace.event_bytes,
                boundary,
                process,
                pipes,
                OWNER_PREFIX_TIMEOUT_SECONDS,
            )
            os.kill(process.pid, signal.SIGSTOP)
            trace.stop_source = "controller-after-complete-B3"
            trace.waitid_observation = _wait_for_kernel_sigstop(
                process,
                pipes,
                event,
                STOP_TIMEOUT_SECONDS,
            )
        else:
            trace.stop_source = "builder-self-stop"
            trace.waitid_observation = _wait_for_kernel_sigstop(
                process,
                pipes,
                event,
                STOP_TIMEOUT_SECONDS,
            )

        trace.stop_signal = signal.SIGSTOP
        pipes.drain(0)
        trace.child_stdout[:] = pipes.stdout
        trace.child_stderr[:] = pipes.stderr
        validate_builder_output(event, bytes(trace.child_stdout), bytes(trace.child_stderr), contract)
        process_supervision.probe_exclusive_lock(root / check_linux.DATABASE_NAME / "lock")
        _assert_no_pending_bytes(client_a, "stopped child A peer", trace.peer_received["A"])
        _assert_no_pending_bytes(client_b, "stopped child B peer", trace.peer_received["B"])
        _drain_event_socket(controller_events, trace.event_bytes)
        _verify_held_lock_rejection(executable, root, trace)

        returncode, killed = _kill_and_reap(process, pipes, INTERRUPT_TIMEOUT_SECONDS)
        child_reaped = True
        trace.publication_child_reaped = True
        trace.child_returncode = returncode
        trace.child_stdout[:] = pipes.stdout
        trace.child_stderr[:] = pipes.stderr
        if not killed or returncode != -signal.SIGKILL:
            raise CheckError(f"stopped direct child was not SIGKILLed and reaped: {returncode}")
        validate_builder_output(event, bytes(trace.child_stdout), bytes(trace.child_stderr), contract)
        _drain_event_socket(controller_events, trace.event_bytes, require_eof=True)
        events = validate_owner_prefix(bytes(trace.event_bytes), boundary)
        trace.owner_prefix_validated = True
        independent_reference: check_linux.FileSnapshot | None = None
        if post_kill_repair is not None:
            independent_reference = _invoke_post_kill_repair(
                post_kill_repair,
                executable,
                root,
                boundary,
                trace,
            )
        reopened: list[VerifiedReopenObservation] = []
        recovered_ends: list[int] = []
        for pass_number in (1, 2):
            reopen_command = (str(executable), "reopen-interrupt", str(root))
            capture = _run_bounded_command(reopen_command, root, REOPEN_TIMEOUT_SECONDS, trace)
            if capture.returncode != 0:
                raise CheckError(f"reopen pass {pass_number} exited {capture.returncode}")
            if capture.stderr:
                raise CheckError(f"reopen pass {pass_number} wrote unexpected stderr {capture.stderr!r}")
            recovered_end = parse_recovered_end(capture.stdout)
            recovered_ends.append(recovered_end)
            label = f"reopen-{pass_number}"
            snapshot = check_linux.read_layout(root)
            trace.snapshots[label] = snapshot
            rows = rows_for_verified_end(recovered_end, INTERRUPT_WAL_ENDS)
            reopened.append(
                VerifiedReopenObservation(
                    rows=rows,
                    certified_wal_end=recovered_end,
                    control_image=snapshot.control,
                    wal_image=snapshot.wal,
                    data_image=snapshot.data,
                )
            )
        if recovered_ends[0] != recovered_ends[1]:
            raise CheckError("the two clean locked reopens reported different recovered ends")
        validate_post_interrupt_images(
            trace.snapshots["stopped-child"],
            trace.snapshots["reopen-1"],
            trace.snapshots["reopen-2"],
        )
        if independent_reference is not None:
            validate_independent_reference_reopens(
                independent_reference,
                trace.snapshots["reopen-1"],
                trace.snapshots["reopen-2"],
            )
        report = validate_scenario(
            boundary,
            acknowledgments,
            commit_bytes,
            tuple(reopened),
            INTERRUPT_WAL_ENDS,
        )
        evidence_dir = _persist_trace(trace)
        return ControllerResult(report, evidence_dir, events, trace)
    except BaseException as error:
        trace.failure = f"{type(error).__name__}: {error}"
        trace.private_root_preserved = True
        if process is not None and pipes is not None and not child_reaped:
            try:
                returncode, _ = _kill_and_reap(process, pipes, INTERRUPT_TIMEOUT_SECONDS)
                trace.child_returncode = returncode
                trace.child_stdout[:] = pipes.stdout
                trace.child_stderr[:] = pipes.stderr
                child_reaped = True
            except BaseException as reap_error:
                trace.failure += f"; cleanup failed: {type(reap_error).__name__}: {reap_error}"
        try:
            _persist_trace(trace)
        except BaseException as artifact_error:
            trace.failure += f"; evidence write failed: {type(artifact_error).__name__}: {artifact_error}"
            if trace.evidence_dir is not None:
                try:
                    _write_private_manifest(trace.evidence_dir, _trace_manifest(trace, {}))
                except BaseException as manifest_error:
                    trace.failure += (
                        f"; failure manifest write failed: "
                        f"{type(manifest_error).__name__}: {manifest_error}"
                    )
        if isinstance(error, CheckError):
            message = str(error)
        else:
            message = f"controller failed: {error}"
        if "evidence write failed:" in trace.failure:
            message += f"; {trace.failure[trace.failure.index('evidence write failed:'):]}"
        trace.private_root_preserved = True
        if trace.evidence_dir is not None:
            message += f"; private evidence directory: {trace.evidence_dir}"
        message += f"; retained private run root: {private_parent}"
        raise CheckError(message) from error
    finally:
        if pipes is not None:
            pipes.close()
        for peer in (client_a, child_a, client_b, child_b, controller_events, child_events):
            if peer is None:
                continue
            try:
                peer.close()
            except OSError:
                pass
        if not trace.private_root_preserved:
            shutil.rmtree(private_parent, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "probe",
        type=Path,
        help="absolute staged interrupt executable built from the reviewed builder revision",
    )
    parser.add_argument(
        "event",
        nargs="?",
        choices=tuple(EVENT_FOR_BOUNDARY.values()),
        help="run one stop event; by default run all four events once",
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    selected = (
        tuple(boundary for boundary, event in EVENT_FOR_BOUNDARY.items() if event == args.event)
        if args.event is not None
        else tuple(EVENT_FOR_BOUNDARY)
    )
    for boundary in selected:
        result = run_controller(args.probe, boundary)
        print(
            f"{result.trace.event}: rows={result.report.recovered_rows!r} "
            f"certified_end={result.report.certified_wal_end} "
            f"commit_acknowledged={result.report.commit_acknowledged} "
            f"evidence={result.evidence_dir}"
        )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"multi-session interruption check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
