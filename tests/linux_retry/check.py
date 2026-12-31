#!/usr/bin/env python3
"""Exercise a real SQL retry over WAL left by an interrupted longer commit."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
PROCESS_LEDGER_DIR = REPO_ROOT / "tests" / "process_ledger"
HISTORY_DIR = REPO_ROOT / "tests" / "linux_history"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

import check_interrupt as supervision  # noqa: E402
import check_linux  # noqa: E402
import ledger  # noqa: E402

_HISTORY_MODULE_NAME = "_bloodpg_linux_retry_history_check"
_history_loader = SourceFileLoader(_HISTORY_MODULE_NAME, str(HISTORY_DIR / "check.py"))
_history_spec = spec_from_loader(_HISTORY_MODULE_NAME, _history_loader)
if _history_spec is None:
    raise RuntimeError(f"cannot load shared SQL response helpers from {HISTORY_DIR / 'check.py'}")
history_check = module_from_spec(_history_spec)
sys.modules[_HISTORY_MODULE_NAME] = history_check
_history_loader.exec_module(history_check)


EVENT = "before_marker_write"
BASE_QUERIES = check_linux.QUERY_PREFIX
RETRY_QUERIES = (
    "BEGIN",
    "UPDATE items SET amount = 71 WHERE id = 7",
    "COMMIT",
)
RECOVERY_QUERIES = ("SELECT * FROM items", "SELECT * FROM created")
EXPECTED_PREFIX = (
    ("CREATE TABLE", "I"),
    ("INSERT 0 1", "I"),
    ("BEGIN", "T"),
    ("UPDATE 1", "T"),
    ("CREATE TABLE", "T"),
    ("INSERT 0 1", "T"),
)
EXPECTED_RETRY = (("BEGIN", "T"), ("UPDATE 1", "T"), ("COMMIT", "I"))
EXPECTED_MISSING_CREATED = history_check.error_response(
    "42P01", 'relation "created" does not exist', "I", "15"
)
CONTROL_HEADER_BYTES = 8
CONTROL_SLOT_BYTES = 40
CONTROL_SLOT_BODY_BYTES = 32
MAX_PUBLICATIONS = 251
PUBLICATION_MARKER = 0xA5
# Independently measured complete 65,536-byte derived images from the clean
# old-state and clean short-retry roots; reproduction is recorded in README.
OLD_DATA_SHA256 = "a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21"
RETRY_DATA_SHA256 = "9b0303467083b5af10e1f54e0b340907d38ce27e4236f958122c705893b9677e"


class CheckError(RuntimeError):
    """An actionable failure in the bounded Linux SQL retry check."""


def fail(message: str) -> None:
    raise CheckError(message)


def validate_binary(argument: str, label: str) -> Path:
    supplied = Path(argument).expanduser()
    if not supplied.is_absolute():
        fail(f"{label} binary path must be absolute: {supplied}")
    try:
        binary = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"{label} binary does not exist: {supplied}: {error}")
    if not binary.is_file() or not os.access(binary, os.X_OK):
        fail(f"{label} binary is not an executable regular file: {binary}")
    return binary


def published_boundary(control: bytes) -> tuple[int, int]:
    """Read the contiguous published slots without trusting the WAL suffix."""
    if type(control) is not bytes or len(control) != check_linux.CONTROL_BYTES:
        fail("control snapshot has the wrong type or byte length")
    if control[:CONTROL_HEADER_BYTES] != b"BPGCTL01":
        fail("control snapshot has an unexpected header")

    published = 0
    previous_end = 0
    saw_unused = False
    for index in range(MAX_PUBLICATIONS):
        offset = CONTROL_HEADER_BYTES + index * CONTROL_SLOT_BYTES
        slot = control[offset : offset + CONTROL_SLOT_BYTES]
        marker = slot[-1]
        if marker == PUBLICATION_MARKER:
            if saw_unused:
                fail(f"control marker hole at slot {index}")
            generation = int.from_bytes(slot[0:4], "big")
            end = int.from_bytes(slot[4:8], "big")
            if generation != index + 1:
                fail(f"control generation at slot {index}: expected {index + 1}, found {generation}")
            if end <= previous_end:
                fail(f"control WAL end did not increase at slot {index}")
            if end > check_linux.MAX_WAL_BYTES:
                fail(f"control WAL end {end} exceeds the local WAL bound")
            previous_end = end
            published += 1
        elif marker == 0:
            saw_unused = True
        else:
            fail(f"unknown control marker 0x{marker:02x} in slot {index}")
    padding_start = CONTROL_HEADER_BYTES + MAX_PUBLICATIONS * CONTROL_SLOT_BYTES
    if control[padding_start:] != bytes(len(control) - padding_start):
        fail("control padding after the 251 publication slots is nonzero")
    return published, previous_end


def require_exact_commands(
    replies: tuple[bytes, ...], expected: tuple[tuple[str, str], ...], context: str
) -> None:
    wanted = tuple(history_check.command_response(command, status) for command, status in expected)
    if replies != wanted:
        mismatch = next(
            (index for index, pair in enumerate(zip(replies, wanted), start=1) if pair[0] != pair[1]),
            min(len(replies), len(wanted)) + 1,
        )
        fail(f"{context}: complete raw command response {mismatch} differs from its expected bytes")


def require_retry_responses(raw: bytes, context: str) -> tuple[bytes, ...]:
    try:
        replies = check_linux.split_at_ready(raw, len(EXPECTED_RETRY), context)
    except check_linux.CheckError as error:
        fail(f"{context}: {error}")
    require_exact_commands(replies, EXPECTED_RETRY, context)
    return replies


def require_interrupted_commit(
    capture: supervision.ProcessCapture,
    baseline_replies: tuple[bytes, ...],
    context: str,
) -> tuple[bytes, ...]:
    expected_stderr = b"STOP before_marker_write\n"
    if capture.stderr != expected_stderr:
        fail(f"{context}: stop marker bytes differ: {capture.stderr!r}")
    if not capture.stop_verified or capture.lock_contended is not True:
        fail(f"{context}: supervisor did not verify SIGSTOP and exclusive-lock contention")
    if not capture.killed_by_supervisor or capture.returncode != -signal.SIGKILL:
        fail(f"{context}: child was not SIGKILLed and reaped: {capture.returncode}")
    expected_input = check_linux.query_stream(BASE_QUERIES + ("COMMIT",))
    if capture.stdin != expected_input:
        fail(f"{context}: staged child did not receive the exact longer SQL schedule and COMMIT")
    try:
        replies = check_linux.split_at_ready(capture.stdout, len(EXPECTED_PREFIX), context)
    except check_linux.CheckError as error:
        fail(f"{context}: stopped SQL output is incomplete or contains extra frames: {error}")
    if replies != baseline_replies:
        fail(f"{context}: stopped SQL replies differ from the independent six-query clean control")
    return replies


def _slot_offset(index: int) -> int:
    return CONTROL_HEADER_BYTES + index * CONTROL_SLOT_BYTES


def validate_stopped_snapshot(
    baseline: check_linux.FileSnapshot,
    stopped: check_linux.FileSnapshot,
) -> int:
    baseline_count, baseline_end = published_boundary(baseline.control)
    stopped_count, stopped_end = published_boundary(stopped.control)
    if baseline_count != 2 or stopped_count != 2:
        fail(f"expected two certified prefix transactions, got {baseline_count} and {stopped_count}")
    if baseline_end != len(baseline.wal) or stopped_end != baseline_end:
        fail("stopped process changed the old certified WAL end")
    if stopped.wal[:baseline_end] != baseline.wal:
        fail("stopped WAL does not preserve the exact two-transaction certified prefix")
    if len(stopped.wal) <= baseline_end:
        fail("interrupted longer COMMIT left no physical stale WAL suffix")
    if stopped.data != baseline.data:
        fail("interrupted longer COMMIT changed the derived data before marker write")

    published_bytes = CONTROL_HEADER_BYTES + stopped_count * CONTROL_SLOT_BYTES
    if stopped.control[:published_bytes] != baseline.control[:published_bytes]:
        fail("stopped control image changed one of the previously published slots")
    staged_offset = _slot_offset(stopped_count)
    staged = stopped.control[staged_offset : staged_offset + CONTROL_SLOT_BYTES]
    if staged[-1] != 0:
        fail("third publication marker was already written at the before-marker stop")
    if not any(staged[:CONTROL_SLOT_BODY_BYTES]):
        fail("before-marker stop did not leave the staged control body")
    if staged[32:39] != bytes(7):
        fail("staged control body changed reserved bytes")
    if stopped.control[staged_offset + CONTROL_SLOT_BYTES :] != bytes(
        len(stopped.control) - staged_offset - CONTROL_SLOT_BYTES
    ):
        fail("unexpected control bytes follow the single staged third slot")
    return baseline_end


def validate_retry_publication(
    stale_before: check_linux.FileSnapshot,
    retried: check_linux.FileSnapshot,
    clean_control: check_linux.FileSnapshot,
    old_end: int,
) -> tuple[int, int, int]:
    """Check retry bytes at old_end and the untouched stale suffix after new_end."""
    stale_count, certified_before = published_boundary(stale_before.control)
    retry_count, new_end = published_boundary(retried.control)
    clean_count, clean_end = published_boundary(clean_control.control)
    if stale_count != 2 or certified_before != old_end:
        fail("stale snapshot no longer certifies exactly the original two transactions")
    if retry_count != 3 or clean_count != 3 or new_end != clean_end:
        fail("retry did not publish the same third control boundary as the clean control")
    if retried.control != clean_control.control:
        fail("retry control bytes differ from the independent clean retry control")
    if clean_end != len(clean_control.wal):
        fail("clean control WAL has bytes beyond its certified retry end")
    if new_end <= old_end:
        fail("short retry did not advance beyond the old certified end")
    if new_end >= len(stale_before.wal):
        fail("retry end did not leave retained stale trailing WAL bytes")
    if len(retried.wal) != len(stale_before.wal):
        fail("ordinary retry truncated or extended the original physical WAL file")
    if retried.wal[:old_end] != stale_before.wal[:old_end]:
        fail("ordinary retry changed bytes before the old certified WAL end")
    if retried.wal[:new_end] != clean_control.wal:
        fail("retry did not write the clean transaction exactly from the old certified end")
    if retried.wal[new_end:] != stale_before.wal[new_end:]:
        fail("retry changed stale trailing bytes beyond the new certified end")
    stale_suffix_bytes = len(stale_before.wal) - old_end
    retry_append_bytes = new_end - old_end
    retained_trailing_bytes = len(retried.wal) - new_end
    if retry_append_bytes >= stale_suffix_bytes:
        fail("retry transaction was not shorter than the actual interrupted WAL suffix")
    if retained_trailing_bytes <= 0:
        fail("retry left no stale trailing bytes beyond its new certified end")
    if retried.data != clean_control.data:
        fail("retry derived-data bytes differ from the independent clean retry control")
    return stale_suffix_bytes, retry_append_bytes, retained_trailing_bytes


def validate_retry_recovery(
    replies: tuple[bytes, ...],
    absent_created_reference: bytes,
    context: str,
) -> None:
    if len(replies) != 2:
        fail(f"{context}: expected exactly two complete SELECT responses")
    try:
        history_check.expect_select(replies[0], {7: 71}, "I", f"{context} items")
    except history_check.CheckError as error:
        fail(f"{context}: retried SQL state is wrong: {error}")
    if replies[1] != absent_created_reference:
        fail(f"{context}: stale table or row effect from the interrupted transaction is visible")


def require_data_digest(data: bytes, expected_digest: str, context: str) -> str:
    if type(data) is not bytes or len(data) != check_linux.DATA_BYTES:
        fail(f"{context}: derived image must be exactly {check_linux.DATA_BYTES} bytes")
    actual_digest = hashlib.sha256(data).hexdigest()
    if actual_digest != expected_digest:
        fail(f"{context}: derived image SHA-256 {actual_digest} differs from {expected_digest}")
    return actual_digest


def require_retry_data_pair(target: bytes, clean_control: bytes, context: str) -> str:
    if target != clean_control:
        fail(f"{context}: target and independent clean-control data bytes differ")
    return require_data_digest(target, RETRY_DATA_SHA256, context)


def _new_trace(workspace: Path, label: str) -> supervision.ScenarioTrace:
    scenario_dir = workspace / label
    scenario_dir.mkdir(mode=0o700)
    root = scenario_dir / "root"
    check_linux._create_empty_root(root)
    return supervision.ScenarioTrace(
        kind="linux_sql_retry",
        event=EVENT if label == "interrupted" else "clean_control",
        root=root.resolve(strict=True),
        scenario_dir=scenario_dir,
        mount=supervision._mount_details(scenario_dir),
    )


def _record_snapshot(trace: supervision.ScenarioTrace, label: str) -> check_linux.FileSnapshot:
    try:
        snapshot = check_linux.read_layout(trace.root)
    except check_linux.CheckError as error:
        trace.snapshot_errors.append((label, str(error)))
        fail(f"{trace.event} {label}: {error}")
    trace.snapshots.append((label, snapshot))
    return snapshot


def _run_clean(
    trace: supervision.ScenarioTrace,
    executable: Path,
    mode: str,
    queries: tuple[str, ...],
    context: str,
) -> bytes:
    try:
        return supervision._run_clean_child(trace, executable, mode, trace.root, queries)
    except supervision.CheckError as error:
        fail(f"{context}: {error}")


def _run_old_state_observations(
    trace: supervision.ScenarioTrace,
    executable: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    label: str,
) -> tuple[tuple[bytes, bytes], ...]:
    observations: list[tuple[bytes, bytes]] = []
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        raw = _run_clean(
            trace,
            executable,
            "reopen",
            RECOVERY_QUERIES,
            f"{label} old-state reopen {pass_number}",
        )
        try:
            replies = check_linux.split_at_ready(raw, 2, f"{label} old-state reopen {pass_number}")
        except check_linux.CheckError as error:
            fail(f"{label} old-state reopen {pass_number}: {error}")
        after = _record_snapshot(trace, f"{label}-old-reopen-{pass_number}")
        if after.control != immutable_control or after.wal != immutable_wal:
            fail(f"{label} old-state reopen {pass_number} changed control or WAL bytes")
        if not any(after.data):
            fail(f"{label} old-state reopen {pass_number} left all-zero derived data")
        require_data_digest(after.data, OLD_DATA_SHA256, f"{label} old-state reopen {pass_number}")
        if repaired_data is not None and after.data != repaired_data:
            fail(f"{label} old-state reopen {pass_number} changed repaired data bytes")
        repaired_data = after.data
        observations.append((replies[0], replies[1]))
        if label == "interrupted":
            trace.recoveries.append(ledger.RecoveryObservation(items=replies[0], created=replies[1]))
    return tuple(observations)


def _validate_old_ledger(
    trace: supervision.ScenarioTrace,
    capture: supervision.ProcessCapture,
    baseline_replies: tuple[bytes, ...],
    observations: tuple[tuple[bytes, bytes], ...],
) -> bytes:
    stopped_replies = require_interrupted_commit(capture, baseline_replies, "stopped longer COMMIT")
    operations = tuple(
        ledger.OperationResponse(name, raw)
        for name, raw in zip(ledger.OPERATION_PREFIX, stopped_replies, strict=True)
    ) + (ledger.OperationResponse("commit", b"", True),)
    trace.operations.extend(operations)
    trace.outcome = ledger.Outcome.PRE_MARKER
    try:
        report = ledger.evaluate_process_run(
            ledger.ProcessRun(
                outcome=ledger.Outcome.PRE_MARKER,
                operations=operations,
                recovery_passes=tuple(
                    ledger.RecoveryObservation(items=items, created=created)
                    for items, created in observations
                ),
            )
        )
    except ledger.LedgerMismatch as error:
        fail(f"independent process ledger rejected the stopped SQL run: {error}")
    if report.recovered_state is not ledger.RecoveryState.UNPUBLISHED:
        fail("before-marker interruption did not recover the old whole SQL state")
    trace.ledger_report = report
    return observations[0][1]


def _run_prefix_control(
    trace: supervision.ScenarioTrace,
    executable: Path,
) -> tuple[bytes, check_linux.FileSnapshot, tuple[tuple[bytes, bytes], ...]]:
    raw = _run_clean(trace, executable, "fresh", BASE_QUERIES, "clean prefix control")
    try:
        replies = check_linux.split_at_ready(raw, len(EXPECTED_PREFIX), "clean prefix control")
    except check_linux.CheckError as error:
        fail(f"clean prefix control: {error}")
    require_exact_commands(replies, EXPECTED_PREFIX, "clean prefix control")
    snapshot = _record_snapshot(trace, "clean-prefix-after-fresh")
    published_count, end = published_boundary(snapshot.control)
    if published_count != 2 or end != len(snapshot.wal):
        fail("clean prefix control did not end at exactly two published transactions")
    observations = _run_old_state_observations(
        trace,
        executable,
        snapshot.control,
        snapshot.wal,
        "prefix-control",
    )
    return raw, snapshot, observations


def _run_retry_control_fresh(
    trace: supervision.ScenarioTrace,
    executable: Path,
) -> tuple[bytes, check_linux.FileSnapshot, tuple[tuple[bytes, bytes], ...]]:
    raw = _run_clean(trace, executable, "fresh", BASE_QUERIES, "clean retry control prefix")
    try:
        replies = check_linux.split_at_ready(raw, len(EXPECTED_PREFIX), "clean retry control prefix")
    except check_linux.CheckError as error:
        fail(f"clean retry control prefix: {error}")
    require_exact_commands(replies, EXPECTED_PREFIX, "clean retry control prefix")
    snapshot = _record_snapshot(trace, "clean-retry-prefix-after-fresh")
    observations = _run_old_state_observations(
        trace,
        executable,
        snapshot.control,
        snapshot.wal,
        "retry-control",
    )
    return raw, snapshot, observations


def _run_short_retry(
    trace: supervision.ScenarioTrace,
    executable: Path,
    context: str,
) -> tuple[bytes, ...]:
    raw = _run_clean(trace, executable, "reopen", RETRY_QUERIES, context)
    return require_retry_responses(raw, context)


def _run_final_reopens(
    trace: supervision.ScenarioTrace,
    executable: Path,
    immutable_control: bytes,
    immutable_wal: bytes,
    absent_created_reference: bytes,
    dirty_data: bytes,
    peer_replies: tuple[tuple[bytes, bytes], ...] | None,
    label: str,
) -> tuple[tuple[tuple[bytes, bytes], ...], bytes]:
    observations: list[tuple[bytes, bytes]] = []
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        raw = _run_clean(
            trace,
            executable,
            "reopen",
            RECOVERY_QUERIES,
            f"{label} retry-state reopen {pass_number}",
        )
        try:
            replies = check_linux.split_at_ready(raw, 2, f"{label} retry-state reopen {pass_number}")
        except check_linux.CheckError as error:
            fail(f"{label} retry-state reopen {pass_number}: {error}")
        validate_retry_recovery(replies, absent_created_reference, f"{label} retry-state reopen {pass_number}")
        if peer_replies is not None and replies != peer_replies[pass_number - 1]:
            fail(f"{label} retry-state reopen {pass_number} differs from the independent clean control")
        after = _record_snapshot(trace, f"{label}-retry-reopen-{pass_number}")
        if after.control != immutable_control or after.wal != immutable_wal:
            fail(f"{label} retry-state reopen {pass_number} changed control or WAL bytes")
        if after.data == dirty_data or not any(after.data):
            fail(f"{label} retry-state reopen {pass_number} failed to apply a nonzero repair image")
        require_data_digest(after.data, RETRY_DATA_SHA256, f"{label} retry-state reopen {pass_number}")
        if repaired_data is not None and after.data != repaired_data:
            fail(f"{label} retry-state reopen {pass_number} changed repaired data bytes")
        repaired_data = after.data
        observations.append((replies[0], replies[1]))
    if repaired_data is None:
        fail(f"{label}: no applied repair bytes were observed")
    return tuple(observations), repaired_data


def _require_rejected(label: str, callback: Any) -> None:
    try:
        callback()
    except (CheckError, check_linux.CheckError):
        return
    fail(f"negative control was accepted: {label}")


def _fixture_control(ends: tuple[int, ...], staged: bool = False) -> bytes:
    control = bytearray(check_linux.CONTROL_BYTES)
    control[:8] = b"BPGCTL01"
    for index, end in enumerate(ends):
        offset = _slot_offset(index)
        control[offset : offset + 4] = (index + 1).to_bytes(4, "big")
        control[offset + 4 : offset + 8] = end.to_bytes(4, "big")
        control[offset + 39] = PUBLICATION_MARKER
    if staged:
        offset = _slot_offset(len(ends))
        control[offset : offset + 4] = b"BODY"
    return bytes(control)


def run_negative_controls() -> int:
    expected_prefix = tuple(
        history_check.command_response(command, status) for command, status in EXPECTED_PREFIX
    )
    expected_retry = tuple(
        history_check.command_response(command, status) for command, status in EXPECTED_RETRY
    )
    good_capture = supervision.ProcessCapture(
        command=("probe", "fresh", "/tmp/private", EVENT),
        stdin=check_linux.query_stream(BASE_QUERIES + ("COMMIT",)),
        stdout=b"".join(expected_prefix),
        stderr=b"STOP before_marker_write\n",
        returncode=-signal.SIGKILL,
        stop_verified=True,
        lock_contended=True,
        killed_by_supervisor=True,
    )
    if require_interrupted_commit(good_capture, expected_prefix, "positive stop control") != expected_prefix:
        fail("positive stopped-prefix control changed response order")
    require_retry_responses(b"".join(expected_retry), "positive retry reply control")

    controls = 0
    _require_rejected(
        "complete COMMIT bytes before the marker write",
        lambda: require_interrupted_commit(
            supervision.ProcessCapture(
                command=good_capture.command,
                stdin=good_capture.stdin,
                stdout=good_capture.stdout + expected_retry[-1],
                stderr=good_capture.stderr,
                returncode=good_capture.returncode,
                stop_verified=True,
                lock_contended=True,
                killed_by_supervisor=True,
            ),
            expected_prefix,
            "negative stopped COMMIT bytes",
        ),
    )
    controls += 1
    _require_rejected(
        "wrong stop marker",
        lambda: require_interrupted_commit(
            supervision.ProcessCapture(
                command=good_capture.command,
                stdin=good_capture.stdin,
                stdout=good_capture.stdout,
                stderr=b"STOP after_marker_write\n",
                returncode=good_capture.returncode,
                stop_verified=True,
                lock_contended=True,
                killed_by_supervisor=True,
            ),
            expected_prefix,
            "negative stop marker",
        ),
    )
    controls += 1
    _require_rejected(
        "missing COMMIT response after retry",
        lambda: require_retry_responses(b"".join(expected_retry[:-1]), "negative missing COMMIT"),
    )
    controls += 1
    wrong_retry = expected_retry[:-1] + (history_check.command_response("COMMIT", "T"),)
    _require_rejected(
        "COMMIT reply with transaction status T",
        lambda: require_retry_responses(b"".join(wrong_retry), "negative COMMIT status"),
    )
    controls += 1

    base = check_linux.FileSnapshot(
        control=_fixture_control((20, 40)),
        wal=b"P" * 40,
        data=b"D" * check_linux.DATA_BYTES,
    )
    stale = check_linux.FileSnapshot(
        control=_fixture_control((20, 40), staged=True),
        wal=b"P" * 40 + b"L" * 30,
        data=base.data,
    )
    old_end = validate_stopped_snapshot(base, stale)
    clean_retry = check_linux.FileSnapshot(
        control=_fixture_control((20, 40, 50)),
        wal=b"P" * 40 + b"S" * 10,
        data=b"R" * check_linux.DATA_BYTES,
    )
    retried = check_linux.FileSnapshot(
        control=clean_retry.control,
        wal=clean_retry.wal + stale.wal[50:],
        data=clean_retry.data,
    )
    validate_retry_publication(stale, retried, clean_retry, old_end)

    _require_rejected(
        "retry transaction appended at stale EOF",
        lambda: validate_retry_publication(
            stale,
            check_linux.FileSnapshot(
                control=clean_retry.control,
                wal=stale.wal + clean_retry.wal[old_end:],
                data=clean_retry.data,
            ),
            clean_retry,
            old_end,
        ),
    )
    controls += 1
    _require_rejected(
        "stale trailing bytes truncated after retry",
        lambda: validate_retry_publication(
            stale,
            check_linux.FileSnapshot(clean_retry.control, clean_retry.wal, clean_retry.data),
            clean_retry,
            old_end,
        ),
    )
    controls += 1
    damaged_suffix = bytearray(retried.wal)
    damaged_suffix[-1] ^= 0x01
    _require_rejected(
        "stale trailing byte changed after retry",
        lambda: validate_retry_publication(
            stale,
            check_linux.FileSnapshot(retried.control, bytes(damaged_suffix), retried.data),
            clean_retry,
            old_end,
        ),
    )
    controls += 1
    _require_rejected(
        "retry control snapshot diverges from clean control",
        lambda: validate_retry_publication(
            stale,
            check_linux.FileSnapshot(base.control, retried.wal, retried.data),
            clean_retry,
            old_end,
        ),
    )
    controls += 1
    _require_rejected(
        "retry data snapshot diverges from clean control",
        lambda: validate_retry_publication(
            stale,
            check_linux.FileSnapshot(retried.control, retried.wal, b"X" * len(retried.data)),
            clean_retry,
            old_end,
        ),
    )
    controls += 1
    damaged_padding = bytearray(retried.control)
    damaged_padding[-1] = 0x01
    _require_rejected(
        "nonzero control padding",
        lambda: published_boundary(bytes(damaged_padding)),
    )
    controls += 1

    identical_stale = b"O" * check_linux.DATA_BYTES
    _require_rejected(
        "identical stale old-state images on target and clean control",
        lambda: require_retry_data_pair(identical_stale, identical_stale, "negative identical stale image"),
    )
    controls += 1
    identical_wrong = bytearray(b"R" * check_linux.DATA_BYTES)
    identical_wrong[271] ^= 0x01
    wrong_image = bytes(identical_wrong)
    _require_rejected(
        "identical stable wrong-byte images on target and clean control",
        lambda: require_retry_data_pair(wrong_image, wrong_image, "negative identical wrong byte"),
    )
    controls += 1

    old_created = EXPECTED_MISSING_CREATED
    good_rows = (
        history_check.expected_rows_response({7: 71}, "I"),
        old_created,
    )
    validate_retry_recovery(good_rows, old_created, "positive retry state control")
    _require_rejected(
        "stale amount from longer transaction remains visible",
        lambda: validate_retry_recovery(
            (history_check.expected_rows_response({7: 80}, "I"), old_created),
            old_created,
            "negative stale items effect",
        ),
    )
    controls += 1
    _require_rejected(
        "stale created table remains visible",
        lambda: validate_retry_recovery(
            (
                history_check.expected_rows_response({7: 71}, "I"),
                history_check.expected_rows_response({9: 90}, "I"),
            ),
            old_created,
            "negative stale created effect",
        ),
    )
    controls += 1
    return controls


def run_check(staged_binary: Path, ordinary_binary: Path) -> dict[str, int]:
    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-sql-retry-")).resolve(strict=True)
    os.chmod(workspace, 0o700)
    traces: list[supervision.ScenarioTrace] = []
    try:
        prefix_trace = _new_trace(workspace, "prefix-control")
        traces.append(prefix_trace)
        retry_trace = _new_trace(workspace, "retry-control")
        traces.append(retry_trace)
        interrupted_trace = _new_trace(workspace, "interrupted")
        traces.append(interrupted_trace)

        prefix_stdout, prefix_snapshot, prefix_old = _run_prefix_control(prefix_trace, ordinary_binary)
        retry_prefix_stdout, retry_prefix_snapshot, retry_old = _run_retry_control_fresh(
            retry_trace, ordinary_binary
        )
        if retry_prefix_stdout != prefix_stdout:
            fail("independent clean retry control has different six-query SQL replies")
        if retry_prefix_snapshot != prefix_snapshot:
            fail("independent clean retry control has different control, WAL, or data prefix bytes")
        baseline_replies = check_linux.split_at_ready(
            prefix_stdout, len(EXPECTED_PREFIX), "independent clean prefix control"
        )

        capture = supervision.supervise_interruption(
            staged_binary,
            "fresh",
            interrupted_trace.root,
            EVENT,
            BASE_QUERIES + ("COMMIT",),
            trace=interrupted_trace,
        )
        stopped_snapshot = _record_snapshot(interrupted_trace, "after-before-marker-stop-and-kill")
        stopped_replies = require_interrupted_commit(
            capture, baseline_replies, "interrupted longer SQL COMMIT"
        )
        old_end = validate_stopped_snapshot(prefix_snapshot, stopped_snapshot)
        if capture.stdout != prefix_stdout:
            fail("stopped longer COMMIT emitted bytes beyond the six exact pre-COMMIT replies")

        prefix_old_snapshot = prefix_trace.snapshots[-1][1]
        retry_pre_snapshot = retry_trace.snapshots[-1][1]
        interrupted_old = _run_old_state_observations(
            interrupted_trace,
            ordinary_binary,
            stopped_snapshot.control,
            stopped_snapshot.wal,
            "interrupted",
        )
        if prefix_old != interrupted_old or retry_old != interrupted_old:
            fail("pre-retry SQL replies differ from one of the independent clean old-state controls")
        if prefix_old[0] != prefix_old[1]:
            fail("prefix control returned different old SQL state on separate reopens")
        if retry_old[0] != retry_old[1]:
            fail("retry control returned different old SQL state on separate reopens")
        old_created_reference = _validate_old_ledger(
            interrupted_trace, capture, baseline_replies, interrupted_old
        )
        if old_created_reference != EXPECTED_MISSING_CREATED:
            fail("independent ledger old-state response differs from the exact absent-table control")
        if prefix_old_snapshot.control != prefix_snapshot.control or prefix_old_snapshot.wal != prefix_snapshot.wal:
            fail("prefix control old-state reopens changed control or WAL bytes")
        if retry_pre_snapshot.control != retry_prefix_snapshot.control or retry_pre_snapshot.wal != retry_prefix_snapshot.wal:
            fail("retry control old-state reopens changed control or WAL bytes")
        if prefix_old_snapshot.data != retry_pre_snapshot.data:
            fail("clean old-state control data bytes differ between independent roots")
        interrupted_pre_retry = interrupted_trace.snapshots[-1][1]
        if interrupted_pre_retry.data != prefix_old_snapshot.data:
            fail("old-state recovery data bytes differ from independent clean controls")
        if interrupted_pre_retry.control[: CONTROL_HEADER_BYTES + 2 * CONTROL_SLOT_BYTES] != prefix_old_snapshot.control[
            : CONTROL_HEADER_BYTES + 2 * CONTROL_SLOT_BYTES
        ]:
            fail("old-state recovery changed the previously certified control slots")

        retry_replies = _run_short_retry(interrupted_trace, ordinary_binary, "short retry on stale WAL root")
        clean_retry_replies = _run_short_retry(retry_trace, ordinary_binary, "short retry clean control")
        if retry_replies != clean_retry_replies:
            fail("target retry complete SQL replies differ from the independent clean retry")
        target_after_retry = _record_snapshot(interrupted_trace, "after-short-retry-commit")
        clean_after_retry = _record_snapshot(retry_trace, "after-clean-control-short-retry")
        stale_suffix, retry_append, remaining_tail = validate_retry_publication(
            stopped_snapshot,
            target_after_retry,
            clean_after_retry,
            old_end,
        )
        if target_after_retry.wal[old_end:published_boundary(target_after_retry.control)[1]] != clean_after_retry.wal[
            old_end : published_boundary(clean_after_retry.control)[1]
        ]:
            fail("SQL retry append bytes differ from the clean short transaction")

        target_dirty = check_linux.seed_dirty_data(interrupted_trace.root)
        clean_dirty = check_linux.seed_dirty_data(retry_trace.root)
        target_before_final = _record_snapshot(interrupted_trace, "target-dirty-before-final-reopens")
        clean_before_final = _record_snapshot(retry_trace, "control-dirty-before-final-reopens")
        if target_dirty != clean_dirty:
            fail("independent retry controls received different test-only dirty data images")
        for label, dirty_snapshot, committed_snapshot in (
            ("target", target_before_final, target_after_retry),
            ("clean control", clean_before_final, clean_after_retry),
        ):
            if dirty_snapshot.control != committed_snapshot.control or dirty_snapshot.wal != committed_snapshot.wal:
                fail(f"{label} dirty-data setup changed control or WAL bytes")
            if dirty_snapshot.data != target_dirty:
                fail(f"{label} dirty-data setup did not persist the complete test image")

        target_final, target_repaired = _run_final_reopens(
            interrupted_trace,
            ordinary_binary,
            target_after_retry.control,
            target_after_retry.wal,
            old_created_reference,
            target_dirty,
            None,
            "target",
        )
        clean_final, clean_repaired = _run_final_reopens(
            retry_trace,
            ordinary_binary,
            clean_after_retry.control,
            clean_after_retry.wal,
            old_created_reference,
            clean_dirty,
            target_final,
            "clean control",
        )
        if target_final != clean_final:
            fail("target retry-state SQL replies differ from both clean-control reopens")
        require_retry_data_pair(target_repaired, clean_repaired, "final retry repair bytes")

        result = {
            "processes": sum(len(trace.captures) for trace in traces),
            "stop_replies": len(stopped_replies),
            "old_state_reopens": len(interrupted_old),
            "retry_reopens": len(target_final),
            "old_certified_end": old_end,
            "interrupted_wal_bytes": len(stopped_snapshot.wal),
            "stale_suffix_bytes": stale_suffix,
            "retry_append_bytes": retry_append,
            "retained_trailing_bytes": remaining_tail,
        }
    except Exception as error:
        for trace in traces:
            try:
                supervision._write_failure_artifacts(trace, error)
            except Exception as artifact_error:
                print(
                    f"failure-artifact write failed for {trace.scenario_dir}: {artifact_error}",
                    file=sys.stderr,
                )
        print(f"private failure workspace preserved at {workspace}", file=sys.stderr)
        raise
    else:
        shutil.rmtree(workspace)
        if workspace.exists():
            fail(f"private successful workspace was not removed: {workspace}")
        return result


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_retry/check.py ABSOLUTE_STAGED_BINARY ABSOLUTE_ORDINARY_BINARY")
    if not sys.platform.startswith("linux"):
        fail("tests/linux_retry/check.py requires Linux")
    staged = validate_binary(args[0], "staged interrupt")
    ordinary = validate_binary(args[1], "ordinary")
    if staged == ordinary:
        fail("staged and ordinary probes must be distinct binaries")
    negative_controls = run_negative_controls()
    print(f"linux SQL retry controls passed: {negative_controls} negative controls")
    result = run_check(staged, ordinary)
    print(
        "linux SQL retry passed: "
        f"processes={result['processes']}, stopped-prefix-replies={result['stop_replies']}, "
        f"old-state-reopens={result['old_state_reopens']}, retry-state-reopens={result['retry_reopens']}, "
        f"old-certified-end={result['old_certified_end']}, "
        f"interrupted-wal={result['interrupted_wal_bytes']}, "
        f"stale-suffix={result['stale_suffix_bytes']}, retry-append={result['retry_append_bytes']}, "
        f"retained-tail={result['retained_trailing_bytes']}; process-kill evidence only"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (CheckError, check_linux.CheckError, supervision.CheckError) as error:
        print(f"linux SQL retry check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
