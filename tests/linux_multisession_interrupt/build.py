#!/usr/bin/env python3
"""Build a private staged BloodPG two-client publication-stop probe."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


REPO_ROOT = Path(__file__).resolve().parents[2]
PINNED_BLOOD = "0.0.26"
PINNED_BLOOD_VERSION = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
WORKSPACE_PATHS = (
    Path("src/sql"),
    Path("src/wire"),
    Path("src/storage"),
    Path("src/session"),
    Path("tests/int4"),
    Path("tests/blood_client"),
)
INTERRUPT_EVENTS = (
    "before_marker_write",
    "after_marker_write",
    "after_marker_sync",
    "post_reply",
)
ALLOWED_ENDS_BY_EVENT = {
    "before_marker_write": (8304,),
    "after_marker_write": (8304, 12472),
    "after_marker_sync": (12472,),
    "post_reply": (12472,),
}
BASELINE_END = 8304
COMMITTED_END = 12472

_DECLARATION_LINE = re.compile(
    r"^(?:pub )?(?:fn|struct|enum|const|type|trait|impl|layer)\b"
)
_NEEDS_BLOCK = re.compile(r"needs\s*\{([^}]*)\}")


class BuildError(RuntimeError):
    """A checked build, event-contract, or source-anchor failure."""


def fail(message: str) -> None:
    raise BuildError(message)


def _read(path: Path, label: str) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read staged source for {label}: {error}")


def _write(path: Path, source: str, label: str) -> None:
    try:
        path.write_text(source, encoding="utf-8")
    except OSError as error:
        fail(f"cannot write staged source for {label}: {error}")


def _declaration_bounds(source: str, marker: str, label: str) -> tuple[int, int]:
    """Find one top-level Blood declaration and return its source span."""
    starts: list[int] = []
    offset = 0
    for line in source.splitlines(keepends=True):
        if line.startswith(marker):
            starts.append(offset)
        offset += len(line)
    if len(starts) != 1:
        fail(
            f"source drift at {label}: expected one top-level declaration {marker!r}, "
            f"found {len(starts)}"
        )

    start = starts[0]
    next_start = len(source)
    offset = 0
    for line in source.splitlines(keepends=True):
        if offset > start and _DECLARATION_LINE.match(line):
            next_start = offset
            break
        offset += len(line)
    return start, next_start


def declaration_text(source: str, marker: str, label: str) -> str:
    start, end = _declaration_bounds(source, marker, label)
    return source[start:end]


def replace_in_declaration(
    path: Path,
    marker: str,
    anchor: str,
    replacement: str,
    label: str,
    *,
    expected_count: int = 1,
) -> None:
    source = _read(path, label)
    start, end = _declaration_bounds(source, marker, label)
    region = source[start:end]
    count = region.count(anchor)
    if count != expected_count:
        fail(
            f"source drift at {label}: expected {expected_count} exact anchors in "
            f"{marker!r}, found {count}"
        )
    updated = region.replace(anchor, replacement, expected_count)
    _write(path, source[:start] + updated + source[end:], label)


def insert_before_declaration(path: Path, marker: str, addition: str, label: str) -> None:
    source = _read(path, label)
    start, _ = _declaration_bounds(source, marker, label)
    _write(path, source[:start] + addition + source[start:], label)


def replace_in_text(source: str, anchor: str, replacement: str, label: str) -> str:
    count = source.count(anchor)
    if count != 1:
        fail(f"source drift at {label}: expected one exact anchor in staged function, found {count}")
    return source.replace(anchor, replacement, 1)


def add_capabilities(path: Path, marker: str, capabilities: tuple[str, ...], label: str) -> None:
    source = _read(path, label)
    start, end = _declaration_bounds(source, marker, label)
    region = source[start:end]
    matches = list(_NEEDS_BLOCK.finditer(region))
    if len(matches) != 1:
        fail(
            f"source drift at {label}: expected one needs block in {marker!r}, "
            f"found {len(matches)}"
        )
    match = matches[0]
    current = [item.strip() for item in match.group(1).split(",") if item.strip()]
    for capability in capabilities:
        if capability not in current:
            current.append(capability)
    replacement = "needs { " + ", ".join(current) + " }"
    updated = region[: match.start()] + replacement + region[match.end() :]
    _write(path, source[:start] + updated + source[end:], label)


def allowed_ends_for_event(event: str) -> tuple[int, ...]:
    try:
        return ALLOWED_ENDS_BY_EVENT[event]
    except KeyError:
        fail(f"unknown interruption event: {event!r}")


def parse_recovered_end(output: bytes) -> int:
    """Parse the one-line reopen marker without accepting extra output."""
    prefix = b"MSL_RECOVERED_END="
    if not output.endswith(b"\n") or output.count(b"\n") != 1:
        fail(f"reopen stdout must contain exactly one newline-terminated marker, got {output!r}")
    line = output[:-1]
    if not line.startswith(prefix):
        fail(f"reopen stdout has the wrong marker, got {output!r}")
    digits = line[len(prefix) :]
    if not digits or any(byte < ord("0") or byte > ord("9") for byte in digits):
        fail(f"reopen marker has a nondecimal or empty end, got {digits!r}")
    if len(digits) > 1 and digits.startswith(b"0"):
        fail(f"reopen marker has a noncanonical leading zero, got {digits!r}")
    value = int(digits)
    if value not in (BASELINE_END, COMMITTED_END):
        fail(f"reopen marker end must be {BASELINE_END} or {COMMITTED_END}, got {value}")
    return value


def check_event_reopen_end(event: str, output: bytes) -> int:
    actual = parse_recovered_end(output)
    allowed_ends = allowed_ends_for_event(event)
    if actual not in allowed_ends:
        expected = " or ".join(str(end) for end in allowed_ends)
        fail(f"{event}: locked reopen returned end {actual}, expected {expected}")
    return actual


def check_event_reopen_pair(event: str, first_output: bytes, second_output: bytes) -> int:
    first_end = check_event_reopen_end(event, first_output)
    second_end = check_event_reopen_end(event, second_output)
    if first_end != second_end:
        fail(
            f"{event}: locked reopens disagreed, first returned {first_end} "
            f"and second returned {second_end}"
        )
    return first_end


def _patch_package_manifest(stage: Path) -> None:
    manifest = stage / "tests/int4/package.blood"
    for anchor, replacement, label in (
        (
            "caps: [.Env, .Fs, .Stdio, .Net, .Clock]",
            "caps: [.Env, .Fs, .Stdio, .Net, .Clock, .Process]",
            "staged probe process capability",
        ),
        (
            'Dep { name: "storage", source: .Path { path: "../../src/storage" }, caps: [.Fs] }',
            'Dep { name: "storage", source: .Path { path: "../../src/storage" }, caps: [.Fs, .Process, .Stdio] }',
            "staged storage process capability",
        ),
    ):
        source = _read(manifest, label)
        count = source.count(anchor)
        if count != 1:
            fail(f"source drift at {label}: expected one exact manifest anchor, found {count}")
        _write(manifest, source.replace(anchor, replacement, 1), label)


def _instrumented_publisher_copy(source: str) -> str:
    function = declaration_text(source, "pub fn publish(", "publisher instrumentation source")
    function = replace_in_text(
        function,
        "pub fn publish(\n",
        "pub fn publish_interruptible(\n",
        "staged interruptible publisher name",
    )
    function = replace_in_text(
        function,
        "    transaction_bytes: [u8],\n) -> Result<Outcome, PublishError> needs { std.sys.Fs } {\n",
        "    transaction_bytes: [u8],\n"
        "    event: str,\n"
        ") -> Result<Outcome, PublishError> needs { std.sys.Fs, std.os.Libc, std.sys.Process, std.sys.Stdio } {\n",
        "staged publisher event parameter",
    )
    for anchor, replacement, label in (
        (
            "    write_all_at(control_fd, control_slot.marker_offset, marker, .MarkerWrite)?\n",
            "    interrupt_stop(event, \"before_marker_write\")?\n"
            "    write_all_at(control_fd, control_slot.marker_offset, marker, .MarkerWrite)?\n"
            "    interrupt_stop(event, \"after_marker_write\")?\n",
            "staged marker write stops",
        ),
        (
            "    stable_barrier(control_fd, .MarkerSync)?\n",
            "    stable_barrier(control_fd, .MarkerSync)?\n"
            "    interrupt_stop(event, \"after_marker_sync\")?\n",
            "staged marker sync stop",
        ),
    ):
        function = replace_in_text(function, anchor, replacement, label)
    return function


def _patch_linux_publish(stage: Path) -> None:
    path = stage / "src/storage/linux_publish.blood"
    replace_in_declaration(
        path,
        "pub enum PublishError {",
        "    InvalidWriteCount { phase: Phase, offset: u64, requested: u64, reported: u64 },\n}",
        "    InvalidWriteCount { phase: Phase, offset: u64, requested: u64, reported: u64 },\n"
        "    StopFailed { event: str, error: std.os.Errno },\n"
        "}",
        "staged publisher stop error",
    )
    source = _read(path, "staged publisher stop hook")
    helper = (
        "fn interrupt_stop(event: str, boundary: str) -> Result<(), PublishError> "
        "needs { std.os.Libc, std.sys.Process, std.sys.Stdio } {\n"
        "    if event != boundary { return .Ok(()) }\n"
        '    let line = "MSI_STOP="\n'
        "    line.push(boundary)\n"
        "    std.sys.Stdio.eprintln(line)\n"
        "    let signal = try {\n"
        "        std.sys.Process.kill(std.sys.Process.pid().to_u64(), std.os.SIGSTOP)?\n"
        "    }\n"
        "    match signal {\n"
        "        .Ok(()) => .Ok(()),\n"
        "        .Err(error) => .Err(.StopFailed { event: boundary.clone(), error }),\n"
        "    }\n"
        "}\n\n"
    )
    staged_copy = _instrumented_publisher_copy(source)
    _, publisher_end = _declaration_bounds(source, "pub fn publish(", "staged publisher function")
    _write(
        path,
        source[:publisher_end] + helper + staged_copy + source[publisher_end:],
        "staged publisher stop hook",
    )


def _patch_publisher_adapter(stage: Path) -> None:
    path = stage / "tests/int4/multisession_linux_publisher.blood"
    source = _read(path, "staged publisher adapter")
    function = declaration_text(source, "pub fn submit_locked(", "staged publisher adapter function")
    function = replace_in_text(
        function,
        "pub fn submit_locked(\n",
        "pub fn submit_interruptible_locked(\n",
        "staged interruptible adapter name",
    )
    function = replace_in_text(
        function,
        "    move prepared: bloodpg.session.concurrent_publication.Prepared,\n"
        ") -> Submission needs { std.sys.Fs } {\n",
        "    move prepared: bloodpg.session.concurrent_publication.Prepared,\n"
        "    event: str,\n"
        ") -> Submission needs { std.sys.Fs, std.os.Libc, std.sys.Process, std.sys.Stdio } {\n",
        "staged interruptible adapter signature",
    )
    function = replace_in_text(
        function,
        "    let outcome = storage.linux_publish.publish(\n"
        "        control_fd,\n"
        "        wal_fd,\n"
        "        submitted_bytes.view_of(),\n"
        "    )\n",
        "    let outcome = storage.linux_publish.publish_interruptible(\n"
        "        control_fd,\n"
        "        wal_fd,\n"
        "        submitted_bytes.view_of(),\n"
        "        event.clone(),\n"
        "    )\n",
        "staged interruptible adapter call",
    )
    _, end = _declaration_bounds(source, "pub fn submit_locked(", "staged publisher adapter function")
    _write(
        path,
        source[:end] + function + source[end:],
        "staged interruptible adapter",
    )


def _pending_diagnostic_block() -> str:
    return """    if interrupt_event != "none" {
        let a_status = bloodpg.session.concurrent_session.Shared.session_status(
            probe.shared,
            .A,
        )
        let b_status = bloodpg.session.concurrent_session.Shared.session_status(
            probe.shared,
            .B,
        )
        let pending_token_matches = match b_status {
            .PublicationPending { token: pending_token } => pending_token == token,
            _ => false,
        }
        let a_xid = match bloodpg.session.concurrent_session.Shared.session_xid(probe.shared, .A) {
            .Some(value) => value,
            .None => 0,
        }
        let b_xid = match bloodpg.session.concurrent_session.Shared.session_xid(probe.shared, .B) {
            .Some(value) => value,
            .None => 0,
        }
        let token_xid = bloodpg.session.shared_owner.PublicationToken.xid(token).value
        let prepared_token_matches =
            bloodpg.session.concurrent_publication.Prepared.token(prepared.clone()) == token
        let prepared_xid =
            bloodpg.session.concurrent_publication.Prepared.runtime_xid(prepared.clone()).value
        let certified_start =
            bloodpg.session.concurrent_publication.Prepared.certified_end(prepared.clone())
        let wal_transaction =
            bloodpg.session.concurrent_publication.Prepared.wal_transaction_id(prepared.clone())
        let terminal_lsn =
            bloodpg.session.concurrent_publication.Prepared.terminal_lsn(prepared.clone())
        let prepared_end =
            bloodpg.session.concurrent_publication.Prepared.wal_end(prepared.clone())
        let transaction_bytes =
            bloodpg.session.concurrent_publication.Prepared.transaction_bytes(prepared.clone())
        if a_status != .Active || !pending_token_matches || !prepared_token_matches ||
            a_xid != 4 || b_xid != 5 || token_xid != 5 || prepared_xid != 5 ||
            certified_start != 8304 || wal_transaction != 2 || terminal_lsn != 5 ||
            prepared_end != 12472 || transaction_bytes.len() != 4168 {
            fail .InterruptIdentityMismatch
        }
        let evidence = "MSI_PENDING A=Active xid="
        std.text.push_u64(mut evidence, a_xid)
        evidence.push(" B=PublicationPending xid=")
        std.text.push_u64(mut evidence, b_xid)
        evidence.push(" pending_token_xid=")
        std.text.push_u64(mut evidence, token_xid)
        evidence.push(" pending_token_matches=true prepared_token_matches=true certified_start=")
        std.text.push_u64(mut evidence, certified_start)
        evidence.push(" wal_transaction=")
        std.text.push_u64(mut evidence, wal_transaction)
        evidence.push(" terminal_lsn=")
        std.text.push_u64(mut evidence, terminal_lsn)
        evidence.push(" end=")
        std.text.push_u64(mut evidence, prepared_end)
        evidence.push(" bytes=")
        std.text.push_u64(mut evidence, transaction_bytes.len())
        std.sys.Stdio.eprintln(evidence)
    }
"""


def _patch_candidate(stage: Path) -> None:
    path = stage / "tests/int4/multisession_candidate.blood"
    replace_in_declaration(
        path,
        "enum ProbeError {",
        "    PublicationNotAdvanced\n",
        "    PublicationNotAdvanced\n"
        "    UnknownInterruptEvent { event: str }\n"
        "    InterruptIdentityMismatch\n"
        "    UnexpectedInterruptBoundary { found: u64 }\n",
        "staged interruption errors",
    )
    replace_in_declaration(
        path,
        "struct Probe {",
        "    certified_end: u64,\n",
        "    certified_end: u64,\n"
        "    interrupt_event: str,\n"
        "    post_reply_reported: bool,\n",
        "staged interrupt state",
    )
    replace_in_declaration(
        path,
        "fn Probe.new(",
        "    certified_end: u64,\n) -> Probe fails { ProbeError } {\n",
        "    certified_end: u64,\n"
        "    move interrupt_event: str,\n"
        ") -> Probe fails { ProbeError } {\n",
        "staged interrupt constructor signature",
    )
    replace_in_declaration(
        path,
        "fn Probe.new(",
        "        certified_end,\n        query_count: 0,\n",
        "        certified_end,\n"
        "        interrupt_event,\n"
        "        post_reply_reported: false,\n"
        "        query_count: 0,\n",
        "staged interrupt constructor state",
    )
    replace_in_declaration(
        path,
        "fn publish_pending(",
        "    data_fd: std.os.Fd,\n) -> (Probe, Vec<u8>, Vec<bloodpg.session.row_scheduler.Event>) needs { std.sys.Fs } fails {\n",
        "    data_fd: std.os.Fd,\n"
        "    interrupt_event: str,\n"
        ") -> (Probe, Vec<u8>, Vec<bloodpg.session.row_scheduler.Event>) needs { std.sys.Fs } fails {\n",
        "staged pending publication event parameter",
    )
    replace_in_declaration(
        path,
        "fn publish_pending(",
        "    let expected_end =\n        bloodpg.session.concurrent_publication.Prepared.wal_end(prepared.clone())\n",
        "    let expected_end =\n"
        "        bloodpg.session.concurrent_publication.Prepared.wal_end(prepared.clone())\n"
        + _pending_diagnostic_block(),
        "staged prepared identity evidence",
    )
    replace_in_declaration(
        path,
        "fn publish_pending(",
        "    let submission = int4_probe.multisession_linux_publisher.submit_locked(\n"
        "        control_fd,\n"
        "        wal_fd,\n"
        "        prepared,\n"
        "    )\n",
        "    let submission = int4_probe.multisession_linux_publisher.submit_interruptible_locked(\n"
        "        control_fd,\n"
        "        wal_fd,\n"
        "        prepared,\n"
        "        interrupt_event.clone(),\n"
        "    )\n",
        "staged adapter interrupt event",
    )

    replace_in_declaration(
        path,
        "fn process_query(",
        """            let (next, bytes, events) = publish_pending(
                move probe,
                token,
                database,
                lock_fd,
                control_fd,
                wal_fd,
                data_fd,
            )?
""",
        """            let interrupt_event = if actor == .B && ordinal == 3 {
                probe.interrupt_event.clone()
            } else {
                "none"
            }
            let (next, bytes, events) = publish_pending(
                move probe,
                token,
                database,
                lock_fd,
                control_fd,
                wal_fd,
                data_fd,
                interrupt_event,
            )?
""",
        "only B3 receives the staged marker event",
    )
    replace_in_declaration(
        path,
        "fn process_release(",
        "                data_fd,\n            )?,\n",
        "                data_fd,\n"
        "                \"none\",\n"
        "            )?,\n",
        "release publication has no marker stop",
    )
    replace_in_declaration(
        path,
        "fn serve(",
        "    certified_end: u64,\n) -> u64 needs {\n",
        "    certified_end: u64,\n"
        "    interrupt_event: str,\n"
        ") -> u64 needs {\n",
        "staged serve event parameter",
    )
    replace_in_declaration(
        path,
        "fn serve(",
        "    let probe = Probe.new(a_fd, b_fd, event_fd, certified_end)?\n",
        "    let probe = Probe.new(a_fd, b_fd, event_fd, certified_end, interrupt_event.clone())?\n",
        "staged serve event state",
    )
    replace_in_declaration(
        path,
        "fn fresh(",
        "    root: str,\n) -> u64 needs {\n",
        "    root: str,\n"
        "    interrupt_event: str,\n"
        ") -> u64 needs {\n",
        "staged fresh event parameter",
    )
    replace_in_declaration(
        path,
        "fn fresh(",
        "        data_fd,\n        certified_end,\n    )?\n",
        "        data_fd,\n"
        "        certified_end,\n"
        "        interrupt_event.clone(),\n"
        "    )?\n",
        "staged fresh event flow",
    )

    for marker in (
        "fn publish_pending(",
        "fn process_query(",
        "fn process_release(",
        "fn enqueue_release_if_ready(",
        "fn process_peer_input(",
        "fn serve(",
        "fn fresh(",
        "pub fn main()",
    ):
        add_capabilities(
            path,
            marker,
            ("std.os.Libc", "std.sys.Process", "std.sys.Stdio"),
            f"staged process capability in {marker}",
        )

    replace_in_declaration(
        path,
        "fn serve(",
        """        let (next_b, wrote_b) = flush_peer(move probe.b)?
        probe.b = next_b
""",
        """        let (next_b, wrote_b) = flush_peer(move probe.b)?
        probe.b = next_b
        if interrupt_event == "post_reply" && !probe.post_reply_reported &&
            probe.b.query_ordinal == 3 && pending(probe.b) == 0 {
            let a_status = bloodpg.session.concurrent_session.Shared.session_status(probe.shared, .A)
            let b_status = bloodpg.session.concurrent_session.Shared.session_status(probe.shared, .B)
            let a_xid = bloodpg.session.concurrent_session.Shared.session_xid(probe.shared, .A)
            let b_xid = bloodpg.session.concurrent_session.Shared.session_xid(probe.shared, .B)
            if a_status != .Active || b_status != .Idle || a_xid != .Some(4) ||
                b_xid.is_some() || probe.certified_end != 12472 {
                fail .InterruptIdentityMismatch
            }
            std.sys.Stdio.eprintln(
                "MSI_POST_REPLY A=Active xid=4 B=Idle xid=none certified_end=12472",
            )
            probe.post_reply_reported = true
        }
""",
        "staged post-reply exact barrier",
    )

    reopen_function = """fn interrupted_commit_rows() -> Vec<storage.int4_heap.Row> {
    let rows: Vec<storage.int4_heap.Row> = []
    rows.push(row(1, 10))
    rows.push(row(2, 201))
    rows
}

fn reopen_interrupted(root: str) -> u64 needs { std.os.Libc, std.sys.Fs } fails {
    ProbeError,
    std.sys.IoError,
    storage.linux_files.Error,
    storage.redo_apply.Error,
    storage.linux_repair.Error,
    storage.page_codec.DecodeError,
    storage.int4_catalog.DecodeError,
    storage.int4_heap.Error,
    int4_probe.multisession_linux_publisher.FixtureError,
} {
    validate_root(root)?
    let database = std.path.join(root, storage.linux_files.DATABASE_DIR_NAME)
    storage.linux_files.validate_directory(database)?

    let lock_fd = std.sys.Fs.open_mode_os(
        std.path.OsPath.from_str(std.path.join(database, storage.linux_files.LOCK_FILE_NAME)),
        .ReadWriteNoFollow,
        0,
    )?
    defer std.sys.Fs.close(move lock_fd)?
    storage.linux_files.validate_lock_fd(lock_fd)?
    std.sys.Fs.lock(lock_fd, .ExclusiveNonBlocking)?
    let control_fd = std.sys.Fs.open_mode_os(
        std.path.OsPath.from_str(std.path.join(database, storage.linux_files.CONTROL_FILE_NAME)),
        .ReadWriteNoFollow,
        0,
    )?
    defer std.sys.Fs.close(move control_fd)?
    let wal_fd = std.sys.Fs.open_mode_os(
        std.path.OsPath.from_str(std.path.join(database, storage.linux_files.WAL_FILE_NAME)),
        .ReadWriteNoFollow,
        0,
    )?
    defer std.sys.Fs.close(move wal_fd)?
    let data_fd = std.sys.Fs.open_mode_os(
        std.path.OsPath.from_str(std.path.join(database, storage.linux_files.DATA_FILE_NAME)),
        .ReadWriteNoFollow,
        0,
    )?
    defer std.sys.Fs.close(move data_fd)?

    let snapshot = storage.linux_files.read_reopen_locked(
        database,
        lock_fd,
        control_fd,
        wal_fd,
        data_fd,
    )?
    let prepared = storage.redo_apply.prepare(snapshot.control, snapshot.wal)?
    let certified_end = storage.redo_apply.PreparedRepair.certified_end(prepared)
    let expected_rows = if certified_end == 8304 {
        baseline_rows()
    } else if certified_end == 12472 {
        interrupted_commit_rows()
    } else {
        fail .UnexpectedInterruptBoundary { found: certified_end }
    }
    let recovered_end = int4_probe.multisession_linux_publisher.verify_recovery_locked(
        database,
        lock_fd,
        control_fd,
        wal_fd,
        data_fd,
        relation(),
        expected_rows,
    )?
    if recovered_end != certified_end {
        fail ProbeError.RecoveredBoundaryMismatch { expected: certified_end, found: recovered_end }
    }
    recovered_end
}

"""
    insert_before_declaration(path, "fn reopen(root:", reopen_function, "staged locked interrupt reopen")

    main_modes = """        if args.len() == 2 && args[0] == "reopen-interrupt" {
            let recovered_end = reopen_interrupted(args[1])?
            let line = "MSL_RECOVERED_END="
            std.text.push_u64(mut line, recovered_end)
            line.push("\\n")
            std.sys.Stdio.write_out(std.bytes.of_str(line))?
            return
        }
        if args.len() == 6 && args[0] == "interrupt" {
            let event = args[1].clone()
            if event != "before_marker_write" && event != "after_marker_write" &&
                event != "after_marker_sync" && event != "post_reply" {
                fail .UnknownInterruptEvent { event }
            }
            let a_fd = std.num.parse_i32(args[2])?
            let b_fd = std.num.parse_i32(args[3])?
            let event_fd = std.num.parse_i32(args[4])?
            let root = args[5].clone()
            let certified_end = fresh(a_fd, b_fd, event_fd, root, event)?
            let line = "MSL_CERTIFIED_END="
            std.text.push_u64(mut line, certified_end)
            line.push("\\n")
            std.sys.Stdio.write_out(std.bytes.of_str(line))?
            return
        }
"""
    replace_in_declaration(
        path,
        "pub fn main()",
        "        let args = std.os.args()\n",
        "        let args = std.os.args()\n" + main_modes,
        "staged interrupt and reopen CLI modes",
    )
    replace_in_declaration(
        path,
        "pub fn main()",
        "let certified_end = fresh(a_fd, b_fd, event_fd, root)?\n",
        'let certified_end = fresh(a_fd, b_fd, event_fd, root, "none")?\n',
        "normal candidate disables staged stop",
    )


def stage_workspace(destination: Path) -> None:
    workspace_file = REPO_ROOT / "workspace.blood"
    if not workspace_file.is_file():
        fail(f"missing workspace manifest: {workspace_file}")
    shutil.copy2(workspace_file, destination / "workspace.blood")
    for relative in WORKSPACE_PATHS:
        source = REPO_ROOT / relative
        target = destination / relative
        if not source.is_dir():
            fail(f"missing workspace member: {source}")
        shutil.copytree(source, target)
    _patch_package_manifest(destination)
    _patch_linux_publish(destination)
    _patch_publisher_adapter(destination)
    _patch_candidate(destination)


def pinned_blood() -> Path:
    version_file = REPO_ROOT / "BLOOD_VERSION"
    version = _read(version_file, "Blood pin").strip()
    if version != PINNED_BLOOD:
        fail(f"unsupported Blood pin in BLOOD_VERSION: expected {PINNED_BLOOD}, found {version}")

    supplied = os.environ.get("BLOOD", str(Path.home() / ".blood/blood"))
    binary = Path(supplied).expanduser()
    if not binary.is_absolute():
        fail(f"BLOOD must be an absolute path: {supplied}")
    try:
        binary = binary.resolve(strict=True)
    except OSError as error:
        fail(f"BLOOD is unavailable at {binary}: {error}")
    if not binary.is_file() or not os.access(binary, os.X_OK):
        fail(f"BLOOD is not an executable regular file: {binary}")

    env = os.environ.copy()
    env["BLOOD_NO_VERDICT_CACHE"] = "1"
    try:
        result = subprocess.run(
            [str(binary), "--version"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"cannot check pinned Blood binary {binary}: {error}")
    actual = result.stdout.strip()
    if result.returncode != 0 or actual != PINNED_BLOOD_VERSION:
        fail(
            f"Blood pin mismatch: expected {PINNED_BLOOD_VERSION!r}, "
            f"exit={result.returncode}, stdout={actual!r}, stderr={result.stderr.strip()!r}"
        )
    return binary


def build(output_argument: str, *, release: bool = False) -> Path:
    supplied_output = Path(output_argument).expanduser()
    if not supplied_output.is_absolute():
        fail(f"output path must be absolute: {output_argument}")
    output = supplied_output.resolve(strict=False)
    if output.exists():
        fail(f"refusing to overwrite an existing output: {output}")
    if not output.parent.is_dir():
        fail(f"output parent directory does not exist: {output.parent}")
    blood = pinned_blood()

    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-multisession-interrupt-build-") as temporary:
        stage = Path(temporary).resolve(strict=True)
        try:
            stage_workspace(stage)
        except BuildError:
            raise
        except OSError as error:
            fail(f"cannot create private staged workspace: {error}")

        command = [str(blood), "build"]
        if release:
            command.append("--release")
        command.extend(
            [
                "int4_probe.multisession_candidate.main",
                "--offline",
                "-o",
                str(output),
            ]
        )
        env = os.environ.copy()
        env["BLOOD_NO_VERDICT_CACHE"] = "1"
        try:
            result = subprocess.run(
                command,
                cwd=stage,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=300,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            fail(f"could not build staged multi-session interrupt probe: {error}")
        if result.returncode != 0:
            profile = "release" if release else "normal"
            fail(
                f"pinned offline staged {profile} build failed\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )

    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success but output is not an executable file: {output}")
    return output


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true", help="build the optimized release profile")
    parser.add_argument("output", type=Path, help="new absolute executable path under an existing directory")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    output = build(str(args.output), release=args.release)
    profile = "release" if args.release else "normal"
    print(f"built private staged {profile} multi-session interrupt probe at {output}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BuildError as error:
        print(f"multi-session interrupt build failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
