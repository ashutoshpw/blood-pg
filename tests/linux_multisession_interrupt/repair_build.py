#!/usr/bin/env python3
"""Build private repair probes with a capped repair stop."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import build as publication_build  # noqa: E402


DATA_FILE_BYTES = 65_536
DATA_WRITE_REQUEST_CAP = 1_021
REPAIR_ENTRY = "int4_probe.multisession_candidate.main"
STARTUP_CANDIDATE_ENTRY = "int4_probe.multisession_startup_candidate.main"
REPAIR_STOP_PREFIX = b"MSR_STOP=partial_repair_write "


def fail(message: str) -> None:
    raise publication_build.BuildError(message)


def _replace_in_declaration(
    source: str,
    marker: str,
    anchor: str,
    replacement: str,
    label: str,
) -> str:
    start, end = publication_build._declaration_bounds(source, marker, label)
    region = source[start:end]
    updated = publication_build.replace_in_text(region, anchor, replacement, label)
    return source[:start] + updated + source[end:]


def _insert_before_declaration(source: str, marker: str, addition: str, label: str) -> str:
    start, _ = publication_build._declaration_bounds(source, marker, label)
    return source[:start] + addition + source[start:]


def _replace_exact_text(source: str, anchor: str, replacement: str, label: str) -> str:
    count = source.count(anchor)
    if count != 1:
        fail(f"source drift at {label}: expected one exact anchor, found {count}")
    return source.replace(anchor, replacement, 1)


def _stop_helper() -> str:
    return """fn stop_after_first_repair_write(
    offset: u64,
    requested: u64,
    written: u64,
) -> Result<(), Error> needs { std.os.Libc, std.sys.Process, std.sys.Stdio } {
    let line = "MSR_STOP=partial_repair_write offset="
    std.text.push_u64(mut line, offset)
    line.push(" requested=")
    std.text.push_u64(mut line, requested)
    line.push(" written=")
    std.text.push_u64(mut line, written)
    std.sys.Stdio.eprintln(line)
    let signal = try {
        std.sys.Process.kill(std.sys.Process.pid().to_u64(), std.os.SIGSTOP)?
    }
    match signal {
        .Ok(()) => .Ok(()),
        .Err(error) => .Err(.StopFailed { event: "partial_repair_write", error }),
    }
}

"""


def patch_linux_repair(stage: Path) -> None:
    path = stage / "src/storage/linux_repair.blood"
    try:
        source = path.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read staged Linux repair source: {error}")

    updated = _replace_exact_text(
        source,
        "    Compare\n}\n\n",
        "    Compare\n}\n\n"
        f"const DATA_WRITE_REQUEST_CAP: u64 = {DATA_WRITE_REQUEST_CAP}\n\n",
        "repair request cap",
    )
    updated = _replace_in_declaration(
        updated,
        "pub enum Error {",
        "    UnexpectedSyncStatus { phase: Phase, status: i32 }\n}",
        "    UnexpectedSyncStatus { phase: Phase, status: i32 }\n"
        "    StopFailed { event: str, error: std.os.Errno }\n}",
        "repair stop error",
    )
    updated = _insert_before_declaration(
        updated,
        "pub fn apply(",
        _stop_helper(),
        "repair stop helper",
    )
    updated = _replace_in_declaration(
        updated,
        "pub fn apply(",
        "    prepared: storage.redo_apply.PreparedRepair,\n"
        ") -> Result<VerifiedRepair, Error> needs { std.os.Libc } {\n",
        "    prepared: storage.redo_apply.PreparedRepair,\n"
        ") -> Result<VerifiedRepair, Error> needs { std.os.Libc, std.sys.Process, std.sys.Stdio } {\n",
        "repair stop capabilities",
    )
    updated = _replace_in_declaration(
        updated,
        "pub fn apply(",
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
        "        let write_result = try { data_fd.pwrite(target[offset..], offset)? }\n",
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
        "        let write_offset = offset\n"
        "        let request_size = if remaining < DATA_WRITE_REQUEST_CAP {\n"
        "            remaining\n"
        "        } else {\n"
        "            DATA_WRITE_REQUEST_CAP\n"
        "        }\n"
        "        let request = target[offset..offset + request_size]\n"
        "        let write_result = try { data_fd.pwrite(request, offset)? }\n",
        "capped repair syscall request",
    )
    updated = _replace_in_declaration(
        updated,
        "pub fn apply(",
        "        if written > remaining {\n"
        "            return .Err(.InvalidIoCount {\n"
        "                phase: .ImageWrite,\n"
        "                offset,\n"
        "                requested: remaining,\n"
        "                actual: written,\n"
        "            })\n"
        "        }\n"
        "        offset += written\n",
        "        if written > request_size {\n"
        "            return .Err(.InvalidIoCount {\n"
        "                phase: .ImageWrite,\n"
        "                offset,\n"
        "                requested: request_size,\n"
        "                actual: written,\n"
        "            })\n"
        "        }\n"
        "        offset += written\n"
        "        if write_offset == 0 && request_size == DATA_WRITE_REQUEST_CAP {\n"
        "            stop_after_first_repair_write(write_offset, request_size, written)?\n"
        "        }\n",
        "first successful capped repair write stop",
    )

    try:
        path.write_text(updated, encoding="utf-8")
    except OSError as error:
        fail(f"cannot write staged Linux repair source: {error}")


def _patch_publisher_recovery_capabilities(stage: Path) -> None:
    adapter = stage / "tests/int4/multisession_linux_publisher.blood"
    for marker in (
        "pub fn recover_verified_locked(",
        "pub fn seed_and_verify_locked(",
        "pub fn verify_recovery_locked(",
    ):
        publication_build.add_capabilities(
            adapter,
            marker,
            ("std.sys.Process", "std.sys.Stdio"),
            f"staged repair capability in {marker}",
        )


def _patch_recovery_capabilities(stage: Path) -> None:
    _patch_publisher_recovery_capabilities(stage)
    candidate = stage / "tests/int4/multisession_candidate.blood"
    for marker in (
        "fn reopen_interrupted(",
        "fn reopen_rows(",
        "fn reopen(",
        "fn reopen_deadlock(",
        "fn reopen_holder_disconnect(",
        "fn fresh(",
        "fn fresh_deadlock(",
        "fn fresh_holder_disconnect(",
        "pub fn main()",
    ):
        publication_build.add_capabilities(
            candidate,
            marker,
            ("std.sys.Process", "std.sys.Stdio"),
            f"staged repair capability in {marker}",
        )


def _patch_startup_candidate_capabilities(stage: Path) -> None:
    candidate = stage / "tests/int4/multisession_startup_candidate.blood"
    label = "staged startup-candidate repair capability"
    try:
        source = candidate.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read staged startup candidate source: {error}")
    for marker in ("fn execute(", "pub fn main()"):
        start, end = publication_build._declaration_bounds(source, marker, label)
        needs_blocks = re.findall(r"needs\s*\{[^}]*\}", source[start:end])
        if len(needs_blocks) != 1:
            fail(
                f"source drift at {label}: expected one needs block in {marker!r}, "
                f"found {len(needs_blocks)}"
            )

    _patch_publisher_recovery_capabilities(stage)
    for marker in ("fn execute(", "pub fn main()"):
        publication_build.add_capabilities(
            candidate,
            marker,
            ("std.sys.Process", "std.sys.Stdio"),
            f"{label} in {marker}",
        )


def _validate_startup_candidate_flow(stage: Path) -> None:
    candidate = stage / "tests/int4/multisession_startup_candidate.blood"
    try:
        source = candidate.read_text(encoding="utf-8")
        body = publication_build.declaration_text(
            source,
            "fn execute(",
            "staged startup-candidate recovery flow",
        )
    except OSError as error:
        fail(f"cannot read staged startup candidate source: {error}")

    anchors = (
        "let lock_fd = std.sys.Fs.open_mode_os(",
        "defer std.sys.Fs.close(move lock_fd)?",
        "std.sys.Fs.lock(lock_fd, .ExclusiveNonBlocking)?",
        "let startup_a = read_startup(a_fd, \"A\", deadline)?",
        "let startup_b = read_startup(b_fd, \"B\", deadline)?",
        "gated_event(event_fd, 80, 112, false, deadline)?",
        "recover_verified_locked(",
        "if recovery.certified_end != EXPECTED_END {",
        "if recovery.relation != relation() {",
        "if recovery.rows != expected_rows() {",
        "gated_event(event_fd, 82, 114, false, deadline)?",
        "let shared = shared_from_readback(recovery.relation, recovery.rows)?",
        "write_all(a_fd, startup_a.view_of(), deadline)?",
        "write_all(b_fd, startup_b.view_of(), deadline)?",
    )
    positions: list[int] = []
    for anchor in anchors:
        count = body.count(anchor)
        if count != 1:
            fail(
                "source drift at staged startup-candidate recovery flow: "
                f"expected one exact anchor {anchor!r}, found {count}"
            )
        positions.append(body.index(anchor))
    if positions != sorted(positions):
        fail("source drift at staged startup-candidate recovery flow: admission order changed")
    if (
        body.count("std.sys.Fs.lock(") != 1
        or "std.sys.Fs.unlock" in body
        or "std.sys.Fs.close(lock_fd" in body
        or "unlock" in body.lower()
    ):
        fail("source drift at staged startup-candidate recovery flow: lock lifetime changed")


def _patch_verified_reopen(stage: Path) -> None:
    path = stage / "tests/int4/multisession_candidate.blood"
    old = """    let recovered_end = int4_probe.multisession_linux_publisher.verify_recovery_locked(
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
"""
    new = """    let recovery = int4_probe.multisession_linux_publisher.recover_verified_locked(
        database,
        lock_fd,
        control_fd,
        wal_fd,
        data_fd,
        relation(),
        expected_rows,
    )?
    let recovered_end = recovery.certified_end
    if recovered_end != certified_end {
        fail ProbeError.RecoveredBoundaryMismatch { expected: certified_end, found: recovered_end }
    }
    if recovery.relation != relation() {
        fail int4_probe.multisession_linux_publisher.FixtureError.RelationMismatch
    }
    if recovery.rows != expected_rows {
        fail int4_probe.multisession_linux_publisher.FixtureError.RecoveredRowsMismatch
    }
    recovered_end
"""
    publication_build.replace_in_declaration(
        path,
        "fn reopen_interrupted(",
        old,
        new,
        "staged typed locked recovery result",
    )


def _repair_main() -> str:
    return """pub fn main() needs { std.os.Libc, std.sys.Fs, std.sys.Process, std.sys.Stdio } fails {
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
    provide { std.sys.Host } {
        let args = std.os.args()
        if args.len() != 2 {
            fail ProbeError.Arguments { count: args.len() }
        }
        let mode = args[0].clone()
        if mode != "reopen-interrupt" { fail ProbeError.UnknownMode { mode } }
        let recovered_end = reopen_interrupted(args[1])?
        let line = "MSL_RECOVERED_END="
        std.text.push_u64(mut line, recovered_end)
        line.push("\n")
        std.sys.Stdio.write_out(std.bytes.of_str(line))?
    }
}

"""


def patch_repair_entrypoint(stage: Path) -> None:
    path = stage / "tests/int4/multisession_candidate.blood"
    publication_build.replace_in_declaration(
        path,
        "pub fn main()",
        "pub fn main()",
        "fn publication_main()",
        "recovery-only staged main replaces publication main entry",
    )
    publication_build.insert_before_declaration(
        path,
        "fn publication_main(",
        _repair_main(),
        "recovery-only repair entrypoint",
    )


def _stage_repair_instrumentation(destination: Path) -> None:
    publication_build.stage_workspace(destination)
    patch_linux_repair(destination)


def stage_workspace(destination: Path) -> None:
    _stage_repair_instrumentation(destination)
    _patch_verified_reopen(destination)
    _patch_recovery_capabilities(destination)
    patch_repair_entrypoint(destination)


def stage_startup_candidate_workspace(destination: Path) -> None:
    """Stage the actual two-peer startup entry with the capped repair stop."""

    _stage_repair_instrumentation(destination)
    _validate_startup_candidate_flow(destination)
    _patch_startup_candidate_capabilities(destination)


def parse_repair_stop(stderr: bytes) -> int:
    prefix = REPAIR_STOP_PREFIX
    if not stderr.endswith(b"\n") or stderr.count(b"\n") != 1:
        fail(f"repair stop stderr must contain exactly one newline-terminated marker, got {stderr!r}")
    line = stderr[:-1]
    if not line.startswith(prefix):
        fail(f"repair stop stderr has the wrong marker, got {stderr!r}")
    fields = line[len(prefix) :].split(b" ")
    if len(fields) != 3:
        fail(f"repair stop marker has the wrong field count, got {stderr!r}")

    parsed: dict[bytes, int] = {}
    for expected_name, field in zip((b"offset", b"requested", b"written"), fields, strict=True):
        key, separator, raw_value = field.partition(b"=")
        if separator != b"=" or key != expected_name:
            fail(f"repair stop marker has an invalid field, got {stderr!r}")
        if not raw_value or any(byte < ord("0") or byte > ord("9") for byte in raw_value):
            fail(f"repair stop marker has a nondecimal field, got {stderr!r}")
        if len(raw_value) > 1 and raw_value.startswith(b"0"):
            fail(f"repair stop marker has a noncanonical number, got {stderr!r}")
        parsed[key] = int(raw_value)

    if parsed[b"offset"] != 0:
        fail(f"repair stop began at offset {parsed[b'offset']}, expected 0")
    if parsed[b"requested"] != DATA_WRITE_REQUEST_CAP:
        fail(
            f"repair stop requested {parsed[b'requested']} bytes, "
            f"expected {DATA_WRITE_REQUEST_CAP}"
        )
    if parsed[b"written"] != DATA_WRITE_REQUEST_CAP:
        fail(
            f"repair stop wrote {parsed[b'written']} bytes, "
            f"expected {DATA_WRITE_REQUEST_CAP}"
        )
    return parsed[b"written"]


def dirty_complement(expected: bytes) -> bytes:
    if len(expected) != DATA_FILE_BYTES:
        fail(f"expected repair image has {len(expected)} bytes, expected {DATA_FILE_BYTES}")
    dirty = bytes(byte ^ 0xFF for byte in expected)
    if any(left == right for left, right in zip(expected, dirty, strict=True)):
        fail("complement dirty image failed to differ at every byte")
    return dirty


def verify_partial_image(expected: bytes, dirty: bytes, observed: bytes, written: int) -> None:
    for label, image in (("expected", expected), ("dirty", dirty), ("observed", observed)):
        if len(image) != DATA_FILE_BYTES:
            fail(f"{label} repair image has {len(image)} bytes, expected {DATA_FILE_BYTES}")
    if written != DATA_WRITE_REQUEST_CAP:
        fail(f"partial repair wrote {written} bytes, expected {DATA_WRITE_REQUEST_CAP}")
    if any(left == right for left, right in zip(expected, dirty, strict=True)):
        fail("dirty image must differ from the expected repair image at every byte")
    if expected[:written] == dirty[:written]:
        fail("repair prefix is a no-op")
    if observed == dirty:
        fail("repair made no visible prefix write")
    if observed == expected:
        fail("repair image is complete instead of a partial prefix")
    if observed[:written] != expected[:written]:
        fail("observed repair prefix does not match the independently derived image")
    if observed[written:] != dirty[written:]:
        fail("bytes after the repair prefix changed")
    if observed != expected[:written] + dirty[written:]:
        fail("observed image does not satisfy the exact partial-repair equation")


def _validate_output(output_argument: Path) -> Path:
    if not output_argument.is_absolute():
        fail(f"output path must be absolute: {output_argument}")
    output = output_argument.resolve(strict=False)
    if output.exists():
        fail(f"refusing to overwrite an existing output: {output}")
    if not output.parent.is_dir():
        fail(f"output parent directory does not exist: {output.parent}")
    return output


def build(
    output_argument: Path,
    *,
    release: bool = False,
    startup_candidate: bool = False,
) -> Path:
    output = _validate_output(output_argument)
    stage = output.parent / f"{output.name}-stage"
    if stage.exists():
        fail(f"refusing to overwrite an existing staged workspace: {stage}")
    blood = publication_build.pinned_blood()
    entry = STARTUP_CANDIDATE_ENTRY if startup_candidate else REPAIR_ENTRY
    try:
        stage.mkdir(mode=0o700)
        if startup_candidate:
            stage_startup_candidate_workspace(stage)
        else:
            stage_workspace(stage)
        command = [str(blood), "build"]
        if release:
            command.append("--release")
        command.extend((entry, "--offline", "-o", str(output)))
        environment = os.environ.copy()
        environment["BLOOD_NO_VERDICT_CACHE"] = "1"
        result = subprocess.run(
            command,
            cwd=stage,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=300,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        fail(f"could not build staged repair probe: {error}")
    except publication_build.BuildError:
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        raise
    except BaseException:
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        raise

    if result.returncode != 0:
        profile = "release" if release else "normal"
        kind = "startup-candidate" if startup_candidate else "recovery-only"
        fail(
            f"pinned offline staged {profile} {kind} repair build failed\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}\n"
            f"staged source: {stage}"
        )
    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success but output is not an executable file: {output}")
    try:
        shutil.rmtree(stage)
    except OSError as error:
        fail(f"could not remove successful staged workspace at {stage}: {error}")
    return output


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true", help="build the optimized release profile")
    parser.add_argument(
        "--startup-candidate",
        action="store_true",
        help="build the two-peer startup entrypoint with the same staged repair stop",
    )
    parser.add_argument("output", type=Path, help="new absolute executable path under an existing directory")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    output = build(
        args.output.expanduser(),
        release=args.release,
        startup_candidate=args.startup_candidate,
    )
    profile = "release" if args.release else "normal"
    kind = "startup-candidate" if args.startup_candidate else "recovery-only"
    print(f"built private {kind} {profile} repair probe at {output}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except publication_build.BuildError as error:
        print(f"multi-session staged repair build failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
