#!/usr/bin/env python3
"""Build clean and bounded-write staged copies of the Linux probe."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys


REPO_ROOT = Path(__file__).resolve().parents[2]
INTERRUPT_DIR = REPO_ROOT / "tests/linux_interrupt"
if str(INTERRUPT_DIR) not in sys.path:
    sys.path.insert(0, str(INTERRUPT_DIR))

import build as interrupt_build


PARTIAL_PUBLICATION_EVENTS = '        event == "before_reply" || event == "after_reply"\n'
PARTIAL_REPAIR_EVENTS = (
    '    event == "before_repair_write" || event == "after_repair_write" ||\n'
    '        event == "before_repair_sync" || event == "after_repair_sync"\n'
)


def fail(message: str) -> None:
    raise interrupt_build.BuildError(message)


def replace_exact(
    path: Path,
    anchor: str,
    replacement: str,
    label: str,
    *,
    expected_count: int = 1,
) -> None:
    interrupt_build.replace_exact(
        path,
        anchor,
        replacement,
        label,
        expected_count=expected_count,
    )


def patch_partial_probe(stage: Path) -> None:
    probe = stage / "tests/int4/linux.blood"
    replace_exact(
        probe,
        PARTIAL_PUBLICATION_EVENTS,
        '        event == "before_reply" || event == "after_reply" ||\n'
        '        event == "partial_wal_write" || event == "partial_body_write"\n',
        "partial publication event allowlist",
    )
    replace_exact(
        probe,
        PARTIAL_REPAIR_EVENTS,
        '        event == "before_repair_write" || event == "after_repair_write" ||\n'
        '        event == "before_repair_sync" || event == "after_repair_sync" ||\n'
        '        event == "partial_repair_write"\n',
        "partial repair event allowlist",
    )


def patch_partial_publish(stage: Path) -> None:
    source = stage / "src/storage/linux_publish.blood"
    replace_exact(
        source,
        "pub const WAL_CAPACITY: u64 = storage.wal_publish.WAL_CAPACITY\n",
        "pub const WAL_CAPACITY: u64 = storage.wal_publish.WAL_CAPACITY\n"
        "const WAL_WRITE_REQUEST_CAP: u64 = 389\n"
        "const BODY_WRITE_REQUEST_CAP: u64 = 11\n",
        "bounded publication request constants",
    )
    replace_exact(
        source,
        "    write_all_at(wal_fd, append_offset, transaction_bytes, .WalWrite)?\n",
        "    write_all_at(\n"
        "        wal_fd, append_offset, transaction_bytes, .WalWrite,\n"
        "        instrument_fresh, publication_number, event,\n"
        "    )?\n",
        "bounded WAL write call",
    )
    replace_exact(
        source,
        "        .ControlBodyWrite,\n    )?\n",
        "        .ControlBodyWrite,\n"
        "        instrument_fresh, publication_number, event,\n"
        "    )?\n",
        "bounded control body write call",
    )
    replace_exact(
        source,
        "    write_all_at(control_fd, control_slot.marker_offset, marker, .MarkerWrite)?\n",
        "    write_all_at(\n"
        "        control_fd, control_slot.marker_offset, marker, .MarkerWrite,\n"
        "        instrument_fresh, publication_number, event,\n"
        "    )?\n",
        "bounded marker write call",
    )
    replace_exact(
        source,
        "    phase: Phase,\n) -> Result<(), PublishError> needs { std.sys.Fs } {\n",
        "    phase: Phase,\n"
        "    instrument_fresh: bool,\n"
        "    publication_number: u64,\n"
        "    event: str,\n"
        ") -> Result<(), PublishError> needs { std.sys.Fs, std.os.Libc, std.sys.Process } {\n",
        "bounded positional write helper signature",
    )
    replace_exact(
        source,
        "        let remaining = bytes.len() - transferred\n"
        "        let at = offset + transferred\n"
        "        let write_result = try { std.sys.Fs.write_at(fd, at, bytes[transferred..])? }\n",
        "        let remaining = bytes.len() - transferred\n"
        "        let request_size = if phase == .WalWrite {\n"
        "            if remaining < WAL_WRITE_REQUEST_CAP { remaining } else { WAL_WRITE_REQUEST_CAP }\n"
        "        } else if phase == .ControlBodyWrite {\n"
        "            if remaining < BODY_WRITE_REQUEST_CAP { remaining } else { BODY_WRITE_REQUEST_CAP }\n"
        "        } else {\n"
        "            remaining\n"
        "        }\n"
        "        let at = offset + transferred\n"
        "        let request = bytes[transferred..transferred + request_size]\n"
        "        let write_result = try { std.sys.Fs.write_at(fd, at, request)? }\n",
        "capped publication syscall slices",
    )
    replace_exact(
        source,
        "        if count > remaining {\n"
        "            return .Err(.InvalidWriteCount {\n"
        "                phase,\n"
        "                offset: at,\n"
        "                requested: remaining,\n"
        "                reported: count,\n"
        "            })\n"
        "        }\n"
        "        transferred += count\n",
        "        if count > request_size {\n"
        "            return .Err(.InvalidWriteCount {\n"
        "                phase,\n"
        "                offset: at,\n"
        "                requested: request_size,\n"
        "                reported: count,\n"
        "            })\n"
        "        }\n"
        "        transferred += count\n"
        "        if instrument_fresh && publication_number == 3 && phase == .WalWrite &&\n"
        '            event == "partial_wal_write" {\n'
        '            stop_at("partial_wal_write", true)?\n'
        "        }\n"
        "        if instrument_fresh && publication_number == 3 && phase == .ControlBodyWrite &&\n"
        '            event == "partial_body_write" {\n'
        '            stop_at("partial_body_write", true)?\n'
        "        }\n",
        "first successful publication syscall stop",
    )


def patch_partial_repair(stage: Path) -> None:
    source = stage / "src/storage/linux_repair.blood"
    replace_exact(
        source,
        "namespace storage.linux_repair\n",
        "namespace storage.linux_repair\n\n"
        "const DATA_WRITE_REQUEST_CAP: u64 = 1021\n",
        "unaligned data repair request constant",
    )
    replace_exact(
        source,
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
        "        if offset == 0 {\n"
        '            stop_at("before_repair_write", instrument_reopen && event == "before_repair_write")?\n'
        "        }\n"
        "        let write_result = try { data_fd.pwrite(target[offset..], offset)? }\n",
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
        "        let request_size = if remaining < DATA_WRITE_REQUEST_CAP {\n"
        "            remaining\n"
        "        } else {\n"
        "            DATA_WRITE_REQUEST_CAP\n"
        "        }\n"
        "        let request = target[offset..offset + request_size]\n"
        "        let write_result = try { data_fd.pwrite(request, offset)? }\n",
        "capped data repair syscall slices",
    )
    replace_exact(
        source,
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
        '        if instrument_reopen && event == "partial_repair_write" {\n'
        '            stop_at("partial_repair_write", true)?\n'
        "        }\n",
        "first successful repair syscall stop",
    )


def build(output: Path, *, partial: bool) -> Path:
    if not output.is_absolute():
        fail(f"output path must be absolute: {output}")
    output = output.resolve(strict=False)
    if output.exists():
        fail(f"refusing to overwrite an existing output: {output}")
    if not output.parent.is_dir():
        fail(f"output parent directory does not exist: {output.parent}")

    blood = interrupt_build.pinned_blood()
    stage = output.parent / (output.name + "-stage")
    if stage.exists():
        fail(f"refusing to overwrite an existing staged workspace: {stage}")
    stage.mkdir(mode=0o700)
    try:
        interrupt_build.stage_workspace(stage)
        if partial:
            patch_partial_probe(stage)
            patch_partial_publish(stage)
            patch_partial_repair(stage)
        env = os.environ.copy()
        env["BLOOD_NO_VERDICT_CACHE"] = "1"
        try:
            result = subprocess.run(
                [str(blood), "build", "int4_probe.linux.main", "--offline", "-o", str(output)],
                cwd=stage,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=300,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            fail(f"could not build staged int4_probe.linux.main: {error}")
        if result.returncode != 0:
            fail(
                f"pinned offline staged build failed for {'partial' if partial else 'clean'} binary\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )
        if not output.is_file() or not os.access(output, os.X_OK):
            fail(f"Blood reported success but output is not an executable file: {output}")
    except (KeyboardInterrupt, SystemExit):
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        raise
    except interrupt_build.BuildError:
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        raise
    except Exception as error:
        print(f"preserving failed staged workspace at {stage}", file=sys.stderr)
        fail(f"could not prepare or build private staged workspace: {error}")

    try:
        shutil.rmtree(stage)
    except OSError as error:
        fail(f"could not remove successful staged workspace at {stage}: {error}")
    return output


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_partial/build.py ABSOLUTE_CLEAN_OUTPUT ABSOLUTE_PARTIAL_OUTPUT")
    clean = build(Path(args[0]).expanduser(), partial=False)
    partial = build(Path(args[1]).expanduser(), partial=True)
    print(f"built clean staged probe at {clean}")
    print(f"built capped staged probe at {partial}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except interrupt_build.BuildError as error:
        print(f"linux partial build failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
