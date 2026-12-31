#!/usr/bin/env python3
"""Build a private, test-only instrumented copy of int4_probe.linux.main."""

from __future__ import annotations

import os
from pathlib import Path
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


class BuildError(RuntimeError):
    """A checked build or source-anchor failure."""


def fail(message: str) -> None:
    raise BuildError(message)


def replace_exact(
    path: Path,
    anchor: str,
    replacement: str,
    label: str,
    *,
    expected_count: int = 1,
    occurrence: int = 0,
) -> None:
    try:
        source = path.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read staged source for {label}: {error}")
    count = source.count(anchor)
    if count != expected_count or not 0 <= occurrence < count:
        fail(
            f"source drift at {label}: expected {expected_count} exact anchors, "
            f"found {count}; requested occurrence {occurrence}"
        )
    start = 0
    for _ in range(occurrence):
        start = source.find(anchor, start) + len(anchor)
    position = source.find(anchor, start)
    if position < 0:
        fail(f"source drift at {label}: selected exact anchor is missing")
    source = source[:position] + replacement + source[position + len(anchor) :]
    try:
        path.write_text(source, encoding="utf-8")
    except OSError as error:
        fail(f"cannot write staged source for {label}: {error}")


def patch_package_manifest(stage: Path) -> None:
    manifest = stage / "tests/int4/package.blood"
    replace_exact(
        manifest,
        "caps: [.Env, .Fs, .Stdio, .Net, .Clock]",
        "caps: [.Env, .Fs, .Stdio, .Net, .Clock, .Process]",
        "test-only process capability",
    )
    replace_exact(
        manifest,
        'Dep { name: "storage", source: .Path { path: "../../src/storage" }, caps: [.Fs] }',
        'Dep { name: "storage", source: .Path { path: "../../src/storage" }, caps: [.Fs, .Process] }',
        "test-only storage process capability",
    )


def patch_linux_probe(stage: Path) -> None:
    probe = stage / "tests/int4/linux.blood"

    replace_exact(
        probe,
        '    UnknownMode { mode: str }\n',
        '    UnknownMode { mode: str }\n'
        '    UnknownEvent { event: str }\n'
        '    EventModeMismatch { event: str }\n'
        '    StopFailed { event: str, error: std.os.Errno }\n',
        "probe event errors",
    )
    replace_exact(
        probe,
        "fn validate_root(root: str) -> () needs { std.sys.Fs } fails { Error, std.sys.IoError, storage.linux_files.Error } {\n",
        """fn publication_event(event: str) -> bool {
    event == "before_wal_write" || event == "after_wal_write" ||
        event == "before_wal_sync" || event == "after_wal_sync" ||
        event == "before_body_write" || event == "after_body_write" ||
        event == "before_body_sync" || event == "after_body_sync" ||
        event == "before_marker_write" || event == "after_marker_write" ||
        event == "before_marker_sync" || event == "after_marker_sync" ||
        event == "before_reply" || event == "after_reply"
}

fn repair_event(event: str) -> bool {
    event == "before_repair_write" || event == "after_repair_write" ||
        event == "before_repair_sync" || event == "after_repair_sync"
}

fn validate_event(event: str, is_fresh: bool) -> () fails { Error } {
    let is_publication = publication_event(event)
    let is_repair = repair_event(event)
    if event != "none" && !is_publication && !is_repair {
        fail .UnknownEvent { event: event.clone() }
    }
    if is_publication && !is_fresh || is_repair && is_fresh {
        fail .EventModeMismatch { event: event.clone() }
    }
}

fn stop_reply(boundary: str, selected: bool) -> Result<(), Error> needs { std.os.Libc, std.sys.Process } {
    if selected {
        std.os.write_stderr(std.bytes.of_str("STOP ${boundary}\\n"))
        let signal = try { std.sys.Process.kill(std.sys.Process.pid().to_u64(), std.os.SIGSTOP)? }
        match signal {
            .Ok(()) => .Ok(()),
            .Err(error) => .Err(.StopFailed { event: boundary.clone(), error }),
        }
    } else {
        .Ok(())
    }
}

fn validate_root(root: str) -> () needs { std.sys.Fs } fails { Error, std.sys.IoError, storage.linux_files.Error } {
""",
        "probe test-only event interface",
    )
    replace_exact(
        probe,
        "    data_fd: std.os.Fd,\n) -> bloodpg.session.TransactionEngine needs { std.os.Libc, std.sys.Fs } fails {\n",
        "    data_fd: std.os.Fd,\n    is_reopen: bool,\n    event: str,\n) -> bloodpg.session.TransactionEngine needs { std.os.Libc, std.sys.Fs, std.sys.Process } fails {\n",
        "reopen repair selection arguments",
    )
    replace_exact(
        probe,
        "    let verified = storage.linux_repair.apply(data_fd.borrow(), prepared)?\n",
        "    let verified = storage.linux_repair.apply(data_fd.borrow(), prepared, is_reopen, event)?\n",
        "repair hook call",
    )
    replace_exact(
        probe,
        "    input: [u8],\n) -> Vec<u8> needs { std.sys.Fs } fails {\n",
        "    input: [u8],\n    event: str,\n    instrument_fresh: bool,\n) -> () needs { std.sys.Fs, std.sys.Stdio, std.os.Libc, std.sys.Process } fails {\n",
        "streaming replay signature",
    )
    replace_exact(
        probe,
        "    let output = std.bytes.Bytes.new()\n    let offset = 0u64\n",
        "    let output_bytes = 0u64\n    let publication_count = 0u64\n    let reply_count = 0u64\n    let offset = 0u64\n",
        "incremental reply counters",
    )
    replace_exact(
        probe,
        "                return output.into_vec()\n",
        "                return\n",
        "streaming replay termination",
    )
    replace_exact(
        probe,
        "                if bytes.len() > MAX_OUTPUT_BYTES - output.len() {\n",
        "                if bytes.len() > MAX_OUTPUT_BYTES - output_bytes {\n",
        "streaming output bound",
    )
    replace_exact(
        probe,
        "                        let outcome = storage.linux_publish.publish(\n                            control_fd,\n                            wal_fd,\n                            transaction_bytes,\n                        )?\n",
        "                        publication_count += 1\n"
        "                        let outcome = storage.linux_publish.publish(\n"
        "                            control_fd,\n"
        "                            wal_fd,\n"
        "                            transaction_bytes,\n"
        "                            instrument_fresh,\n"
        "                            publication_count,\n"
        "                            event,\n"
        "                        )?\n",
        "third fresh publication hook call",
    )
    replace_exact(
        probe,
        "                engine = proposed\n                output.push_bytes(bytes)\n                offset += consumed\n",
        """                engine = proposed
                output_bytes += bytes.len()
                reply_count += 1
                if reply_count == 7 {
                    stop_reply("before_reply", instrument_fresh && event == "before_reply")?
                }
                std.sys.Stdio.write_out(bytes)?
                if reply_count == 7 {
                    stop_reply("after_reply", instrument_fresh && event == "after_reply")?
                }
                offset += consumed
""",
        "reply emission and seventh-reply hooks",
    )
    replace_exact(
        probe,
        "fn fresh(root: str, input: [u8]) -> Vec<u8> needs { std.os.Libc, std.sys.Fs } fails {\n",
        "fn fresh(root: str, input: [u8], event: str) -> () needs { std.os.Libc, std.sys.Fs, std.sys.Process, std.sys.Stdio } fails {\n",
        "fresh event argument",
    )
    replace_exact(
        probe,
        "    let engine = admit(database, lock_fd, control_fd, wal_fd, data_fd)?\n    replay(mut engine, database, lock_fd, control_fd, wal_fd, data_fd, input)?\n",
        "    let engine = admit(database, lock_fd, control_fd, wal_fd, data_fd, false, event)?\n"
        "    replay(mut engine, database, lock_fd, control_fd, wal_fd, data_fd, input, event, true)?\n",
        "fresh replay instrumentation mode",
        expected_count=2,
    )
    replace_exact(
        probe,
        "fn reopen(root: str, input: [u8]) -> Vec<u8> needs { std.os.Libc, std.sys.Fs } fails {\n",
        "fn reopen(root: str, input: [u8], event: str) -> () needs { std.os.Libc, std.sys.Fs, std.sys.Process, std.sys.Stdio } fails {\n",
        "reopen event argument",
    )
    replace_exact(
        probe,
        "    let engine = admit(database, lock_fd, control_fd, wal_fd, data_fd)?\n    replay(mut engine, database, lock_fd, control_fd, wal_fd, data_fd, input)?\n",
        "    let engine = admit(database, lock_fd, control_fd, wal_fd, data_fd, true, event)?\n"
        "    replay(mut engine, database, lock_fd, control_fd, wal_fd, data_fd, input, event, false)?\n",
        "reopen replay instrumentation mode",
        expected_count=1,
    )
    replace_exact(
        probe,
        "pub fn main() needs { std.os.Libc } fails {\n",
        "pub fn main() needs { std.os.Libc, std.sys.Process } fails {\n",
        "probe process capability",
    )
    replace_exact(
        probe,
        "    bloodpg.session.transaction_state.RestoreError,\n    Error,\n} {\n    provide { std.sys.Host } {\n        let arguments = std.os.args()\n        if arguments.len() != 2 { fail .WrongArgumentCount { count: arguments.len() } }\n        let mode = arguments[0].clone()\n        let root = arguments[1].clone()\n",
        "    bloodpg.session.transaction_state.RestoreError,\n    Error,\n} {\n    provide { std.sys.Host } {\n        let arguments = std.os.args()\n        if arguments.len() != 3 { fail .WrongArgumentCount { count: arguments.len() } }\n        let mode = arguments[0].clone()\n        let root = arguments[1].clone()\n        let event = arguments[2].clone()\n",
        "three-argument test entry",
    )
    replace_exact(
        probe,
        "        let input = std.sys.Stdio.read_all_bytes(MAX_INPUT_BYTES)?\n        let output = if is_fresh {\n            fresh(root, input.view_of())?\n        } else {\n            reopen(root, input.view_of())?\n        }\n        std.sys.Stdio.write_out(output)?\n",
        "        validate_event(event, is_fresh)?\n"
        "        let input = std.sys.Stdio.read_all_bytes(MAX_INPUT_BYTES)?\n"
        "        if is_fresh {\n"
        "            fresh(root, input.view_of(), event)?\n"
        "        } else {\n"
        "            reopen(root, input.view_of(), event)?\n"
        "        }\n",
        "incremental main dispatch",
    )


def patch_linux_socket(stage: Path) -> None:
    probe = stage / "tests/int4/linux_socket.blood"
    replace_exact(
        probe,
        "    let engine = int4_probe.linux.admit(database, lock_fd, control_fd, wal_fd, data_fd)?\n",
        "    let engine = int4_probe.linux.admit(\n"
        "        database,\n"
        "        lock_fd,\n"
        "        control_fd,\n"
        "        wal_fd,\n"
        "        data_fd,\n"
        "        !is_fresh,\n"
        '        "none",\n'
        "    )?\n",
        "shared lifecycle helper staged arguments",
    )


def patch_linux_publish(stage: Path) -> None:
    source = stage / "src/storage/linux_publish.blood"
    replace_exact(
        source,
        "    InvalidWriteCount { phase: Phase, offset: u64, requested: u64, reported: u64 },\n}\n",
        "    InvalidWriteCount { phase: Phase, offset: u64, requested: u64, reported: u64 },\n"
        "    StopFailed { event: str, error: std.os.Errno },\n"
        "}\n",
        "publication stop error type",
    )
    replace_exact(
        source,
        "/// Validate descriptors' current file contents and publish one exact transaction.\n",
        """fn stop_at(boundary: str, selected: bool) -> Result<(), PublishError> needs { std.os.Libc, std.sys.Process } {
    if selected {
        std.os.write_stderr(std.bytes.of_str("STOP ${boundary}\\n"))
        let signal = try { std.sys.Process.kill(std.sys.Process.pid().to_u64(), std.os.SIGSTOP)? }
        match signal {
            .Ok(()) => .Ok(()),
            .Err(error) => .Err(.StopFailed { event: boundary.clone(), error }),
        }
    } else {
        .Ok(())
    }
}

/// Validate descriptors' current file contents and publish one exact transaction.
""",
        "publication stop helper",
    )
    replace_exact(
        source,
        "    transaction_bytes: [u8],\n) -> Result<Outcome, PublishError> needs { std.sys.Fs } {\n",
        "    transaction_bytes: [u8],\n"
        "    instrument_fresh: bool,\n"
        "    publication_number: u64,\n"
        "    event: str,\n"
        ") -> Result<Outcome, PublishError> needs { std.sys.Fs, std.os.Libc, std.sys.Process } {\n",
        "publication hook parameters",
    )
    phase_blocks = (
        (
            "    write_all_at(wal_fd, append_offset, transaction_bytes, .WalWrite)?\n",
            "    stop_at(\"before_wal_write\", instrument_fresh && publication_number == 3 && event == \"before_wal_write\")?\n"
            "    write_all_at(wal_fd, append_offset, transaction_bytes, .WalWrite)?\n"
            "    stop_at(\"after_wal_write\", instrument_fresh && publication_number == 3 && event == \"after_wal_write\")?\n",
            "WAL write boundaries",
        ),
        (
            "    stable_barrier(wal_fd, .WalSync)?\n",
            "    stop_at(\"before_wal_sync\", instrument_fresh && publication_number == 3 && event == \"before_wal_sync\")?\n"
            "    stable_barrier(wal_fd, .WalSync)?\n"
            "    stop_at(\"after_wal_sync\", instrument_fresh && publication_number == 3 && event == \"after_wal_sync\")?\n",
            "WAL sync boundaries",
        ),
        (
            "    write_all_at(\n        control_fd,\n        control_slot.slot_offset,\n        control_slot.body,\n        .ControlBodyWrite,\n    )?\n",
            "    stop_at(\"before_body_write\", instrument_fresh && publication_number == 3 && event == \"before_body_write\")?\n"
            "    write_all_at(\n        control_fd,\n        control_slot.slot_offset,\n        control_slot.body,\n        .ControlBodyWrite,\n    )?\n"
            "    stop_at(\"after_body_write\", instrument_fresh && publication_number == 3 && event == \"after_body_write\")?\n",
            "control body write boundaries",
        ),
        (
            "    stable_barrier(control_fd, .ControlBodySync)?\n",
            "    stop_at(\"before_body_sync\", instrument_fresh && publication_number == 3 && event == \"before_body_sync\")?\n"
            "    stable_barrier(control_fd, .ControlBodySync)?\n"
            "    stop_at(\"after_body_sync\", instrument_fresh && publication_number == 3 && event == \"after_body_sync\")?\n",
            "control body sync boundaries",
        ),
        (
            "    write_all_at(control_fd, control_slot.marker_offset, marker, .MarkerWrite)?\n",
            "    stop_at(\"before_marker_write\", instrument_fresh && publication_number == 3 && event == \"before_marker_write\")?\n"
            "    write_all_at(control_fd, control_slot.marker_offset, marker, .MarkerWrite)?\n"
            "    stop_at(\"after_marker_write\", instrument_fresh && publication_number == 3 && event == \"after_marker_write\")?\n",
            "marker write boundaries",
        ),
        (
            "    stable_barrier(control_fd, .MarkerSync)?\n",
            "    stop_at(\"before_marker_sync\", instrument_fresh && publication_number == 3 && event == \"before_marker_sync\")?\n"
            "    stable_barrier(control_fd, .MarkerSync)?\n"
            "    stop_at(\"after_marker_sync\", instrument_fresh && publication_number == 3 && event == \"after_marker_sync\")?\n",
            "marker sync boundaries",
        ),
    )
    for anchor, replacement, label in phase_blocks:
        replace_exact(source, anchor, replacement, label)


def patch_linux_repair(stage: Path) -> None:
    source = stage / "src/storage/linux_repair.blood"
    replace_exact(
        source,
        "    UnexpectedSyncStatus { phase: Phase, status: i32 }\n}\n",
        "    UnexpectedSyncStatus { phase: Phase, status: i32 }\n"
        "    StopFailed { event: str, error: std.os.Errno }\n"
        "}\n",
        "repair stop error type",
    )
    replace_exact(
        source,
        "/// Write a sealed, validated redo image to a borrowed Linux regular-file\n",
        """fn stop_at(boundary: str, selected: bool) -> Result<(), Error> needs { std.os.Libc, std.sys.Process } {
    if selected {
        std.os.write_stderr(std.bytes.of_str("STOP ${boundary}\\n"))
        let signal = try { std.sys.Process.kill(std.sys.Process.pid().to_u64(), std.os.SIGSTOP)? }
        match signal {
            .Ok(()) => .Ok(()),
            .Err(error) => .Err(.StopFailed { event: boundary.clone(), error }),
        }
    } else {
        .Ok(())
    }
}

/// Write a sealed, validated redo image to a borrowed Linux regular-file
""",
        "repair stop helper",
    )
    replace_exact(
        source,
        "    prepared: storage.redo_apply.PreparedRepair,\n) -> Result<VerifiedRepair, Error> needs { std.os.Libc } {\n",
        "    prepared: storage.redo_apply.PreparedRepair,\n"
        "    instrument_reopen: bool,\n"
        "    event: str,\n"
        ") -> Result<VerifiedRepair, Error> needs { std.os.Libc, std.sys.Process } {\n",
        "repair hook parameters",
    )
    replace_exact(
        source,
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n        let write_result = try { data_fd.pwrite(target[offset..], offset)? }\n",
        "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
        "        if offset == 0 {\n"
        "            stop_at(\"before_repair_write\", instrument_reopen && event == \"before_repair_write\")?\n"
        "        }\n"
        "        let write_result = try { data_fd.pwrite(target[offset..], offset)? }\n",
        "first repair write boundary",
    )
    replace_exact(
        source,
        "        offset += written\n    }\n\n    let sync_result = try { std.os.Libc.fsync(data_fd.raw_fd())? }\n",
        "        offset += written\n"
        "    }\n"
        "    stop_at(\"after_repair_write\", instrument_reopen && event == \"after_repair_write\")?\n"
        "    stop_at(\"before_repair_sync\", instrument_reopen && event == \"before_repair_sync\")?\n\n"
        "    let sync_result = try { std.os.Libc.fsync(data_fd.raw_fd())? }\n",
        "repair write and sync boundaries",
    )
    replace_exact(
        source,
        "    let readback = std.bytes.Bytes.with_capacity(storage.redo_apply.DATA_FILE_BYTES)\n",
        "    stop_at(\"after_repair_sync\", instrument_reopen && event == \"after_repair_sync\")?\n\n"
        "    let readback = std.bytes.Bytes.with_capacity(storage.redo_apply.DATA_FILE_BYTES)\n",
        "repair post-sync boundary",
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
    patch_package_manifest(destination)
    patch_linux_probe(destination)
    patch_linux_socket(destination)
    patch_linux_publish(destination)
    patch_linux_repair(destination)


def pinned_blood() -> Path:
    version_file = REPO_ROOT / "BLOOD_VERSION"
    try:
        version = version_file.read_text(encoding="utf-8").strip()
    except OSError as error:
        fail(f"cannot read Blood pin {version_file}: {error}")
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


def build(output_argument: str) -> Path:
    supplied_output = Path(output_argument).expanduser()
    if not supplied_output.is_absolute():
        fail(f"output path must be absolute: {output_argument}")
    output = supplied_output.resolve(strict=False)
    if output.exists():
        fail(f"refusing to overwrite an existing output: {output}")
    if not output.parent.is_dir():
        fail(f"output parent directory does not exist: {output.parent}")
    blood = pinned_blood()

    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-interrupt-build-") as temporary:
        stage = Path(temporary).resolve(strict=True)
        try:
            stage_workspace(stage)
        except BuildError:
            raise
        except OSError as error:
            fail(f"cannot create private staged workspace: {error}")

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
                "pinned offline staged build failed\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )

    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success but output is not an executable file: {output}")
    return output


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        fail("usage: python3 tests/linux_interrupt/build.py ABSOLUTE_OUTPUT")
    output = build(args[0])
    print(f"built private staged int4_probe.linux.main at {output}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BuildError as error:
        print(f"linux interrupt build failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
