#!/usr/bin/env python3
"""Opt-in full-system QEMU TCG restart check for the real Linux probe."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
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
from dataclasses import dataclass


REPO_ROOT = Path(__file__).resolve().parents[2]
PROCESS_LEDGER_DIR = REPO_ROOT / "tests" / "process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

LINUX_PARTIAL_CHECK_PATH = REPO_ROOT / "tests" / "linux_partial" / "check.py"
LINUX_PARTIAL_SPEC = importlib.util.spec_from_file_location("bpg_linux_partial_check", LINUX_PARTIAL_CHECK_PATH)
if LINUX_PARTIAL_SPEC is None or LINUX_PARTIAL_SPEC.loader is None:
    raise RuntimeError(f"cannot load shared partial-write checks from {LINUX_PARTIAL_CHECK_PATH}")
linux_partial_check = importlib.util.module_from_spec(LINUX_PARTIAL_SPEC)
sys.modules[LINUX_PARTIAL_SPEC.name] = linux_partial_check
LINUX_PARTIAL_SPEC.loader.exec_module(linux_partial_check)

import check_linux  # noqa: E402
import ledger  # noqa: E402


KERNEL_VERSION = "5.15.0-198-generic"
KERNEL_PACKAGE = ("linux-image-5.15.0-198-generic", "5.15.0-198.208", 11_587_434)
KERNEL_PACKAGE_SHA256 = "f92ba2f6e717891165a1288a0c0350d0791176b19c41c180b272b305c9704cb0"
MODULES_PACKAGE = ("linux-modules-5.15.0-198-generic", "5.15.0-198.208", 22_783_104)
MODULES_PACKAGE_SHA256 = "c56ec2803fb39d34365e2874cbebd2b9bcaaa1f9adb87f22c77e93277d494bef"
KERNEL_IMAGE_SHA256 = "e674dce98d3b3f3bca3ffaca1d2a22ed50c36fa2ff530a74c0908867363cd001"
VIRTIO_BLK_MODULE_SHA256 = "93d3e27adf5e303dec7c96a8a6162989a712ba35c1c05b6465d02a7bf1d2af84"
PROBE_SHA256 = "be181405b0e37adbcfa0d735e8b2468053732d6b209ebcc7a6cefe68bb602401"
INTERRUPT_PROBE_SHA256 = "0ee866a3e1e4ec9dbd28eca124b42d1c8a5554fbc4391cb6999e91765291cf9f"
BUSYBOX_SHA256 = "b3c1009e1b5c927e537487c80639cdf404f69e3eb49371d9be5d841672be3ff9"
QEMU_SHA256 = "55862c768c21fa7d3e72ca1b24797d8ab5b406eb5ef4c9ab9c2280f4e0b8f330"
MKFS_EXT4_SHA256 = "a7c9ea9ecd5c143f911ff4d52e5770fb18288e14e902480782ea30b6b2f99689"
CPIO_SHA256 = "bc7bb1dfe7a262acb015bb2da29f29d9899214717da7d5efa3f10daeffe9c0d1"
HOST_LIBC_SHA256 = "c7d1c3f3650a75cfca10e5dc4878552620ee1d7599b6d6b3746845a655769ac5"
HOST_LOADER_SHA256 = "51ef4809d4bef7f5f3a521c2c5af682cd777554a52c3ddd7b1be3f492eca0ad1"

DISK_BYTES = 64 * 1024 * 1024
DATA_BYTES = 65_536
MAX_INPUT_BYTES = 8_192
MAX_SERIAL_BYTES = 2 * 1024 * 1024
MAX_QEMU_STDERR_BYTES = 256 * 1024
MAX_INITRAMFS_BYTES = 32 * 1024 * 1024
QEMU_TIMEOUT_SECONDS = 90
QEMU_CONNECT_TIMEOUT_SECONDS = 10
QEMU_KILL_WAIT_SECONDS = 5
ZERO_DATA_SHA256 = hashlib.sha256(bytes(DATA_BYTES)).hexdigest()
EXPECTED_REOPEN_DATA_SHA256 = "0fc0083cc54c04b8b6b7891a19f69e5cbe83658d42c8889c138e4c35cbf52cce"
EXPECTED_UNPUBLISHED_DATA_SHA256 = "a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21"
DEFAULT_SCHEDULE = "synced-dirty-repair"
COMMIT_STOP_SCHEDULE = "commit-stop"
RECOVERY_WRITE_INTERRUPT_SCHEDULE = "recovery-write-interrupt"
PARTIAL_REPAIR_RESTART_SCHEDULE = "recovery-partial-write"
COMMIT_INTERRUPT_SCHEDULE = "commit-interrupt"
PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE = "partial-publication-interrupt"
PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE = "partial-publication-sync-control"
PARTIAL_PUBLICATION_SCHEDULES = (
    PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE,
    PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE,
)
SCHEDULES = (
    DEFAULT_SCHEDULE,
    COMMIT_STOP_SCHEDULE,
    RECOVERY_WRITE_INTERRUPT_SCHEDULE,
    PARTIAL_REPAIR_RESTART_SCHEDULE,
    COMMIT_INTERRUPT_SCHEDULE,
    PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE,
    PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE,
)
INTERRUPT_EVENT = "after_repair_write"
INTERRUPT_STOP_STDERR = b"STOP after_repair_write\n"
PARTIAL_REPAIR_EVENT = "partial_repair_write"
PARTIAL_REPAIR_WRITE_REQUEST_CAP = 1021
PARTIAL_REPAIR_STOP_STDERR = b"STOP partial_repair_write\n"
PARTIAL_PROBE_SHA256 = "952badefc399c26098ebfc9de548e99ce62ae24d7dca6fe73a28fa97add6bb44"
PARTIAL_PUBLICATION_EVENTS = ("partial_wal_write", "partial_body_write")
PARTIAL_PUBLICATION_WRITE_CAPS = {
    "partial_wal_write": linux_partial_check.WAL_WRITE_REQUEST_CAP,
    "partial_body_write": linux_partial_check.BODY_WRITE_REQUEST_CAP,
}
PARTIAL_PUBLICATION_STOP_PREFIX = b"BPG:PARTIAL-PUBLICATION-STOPPED:"
PARTIAL_PUBLICATION_STOP_MARKER_BEGIN_PREFIX = b"BPG:PARTIAL-PUBLICATION-MARKER-BEGIN:"
PARTIAL_PUBLICATION_STOP_MARKER_END_PREFIX = b"BPG:PARTIAL-PUBLICATION-MARKER-END:"
PARTIAL_PUBLICATION_SYNC_COMPLETE_PREFIX = b"BPG:PARTIAL-PUBLICATION-SYNC-COMPLETE:"
PARTIAL_PUBLICATION_SLOT = (
    linux_partial_check.CONTROL_HEADER_BYTES + 2 * linux_partial_check.CONTROL_SLOT_BYTES
)
PARTIAL_PUBLICATION_STOP_STDERR = {
    event: f"STOP {event}\n".encode("ascii") for event in PARTIAL_PUBLICATION_EVENTS
}
COMMIT_INTERRUPT_EVENTS = (
    "before_marker_write",
    "after_marker_write",
    "after_marker_sync",
)
COMMIT_INTERRUPT_STOP_PREFIX = b"BPG:COMMIT-STOPPED:"
PARTIAL_REPAIR_STOP_PREFIX = b"BPG:PARTIAL-REPAIR-STOPPED:"
GUEST_FAILURE_PREFIX = b"BPG:FAIL:"


class GuestRestartError(RuntimeError):
    """A bounded guest setup, supervision, or evidence failure."""


@dataclass(frozen=True)
class DataMeasurement:
    tag: str
    sha256: str
    size: int


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _resolve_file(value: Path, label: str, *, executable: bool = False) -> Path:
    supplied = value.expanduser()
    try:
        resolved = supplied.resolve(strict=True)
        info = resolved.stat()
    except OSError as error:
        raise GuestRestartError(f"{label} is unavailable at {supplied}: {error}") from error
    if not stat.S_ISREG(info.st_mode):
        raise GuestRestartError(f"{label} must resolve to a regular file: {resolved}")
    if executable and not os.access(resolved, os.X_OK):
        raise GuestRestartError(f"{label} is not executable: {resolved}")
    return resolved


def _checked_hash(path: Path, label: str, expected: str, maximum_bytes: int) -> None:
    info = path.stat()
    if not 0 < info.st_size <= maximum_bytes:
        raise GuestRestartError(f"{label} size {info.st_size} is outside 1..{maximum_bytes} bytes")
    observed = sha256_file(path)
    if observed != expected:
        raise GuestRestartError(f"{label} SHA-256 mismatch: expected {expected}, found {observed}")


def _run_tool(
    command: list[str],
    *,
    label: str,
    timeout: float,
    cwd: Path | None = None,
    input_bytes: bytes | None = None,
    environment: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    tool_environment = {
        "PATH": "/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME": "/tmp",
        "TMPDIR": "/tmp",
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
    }
    if environment is not None:
        tool_environment.update(environment)
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            input=input_bytes,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            timeout=timeout,
            env=tool_environment,
        )
    except subprocess.TimeoutExpired as error:
        raise GuestRestartError(f"{label} exceeded its {timeout:g}s limit") from error
    except OSError as error:
        raise GuestRestartError(f"could not start {label}: {error}") from error
    if result.returncode != 0:
        output = (result.stdout + result.stderr)[:1024]
        raise GuestRestartError(f"{label} exited {result.returncode}: {output!r}")
    return result


def _tool_path(name: str) -> Path:
    found = shutil.which(name)
    if found is None:
        raise GuestRestartError(f"required local tool {name!r} is not on PATH")
    return Path(found).resolve(strict=True)


def _package_fields(dpkg_deb: Path, package: Path) -> dict[str, str]:
    result = _run_tool(
        [str(dpkg_deb), "-f", str(package), "Package", "Version", "Architecture"],
        label=f"inspect {package.name}",
        timeout=10,
    )
    fields: dict[str, str] = {}
    for line in result.stdout.decode("utf-8", "replace").splitlines():
        key, separator, value = line.partition(":")
        if separator:
            fields[key.strip()] = value.strip()
    return fields


def _verify_package(
    dpkg_deb: Path,
    package_value: Path,
    expected: tuple[str, str, int],
    expected_sha256: str,
) -> Path:
    package = _resolve_file(package_value, expected[0])
    _checked_hash(package, expected[0], expected_sha256, expected[2])
    if package.stat().st_size != expected[2]:
        raise GuestRestartError(f"{expected[0]} package size does not match signed index metadata")
    fields = _package_fields(dpkg_deb, package)
    wanted = {"Package": expected[0], "Version": expected[1], "Architecture": "amd64"}
    if any(fields.get(key) != value for key, value in wanted.items()):
        raise GuestRestartError(f"{package}: package fields differ: expected {wanted}, found {fields}")
    return package


def _capture_version(command: list[str], label: str) -> str:
    result = _run_tool(command, label=label, timeout=5)
    return (result.stdout + result.stderr).decode("utf-8", "replace").strip()


def _probe_runtime_libraries(probe: Path) -> tuple[Path, Path]:
    ldd = _tool_path("ldd")
    result = _run_tool([str(ldd), str(probe)], label="inspect probe runtime libraries", timeout=5)
    text = (result.stdout + result.stderr).decode("utf-8", "replace")
    if "not found" in text or "not a dynamic executable" in text:
        raise GuestRestartError(f"probe runtime closure is not the expected dynamic glibc closure: {text.strip()}")

    libraries: dict[str, Path] = {}
    loader: Path | None = None
    for line in text.splitlines():
        match = re.match(r"\s*([^\s]+)\s+=>\s+(\S+)", line)
        if match:
            name, value = match.groups()
            if name != "libc.so.6":
                raise GuestRestartError(f"unexpected probe runtime library {name!r}")
            libraries[name] = Path(value)
            continue
        match = re.match(r"\s*(/[^\s]+)\s+\(0x[0-9a-fA-F]+\)", line)
        if match:
            loader = Path(match.group(1))
    if set(libraries) != {"libc.so.6"} or loader is None:
        raise GuestRestartError(f"could not identify the probe libc and ELF loader from ldd output: {text.strip()}")
    for label, path in (("probe libc", libraries["libc.so.6"]), ("probe ELF loader", loader)):
        try:
            if not path.is_file():
                raise OSError("not a regular file")
        except OSError as error:
            raise GuestRestartError(f"{label} is unavailable at {path}: {error}") from error
    _checked_hash(libraries["libc.so.6"], "host glibc", HOST_LIBC_SHA256, 16 * 1024 * 1024)
    _checked_hash(loader, "host ELF loader", HOST_LOADER_SHA256, 4 * 1024 * 1024)
    return libraries["libc.so.6"], loader


def _copy_file(source: Path, target: Path, mode: int) -> None:
    try:
        shutil.copyfile(source, target, follow_symlinks=True)
        target.chmod(mode)
    except OSError as error:
        raise GuestRestartError(f"cannot copy {source} into private initramfs at {target}: {error}") from error


def _newc_record(
    name: bytes,
    mode: int,
    *,
    ino: int,
    rdevmajor: int = 0,
    rdevminor: int = 0,
) -> bytes:
    namez = name + b"\0"
    fields = (ino, mode, 0, 0, 1, 0, 0, 0, 0, rdevmajor, rdevminor, len(namez), 0)
    header = b"070701" + b"".join(f"{value:08x}".encode("ascii") for value in fields)
    content = header + namez
    content += b"\0" * (-len(content) % 4)
    return content


def _console_device_archive() -> bytes:
    device = _newc_record(b"dev/console", stat.S_IFCHR | 0o600, ino=0xB09, rdevmajor=5, rdevminor=1)
    trailer = _newc_record(b"TRAILER!!!", 0, ino=0xB0A)
    return device + trailer


def _create_initramfs(
    workspace: Path,
    *,
    probe: Path,
    busybox: Path,
    module: Path,
    cpio: Path,
    name: str = "clean",
) -> Path:
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", name):
        raise GuestRestartError(f"invalid private initramfs name {name!r}")
    root = workspace / f"initramfs-root-{name}"
    root.mkdir(mode=0o700)
    paths = (
        "bin",
        "dev",
        "lib64",
        "lib/x86_64-linux-gnu",
        f"lib/modules/{KERNEL_VERSION}/kernel/drivers/block",
        "mnt/db",
        "proc",
        "sys",
        "tmp",
    )
    for relative in paths:
        (root / relative).mkdir(mode=0o755, parents=True, exist_ok=True)
    (root / "tmp").chmod(0o1777)

    libc, loader = _probe_runtime_libraries(probe)
    _copy_file(busybox, root / "bin/busybox", 0o755)
    _copy_file(probe, root / "probe", 0o755)
    _copy_file(libc, root / "lib/x86_64-linux-gnu/libc.so.6", 0o755)
    _copy_file(loader, root / "lib64/ld-linux-x86-64.so.2", 0o755)
    module_target = root / f"lib/modules/{KERNEL_VERSION}/kernel/drivers/block/virtio_blk.ko"
    _copy_file(module, module_target, 0o644)
    init_target = root / "init"
    _copy_file(Path(__file__).with_name("guest_init.sh"), init_target, 0o755)

    entries = [Path(".")]
    entries.extend(sorted((path.relative_to(root) for path in root.rglob("*")), key=lambda item: item.as_posix()))
    names = b"\0".join(os.fsencode(str(entry)) for entry in entries) + b"\0"
    archive = _run_tool(
        [str(cpio), "--null", "--owner=0:0", "--reproducible", "-o", "-H", "newc"],
        label="build initramfs cpio",
        timeout=30,
        cwd=root,
        input_bytes=names,
        environment={"HOME": str(workspace), "TMPDIR": str(workspace)},
    ).stdout
    archive += _console_device_archive()
    initramfs_bytes = gzip.compress(archive, compresslevel=9, mtime=0)
    if not 0 < len(initramfs_bytes) <= MAX_INITRAMFS_BYTES:
        raise GuestRestartError(
            f"compressed initramfs size {len(initramfs_bytes)} is outside 1..{MAX_INITRAMFS_BYTES} bytes"
        )
    target = workspace / f"initramfs-{name}.cpio.gz"
    target.write_bytes(initramfs_bytes)
    target.chmod(0o600)
    return target


def _create_ext4_image(workspace: Path, mkfs: Path) -> Path:
    image = workspace / "guest-ext4.img"
    try:
        descriptor = os.open(image, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        try:
            os.ftruncate(descriptor, DISK_BYTES)
        finally:
            os.close(descriptor)
    except OSError as error:
        raise GuestRestartError(f"cannot create private ext4 image {image}: {error}") from error
    _run_tool(
        [str(mkfs), "-F", "-q", "-L", "BPG-TEST", str(image)],
        label="format private ext4 image",
        timeout=30,
    )
    info = image.stat()
    if info.st_size != DISK_BYTES or stat.S_IMODE(info.st_mode) != 0o600:
        raise GuestRestartError("private ext4 image size or mode changed during formatting")
    return image


def _write_private_file(path: Path, data: bytes) -> None:
    flags = os.O_CREAT | os.O_WRONLY | os.O_TRUNC
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, 0o600)
        try:
            os.fchmod(descriptor, 0o600)
            view = memoryview(data)
            while view:
                written = os.write(descriptor, view)
                if written <= 0:
                    raise OSError("write made no progress")
                view = view[written:]
        finally:
            os.close(descriptor)
    except OSError as error:
        raise GuestRestartError(f"cannot record private failure evidence at {path}: {error}") from error


def _write_private_text(path: Path, text: str) -> None:
    _write_private_file(path, text.encode("utf-8"))


def _write_private_json(path: Path, value: dict[str, object]) -> None:
    try:
        data = json.dumps(value, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    except (TypeError, ValueError) as error:
        raise GuestRestartError(f"cannot encode private ledger evidence: {error}") from error
    _write_private_file(path, data)


def _record_stage(workspace: Path, evidence: dict[str, object], stage: str) -> None:
    history = evidence.setdefault("stage_history", [])
    if not isinstance(history, list):
        raise GuestRestartError("stage history evidence is not a list")
    history.append(stage)
    evidence["stage"] = stage
    _write_private_text(workspace / "stage.txt", f"{stage}\n")
    _write_private_json(workspace / "ledger.json", evidence)


def _open_private_log(path: Path):
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    flags |= getattr(os, "O_NOFOLLOW", 0)
    descriptor: int | None = None
    try:
        descriptor = os.open(path, flags, 0o600)
        os.fchmod(descriptor, 0o600)
        handle = os.fdopen(descriptor, "wb", buffering=0)
        descriptor = None
        return handle
    except (OSError, ValueError) as error:
        cleanup_error = None
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError as close_error:
                cleanup_error = f"; file descriptor cleanup failed: {close_error}"
        raise GuestRestartError(f"cannot create private QEMU log {path}: {error}{cleanup_error or ''}") from error


def _append_private_log(handle, path: Path, data: bytes) -> None:
    view = memoryview(data)
    try:
        while view:
            written = handle.write(view)
            if written is None or written <= 0:
                raise OSError("write made no progress")
            view = view[written:]
    except OSError as error:
        raise GuestRestartError(f"cannot append private QEMU log {path}: {error}") from error


def qemu_command(
    qemu: Path,
    kernel: Path,
    initramfs: Path,
    image: Path,
    serial_socket: Path,
    stage: str,
    input_bytes: int,
    schedule: str = DEFAULT_SCHEDULE,
    commit_event: str | None = None,
    partial_event: str | None = None,
) -> list[str]:
    if stage not in {"seed", "interrupt", "verify"}:
        raise GuestRestartError(f"unsupported guest stage {stage!r}")
    if schedule not in SCHEDULES:
        raise GuestRestartError(f"unsupported guest schedule {schedule!r}")
    if stage == "interrupt" and schedule not in {
        RECOVERY_WRITE_INTERRUPT_SCHEDULE,
        PARTIAL_REPAIR_RESTART_SCHEDULE,
    }:
        raise GuestRestartError("the interrupt guest stage is only valid for a recovery-write interruption schedule")
    if schedule == COMMIT_INTERRUPT_SCHEDULE and stage == "seed":
        if commit_event not in COMMIT_INTERRUPT_EVENTS:
            raise GuestRestartError("commit-interrupt seed stage requires a supported marker event")
    elif commit_event is not None:
        raise GuestRestartError("commit event is only valid for the commit-interrupt seed stage")
    if schedule in PARTIAL_PUBLICATION_SCHEDULES and stage == "seed":
        if partial_event not in PARTIAL_PUBLICATION_EVENTS:
            raise GuestRestartError("partial-publication seed stage requires a supported write event")
    elif partial_event is not None:
        raise GuestRestartError("partial-publication event is only valid for the partial-publication seed stage")
    if not 0 < input_bytes <= MAX_INPUT_BYTES:
        raise GuestRestartError(f"guest input length {input_bytes} exceeds 1..{MAX_INPUT_BYTES} bytes")
    if len(os.fsencode(str(serial_socket))) > 100:
        raise GuestRestartError(f"private Unix serial socket path is too long: {serial_socket}")
    append = (
        "console=ttyS0,115200n8 quiet loglevel=0 panic=1 rdinit=/init "
        f"guest_stage={stage} guest_schedule={schedule} guest_input_bytes={input_bytes}"
    )
    guest_event = commit_event if commit_event is not None else partial_event
    if guest_event is not None:
        append += f" guest_event={guest_event}"
    return [
        str(qemu),
        "-no-user-config",
        "-nodefaults",
        "-machine",
        "pc,accel=tcg",
        "-m",
        "256M",
        "-smp",
        "1",
        "-cpu",
        "max",
        "-kernel",
        str(kernel),
        "-initrd",
        str(initramfs),
        "-append",
        append,
        "-drive",
        f"if=none,id=guestdisk,file={image},format=raw,cache=writeback",
        "-device",
        "virtio-blk-pci,drive=guestdisk",
        "-nic",
        "none",
        "-display",
        "none",
        "-serial",
        f"unix:{serial_socket},server=on,wait=on",
        "-monitor",
        "none",
        "-no-reboot",
    ]


def extract_phase(serial: bytes, name: str) -> bytes:
    begin_marker = f"BPG:SQL-BEGIN:{name}\n".encode("ascii")
    end_prefix = f"BPG:SQL-END:{name}:".encode("ascii")
    begin = serial.find(begin_marker)
    if begin < 0:
        raise GuestRestartError(f"serial stream is missing SQL begin marker for {name}")
    raw_start = begin + len(begin_marker)
    end = serial.find(end_prefix, raw_start)
    if end < 0:
        raise GuestRestartError(f"serial stream is missing SQL end marker for {name}")
    line_end = serial.find(b"\n", end + len(end_prefix))
    if line_end < 0:
        raise GuestRestartError(f"serial stream has an incomplete SQL end marker for {name}")
    status = serial[end + len(end_prefix) : line_end]
    if status != b"0":
        raise GuestRestartError(f"guest probe phase {name} exited with status {status!r}")
    return serial[raw_start:end]


def parse_data_measurement(line: bytes, tag: str) -> DataMeasurement:
    try:
        rendered = line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError(f"data measurement {tag} is not ASCII") from error
    match = re.fullmatch(rf"BPG:DATA:{re.escape(tag)}:([0-9a-f]{{64}}):([0-9]+)", rendered)
    if match is None:
        raise GuestRestartError(f"malformed data measurement for {tag}: {rendered!r}")
    digest, size = match.groups()
    if int(size) != DATA_BYTES:
        raise GuestRestartError(f"data file after {tag} has {size} bytes, expected {DATA_BYTES}")
    return DataMeasurement(tag, digest, int(size))


def validate_repair(
    before: DataMeasurement,
    after1: DataMeasurement,
    after2: DataMeasurement,
    expected_repaired_sha256: str = EXPECTED_REOPEN_DATA_SHA256,
) -> None:
    if before.sha256 != ZERO_DATA_SHA256:
        raise GuestRestartError("recovery guest did not observe the staged all-zero derived data image")
    validate_recovery_image(after1, after2, expected_repaired_sha256)


def validate_recovery_image(
    after1: DataMeasurement,
    after2: DataMeasurement,
    expected_sha256: str = EXPECTED_REOPEN_DATA_SHA256,
) -> None:
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise GuestRestartError("expected recovery image is not a lowercase SHA-256 digest")
    for measurement, label, expected_tag in (
        (after1, "first", "after1"),
        (after2, "second", "after2"),
    ):
        if measurement.tag != expected_tag:
            raise GuestRestartError(
                f"{label} recovery reopen measurement is tagged {measurement.tag!r}, expected {expected_tag!r}"
            )
        if measurement.size != DATA_BYTES:
            raise GuestRestartError(
                f"{label} recovery reopen data has {measurement.size} bytes, expected {DATA_BYTES}"
            )
        if measurement.sha256 != expected_sha256:
            raise GuestRestartError(
                f"{label} recovery reopen data SHA-256 {measurement.sha256} does not match "
                f"the independent clean reference {expected_sha256}"
            )


def recovery_image_reference(state: ledger.RecoveryState) -> str:
    """Select the native image reference from independently decoded SQL state."""
    if state is ledger.RecoveryState.UNPUBLISHED:
        return EXPECTED_UNPUBLISHED_DATA_SHA256
    if state is ledger.RecoveryState.PUBLISHED:
        return EXPECTED_REOPEN_DATA_SHA256
    raise GuestRestartError(f"unsupported SQL recovery state for image reference: {state!r}")


def validate_commit_interrupt_image(
    state: ledger.RecoveryState,
    after1: DataMeasurement,
    after2: DataMeasurement,
) -> str:
    expected_sha256 = recovery_image_reference(state)
    validate_recovery_image(after1, after2, expected_sha256)
    return expected_sha256


def validate_interrupted_repair(
    before: DataMeasurement,
    intermediate: DataMeasurement,
    expected_sha256: str = EXPECTED_REOPEN_DATA_SHA256,
) -> None:
    if before.tag != "before" or before.size != DATA_BYTES:
        raise GuestRestartError("interrupted repair is missing its exact pre-repair data measurement")
    if before.sha256 != ZERO_DATA_SHA256:
        raise GuestRestartError("interrupted repair did not start from the staged all-zero derived image")
    if intermediate.tag != "intermediate" or intermediate.size != DATA_BYTES:
        raise GuestRestartError("interrupted repair is missing its exact post-write data measurement")
    if intermediate.sha256 != expected_sha256:
        raise GuestRestartError(
            "intermediate post-write, pre-sync data image does not match the independent clean reference"
        )


def decode_data_hex(raw: bytes, tag: str) -> bytes:
    data = decode_guest_file_hex(raw, tag, expected_size=DATA_BYTES)
    return data


def decode_guest_file_hex(raw: bytes, tag: str, *, expected_size: int | None = None) -> bytes:
    try:
        rendered = raw.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError(f"guest file image {tag} is not ASCII hex") from error
    if any(character not in "0123456789abcdefABCDEF \t\r\n" for character in rendered):
        raise GuestRestartError(f"guest file image {tag} contains non-hex output")
    try:
        data = bytes.fromhex(rendered)
    except ValueError as error:
        raise GuestRestartError(f"guest file image {tag} has malformed hex") from error
    if expected_size is not None and len(data) != expected_size:
        raise GuestRestartError(
            f"guest file image {tag} has {len(data)} bytes, expected {expected_size}"
        )
    if len(data) > check_linux.MAX_WAL_BYTES:
        raise GuestRestartError(
            f"guest file image {tag} has {len(data)} bytes, above the {check_linux.MAX_WAL_BYTES}-byte bound"
        )
    return data


def validate_data_image(measurement: DataMeasurement, data: bytes, context: str) -> None:
    if measurement.size != DATA_BYTES or len(data) != DATA_BYTES:
        raise GuestRestartError(f"{context}: expected a {DATA_BYTES}-byte measured and captured image")
    observed = sha256_bytes(data)
    if measurement.sha256 != observed:
        raise GuestRestartError(
            f"{context}: captured image SHA-256 {observed} differs from guest measurement {measurement.sha256}"
        )


def validate_partial_repair_stop(
    serial_gap: bytes,
    stop_line: bytes,
) -> dict[str, int | str]:
    if serial_gap:
        raise GuestRestartError(
            f"partial-repair probe emitted unexpected serial or SQL bytes before STOP: {serial_gap[:128]!r}"
        )
    try:
        rendered = stop_line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError("partial-repair stop status is not ASCII") from error
    match = re.fullmatch(
        r"BPG:PARTIAL-REPAIR-STOPPED:partial_repair_write:pid=([1-9][0-9]{0,6}):"
        r"state=T:stdout=0:stderr=([0-9]{1,3})\n",
        rendered,
    )
    if match is None:
        raise GuestRestartError(
            f"guest did not report the exact stopped partial_repair_write event: {rendered!r}"
        )
    pid_text, stderr_text = match.groups()
    stderr_bytes = int(stderr_text)
    if stderr_bytes != len(PARTIAL_REPAIR_STOP_STDERR):
        raise GuestRestartError(
            f"partial-repair stop marker length was {stderr_bytes}, "
            f"expected {len(PARTIAL_REPAIR_STOP_STDERR)}"
        )
    return {
        "event": PARTIAL_REPAIR_EVENT,
        "pid": int(pid_text),
        "state": "T",
        "stdout_bytes": 0,
        "stderr_bytes": stderr_bytes,
    }


def validate_partial_publication_stop(
    response_prefix: bytes,
    stop_line: bytes,
    stop_marker: bytes,
    expected_event: str,
    clean_commit_response: bytes,
) -> tuple[tuple[ledger.OperationResponse, ...], dict[str, int | str]]:
    if expected_event not in PARTIAL_PUBLICATION_EVENTS:
        raise GuestRestartError(f"unsupported partial-publication event {expected_event!r}")
    expected_marker = PARTIAL_PUBLICATION_STOP_STDERR[expected_event]
    if stop_marker != expected_marker:
        raise GuestRestartError(
            f"partial-publication marker bytes differ for {expected_event}: {stop_marker!r}"
        )
    try:
        rendered = stop_line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError("partial-publication stop status is not ASCII") from error
    match = re.fullmatch(
        rf"BPG:PARTIAL-PUBLICATION-STOPPED:{re.escape(expected_event)}:"
        r"pid=([1-9][0-9]{0,6}):state=T:stdout=([0-9]{1,6}):stderr=([0-9]{1,3})\n",
        rendered,
    )
    if match is None:
        raise GuestRestartError(
            f"guest did not report the exact stopped partial-publication event {expected_event}: {rendered!r}"
        )
    pid_text, stdout_text, stderr_text = match.groups()
    stdout_bytes = int(stdout_text)
    stderr_bytes = int(stderr_text)
    if stdout_bytes != len(response_prefix):
        raise GuestRestartError(
            f"guest captured {stdout_bytes} SQL stdout bytes, controller received {len(response_prefix)}"
        )
    if stdout_bytes > 393_216:
        raise GuestRestartError("partial-publication SQL prefix exceeds the 393216-byte bound")
    if stderr_bytes != len(expected_marker):
        raise GuestRestartError(
            f"partial-publication stop marker length was {stderr_bytes}, expected {len(expected_marker)}"
        )
    try:
        expected_replies = check_linux.split_at_ready(
            clean_commit_response, 7, "clean COMMIT reference for partial publication"
        )
        replies = check_linux.split_at_ready(
            response_prefix, 6, "partial-publication stopped SQL response prefix"
        )
        if response_prefix != b"".join(expected_replies[:6]):
            raise GuestRestartError(
                "partial-publication prefix differs from the clean six-response SQL input prefix"
            )
        operations = tuple(
            ledger.OperationResponse(name, reply)
            for name, reply in zip(ledger.OPERATION_PREFIX, replies, strict=True)
        ) + (ledger.OperationResponse("commit", b"", disconnected_after=True),)
        ledger._validate_operation_prefix(operations)
    except (check_linux.CheckError, ledger.LedgerMismatch) as error:
        raise GuestRestartError(
            "partial-publication stop did not contain exactly six real SQL replies and no COMMIT bytes: "
            f"{error}"
        ) from error
    return operations, {
        "event": expected_event,
        "pid": int(pid_text),
        "state": "T",
        "stdout_bytes": stdout_bytes,
        "stderr_bytes": stderr_bytes,
        "response_count": len(replies),
        "stop_marker": stop_marker.decode("ascii").rstrip("\n"),
    }


def validate_partial_publication_input(
    line: bytes, *, expected_bytes: int, expected_sha256: str
) -> dict[str, int | str]:
    try:
        rendered = line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError("partial-publication seed input report is not ASCII") from error
    match = re.fullmatch(r"BPG:PARTIAL-PUBLICATION-INPUT:([0-9]{1,5}):([0-9a-f]{64})\n", rendered)
    if match is None:
        raise GuestRestartError(f"guest did not report an exact partial-publication input: {rendered!r}")
    byte_count = int(match.group(1))
    digest = match.group(2)
    if not 0 < byte_count <= MAX_INPUT_BYTES:
        raise GuestRestartError(f"partial-publication seed input length {byte_count} exceeds its bound")
    if byte_count != expected_bytes or digest != expected_sha256:
        raise GuestRestartError(
            "guest seed input differs from the separately recorded controller input "
            f"(bytes={byte_count}, sha256={digest})"
        )
    return {"bytes": byte_count, "sha256": digest, "checked_separately_from_stop_output": True}


def validate_partial_publication_layout(
    event: str,
    old_layout: check_linux.FileSnapshot,
    committed_layout: check_linux.FileSnapshot,
    observed_control: bytes,
    observed_wal: bytes,
    observed_data: bytes,
) -> dict[str, object]:
    if event not in PARTIAL_PUBLICATION_EVENTS:
        raise GuestRestartError(f"unsupported partial-publication layout event {event!r}")
    if len(observed_control) != check_linux.CONTROL_BYTES:
        raise GuestRestartError(
            f"stopped guest control image has {len(observed_control)} bytes, expected {check_linux.CONTROL_BYTES}"
        )
    if not 0 < len(observed_wal) <= check_linux.MAX_WAL_BYTES:
        raise GuestRestartError(
            f"stopped guest WAL image has {len(observed_wal)} bytes, outside 1..{check_linux.MAX_WAL_BYTES}"
        )
    if len(observed_data) != DATA_BYTES:
        raise GuestRestartError(
            f"stopped guest data image has {len(observed_data)} bytes, expected {DATA_BYTES}"
        )
    marker_offset = PARTIAL_PUBLICATION_SLOT + linux_partial_check.CONTROL_SLOT_BYTES - 1
    if old_layout.control[marker_offset] != 0 or committed_layout.control[marker_offset] != 0xA5:
        raise GuestRestartError("native clean reference does not have the expected old and committed marker bytes")
    if observed_data != old_layout.data:
        raise GuestRestartError("partial publication changed guest-visible old data bytes")

    try:
        if event == "partial_wal_write":
            if observed_control != old_layout.control:
                raise GuestRestartError("partial WAL stop changed native old control bytes")
            appended = linux_partial_check.append_prefix_length(
                old_layout.wal,
                committed_layout.wal,
                observed_wal,
                PARTIAL_PUBLICATION_WRITE_CAPS[event],
                event,
            )
            return {
                "event": event,
                "write_request_cap": PARTIAL_PUBLICATION_WRITE_CAPS[event],
                "observed_wal_append_prefix_bytes": appended,
                "byte_evidence": "observed WAL append length from the guest-visible file-size delta",
            }

        if observed_wal != committed_layout.wal:
            raise GuestRestartError("partial body stop did not leave the complete committed WAL bytes")
        slot = PARTIAL_PUBLICATION_SLOT
        old_body = old_layout.control[slot : slot + linux_partial_check.CONTROL_BODY_BYTES]
        complete_body = committed_layout.control[slot : slot + linux_partial_check.CONTROL_BODY_BYTES]
        observed_body = observed_control[slot : slot + linux_partial_check.CONTROL_BODY_BYTES]
        candidates = linux_partial_check.in_place_prefix_lengths(
            old_body,
            complete_body,
            observed_body,
            PARTIAL_PUBLICATION_WRITE_CAPS[event],
            event,
        )
        if observed_control[:slot] != old_layout.control[:slot]:
            raise GuestRestartError("partial control body stop changed earlier control slots")
        if observed_control[marker_offset] != 0:
            raise GuestRestartError("partial control body stop changed the third publication marker")
        body_end = slot + linux_partial_check.CONTROL_BODY_BYTES
        if observed_control[body_end:] != old_layout.control[body_end:]:
            raise GuestRestartError("partial control body stop changed bytes outside the third slot body")
        return {
            "event": event,
            "write_request_cap": PARTIAL_PUBLICATION_WRITE_CAPS[event],
            "image_equivalent_prefix_lengths": list(candidates),
            "image_equivalent_prefix_length_count": len(candidates),
            "actual_syscall_byte_count": "not measured by this file-image comparison",
        }
    except linux_partial_check.CheckError as error:
        raise GuestRestartError(f"native partial-publication layout comparison failed: {error}") from error


def validate_partial_publication_reopens(
    restart_input: bytes,
    stopped_data: bytes,
    after1: bytes,
    after2: bytes,
    old_native_reference: bytes,
) -> dict[str, bool | str]:
    images = (restart_input, stopped_data, after1, after2, old_native_reference)
    if any(len(image) != DATA_BYTES for image in images):
        raise GuestRestartError(f"partial-publication data images must each be exactly {DATA_BYTES} bytes")
    old_digest = sha256_bytes(old_native_reference)
    if old_digest != EXPECTED_UNPUBLISHED_DATA_SHA256:
        raise GuestRestartError(
            f"old native reference SHA-256 {old_digest} does not match the pinned unpublished image"
        )
    if after1 != old_native_reference:
        raise GuestRestartError("first clean recovery reopen did not produce the exact pinned old native image")
    if after2 != old_native_reference:
        raise GuestRestartError("second clean recovery reopen did not produce the exact pinned old native image")
    return {
        "classification": "two_reopens_match_pinned_unpublished_old_state",
        "restart_input_matches_stopped_guest_data": restart_input == stopped_data,
        "restart_input_matches_old_native_reference": restart_input == old_native_reference,
        "both_reopens_match_old_native_reference": True,
    }


def compare_partial_publication_reboot_files(
    event: str,
    stopped_files: dict[str, bytes],
    reboot_files: dict[str, bytes],
    old_layout: check_linux.FileSnapshot,
    committed_layout: check_linux.FileSnapshot,
    old_native_data: bytes,
    committed_native_data: bytes,
) -> dict[str, object]:
    if event not in PARTIAL_PUBLICATION_EVENTS:
        raise GuestRestartError(f"unsupported partial-publication reboot event {event!r}")
    expected_names = {"control", "wal", "data"}
    if set(stopped_files) != expected_names or set(reboot_files) != expected_names:
        raise GuestRestartError("partial-publication reboot comparison requires control, WAL, and data images")
    native_old = {
        "control": old_layout.control,
        "wal": old_layout.wal,
        "data": old_native_data,
    }
    native_complete = {
        "control": committed_layout.control,
        "wal": committed_layout.wal,
        "data": committed_native_data,
    }
    expected_sizes = {
        "control": check_linux.CONTROL_BYTES,
        "data": DATA_BYTES,
    }
    file_evidence: dict[str, object] = {}
    for name in ("control", "wal", "data"):
        stopped = stopped_files[name]
        reboot = reboot_files[name]
        if name in expected_sizes and len(reboot) != expected_sizes[name]:
            raise GuestRestartError(
                f"new-boot {name} image has {len(reboot)} bytes, expected {expected_sizes[name]}"
            )
        if name == "wal" and not 0 < len(reboot) <= check_linux.MAX_WAL_BYTES:
            raise GuestRestartError(
                f"new-boot WAL image has {len(reboot)} bytes, outside 1..{check_linux.MAX_WAL_BYTES}"
            )
        exact_matches = [
            label
            for label, reference in (
                ("stopped_guest", stopped),
                ("native_old", native_old[name]),
                ("native_complete", native_complete[name]),
            )
            if reboot == reference
        ]
        file_evidence[name] = {
            "size": len(reboot),
            "sha256": sha256_bytes(reboot),
            "matches_stopped_guest": reboot == stopped,
            "matches_native_old": reboot == native_old[name],
            "matches_native_complete": reboot == native_complete[name],
            "exact_matches": exact_matches,
        }

    target_file = "wal" if event == "partial_wal_write" else "control"
    target = file_evidence[target_file]
    if not isinstance(target, dict):
        raise GuestRestartError("partial-publication target file evidence is malformed")
    if target["matches_stopped_guest"]:
        target_relationship = "exact stopped-guest file image is present on new boot"
    elif target["matches_native_old"]:
        target_relationship = "exact native old file image is present; stopped-guest image is absent"
    elif target["matches_native_complete"]:
        target_relationship = "exact native complete file image is present; stopped-guest image is absent"
    else:
        target_relationship = "new-boot file matches none of the exact known images"
    return {
        "event": event,
        "target_file": target_file,
        "target_file_relationship": target_relationship,
        "target_file_matches_stopped_guest": target["matches_stopped_guest"],
        "files": file_evidence,
        "classification_uses_exact_byte_equality_only": True,
    }


def validate_partial_repair_prefix(
    before: bytes,
    intermediate: bytes,
    clean_reference: bytes,
    cap: int = PARTIAL_REPAIR_WRITE_REQUEST_CAP,
) -> tuple[int, ...]:
    """Return image-equivalent clean prefix lengths, not an observed syscall count."""
    if any(len(image) != DATA_BYTES for image in (before, intermediate, clean_reference)):
        raise GuestRestartError(f"partial-repair images must each be exactly {DATA_BYTES} bytes")
    if cap <= 0 or cap >= DATA_BYTES:
        raise GuestRestartError(f"invalid partial-repair write cap {cap}")
    if intermediate == before:
        raise GuestRestartError("intermediate image has no data-byte change after the stopped repair write")
    if intermediate == clean_reference:
        raise GuestRestartError("intermediate image is complete, not a strict capped prefix image")
    candidates = tuple(
        count
        for count in range(1, cap + 1)
        if intermediate == clean_reference[:count] + before[count:]
    )
    if not candidates:
        raise GuestRestartError(
            f"intermediate image is not a nonempty clean-reference prefix of at most {cap} bytes "
            "followed by the unchanged pre-write suffix"
        )
    return candidates


def validate_partial_repair_reopens(
    restart_input: bytes,
    after1: bytes,
    after2: bytes,
    clean_reference: bytes,
) -> dict[str, bool | str]:
    if any(len(image) != DATA_BYTES for image in (restart_input, after1, after2, clean_reference)):
        raise GuestRestartError(f"partial-repair images must each be exactly {DATA_BYTES} bytes")
    if after1 != clean_reference:
        raise GuestRestartError("first clean recovery reopen did not produce the exact native reference image")
    if after2 != clean_reference:
        raise GuestRestartError("second clean recovery reopen did not produce the exact native reference image")

    input_was_clean = restart_input == clean_reference
    return {
        "classification": "already_clean_unchanged" if input_was_clean else "observed_repair_transition",
        "restart_input_matches_clean_reference": input_was_clean,
        "first_reopen_changed_restart_input": not input_was_clean,
        "both_reopens_match_clean_reference": True,
    }


def integer_ranges(values: tuple[int, ...]) -> tuple[tuple[int, int], ...]:
    if not values:
        return ()
    ranges: list[tuple[int, int]] = []
    start = previous = values[0]
    for value in values[1:]:
        if value == previous + 1:
            previous = value
            continue
        ranges.append((start, previous))
        start = previous = value
    ranges.append((start, previous))
    return tuple(ranges)


def native_clean_reference(
    probe: Path,
    parent: Path,
    expected_sha256: str = EXPECTED_REOPEN_DATA_SHA256,
) -> tuple[bytes, dict[str, object]]:
    """Capture an exact data image and SQL ledger from two clean native reopens."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise GuestRestartError("expected native clean reference is not a lowercase SHA-256 digest")
    root = parent / "native-clean-reference"
    try:
        check_linux._create_empty_root(root)
        seed_raw = check_linux.run_child(
            probe, "fresh", root, check_linux.QUERY_PREFIX + ("COMMIT",)
        )
        operations = validate_seed_acknowledgment(seed_raw)
        committed = check_linux.read_layout(root)
        observations: list[ledger.RecoveryObservation] = []
        clean_data: bytes | None = None
        for pass_number in (1, 2):
            raw = check_linux.run_child(probe, "reopen", root, check_linux.RECOVERY_QUERIES)
            replies = check_linux.split_at_ready(raw, 2, f"native clean reference reopen {pass_number}")
            after = check_linux.read_layout(root)
            if after.control != committed.control or after.wal != committed.wal:
                raise GuestRestartError(
                    f"native clean reference control or WAL changed during reopen {pass_number}"
                )
            if clean_data is None:
                clean_data = after.data
            elif after.data != clean_data:
                raise GuestRestartError("native clean reference data changed between independent reopens")
            observations.append(ledger.RecoveryObservation(replies[0], replies[1]))
        report = ledger.evaluate_process_run(
            ledger.ProcessRun(ledger.Outcome.CLEAN, operations, tuple(observations))
        )
    except (check_linux.CheckError, ledger.LedgerMismatch) as error:
        raise GuestRestartError(f"native clean reference failed independent SQL validation: {error}") from error
    if clean_data is None or len(clean_data) != DATA_BYTES:
        raise GuestRestartError("native clean reference did not produce the exact full data image")
    clean_sha256 = sha256_bytes(clean_data)
    if clean_sha256 != expected_sha256:
        raise GuestRestartError(
            f"native clean reference data SHA-256 {clean_sha256} does not match "
            f"the expected clean image {expected_sha256}"
        )
    if (
        report.recovered_state is not ledger.RecoveryState.PUBLISHED
        or not report.commit_acknowledged
        or report.recovery_pass_count != 2
    ):
        raise GuestRestartError(f"native clean reference ledger did not confirm two published reopens: {report}")
    return clean_data, {
        "sha256": clean_sha256,
        "expected_sha256": expected_sha256,
        "size": len(clean_data),
        "outcome": report.outcome.value,
        "recovered_state": report.recovered_state.value,
        "commit_acknowledged": report.commit_acknowledged,
        "recovery_pass_count": report.recovery_pass_count,
    }


def native_partial_publication_references(
    probe: Path,
    parent: Path,
) -> tuple[
    check_linux.FileSnapshot,
    check_linux.FileSnapshot,
    bytes,
    bytes,
    bytes,
]:
    """Use the clean probe's three-argument CLI for native old and committed layouts."""

    def capture(
        label: str,
        queries: tuple[str, ...],
        outcome: ledger.Outcome,
        expected_sha256: str,
    ) -> tuple[check_linux.FileSnapshot, bytes, bytes]:
        root = parent / f"native-{label}-reference"
        check_linux._create_empty_root(root)
        raw = check_linux.run_child(probe, "fresh", root, queries)
        if outcome is ledger.Outcome.CLEAN:
            operations = validate_seed_acknowledgment(raw)
            check_linux.split_at_ready(raw, 7, f"native {label} COMMIT reference")
        else:
            replies = check_linux.split_at_ready(raw, 6, f"native {label} old-state prefix")
            operations = tuple(
                ledger.OperationResponse(name, reply)
                for name, reply in zip(ledger.OPERATION_PREFIX, replies, strict=True)
            ) + (ledger.OperationResponse("commit", b"", disconnected_after=True),)
            ledger._validate_operation_prefix(operations)
        layout = check_linux.read_layout(root)
        recoveries: list[ledger.RecoveryObservation] = []
        repaired_data: bytes | None = None
        for pass_number in (1, 2):
            reopen_raw = check_linux.run_child(probe, "reopen", root, check_linux.RECOVERY_QUERIES)
            reopen_replies = check_linux.split_at_ready(
                reopen_raw, 2, f"native {label} recovery observation {pass_number}"
            )
            after = check_linux.read_layout(root)
            if after.control != layout.control or after.wal != layout.wal:
                raise GuestRestartError(
                    f"native {label} control or WAL changed during recovery observation {pass_number}"
                )
            if repaired_data is None:
                repaired_data = after.data
            elif after.data != repaired_data:
                raise GuestRestartError(f"native {label} data image changed between clean reopens")
            recoveries.append(ledger.RecoveryObservation(reopen_replies[0], reopen_replies[1]))
        report = ledger.evaluate_process_run(
            ledger.ProcessRun(outcome, operations, tuple(recoveries))
        )
        expected_state = (
            ledger.RecoveryState.UNPUBLISHED
            if outcome is ledger.Outcome.PRE_MARKER
            else ledger.RecoveryState.PUBLISHED
        )
        expected_ack = outcome is ledger.Outcome.CLEAN
        if (
            report.outcome is not outcome
            or report.recovered_state is not expected_state
            or report.commit_acknowledged != expected_ack
            or report.recovery_pass_count != 2
        ):
            raise GuestRestartError(f"native {label} reference ledger rejected clean reopens: {report}")
        if repaired_data is None or sha256_bytes(repaired_data) != expected_sha256:
            actual = "missing" if repaired_data is None else sha256_bytes(repaired_data)
            raise GuestRestartError(
                f"native {label} data SHA-256 {actual} does not match pinned reference {expected_sha256}"
            )
        return layout, raw, repaired_data

    try:
        old_layout, _, old_data = capture(
            "old",
            check_linux.QUERY_PREFIX,
            ledger.Outcome.PRE_MARKER,
            EXPECTED_UNPUBLISHED_DATA_SHA256,
        )
        committed_layout, committed_response, committed_data = capture(
            "committed",
            check_linux.QUERY_PREFIX + ("COMMIT",),
            ledger.Outcome.CLEAN,
            EXPECTED_REOPEN_DATA_SHA256,
        )
    except (check_linux.CheckError, ledger.LedgerMismatch) as error:
        raise GuestRestartError(f"native partial-publication reference failed SQL validation: {error}") from error
    return old_layout, committed_layout, committed_response, old_data, committed_data


def validate_interrupt_stop(serial_gap: bytes, stop_line: bytes) -> dict[str, int | str]:
    if serial_gap:
        raise GuestRestartError(
            f"interrupt probe emitted unexpected serial or SQL bytes before STOP: {serial_gap[:128]!r}"
        )
    try:
        rendered = stop_line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError("interrupt stop status is not ASCII") from error
    match = re.fullmatch(
        r"BPG:INTERRUPT-STOPPED:after_repair_write:pid=([1-9][0-9]{0,6}):"
        r"state=T:stdout=0:stderr=([0-9]{1,3})\n",
        rendered,
    )
    if match is None:
        raise GuestRestartError(
            f"interrupt guest did not report the exact stopped after_repair_write process: {rendered!r}"
        )
    pid_text, stderr_text = match.groups()
    stderr_bytes = int(stderr_text)
    if stderr_bytes != len(INTERRUPT_STOP_STDERR):
        raise GuestRestartError(
            f"interrupt process stderr marker length was {stderr_bytes}, "
            f"expected {len(INTERRUPT_STOP_STDERR)}"
        )
    return {"pid": int(pid_text), "state": "T", "stdout_bytes": 0, "stderr_bytes": stderr_bytes}


def validate_seed_acknowledgment(raw: bytes) -> tuple[ledger.OperationResponse, ...]:
    try:
        replies = check_linux.split_at_ready(raw, 7, "guest seed process")
        names = (*check_linux.OPERATION_PREFIX, "commit")
        operations = tuple(
            ledger.OperationResponse(name, reply)
            for name, reply in zip(names, replies, strict=True)
        )
        ledger._validate_operation_prefix(operations)
        ledger._expect_response(
            operations[-1].raw,
            "guest COMMIT acknowledgment before QEMU kill",
            ledger._expected_success("COMMIT", "I"),
        )
    except (check_linux.CheckError, ledger.LedgerMismatch) as error:
        raise GuestRestartError(f"seed SQL acknowledgment validation failed: {error}") from error
    return operations


def validate_commit_interrupt_stop(
    response_prefix: bytes,
    stop_line: bytes,
    expected_event: str,
) -> tuple[tuple[ledger.OperationResponse, ...], dict[str, int | str]]:
    if expected_event not in COMMIT_INTERRUPT_EVENTS:
        raise GuestRestartError(f"unsupported in-flight COMMIT event {expected_event!r}")
    try:
        rendered = stop_line.decode("ascii")
    except UnicodeDecodeError as error:
        raise GuestRestartError("COMMIT interrupt stop status is not ASCII") from error
    match = re.fullmatch(
        rf"BPG:COMMIT-STOPPED:{re.escape(expected_event)}:pid=([1-9][0-9]{{0,6}}):"
        r"state=T:stdout=([0-9]{1,6}):stderr=([0-9]{1,3})\n",
        rendered,
    )
    if match is None:
        raise GuestRestartError(
            f"guest did not report the exact stopped COMMIT event {expected_event}: {rendered!r}"
        )
    pid_text, stdout_text, stderr_text = match.groups()
    stdout_bytes = int(stdout_text)
    stderr_bytes = int(stderr_text)
    expected_stderr_bytes = len(f"STOP {expected_event}\n".encode("ascii"))
    if stdout_bytes != len(response_prefix):
        raise GuestRestartError(
            f"guest captured {stdout_bytes} SQL stdout bytes, controller received {len(response_prefix)}"
        )
    if stderr_bytes != expected_stderr_bytes:
        raise GuestRestartError(
            f"guest captured {stderr_bytes} stop-marker bytes, expected {expected_stderr_bytes}"
        )
    try:
        replies = check_linux.split_at_ready(response_prefix, 6, "in-flight COMMIT response prefix")
        operations = tuple(
            ledger.OperationResponse(name, reply)
            for name, reply in zip(ledger.OPERATION_PREFIX, replies, strict=True)
        ) + (ledger.OperationResponse("commit", b"", disconnected_after=True),)
        ledger._validate_operation_prefix(operations)
    except (check_linux.CheckError, ledger.LedgerMismatch) as error:
        raise GuestRestartError(
            f"in-flight COMMIT did not stop after exactly six valid SQL responses with no COMMIT bytes: {error}"
        ) from error
    return operations, {
        "event": expected_event,
        "pid": int(pid_text),
        "state": "T",
        "stdout_bytes": stdout_bytes,
        "stderr_bytes": stderr_bytes,
        "response_count": len(replies),
    }


def validate_and_stop_during_commit(
    seed: QemuGuest,
    response_prefix: bytes,
    stop_line: bytes,
    expected_event: str,
) -> tuple[tuple[ledger.OperationResponse, ...], dict[str, int | str], int]:
    operations, stopped = validate_commit_interrupt_stop(
        response_prefix, stop_line, expected_event
    )
    return operations, stopped, seed.kill_direct_child(require_live=True)


class QemuGuest:
    def __init__(self, command: list[str], socket_path: Path, workspace: Path, stage: str):
        self.command = command
        self.socket_path = socket_path
        self.stage = stage
        self.serial_path = workspace / f"{stage}.serial"
        self.stderr_path = workspace / f"{stage}.stderr"
        self.serial = bytearray()
        self.stderr = bytearray()
        self.deadline = time.monotonic() + QEMU_TIMEOUT_SECONDS
        self.socket_open = False
        self.stderr_open = True
        self.process: subprocess.Popen[bytes] | None = None
        self.socket: socket.socket | None = None
        self.serial_log = None
        self.stderr_log = None
        self.resources_closed = False

        try:
            self.serial_log = _open_private_log(self.serial_path)
            self.stderr_log = _open_private_log(self.stderr_path)
            self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        except BaseException as error:
            cleanup_errors = self._close_resources()
            if cleanup_errors:
                rendered = "; ".join(cleanup_errors)
                raise GuestRestartError(f"{error}; QEMU setup cleanup failed: {rendered}") from error
            raise

        environment = {
            "PATH": "/usr/sbin:/usr/bin:/sbin:/bin",
            "HOME": str(workspace),
            "TMPDIR": str(workspace),
            "LC_ALL": "C",
            "LANG": "C",
            "TZ": "UTC",
        }
        try:
            self.process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                close_fds=True,
                env=environment,
            )
        except OSError as error:
            cleanup_errors = self._close_resources()
            suffix = f"; cleanup errors: {'; '.join(cleanup_errors)}" if cleanup_errors else ""
            raise GuestRestartError(f"could not start direct QEMU child: {error}{suffix}") from error

        connect_deadline = time.monotonic() + QEMU_CONNECT_TIMEOUT_SECONDS
        try:
            while True:
                if self.process.poll() is not None:
                    raise GuestRestartError(
                        f"QEMU exited before connecting its local serial socket, status {self.process.returncode}"
                    )
                try:
                    assert self.socket is not None
                    self.socket.connect(str(socket_path))
                    self.socket_open = True
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    if time.monotonic() >= connect_deadline:
                        raise GuestRestartError(
                            f"QEMU did not open its local serial socket within {QEMU_CONNECT_TIMEOUT_SECONDS}s"
                        )
                    time.sleep(0.01)
        except BaseException as error:
            cleanup_errors = self.cleanup()
            if cleanup_errors:
                rendered = "; ".join(cleanup_errors)
                raise GuestRestartError(f"{error}; QEMU cleanup failed: {rendered}") from error
            raise

    def _append_serial(self, data: bytes) -> None:
        self.serial.extend(data)
        assert self.serial_log is not None
        _append_private_log(self.serial_log, self.serial_path, data)

    def _append_stderr(self, data: bytes) -> None:
        self.stderr.extend(data)
        assert self.stderr_log is not None
        _append_private_log(self.stderr_log, self.stderr_path, data)

    def _read_more(self) -> None:
        if self.process is None:
            raise GuestRestartError("QEMU process was not started")
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise GuestRestartError(
                f"QEMU guest exceeded {QEMU_TIMEOUT_SECONDS}s; "
                f"serial tail={bytes(self.serial[-1024:])!r}; stderr tail={bytes(self.stderr[-1024:])!r}"
            )
        streams: list[object] = []
        if self.socket_open and self.socket is not None:
            streams.append(self.socket)
        if self.stderr_open and self.process.stderr is not None:
            streams.append(self.process.stderr)
        if not streams:
            raise GuestRestartError("QEMU closed both serial and stderr before the expected guest marker")
        try:
            ready, _, _ = select.select(streams, [], [], min(remaining, 1.0))
        except OSError as error:
            raise GuestRestartError(f"cannot read supervised QEMU output: {error}") from error
        if not ready:
            if self.process.poll() is not None:
                raise GuestRestartError(
                    f"QEMU exited with status {self.process.returncode}; "
                    f"serial tail={bytes(self.serial[-1024:])!r}; stderr tail={bytes(self.stderr[-1024:])!r}"
                )
            return
        for stream in ready:
            if stream is self.socket:
                assert self.socket is not None
                data = self.socket.recv(65_536)
                if not data:
                    self.socket_open = False
                    continue
                self._append_serial(data)
                if len(self.serial) > MAX_SERIAL_BYTES:
                    raise GuestRestartError(f"QEMU serial output exceeded {MAX_SERIAL_BYTES} bytes")
            else:
                assert self.process.stderr is not None
                data = os.read(self.process.stderr.fileno(), 65_536)
                if not data:
                    self.stderr_open = False
                    continue
                self._append_stderr(data)
                if len(self.stderr) > MAX_QEMU_STDERR_BYTES:
                    raise GuestRestartError(f"QEMU stderr exceeded {MAX_QEMU_STDERR_BYTES} bytes")

    def wait_for(self, marker: bytes, *, start: int = 0) -> int:
        while True:
            found = self.serial.find(marker, start)
            failure = self.serial.find(GUEST_FAILURE_PREFIX)
            if failure >= 0 and (found < 0 or failure < found):
                end = self.serial.find(b"\n", failure)
                if found >= 0 and (end < 0 or found < end):
                    partial = bytes(self.serial[failure:failure + 256])
                    raise GuestRestartError(
                        "guest init failure line was truncated before a later success marker: "
                        f"{partial!r}"
                    )
                if end >= 0:
                    rendered = self.serial[failure:end].decode("ascii", "replace")
                    raise GuestRestartError(f"guest init reported {rendered}")
                partial = bytes(self.serial[failure:failure + 256])
                try:
                    self._read_more()
                except GuestRestartError as error:
                    raise GuestRestartError(
                        f"guest init failure line was truncated: {partial!r}; {error}"
                    ) from error
                continue
            if found >= 0:
                return found
            self._read_more()

    def send(self, data: bytes) -> None:
        if not data or len(data) > MAX_INPUT_BYTES:
            raise GuestRestartError(f"serial request length {len(data)} exceeds 1..{MAX_INPUT_BYTES} bytes")
        if self.socket is None:
            raise GuestRestartError("QEMU serial socket is not open")
        try:
            self.socket.sendall(data)
        except OSError as error:
            raise GuestRestartError(f"could not send bounded request over private serial socket: {error}") from error

    def exchange(self, name: str, payload: bytes) -> bytes:
        begin = f"BPG:SQL-BEGIN:{name}\n".encode("ascii")
        end_prefix = f"BPG:SQL-END:{name}:".encode("ascii")
        begin_index = self.wait_for(begin) + len(begin)
        self.send(payload)
        end_index = self.wait_for(end_prefix, start=begin_index)
        line_end = self.wait_for(b"\n", start=end_index + len(end_prefix))
        raw = extract_phase(bytes(self.serial), name)
        if line_end < end_index:
            raise GuestRestartError(f"guest phase {name} ended before its status line")
        return raw

    def measurement(self, tag: str) -> DataMeasurement:
        marker = f"BPG:DATA:{tag}:".encode("ascii")
        start = self.wait_for(marker) + len(marker)
        line_end = self.wait_for(b"\n", start=start)
        line = b"BPG:DATA:" + tag.encode("ascii") + b":" + bytes(self.serial[start:line_end])
        return parse_data_measurement(line, tag)

    def data_image(self, tag: str) -> bytes:
        return self.file_image("data", tag, expected_size=DATA_BYTES)

    def file_image(self, name: str, tag: str, *, expected_size: int | None = None) -> bytes:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", name):
            raise GuestRestartError(f"invalid guest file name {name!r}")
        begin = f"BPG:FILE-HEX-BEGIN:{name}:{tag}\n".encode("ascii")
        end = f"BPG:FILE-HEX-END:{name}:{tag}\n".encode("ascii")
        begin_end = self.wait_for(begin) + len(begin)
        end_start = self.wait_for(end, start=begin_end)
        return decode_guest_file_hex(
            bytes(self.serial[begin_end:end_start]), f"{name}/{tag}", expected_size=expected_size
        )

    def complete(self, stage: str) -> None:
        self.wait_for(f"BPG:PHASE-COMPLETE:{stage}\n".encode("ascii"))

    def kill_direct_child(self, *, require_live: bool) -> int:
        if self.process is None:
            raise GuestRestartError("QEMU process was not started")
        running = self.process.poll() is None
        if require_live and not running:
            raise GuestRestartError(
                f"QEMU child exited before the controller's direct SIGKILL, status {self.process.returncode}"
            )
        if running:
            try:
                os.kill(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            return_code = self.process.wait(timeout=QEMU_KILL_WAIT_SECONDS)
        except subprocess.TimeoutExpired as error:
            raise GuestRestartError(
                f"direct QEMU child did not exit within {QEMU_KILL_WAIT_SECONDS}s after SIGKILL"
            ) from error
        if require_live and return_code != -signal.SIGKILL:
            raise GuestRestartError(f"direct QEMU child returned {return_code}, expected SIGKILL")
        self._drain_after_exit()
        return return_code

    def _drain_after_exit(self) -> None:
        if self.process is None or self.process.stderr is None:
            return
        while True:
            try:
                data = os.read(self.process.stderr.fileno(), 65_536)
            except OSError as error:
                raise GuestRestartError(f"cannot drain QEMU stderr during cleanup: {error}") from error
            if not data:
                break
            self._append_stderr(data)
            if len(self.stderr) > MAX_QEMU_STDERR_BYTES:
                raise GuestRestartError(f"QEMU stderr exceeded {MAX_QEMU_STDERR_BYTES} bytes during cleanup")

    def _close_resources(self) -> tuple[str, ...]:
        if self.resources_closed:
            return ()
        self.resources_closed = True
        errors: list[str] = []
        resources = (
            ("serial socket", self.socket),
            ("QEMU stderr pipe", self.process.stderr if self.process is not None else None),
            ("serial log", self.serial_log),
            ("stderr log", self.stderr_log),
        )
        for label, resource in resources:
            if resource is None:
                continue
            try:
                resource.close()
            except Exception as error:
                errors.append(f"cannot close {label}: {error}")
        return tuple(errors)

    def cleanup(self) -> tuple[str, ...]:
        errors: list[str] = []
        if self.process is not None:
            try:
                self.kill_direct_child(require_live=False)
            except (GuestRestartError, OSError) as error:
                errors.append(str(error))
        errors.extend(self._close_resources())
        return tuple(errors)


def validate_and_stop_after_commit(
    seed: QemuGuest, seed_raw: bytes
) -> tuple[tuple[ledger.OperationResponse, ...], int]:
    operations = validate_seed_acknowledgment(seed_raw)
    return operations, seed.kill_direct_child(require_live=True)


def _run_guest_stage(
    *,
    qemu: Path,
    kernel: Path,
    initramfs: Path,
    image: Path,
    workspace: Path,
    stage: str,
    input_bytes: int,
    schedule: str = DEFAULT_SCHEDULE,
    commit_event: str | None = None,
    partial_event: str | None = None,
) -> QemuGuest:
    serial_socket = workspace / f"{stage}.serial.sock"
    command = qemu_command(
        qemu,
        kernel,
        initramfs,
        image,
        serial_socket,
        stage,
        input_bytes,
        schedule,
        commit_event,
        partial_event,
    )
    return QemuGuest(command, serial_socket, workspace, stage)


def run_guest_restart(
    *,
    kernel_image_package: Path,
    modules_package: Path,
    probe: Path,
    busybox: Path,
    qemu: Path,
    mkfs: Path,
    cpio: Path,
    dpkg_deb: Path,
    schedule: str = DEFAULT_SCHEDULE,
    expected_reopen_data_sha256: str = EXPECTED_REOPEN_DATA_SHA256,
    interrupt_probe: Path | None = None,
    partial_probe: Path | None = None,
    commit_event: str | None = None,
    partial_event: str | None = None,
) -> None:
    if schedule not in SCHEDULES:
        raise GuestRestartError(f"unsupported guest schedule {schedule!r}")
    if not sys.platform.startswith("linux") or os.uname().machine != "x86_64":
        raise GuestRestartError("the opt-in guest restart check requires an x86-64 Linux host")
    if os.geteuid() == 0:
        raise GuestRestartError("run this check as an unprivileged user, not root")

    kernel_package = _verify_package(
        dpkg_deb, kernel_image_package, KERNEL_PACKAGE, KERNEL_PACKAGE_SHA256
    )
    module_package = _verify_package(
        dpkg_deb, modules_package, MODULES_PACKAGE, MODULES_PACKAGE_SHA256
    )
    probe = _resolve_file(probe, "Blood Linux probe", executable=True)
    _checked_hash(probe, "Blood Linux probe", PROBE_SHA256, 32 * 1024 * 1024)
    if schedule in {RECOVERY_WRITE_INTERRUPT_SCHEDULE, COMMIT_INTERRUPT_SCHEDULE}:
        if interrupt_probe is None:
            raise GuestRestartError(
                f"the {schedule} schedule requires the staged tests/linux_interrupt/build.py probe"
            )
        interrupt_probe = _resolve_file(interrupt_probe, "staged Linux interrupt probe", executable=True)
        _checked_hash(
            interrupt_probe,
            "staged Linux interrupt probe",
            INTERRUPT_PROBE_SHA256,
            32 * 1024 * 1024,
        )
    elif interrupt_probe is not None:
        raise GuestRestartError(
            "--interrupt-probe is valid only for recovery-write-interrupt or commit-interrupt"
        )
    if schedule in {PARTIAL_REPAIR_RESTART_SCHEDULE, *PARTIAL_PUBLICATION_SCHEDULES}:
        if partial_probe is None:
            raise GuestRestartError(
                f"the {schedule} schedule requires the staged tests/linux_partial/build.py probe"
            )
        partial_probe = _resolve_file(partial_probe, "staged capped partial-write probe", executable=True)
        _checked_hash(
            partial_probe,
            "staged capped partial-write probe",
            PARTIAL_PROBE_SHA256,
            32 * 1024 * 1024,
        )
    elif partial_probe is not None:
        raise GuestRestartError(
            "--partial-probe is valid only for recovery-partial-write or a partial-publication schedule"
        )
    if schedule == COMMIT_INTERRUPT_SCHEDULE:
        if commit_event not in COMMIT_INTERRUPT_EVENTS:
            raise GuestRestartError(
                "the commit-interrupt schedule requires --commit-event before_marker_write, "
                "after_marker_write, or after_marker_sync"
            )
    elif commit_event is not None:
        raise GuestRestartError("--commit-event is valid only for the commit-interrupt schedule")
    if schedule in PARTIAL_PUBLICATION_SCHEDULES:
        if partial_event not in PARTIAL_PUBLICATION_EVENTS:
            raise GuestRestartError(
                f"the {schedule} schedule requires --partial-event "
                "partial_wal_write or partial_body_write"
            )
    elif partial_event is not None:
        raise GuestRestartError(
            "--partial-event is valid only for a partial-publication schedule"
        )
    busybox = _resolve_file(busybox, "static BusyBox", executable=True)
    _checked_hash(busybox, "static BusyBox", BUSYBOX_SHA256, 8 * 1024 * 1024)
    qemu = _resolve_file(qemu, "QEMU system emulator", executable=True)
    _checked_hash(qemu, "QEMU system emulator", QEMU_SHA256, 64 * 1024 * 1024)
    qemu_version = _capture_version([str(qemu), "--version"], "read QEMU version")
    if re.search(r"QEMU emulator version 6\.2(?:\.|\s)", qemu_version) is None:
        raise GuestRestartError(f"QEMU 6.2 is required, found {qemu_version!r}")

    mkfs = _resolve_file(mkfs, "mkfs.ext4", executable=True)
    cpio = _resolve_file(cpio, "GNU cpio", executable=True)
    dpkg_deb = _resolve_file(dpkg_deb, "dpkg-deb", executable=True)
    _checked_hash(mkfs, "mkfs.ext4", MKFS_EXT4_SHA256, 64 * 1024 * 1024)
    _checked_hash(cpio, "GNU cpio", CPIO_SHA256, 32 * 1024 * 1024)
    mkfs_version = _capture_version([str(mkfs), "-V"], "read mkfs.ext4 version")
    cpio_version = _capture_version([str(cpio), "--version"], "read cpio version")

    temporary = tempfile.mkdtemp(prefix="bpg-guest-restart-", dir="/tmp")
    workspace = Path(temporary).resolve(strict=True)
    current_stage = "workspace-created"
    cleanup_errors: list[str] = []
    evidence: dict[str, object] = {
        "probe_sha256": PROBE_SHA256,
        "schedule": schedule,
        "stage": current_stage,
        "stage_history": [current_stage],
    }
    if schedule != COMMIT_INTERRUPT_SCHEDULE:
        evidence["expected_recovery_data_sha256"] = expected_reopen_data_sha256
    if schedule in PARTIAL_PUBLICATION_SCHEDULES:
        evidence["expected_recovery_data_sha256"] = EXPECTED_UNPUBLISHED_DATA_SHA256
    if schedule == RECOVERY_WRITE_INTERRUPT_SCHEDULE:
        evidence["interrupt_probe_sha256"] = INTERRUPT_PROBE_SHA256
        evidence["interrupt_event"] = INTERRUPT_EVENT
    elif schedule == PARTIAL_REPAIR_RESTART_SCHEDULE:
        evidence["partial_probe_sha256"] = PARTIAL_PROBE_SHA256
        evidence["partial_repair_event"] = PARTIAL_REPAIR_EVENT
        evidence["partial_repair_write_request_cap"] = PARTIAL_REPAIR_WRITE_REQUEST_CAP
    elif schedule in PARTIAL_PUBLICATION_SCHEDULES:
        evidence["partial_probe_sha256"] = PARTIAL_PROBE_SHA256
        evidence["partial_publication_event"] = partial_event
        evidence["partial_publication_sync_control"] = (
            schedule == PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE
        )
        evidence["partial_publication_write_request_cap"] = PARTIAL_PUBLICATION_WRITE_CAPS.get(
            partial_event or "", 0
        )
    elif schedule == COMMIT_INTERRUPT_SCHEDULE:
        evidence["interrupt_probe_sha256"] = INTERRUPT_PROBE_SHA256
        evidence["commit_interrupt_event"] = commit_event

    def set_stage(stage: str) -> None:
        nonlocal current_stage
        current_stage = stage
        _record_stage(workspace, evidence, stage)

    try:
        info = workspace.stat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise GuestRestartError(f"temporary workspace is not an owned mode-0700 directory: {workspace}")
        set_stage("extract-pinned-kernel-packages")
        image_extract = workspace / "kernel-image"
        modules_extract = workspace / "kernel-modules"
        image_extract.mkdir(mode=0o700)
        modules_extract.mkdir(mode=0o700)
        _run_tool(
            [str(dpkg_deb), "-x", str(kernel_package), str(image_extract)],
            label="extract pinned kernel image package",
            timeout=30,
            environment={"HOME": str(workspace), "TMPDIR": str(workspace)},
        )
        _run_tool(
            [str(dpkg_deb), "-x", str(module_package), str(modules_extract)],
            label="extract pinned kernel modules package",
            timeout=30,
            environment={"HOME": str(workspace), "TMPDIR": str(workspace)},
        )
        kernel = image_extract / "boot" / f"vmlinuz-{KERNEL_VERSION}"
        module = (
            modules_extract
            / "lib"
            / "modules"
            / KERNEL_VERSION
            / "kernel"
            / "drivers"
            / "block"
            / "virtio_blk.ko"
        )
        _checked_hash(kernel, "extracted guest kernel", KERNEL_IMAGE_SHA256, 16 * 1024 * 1024)
        _checked_hash(module, "extracted virtio_blk module", VIRTIO_BLK_MODULE_SHA256, 2 * 1024 * 1024)
        native_data_reference: bytes | None = None
        partial_intermediate_image: bytes | None = None
        if schedule == PARTIAL_REPAIR_RESTART_SCHEDULE:
            set_stage("native-clean-reference")
            if partial_probe is None:
                raise GuestRestartError("staged partial probe was not retained after validation")
            native_data_reference, native_reference_evidence = native_clean_reference(
                probe, workspace, expected_reopen_data_sha256
            )
            evidence["native_clean_reference"] = native_reference_evidence
            _write_private_json(workspace / "ledger.json", evidence)
        elif schedule in PARTIAL_PUBLICATION_SCHEDULES:
            set_stage("native-partial-publication-references")
            (
                partial_publication_old_layout,
                partial_publication_committed_layout,
                partial_publication_commit_response,
                partial_publication_old_data,
                partial_publication_committed_data,
            ) = native_partial_publication_references(probe, workspace)
            old_digest = sha256_bytes(partial_publication_old_data)
            committed_digest = sha256_bytes(partial_publication_committed_data)
            if old_digest != EXPECTED_UNPUBLISHED_DATA_SHA256:
                raise GuestRestartError(
                    f"native old reference SHA-256 {old_digest} does not match the pinned unpublished image "
                    f"{EXPECTED_UNPUBLISHED_DATA_SHA256}"
                )
            if committed_digest != expected_reopen_data_sha256:
                raise GuestRestartError(
                    f"native committed reference SHA-256 {committed_digest} does not match the pinned clean image "
                    f"{expected_reopen_data_sha256}"
                )
            evidence["native_partial_publication_references"] = {
                "old_data_sha256": old_digest,
                "old_data_size": len(partial_publication_old_data),
                "committed_data_sha256": committed_digest,
                "committed_data_size": len(partial_publication_committed_data),
                "old_control_sha256": sha256_bytes(partial_publication_old_layout.control),
                "old_wal_sha256": sha256_bytes(partial_publication_old_layout.wal),
                "committed_control_sha256": sha256_bytes(partial_publication_committed_layout.control),
                "committed_wal_sha256": sha256_bytes(partial_publication_committed_layout.wal),
                "ledger_state": ledger.RecoveryState.UNPUBLISHED.value,
                "recovery_pass_count": 2,
            }
            _write_private_json(workspace / "ledger.json", evidence)

        set_stage("build-private-initramfs")
        initramfs = _create_initramfs(
            workspace,
            probe=probe,
            busybox=busybox,
            module=module,
            cpio=cpio,
        )
        interrupt_initramfs: Path | None = None
        if schedule in {RECOVERY_WRITE_INTERRUPT_SCHEDULE, COMMIT_INTERRUPT_SCHEDULE}:
            if interrupt_probe is None:
                raise GuestRestartError("staged interrupt probe was not retained after validation")
            interrupt_initramfs = _create_initramfs(
                workspace,
                probe=interrupt_probe,
                busybox=busybox,
                module=module,
                cpio=cpio,
                name=("commit-interrupt" if schedule == COMMIT_INTERRUPT_SCHEDULE else "interrupt"),
            )
        partial_initramfs: Path | None = None
        if schedule in {PARTIAL_REPAIR_RESTART_SCHEDULE, *PARTIAL_PUBLICATION_SCHEDULES}:
            if partial_probe is None:
                raise GuestRestartError("staged partial probe was not retained after validation")
            partial_initramfs = _create_initramfs(
                workspace,
                probe=partial_probe,
                busybox=busybox,
                module=module,
                cpio=cpio,
                name=(
                    "partial-publication"
                    if schedule in PARTIAL_PUBLICATION_SCHEDULES
                    else "partial-repair"
                ),
            )
        set_stage("format-private-ext4-image")
        image = _create_ext4_image(workspace, mkfs)

        print(f"QEMU: {qemu_version.splitlines()[0]}")
        print(f"mkfs.ext4: {mkfs_version.splitlines()[0]}")
        print(f"cpio: {cpio_version.splitlines()[0]}")
        print(f"private workspace: {workspace} (mode 0700, uid {os.geteuid()})")
        print(f"private ext4 image: {image} ({DISK_BYTES} bytes, mode 0600)")

        seed_input = check_linux.query_stream(check_linux.QUERY_PREFIX + ("COMMIT",))
        recovery_input = check_linux.query_stream(check_linux.RECOVERY_QUERIES)
        if len(seed_input) > MAX_INPUT_BYTES or len(recovery_input) > MAX_INPUT_BYTES:
            raise GuestRestartError("fixed SQL stream exceeds the guest's 8 KiB input bound")

        set_stage("seed-guest-boot")
        seed = _run_guest_stage(
            qemu=qemu,
            kernel=kernel,
            initramfs=(
                interrupt_initramfs
                if schedule == COMMIT_INTERRUPT_SCHEDULE
                else partial_initramfs
                if schedule in PARTIAL_PUBLICATION_SCHEDULES
                else initramfs
            ),
            image=image,
            workspace=workspace,
            stage="seed",
            input_bytes=len(seed_input),
            schedule=schedule,
            commit_event=commit_event,
            partial_event=partial_event,
        )
        seed_operations: tuple[ledger.OperationResponse, ...] | None = None
        stopped_control: bytes | None = None
        stopped_wal: bytes | None = None
        stopped_data: bytes | None = None
        partial_publication_reboot_file_evidence: dict[str, object] | None = None
        try:
            set_stage("seed-sql-exchange")
            if schedule == COMMIT_INTERRUPT_SCHEDULE:
                if commit_event not in COMMIT_INTERRUPT_EVENTS:
                    raise GuestRestartError("commit-interrupt event was not retained after validation")
                begin_marker = f"BPG:COMMIT-INTERRUPT-BEGIN:{commit_event}\n".encode("ascii")
                begin_end = seed.wait_for(begin_marker) + len(begin_marker)
                seed.send(seed_input)
                stop_start = seed.wait_for(COMMIT_INTERRUPT_STOP_PREFIX, start=begin_end)
                stop_end = seed.wait_for(b"\n", start=stop_start) + 1
                response_prefix = bytes(seed.serial[begin_end:stop_start])
                stop_line = bytes(seed.serial[stop_start:stop_end])
                if seed.serial[stop_end:]:
                    raise GuestRestartError(
                        "guest emitted serial bytes after reporting the stopped COMMIT event"
                    )
                set_stage("seed-commit-interrupt-prefix-captured")
                seed_operations, stopped, seed_return_code = validate_and_stop_during_commit(
                    seed, response_prefix, stop_line, commit_event
                )
                evidence["seed_response_prefix_hex"] = response_prefix.hex()
                evidence["seed_operations"] = [
                    {
                        "operation": operation.operation,
                        "raw_hex": operation.raw.hex(),
                        "disconnected_after": operation.disconnected_after,
                    }
                    for operation in seed_operations
                ]
                evidence["seed_interrupt_stop"] = stopped
                evidence["seed_stop"] = {
                    "direct_qemu_return_code": seed_return_code,
                    "point": f"after exact {commit_event} stop and six-response prefix validation",
                }
                set_stage("seed-commit-interrupt-child-killed")
                print(
                    "seed stop: "
                    f"event={stopped['event']} pid={stopped['pid']} state={stopped['state']} "
                    f"stdout_bytes={stopped['stdout_bytes']} stderr_bytes={stopped['stderr_bytes']} "
                    f"direct_qemu_return_code={seed_return_code}"
                )
                print(
                    f"seed guest: process stopped at {commit_event}; six SQL responses validated, "
                    "COMMIT response empty; direct QEMU child received SIGKILL (-9)"
                )
            elif schedule in PARTIAL_PUBLICATION_SCHEDULES:
                if partial_event not in PARTIAL_PUBLICATION_EVENTS:
                    raise GuestRestartError("partial-publication event was not retained after validation")
                sync_control = schedule == PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE
                begin_marker = f"BPG:PARTIAL-PUBLICATION-BEGIN:{partial_event}\n".encode("ascii")
                begin_end = seed.wait_for(begin_marker) + len(begin_marker)
                seed.send(seed_input)

                input_prefix = b"BPG:PARTIAL-PUBLICATION-INPUT:"
                input_start = seed.wait_for(input_prefix, start=begin_end)
                if input_start != begin_end:
                    raise GuestRestartError("unexpected serial bytes appeared before seed input confirmation")
                input_end = seed.wait_for(b"\n", start=input_start) + 1
                input_evidence = validate_partial_publication_input(
                    bytes(seed.serial[input_start:input_end]),
                    expected_bytes=len(seed_input),
                    expected_sha256=sha256_bytes(seed_input),
                )
                evidence["partial_publication_seed_input"] = input_evidence
                _write_private_json(workspace / "ledger.json", evidence)

                stop_start = seed.wait_for(PARTIAL_PUBLICATION_STOP_PREFIX, start=input_end)
                stop_end = seed.wait_for(b"\n", start=stop_start) + 1
                response_prefix = bytes(seed.serial[input_end:stop_start])
                stop_line = bytes(seed.serial[stop_start:stop_end])
                sync_line = b""
                marker_capture_start = stop_end
                if sync_control:
                    expected_sync_line = (
                        PARTIAL_PUBLICATION_SYNC_COMPLETE_PREFIX
                        + partial_event.encode("ascii")
                        + b"\n"
                    )
                    sync_start = seed.wait_for(expected_sync_line, start=stop_end)
                    if sync_start != stop_end:
                        raise GuestRestartError("serial bytes appeared before the explicit post-stop guest sync")
                    sync_line = expected_sync_line
                    marker_capture_start = sync_start + len(sync_line)
                marker_begin = (
                    PARTIAL_PUBLICATION_STOP_MARKER_BEGIN_PREFIX
                    + partial_event.encode("ascii")
                    + b"\n"
                )
                marker_begin_start = seed.wait_for(marker_begin, start=marker_capture_start)
                if marker_begin_start != marker_capture_start:
                    raise GuestRestartError("serial bytes appeared before the stopped marker capture")
                marker_content_start = marker_begin_start + len(marker_begin)
                marker_end = (
                    PARTIAL_PUBLICATION_STOP_MARKER_END_PREFIX
                    + partial_event.encode("ascii")
                    + b"\n"
                )
                marker_end_start = seed.wait_for(marker_end, start=marker_content_start)
                stop_marker = bytes(seed.serial[marker_content_start:marker_end_start])
                operations, stopped = validate_partial_publication_stop(
                    response_prefix,
                    stop_line,
                    stop_marker,
                    partial_event,
                    partial_publication_commit_response,
                )
                if seed.serial[stop_end:marker_end_start] != sync_line + marker_begin + stop_marker:
                    raise GuestRestartError("partial-publication stop marker capture has unexpected serial bytes")
                evidence["partial_publication_stop"] = stopped
                evidence["partial_publication_response_prefix_hex"] = response_prefix.hex()
                evidence["seed_operations"] = [
                    {
                        "operation": operation.operation,
                        "raw_hex": operation.raw.hex(),
                        "disconnected_after": operation.disconnected_after,
                    }
                    for operation in operations
                ]
                seed_operations = operations

                stopped_control = seed.file_image(
                    "control", "stopped", expected_size=check_linux.CONTROL_BYTES
                )
                stopped_wal = seed.file_image("wal", "stopped")
                stopped_data = seed.file_image("data", "stopped", expected_size=DATA_BYTES)
                layout_evidence = validate_partial_publication_layout(
                    partial_event,
                    partial_publication_old_layout,
                    partial_publication_committed_layout,
                    stopped_control,
                    stopped_wal,
                    stopped_data,
                )
                evidence["partial_publication_stopped_layout"] = {
                    **layout_evidence,
                    "control_sha256": sha256_bytes(stopped_control),
                    "control_size": len(stopped_control),
                    "wal_sha256": sha256_bytes(stopped_wal),
                    "wal_size": len(stopped_wal),
                    "data_sha256": sha256_bytes(stopped_data),
                    "data_size": len(stopped_data),
                    "old_native_data_sha256": sha256_bytes(partial_publication_old_data),
                    "committed_native_data_sha256": sha256_bytes(partial_publication_committed_data),
                }
                evidence["partial_publication_sync_control"] = {
                    "enabled": sync_control,
                    "guest_sync_completed_after_stop_before_file_capture": sync_control,
                    "sync_completion_line": (
                        sync_line.decode("ascii").rstrip("\n") if sync_line else None
                    ),
                }
                seed.complete("seed")
                _write_private_json(workspace / "ledger.json", evidence)
                set_stage("partial-publication-stop-and-layout-validated")
                print(
                    f"partial-publication seed: event={stopped['event']} state=T "
                    f"six SQL replies validated; exact marker={stopped['stop_marker']!r}; "
                    f"guest_sync_after_stop={str(sync_control).lower()}"
                )
                if partial_event == "partial_wal_write":
                    print(
                        "stopped guest layout: observed WAL append prefix "
                        f"{layout_evidence['observed_wal_append_prefix_bytes']} bytes; "
                        "control and data match native old layout"
                    )
                else:
                    print(
                        "stopped guest layout: control body image-equivalent prefix candidates "
                        f"{layout_evidence['image_equivalent_prefix_lengths']}; "
                        "actual syscall byte count not measured; marker unchanged"
                    )
                seed_return_code = seed.kill_direct_child(require_live=True)
                stop_point = (
                    "after exact stopped marker and guest-visible layout capture; no extra guest-wide sync"
                    if not sync_control
                    else "after exact stopped marker, explicit guest-wide sync, and guest-visible layout capture"
                )
                evidence["partial_publication_qemu_stop"] = {
                    "direct_qemu_return_code": seed_return_code,
                    "target_process_state_at_stop": "T",
                    "point": stop_point,
                }
                set_stage("partial-publication-seed-child-killed")
                print(
                    "partial-publication seed: direct QEMU child received SIGKILL (-9) "
                    + (
                        "after the explicit guest sync control"
                        if sync_control
                        else "without an extra guest-wide sync"
                    )
                )
            elif schedule == COMMIT_STOP_SCHEDULE:
                seed_raw = seed.exchange("seed", seed_input)
                # The guest has emitted its clean probe-exit marker. Kill QEMU
                # immediately after validating COMMIT, before ledger/stage I/O.
                seed_operations, seed_return_code = validate_and_stop_after_commit(seed, seed_raw)
                evidence["seed_response_hex"] = seed_raw.hex()
                evidence["seed_operations"] = [
                    {"operation": operation.operation, "raw_hex": operation.raw.hex()}
                    for operation in seed_operations
                ]
                evidence["seed_stop"] = {
                    "direct_qemu_return_code": seed_return_code,
                    "point": "after probe exit and complete COMMIT C+Z validation",
                }
                set_stage("seed-commit-stop-child-killed")
                print(
                    "seed guest: complete COMMIT C+Z validated after probe exit; "
                    "direct QEMU child received SIGKILL (-9)"
                )
            else:
                seed_raw = seed.exchange("seed", seed_input)
                seed_operations = validate_seed_acknowledgment(seed_raw)
                evidence["seed_response_hex"] = seed_raw.hex()
                set_stage("seed-acknowledgment-validation")
                evidence["seed_operations"] = [
                    {"operation": operation.operation, "raw_hex": operation.raw.hex()}
                    for operation in seed_operations
                ]
                _write_private_json(workspace / "ledger.json", evidence)
                print("seed guest: seven SQL responses matched; COMMIT C+Z acknowledgment verified")
                set_stage("seed-wait-for-dirty-measurement")
                dirty = seed.measurement("dirty")
                if dirty.sha256 != ZERO_DATA_SHA256:
                    raise GuestRestartError("seed guest did not leave the expected all-zero derived data image")
                evidence["seed_dirty_data_sha256"] = dirty.sha256
                _write_private_json(workspace / "ledger.json", evidence)
                seed.complete("seed")
                set_stage("seed-dirty-measurement-validated-before-qemu-kill")
                print(f"seed guest: derived data SHA-256 after guest-wide sync {dirty.sha256}")
                seed_return_code = seed.kill_direct_child(require_live=True)
                evidence["seed_stop"] = {
                    "direct_qemu_return_code": seed_return_code,
                    "point": "after guest dirty-data sync",
                }
                set_stage("seed-synced-repair-child-killed")
                print("seed guest: direct QEMU child received SIGKILL and exited with status -9")
        finally:
            cleanup_errors.extend(f"seed guest: {error}" for error in seed.cleanup())
        if cleanup_errors:
            raise GuestRestartError("QEMU cleanup failed: " + "; ".join(cleanup_errors))

        if schedule == RECOVERY_WRITE_INTERRUPT_SCHEDULE:
            if interrupt_initramfs is None:
                raise GuestRestartError("the recovery-write-interrupt schedule is missing its staged initramfs")
            set_stage("repair-interrupt-guest-boot")
            interrupted = _run_guest_stage(
                qemu=qemu,
                kernel=kernel,
                initramfs=interrupt_initramfs,
                image=image,
                workspace=workspace,
                stage="interrupt",
                input_bytes=len(recovery_input),
                schedule=schedule,
            )
            try:
                set_stage("repair-interrupt-dirty-input-measurement")
                before_interrupt = interrupted.measurement("before")
                evidence["interrupt_dirty_input"] = {
                    "sha256": before_interrupt.sha256,
                    "size": before_interrupt.size,
                }
                if before_interrupt.sha256 != ZERO_DATA_SHA256:
                    raise GuestRestartError(
                        "interrupt guest did not start recovery from the synced all-zero derived data image"
                    )
                _write_private_json(workspace / "ledger.json", evidence)

                begin_marker = b"BPG:INTERRUPT-BEGIN:reopen1\n"
                begin_end = interrupted.wait_for(begin_marker) + len(begin_marker)
                set_stage("repair-interrupt-probe-running")
                interrupted.send(recovery_input)
                stop_prefix = b"BPG:INTERRUPT-STOPPED:"
                stop_start = interrupted.wait_for(stop_prefix, start=begin_end)
                stop_end = interrupted.wait_for(b"\n", start=stop_start) + 1
                stopped = validate_interrupt_stop(
                    bytes(interrupted.serial[begin_end:stop_start]),
                    bytes(interrupted.serial[stop_start:stop_end]),
                )
                evidence["repair_interrupt_stop"] = stopped
                set_stage("repair-interrupt-stop-validated")

                intermediate = interrupted.measurement("intermediate")
                evidence["repair_intermediate_data"] = {
                    "sha256": intermediate.sha256,
                    "size": intermediate.size,
                    "point": "guest-visible after all repair pwrite bytes, before data fsync",
                }
                set_stage("repair-intermediate-image-measured")
                validate_interrupted_repair(
                    before_interrupt, intermediate, expected_reopen_data_sha256
                )
                set_stage("repair-intermediate-image-validated")
                _write_private_json(workspace / "ledger.json", evidence)
                interrupted.complete("interrupt")
                print(
                    "interrupt guest: targeted probe is stopped at after_repair_write; "
                    "SQL stdout is empty"
                )
                print(
                    f"interrupted repair bytes: {before_interrupt.sha256} -> {intermediate.sha256} "
                    "(post-write, pre-sync guest-visible image matches the pinned clean reference)"
                )
                set_stage("repair-interrupt-qemu-kill-requested")
                interrupted_return_code = interrupted.kill_direct_child(require_live=True)
                evidence["repair_interrupt_qemu_stop"] = {
                    "direct_qemu_return_code": interrupted_return_code,
                    "target_process_state_at_stop": "T",
                    "point": "after guest init confirmed target PID stopped at after_repair_write",
                }
                set_stage("repair-interrupt-child-killed")
                print("interrupt guest: direct QEMU child received SIGKILL and exited with status -9")
            finally:
                cleanup_errors.extend(
                    f"interrupt guest: {error}" for error in interrupted.cleanup()
                )
            if cleanup_errors:
                raise GuestRestartError("QEMU cleanup failed: " + "; ".join(cleanup_errors))

        if schedule == PARTIAL_REPAIR_RESTART_SCHEDULE:
            if partial_initramfs is None or native_data_reference is None:
                raise GuestRestartError("the recovery-partial-write schedule is missing its staged inputs")
            set_stage("partial-repair-interrupt-guest-boot")
            interrupted = _run_guest_stage(
                qemu=qemu,
                kernel=kernel,
                initramfs=partial_initramfs,
                image=image,
                workspace=workspace,
                stage="interrupt",
                input_bytes=len(recovery_input),
                schedule=schedule,
            )
            try:
                set_stage("partial-repair-before-image-measurement")
                before_measurement = interrupted.measurement("before")
                before_image = interrupted.data_image("before")
                validate_data_image(before_measurement, before_image, "partial-repair pre-write image")
                if before_image != bytes(DATA_BYTES):
                    raise GuestRestartError(
                        "partial repair did not start from the exact synced all-zero derived image"
                    )
                evidence["partial_repair_before_image"] = {
                    "sha256": sha256_bytes(before_image),
                    "size": len(before_image),
                    "all_zero": True,
                }

                begin_marker = b"BPG:PARTIAL-REPAIR-BEGIN:reopen1\n"
                begin_end = interrupted.wait_for(begin_marker) + len(begin_marker)
                set_stage("partial-repair-probe-running")
                interrupted.send(recovery_input)
                stop_start = interrupted.wait_for(PARTIAL_REPAIR_STOP_PREFIX, start=begin_end)
                stop_end = interrupted.wait_for(b"\n", start=stop_start) + 1
                stopped = validate_partial_repair_stop(
                    bytes(interrupted.serial[begin_end:stop_start]),
                    bytes(interrupted.serial[stop_start:stop_end]),
                )
                evidence["partial_repair_stop"] = stopped
                set_stage("partial-repair-stop-validated")

                intermediate_measurement = interrupted.measurement("intermediate")
                intermediate_image = interrupted.data_image("intermediate")
                partial_intermediate_image = intermediate_image
                validate_data_image(
                    intermediate_measurement,
                    intermediate_image,
                    "partial-repair intermediate image",
                )
                prefix_candidates = validate_partial_repair_prefix(
                    before_image,
                    intermediate_image,
                    native_data_reference,
                )
                evidence["partial_repair_intermediate_image"] = {
                    "sha256": sha256_bytes(intermediate_image),
                    "size": len(intermediate_image),
                    "point": "guest-visible after the first capped data pwrite and before repair sync",
                    "image_equivalent_prefix_length_ranges": [
                        list(bounds) for bounds in integer_ranges(prefix_candidates)
                    ],
                    "image_equivalent_prefix_length_count": len(prefix_candidates),
                    "actual_syscall_byte_count": "not measured by this image comparison",
                    "write_request_cap": PARTIAL_REPAIR_WRITE_REQUEST_CAP,
                    "clean_native_reference_sha256": sha256_bytes(native_data_reference),
                }
                set_stage("partial-repair-intermediate-image-validated")
                _write_private_json(workspace / "ledger.json", evidence)
                interrupted.complete("interrupt")
                print(
                    "partial-repair guest: event=partial_repair_write state=T stdout_bytes=0; "
                    "exact stop marker validated"
                )
                print(
                    f"intermediate guest image: SHA-256 {sha256_bytes(intermediate_image)}; "
                    "image-equivalent clean-reference prefix lengths: "
                    f"{integer_ranges(prefix_candidates)} "
                    f"({len(prefix_candidates)} lengths; cap={PARTIAL_REPAIR_WRITE_REQUEST_CAP}; "
                    "actual syscall byte count not measured)"
                )
                set_stage("partial-repair-qemu-kill-requested")
                interrupted_return_code = interrupted.kill_direct_child(require_live=True)
                evidence["partial_repair_qemu_stop"] = {
                    "direct_qemu_return_code": interrupted_return_code,
                    "target_process_state_at_stop": "T",
                    "point": "after exact intermediate image capture; no extra guest-wide sync",
                }
                set_stage("partial-repair-interrupt-child-killed")
                print(
                    "partial-repair guest: direct QEMU child received SIGKILL (-9) "
                    "without an extra guest-wide sync"
                )
            finally:
                cleanup_errors.extend(
                    f"partial-repair guest: {error}" for error in interrupted.cleanup()
                )
            if cleanup_errors:
                raise GuestRestartError("QEMU cleanup failed: " + "; ".join(cleanup_errors))

        set_stage("recovery-guest-boot")
        verify = _run_guest_stage(
            qemu=qemu,
            kernel=kernel,
            initramfs=initramfs,
            image=image,
            workspace=workspace,
            stage="verify",
            input_bytes=len(recovery_input),
            schedule=schedule,
        )
        try:
            before: DataMeasurement | None = None
            restart_input_image: bytes | None = None
            restart_control_image: bytes | None = None
            restart_wal_image: bytes | None = None
            after1_image: bytes | None = None
            after2_image: bytes | None = None
            if schedule in {
                DEFAULT_SCHEDULE,
                RECOVERY_WRITE_INTERRUPT_SCHEDULE,
                COMMIT_INTERRUPT_SCHEDULE,
            }:
                set_stage("recovery-before-measurement")
                before = verify.measurement("before")
                evidence["recovery_data_before_sha256"] = before.sha256
                _write_private_json(workspace / "ledger.json", evidence)
                if (
                    schedule == RECOVERY_WRITE_INTERRUPT_SCHEDULE
                    and before.sha256 != ZERO_DATA_SHA256
                ):
                    raise GuestRestartError(
                        "third-guest repeat-repair witness requires the exact all-zero precondition; "
                        "a writeback before measurement leaves the witness unavailable and is not "
                        "by itself a database-correctness verdict"
                    )
            if schedule in {PARTIAL_REPAIR_RESTART_SCHEDULE, *PARTIAL_PUBLICATION_SCHEDULES}:
                restart_input = verify.measurement("restart_input")
                if schedule in PARTIAL_PUBLICATION_SCHEDULES:
                    restart_control_image = verify.file_image(
                        "control", "restart_input", expected_size=check_linux.CONTROL_BYTES
                    )
                    restart_wal_image = verify.file_image("wal", "restart_input")
                restart_input_image = verify.data_image("restart_input")
                validate_data_image(restart_input, restart_input_image, "new-boot pre-recovery image")
                if schedule in PARTIAL_PUBLICATION_SCHEDULES:
                    if (
                        stopped_control is None
                        or stopped_wal is None
                        or stopped_data is None
                        or restart_control_image is None
                        or restart_wal_image is None
                        or partial_publication_old_layout is None
                        or partial_publication_committed_layout is None
                    ):
                        raise GuestRestartError(
                            "partial-publication schedule is missing one of its exact stop or reboot file images"
                        )
                    partial_publication_reboot_file_evidence = compare_partial_publication_reboot_files(
                        partial_event,
                        {
                            "control": stopped_control,
                            "wal": stopped_wal,
                            "data": stopped_data,
                        },
                        {
                            "control": restart_control_image,
                            "wal": restart_wal_image,
                            "data": restart_input_image,
                        },
                        partial_publication_old_layout,
                        partial_publication_committed_layout,
                        partial_publication_old_data,
                        partial_publication_committed_data,
                    )
                    evidence["new_boot_recovery_data_input"] = {
                        "size": len(restart_input_image),
                        "sha256": sha256_bytes(restart_input_image),
                        "matches_stopped_guest": restart_input_image == stopped_data,
                        "matches_native_old": restart_input_image == partial_publication_old_data,
                        "matches_native_complete": restart_input_image == partial_publication_committed_data,
                    }
                    evidence["partial_publication_reboot_files"] = (
                        partial_publication_reboot_file_evidence
                    )
                    files = partial_publication_reboot_file_evidence["files"]
                    if not isinstance(files, dict):
                        raise GuestRestartError("new-boot partial-publication file evidence is malformed")
                    for name in ("control", "wal", "data"):
                        file_evidence = files[name]
                        if not isinstance(file_evidence, dict):
                            raise GuestRestartError(f"new-boot {name} file evidence is malformed")
                        matches = file_evidence["exact_matches"]
                        match_text = ",".join(matches) if isinstance(matches, list) and matches else "none"
                        print(
                            f"new-boot {name}: size={file_evidence['size']} "
                            f"sha256={file_evidence['sha256']} "
                            f"matches_stopped={str(file_evidence['matches_stopped_guest']).lower()} "
                            f"matches_native_old={str(file_evidence['matches_native_old']).lower()} "
                            f"matches_native_complete={str(file_evidence['matches_native_complete']).lower()} "
                            f"exact_matches={match_text}"
                        )
                    print(
                        "new-boot partial target relationship: "
                        f"{partial_publication_reboot_file_evidence['target_file']} "
                        f"{partial_publication_reboot_file_evidence['target_file_relationship']}"
                    )
                else:
                    evidence["new_boot_recovery_input"] = {
                        "sha256": sha256_bytes(restart_input_image),
                        "size": len(restart_input_image),
                        "matches_interrupted_guest_image": (
                            restart_input_image == partial_intermediate_image
                        ),
                        "matches_clean_native_reference": (
                            restart_input_image == native_data_reference
                            if native_data_reference is not None
                            else False
                        ),
                    }
                _write_private_json(workspace / "ledger.json", evidence)
            set_stage("recovery-reopen1")
            first_raw = verify.exchange("reopen1", recovery_input)
            after1 = verify.measurement("after1")
            if schedule in {PARTIAL_REPAIR_RESTART_SCHEDULE, *PARTIAL_PUBLICATION_SCHEDULES}:
                after1_image = verify.data_image("after1")
                validate_data_image(after1, after1_image, "first clean recovery reopen image")
            evidence["recovery_reopen1"] = {
                "response_hex": first_raw.hex(),
                "data_sha256": after1.sha256,
            }
            _write_private_json(workspace / "ledger.json", evidence)
            set_stage("recovery-reopen2")
            second_raw = verify.exchange("reopen2", recovery_input)
            after2 = verify.measurement("after2")
            if schedule in {PARTIAL_REPAIR_RESTART_SCHEDULE, *PARTIAL_PUBLICATION_SCHEDULES}:
                after2_image = verify.data_image("after2")
                validate_data_image(after2, after2_image, "second clean recovery reopen image")
            evidence["recovery_reopen2"] = {
                "response_hex": second_raw.hex(),
                "data_sha256": after2.sha256,
            }
            _write_private_json(workspace / "ledger.json", evidence)
            verify.complete("verify")

            first_replies = check_linux.split_at_ready(first_raw, 2, "guest recovery process 1")
            second_replies = check_linux.split_at_ready(second_raw, 2, "guest recovery process 2")
            if seed_operations is None:
                raise GuestRestartError("seed acknowledgment evidence was not retained")
            process_outcome = ledger.Outcome.CLEAN
            if schedule == COMMIT_INTERRUPT_SCHEDULE:
                process_outcome = {
                    "before_marker_write": ledger.Outcome.PRE_MARKER,
                    "after_marker_write": ledger.Outcome.MARKER_UNCERTAIN,
                    "after_marker_sync": ledger.Outcome.MARKER_SYNCED_REPLY_LOST,
                }[commit_event]
            elif schedule in PARTIAL_PUBLICATION_SCHEDULES:
                process_outcome = ledger.Outcome.PRE_MARKER
            report = ledger.evaluate_process_run(
                ledger.ProcessRun(
                    process_outcome,
                    seed_operations,
                    (
                        ledger.RecoveryObservation(first_replies[0], first_replies[1]),
                        ledger.RecoveryObservation(second_replies[0], second_replies[1]),
                    ),
                )
            )
            evidence["ledger_report"] = {
                "commit_acknowledged": report.commit_acknowledged,
                "outcome": report.outcome.value,
                "recovered_state": report.recovered_state.value,
                "recovery_pass_count": report.recovery_pass_count,
                "terminal_acknowledged": report.terminal_acknowledged,
            }
            expected_state = {
                ledger.Outcome.PRE_MARKER: ledger.RecoveryState.UNPUBLISHED,
                ledger.Outcome.MARKER_UNCERTAIN: None,
                ledger.Outcome.MARKER_SYNCED_REPLY_LOST: ledger.RecoveryState.PUBLISHED,
                ledger.Outcome.CLEAN: ledger.RecoveryState.PUBLISHED,
            }[process_outcome]
            expected_acknowledgment = schedule not in {
                COMMIT_INTERRUPT_SCHEDULE,
                *PARTIAL_PUBLICATION_SCHEDULES,
            }
            if (
                report.outcome is not process_outcome
                or (expected_state is not None and report.recovered_state is not expected_state)
                or report.commit_acknowledged != expected_acknowledgment
                or report.terminal_acknowledged != expected_acknowledgment
                or report.recovery_pass_count != 2
            ):
                raise GuestRestartError(f"independent process ledger rejected the recovered outcome: {report}")
            set_stage("independent-process-ledger-validated")
            print(
                "ledger: "
                f"outcome={report.outcome.value} "
                f"commit_acknowledged={str(report.commit_acknowledged).lower()} "
                f"recovered_state={report.recovered_state.value} "
                f"recovery_passes={report.recovery_pass_count}"
            )
            if schedule == COMMIT_STOP_SCHEDULE:
                set_stage("committed-image-validation")
                validate_recovery_image(after1, after2, expected_reopen_data_sha256)
                evidence["recovery_image_validation"] = {
                    "expected_sha256": expected_reopen_data_sha256,
                    "matched_reopen_count": 2,
                }
                set_stage("committed-image-validated")
                print(
                    "recovery guest: independent ledger confirmed published COMMIT "
                    "across two separate SQL reopens"
                )
                print(
                    f"committed data image: {after1.sha256} -> {after2.sha256} "
                    "(both match the pinned reference)"
                )
            elif schedule == COMMIT_INTERRUPT_SCHEDULE:
                set_stage("commit-interrupt-image-validation")
                expected_reopen_data_sha256 = validate_commit_interrupt_image(
                    report.recovered_state, after1, after2
                )
                evidence["expected_recovery_data_sha256"] = expected_reopen_data_sha256
                evidence["recovery_image_validation"] = {
                    "expected_sha256": expected_reopen_data_sha256,
                    "matched_reopen_count": 2,
                    "measured_before_sha256": before.sha256 if before is not None else None,
                    "state": report.recovered_state.value,
                }
                set_stage("commit-interrupt-image-validated")
                print(
                    f"recovery guest: two separate SQL reopens returned {report.recovered_state.value} "
                    f"after {commit_event}; no COMMIT response was acknowledged"
                )
                print(
                    f"measured data image: {before.sha256 if before is not None else 'missing'} -> "
                    f"{after1.sha256} -> {after2.sha256} "
                    "(both final images match the pinned native clean reference)"
                )
            elif schedule == PARTIAL_REPAIR_RESTART_SCHEDULE:
                if (
                    native_data_reference is None
                    or partial_intermediate_image is None
                    or restart_input_image is None
                    or after1_image is None
                    or after2_image is None
                ):
                    raise GuestRestartError("partial-repair schedule is missing an exact data image")
                transition = validate_partial_repair_reopens(
                    restart_input_image, after1_image, after2_image, native_data_reference
                )
                evidence["new_boot_recovery_input"] = {
                    "sha256": sha256_bytes(restart_input_image),
                    "size": len(restart_input_image),
                    "matches_interrupted_guest_image": restart_input_image == partial_intermediate_image,
                    "matches_clean_native_reference": restart_input_image == native_data_reference,
                }
                evidence["recovery_image_validation"] = {
                    "expected_sha256": sha256_bytes(native_data_reference),
                    "first_reopen_exact_match": True,
                    "second_reopen_exact_match": True,
                    "matched_reopen_count": 2,
                }
                evidence["partial_repair_transition"] = transition
                set_stage("partial-repair-final-image-validated")
                print(
                    "new-boot input image: "
                    f"{sha256_bytes(restart_input_image)} "
                    f"(clean-reference match={str(restart_input_image == native_data_reference).lower()})"
                )
                if transition["classification"] == "already_clean_unchanged":
                    print(
                        "new-boot data was already the exact clean native reference; "
                        "two independent SQL reopens preserved that full image unchanged"
                    )
                else:
                    print(
                        "observed repair transition: new-boot input differed from the clean native reference; "
                        "the first of two independent SQL reopens produced the exact full reference image"
                    )
            elif schedule in PARTIAL_PUBLICATION_SCHEDULES:
                if (
                    restart_input_image is None
                    or after1_image is None
                    or after2_image is None
                    or partial_publication_old_data is None
                    or partial_publication_reboot_file_evidence is None
                ):
                    raise GuestRestartError(
                        "partial-publication schedule is missing an exact reboot or recovery image"
                    )
                recovery_images = validate_partial_publication_reopens(
                    restart_input_image,
                    stopped_data,
                    after1_image,
                    after2_image,
                    partial_publication_old_data,
                )
                evidence["recovery_image_validation"] = {
                    "expected_sha256": EXPECTED_UNPUBLISHED_DATA_SHA256,
                    "first_reopen_exact_match": True,
                    "second_reopen_exact_match": True,
                    "matched_reopen_count": 2,
                    "matches_stopped_guest_data": recovery_images["restart_input_matches_stopped_guest_data"],
                    "restart_input_matches_old_native_reference": (
                        recovery_images["restart_input_matches_old_native_reference"]
                    ),
                }
                evidence["partial_publication_recovery"] = recovery_images
                target_matches_stopped = partial_publication_reboot_file_evidence[
                    "target_file_matches_stopped_guest"
                ]
                sync_evidence = evidence.get("partial_publication_sync_control")
                if isinstance(sync_evidence, dict):
                    sync_evidence["target_file_matches_stopped_guest_after_reboot"] = target_matches_stopped
                    sync_evidence["verified"] = (
                        target_matches_stopped is True
                        if schedule == PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE
                        else None
                    )
                _write_private_json(workspace / "ledger.json", evidence)
                if (
                    schedule == PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE
                    and target_matches_stopped is not True
                ):
                    raise GuestRestartError(
                        "post-stop guest sync control did not make the exact stopped target file image "
                        "visible on the new boot after two PRE_MARKER SQL reopens"
                    )
                set_stage("partial-publication-old-image-validated")
                print(
                    "partial-publication recovery: independent PRE_MARKER ledger confirmed the wholly "
                    "unpublished old SQL state across two clean reopens"
                )
                print(
                    f"pinned old native data image: {sha256_bytes(partial_publication_old_data)}; "
                    f"new-boot data matches stopped guest={str(recovery_images['restart_input_matches_stopped_guest_data']).lower()}; "
                    "both post-reopen data images match the pinned old native digest"
                )
            else:
                if before is None:
                    raise GuestRestartError("dirty-repair schedule is missing its pre-reopen measurement")
                set_stage("clean-reference-repair-validation")
                validate_repair(before, after1, after2, expected_reopen_data_sha256)
                set_stage("clean-reference-repair-validated")
                print("recovery guest: two separate SQL reopens returned the published rows in both tables")
                print(f"repair evidence: {before.sha256} -> {after1.sha256} -> {after2.sha256}")
            verify.kill_direct_child(require_live=True)
            print("recovery guest: direct QEMU child received SIGKILL and exited with status -9")
        finally:
            cleanup_errors.extend(f"recovery guest: {error}" for error in verify.cleanup())
        if cleanup_errors:
            raise GuestRestartError("QEMU cleanup failed: " + "; ".join(cleanup_errors))

        set_stage("completed")
        history = evidence.get("stage_history", [])
        if isinstance(history, list):
            print(f"stage evidence ({schedule}): " + " -> ".join(str(stage) for stage in history))
    except BaseException as error:
        failure_text = f"stage: {current_stage}\n{type(error).__name__}: {error}\n"
        if cleanup_errors:
            failure_text += "cleanup errors:\n" + "\n".join(cleanup_errors) + "\n"
        evidence["failure"] = f"{type(error).__name__}: {error}"
        evidence["cleanup_errors"] = cleanup_errors
        evidence["stage"] = current_stage
        evidence_errors: list[str] = []
        for path, data in (
            (workspace / "stage.txt", f"{current_stage}\n".encode("utf-8")),
            (workspace / "ledger.json", (json.dumps(evidence, indent=2, sort_keys=True) + "\n").encode("utf-8")),
            (workspace / "failure.txt", failure_text.encode("utf-8", "replace")),
        ):
            try:
                _write_private_file(path, data)
            except GuestRestartError as evidence_error:
                evidence_errors.append(str(evidence_error))
        message = f"failure at stage {current_stage}; private evidence retained at {workspace}: {error}"
        if cleanup_errors:
            message += "; cleanup errors: " + "; ".join(cleanup_errors)
        if evidence_errors:
            message += "; evidence recording errors: " + "; ".join(evidence_errors)
        if isinstance(error, Exception):
            raise GuestRestartError(message) from error
        print(f"guest restart check interrupted: {message}", file=sys.stderr)
        raise
    else:
        try:
            shutil.rmtree(workspace)
        except OSError as error:
            raise GuestRestartError(
                f"guest restart check passed, but private workspace cleanup failed at {workspace}: {error}"
            ) from error
        print(
            f"guest-to-guest SQL restart check passed (schedule: {schedule}); "
            "no host-cache or power-loss claim"
        )


def _arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run a bounded, unprivileged QEMU TCG guest restart check. "
            "The required .deb files are extracted privately and never installed."
        )
    )
    parser.add_argument("--kernel-image-deb", required=True, type=Path)
    parser.add_argument("--kernel-modules-deb", required=True, type=Path)
    parser.add_argument("--probe", required=True, type=Path)
    parser.add_argument("--interrupt-probe", type=Path)
    parser.add_argument("--partial-probe", type=Path)
    parser.add_argument("--schedule", choices=SCHEDULES, default=DEFAULT_SCHEDULE)
    parser.add_argument("--commit-event", choices=COMMIT_INTERRUPT_EVENTS)
    parser.add_argument("--partial-event", choices=PARTIAL_PUBLICATION_EVENTS)
    parser.add_argument("--busybox", type=Path, default=Path("/usr/bin/busybox"))
    parser.add_argument("--qemu", type=Path, default=Path("/usr/bin/qemu-system-x86_64"))
    parser.add_argument("--mkfs", type=Path, default=Path(shutil.which("mkfs.ext4") or "/usr/sbin/mkfs.ext4"))
    parser.add_argument("--cpio", type=Path, default=Path(shutil.which("cpio") or "/usr/bin/cpio"))
    parser.add_argument("--dpkg-deb", type=Path, default=Path(shutil.which("dpkg-deb") or "/usr/bin/dpkg-deb"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    old_umask = os.umask(0o077)
    try:
        arguments = _arguments(argv)
        run_guest_restart(
            kernel_image_package=arguments.kernel_image_deb,
            modules_package=arguments.kernel_modules_deb,
            probe=arguments.probe,
            busybox=arguments.busybox,
            qemu=arguments.qemu,
            mkfs=arguments.mkfs,
            cpio=arguments.cpio,
            dpkg_deb=arguments.dpkg_deb,
            schedule=arguments.schedule,
            interrupt_probe=arguments.interrupt_probe,
            partial_probe=arguments.partial_probe,
            commit_event=arguments.commit_event,
            partial_event=arguments.partial_event,
        )
    except (
        GuestRestartError,
        OSError,
        subprocess.SubprocessError,
        check_linux.CheckError,
        ledger.LedgerMismatch,
    ) as error:
        print(f"guest restart check failed: {error}", file=sys.stderr)
        return 1
    finally:
        os.umask(old_umask)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
