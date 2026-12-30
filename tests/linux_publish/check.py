"""Private Linux runtime check for the bounded WAL publication adapter."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile


BLOOD_VERSION = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
BUILD_TIMEOUT_SECONDS = 120
RUN_TIMEOUT_SECONDS = 20
CONTROL_BYTES = 65_536
BASE_WAL_BYTES = 8_304
STALE_SUFFIX_BYTES = 8_304
CANDIDATE_BYTES = 4_168
FINAL_WAL_BYTES = BASE_WAL_BYTES + STALE_SUFFIX_BYTES
FINAL_CERTIFIED_END = BASE_WAL_BYTES + CANDIDATE_BYTES
MARKER = 0xA5

REPO_ROOT = Path(__file__).resolve().parents[2]
STORAGE_SOURCE = REPO_ROOT / "src" / "storage"
DRIVER_SOURCE = Path(__file__).with_name("driver.blood")


class CheckError(RuntimeError):
    pass


def fail(message: str) -> None:
    raise CheckError(message)


def run_tool(command: list[str], cwd: Path, environment: dict[str, str], timeout: int) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(
        command,
        cwd=cwd,
        env=environment,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if result.returncode != 0:
        combined = (result.stdout + result.stderr).decode("utf-8", errors="replace").strip()
        fail(f"command failed ({result.returncode}): {' '.join(command)}\n{combined}")
    return result


def require_mode(path: Path, expected: int, kind: str) -> None:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"missing {kind} at {path}: {error}")
    if kind == "directory" and not stat.S_ISDIR(info.st_mode):
        fail(f"expected directory, found another file type: {path}")
    if kind == "regular file" and not stat.S_ISREG(info.st_mode):
        fail(f"expected regular file, found another file type: {path}")
    actual = stat.S_IMODE(info.st_mode)
    if actual != expected:
        fail(f"{kind} mode at {path}: expected {expected:04o}, found {actual:04o}")


def build_driver(work_root: Path, blood: Path, environment: dict[str, str]) -> Path:
    package_root = work_root / "package"
    package_root.mkdir(mode=0o700)
    for source in STORAGE_SOURCE.iterdir():
        if source.is_file() and source.suffix == ".blood":
            shutil.copyfile(source, package_root / source.name)
    shutil.copyfile(DRIVER_SOURCE, package_root / "linux_publish_probe.blood")
    (package_root / "package.blood").write_text(
        'Package {\n'
        '    name: "storage"\n'
        '    entry: "storage.linux_publish_probe.main"\n'
        '    toolchain: "0.0.26"\n'
        '    caps: [.Env, .Fs, .Stdio]\n'
        '}\n',
        encoding="utf-8",
    )

    binary = work_root / "linux-publish-probe"
    run_tool(
        [
            str(blood),
            "--db",
            str(work_root / "blood-db"),
            "build",
            "storage.linux_publish_probe.main",
            "--offline",
            "-o",
            str(binary),
        ],
        cwd=package_root,
        environment=environment,
        timeout=BUILD_TIMEOUT_SECONDS,
    )
    return binary


def create_case(root: Path, name: str) -> tuple[Path, Path, Path, Path]:
    case_dir = root / name
    case_dir.mkdir(mode=0o700)
    require_mode(case_dir, 0o700, "directory")
    control = case_dir / "control.bin"
    wal = case_dir / "wal.bin"
    lock = case_dir / "lock.bin"
    for path in (control, wal, lock):
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)
        require_mode(path, 0o600, "regular file")
    return case_dir, control, wal, lock


def verify_case(case_dir: Path, control: Path, wal: Path, lock: Path, scenario: str) -> None:
    require_mode(case_dir, 0o700, "directory")
    require_mode(control, 0o600, "regular file")
    require_mode(wal, 0o600, "regular file")
    require_mode(lock, 0o600, "regular file")
    if {entry.name for entry in case_dir.iterdir()} != {"control.bin", "wal.bin", "lock.bin"}:
        fail(f"Blood left unexpected entries in {case_dir}")
    if lock.stat().st_size != 0:
        fail("writer lock file unexpectedly contains bytes")

    control_bytes = control.read_bytes()
    wal_bytes = wal.read_bytes()
    if len(control_bytes) != CONTROL_BYTES:
        fail(f"control file has {len(control_bytes)} bytes, expected {CONTROL_BYTES}")
    if len(wal_bytes) != FINAL_WAL_BYTES:
        fail(f"WAL has {len(wal_bytes)} bytes, expected preserved stale tail length {FINAL_WAL_BYTES}")

    first_marker = 8 + 40 - 1
    second_slot = 8 + 40
    second_marker = second_slot + 40 - 1
    if control_bytes[first_marker] != MARKER:
        fail("seeded first publication marker changed")
    if scenario == "write_error":
        if control_bytes[second_marker] != 0 or any(control_bytes[second_slot:second_marker]):
            fail("failed WAL write changed the next control slot")
    else:
        if control_bytes[second_marker] != MARKER:
            fail("successful publication did not set the second marker")
        wal_end = int.from_bytes(control_bytes[second_slot + 4 : second_slot + 8], "big")
        if wal_end != FINAL_CERTIFIED_END:
            fail(f"published boundary {wal_end} differs from expected {FINAL_CERTIFIED_END}")
        if wal_end >= len(wal_bytes):
            fail("published boundary did not leave the stale suffix beyond the certified prefix")


def run_case(binary: Path, root: Path, scenario: str, environment: dict[str, str]) -> None:
    case_dir, control, wal, lock = create_case(root, scenario)
    result = run_tool(
        [str(binary), scenario, str(control), str(wal), str(lock)],
        cwd=case_dir,
        environment=environment,
        timeout=RUN_TIMEOUT_SECONDS,
    )
    expected = f"linux_publish {scenario} passed"
    stdout = result.stdout.decode("utf-8", errors="replace").strip()
    stderr = result.stderr.decode("utf-8", errors="replace").strip()
    if stdout != expected or stderr:
        fail(f"unexpected {scenario} output: stdout={stdout!r}, stderr={stderr!r}")
    verify_case(case_dir, control, wal, lock, scenario)


def main() -> None:
    if os.name != "posix" or not sys.platform.startswith("linux"):
        fail("tests/linux_publish is a Linux-only runtime preflight")
    if not DRIVER_SOURCE.is_file():
        fail(f"missing Blood driver: {DRIVER_SOURCE}")

    requested_blood = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    blood = Path(requested_blood).expanduser().resolve(strict=True)
    if not blood.is_file() or not os.access(blood, os.X_OK):
        fail(f"required executable is missing or not executable: {blood}")

    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-publish-") as temporary:
        root = Path(temporary).resolve(strict=True)
        require_mode(root, 0o700, "directory")
        environment = os.environ.copy()
        environment["BLOOD_NO_VERDICT_CACHE"] = "1"
        version = run_tool([str(blood), "--version"], root, environment, 10)
        version_text = version.stdout.decode("utf-8", errors="replace").strip()
        if version_text != BLOOD_VERSION:
            fail(f"expected {BLOOD_VERSION!r}, got {version_text!r}")

        binary = build_driver(root, blood, environment)
        run_case(binary, root, "commit", environment)
        run_case(binary, root, "abort", environment)
        run_case(binary, root, "write_error", environment)

    if root.exists():
        fail(f"temporary workspace was not removed: {root}")
    print("linux_publish preflight passed: descriptor identity rejection, simulator bytes and receipts, abort, stale suffix, rejected candidate, and read-only write error")


if __name__ == "__main__":
    try:
        main()
    except CheckError as error:
        print(f"linux_publish check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
