#!/usr/bin/env python3
"""Compile and run the Blood Linux repair adapter on private temporary files."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile


BLOOD_VERSION = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
DATA_BYTES = 65_536
SUCCESS = "Blood Linux repair runtime checks passed"
PROCESS_TIMEOUT_SECONDS = 30
BUILD_TIMEOUT_SECONDS = 120


class CheckError(Exception):
    """An actionable failure in the isolated Linux repair preflight."""


def fail(message: str) -> None:
    raise CheckError(message)


def run_tool(
    command: list[str],
    *,
    cwd: Path,
    environment: dict[str, str],
    timeout: int,
    umask: int | None = None,
) -> subprocess.CompletedProcess[bytes]:
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            env=environment,
            check=False,
            capture_output=True,
            timeout=timeout,
            umask=umask if umask is not None else -1,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not complete {command[0]}: {error}")
    if result.returncode != 0:
        fail(
            f"command failed ({result.returncode}): {' '.join(command)}\n"
            f"stdout={result.stdout.decode('utf-8', errors='replace')}\n"
            f"stderr={result.stderr.decode('utf-8', errors='replace')}"
        )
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


def clean_environment(private_tmp: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", ""),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
        "TMPDIR": str(private_tmp),
    }


def build_probe(work_root: Path, blood: Path, environment: dict[str, str]) -> Path:
    package = work_root / "blood-package"
    package.mkdir(mode=0o700)
    repository = Path(__file__).resolve().parents[2]
    for source in (repository / "src" / "storage").glob("*.blood"):
        shutil.copyfile(source, package / source.name)
    shutil.copyfile(Path(__file__).with_name("main.blood"), package / "main.blood")
    (package / "package.blood").write_text(
        'Package {\n'
        '    name: "linux_repair_probe"\n'
        '    entry: "linux_repair_probe.main"\n'
        '    caps: [.Env, .Fs, .Stdio]\n'
        '    ffi: Ffi {}\n'
        '}\n',
        encoding="utf-8",
    )
    binary = work_root / "linux-repair-probe"
    run_tool(
        [
            str(blood),
            "--db",
            str(work_root / "blood-db"),
            "build",
            "linux_repair_probe.main",
            "--offline",
            "-o",
            str(binary),
        ],
        cwd=package,
        environment=environment,
        timeout=BUILD_TIMEOUT_SECONDS,
    )
    return binary


def verify_artifacts(root: Path) -> None:
    experiment = root / "experiment"
    require_mode(experiment, 0o700, "directory")
    expected_names = {
        "control.bin",
        "data.bin",
        "directory",
        "expected.bin",
        "lock.bin",
        "read-only.bin",
        "short.bin",
        "wal.bin",
    }
    if {entry.name for entry in experiment.iterdir()} != expected_names:
        fail("Blood left unexpected or missing entries in the private experiment directory")

    for name in expected_names - {"directory"}:
        require_mode(experiment / name, 0o600, "regular file")
    require_mode(experiment / "directory", 0o700, "directory")

    try:
        expected = (experiment / "expected.bin").read_bytes()
        actual = (experiment / "data.bin").read_bytes()
        untouched = (experiment / "read-only.bin").read_bytes()
        short = (experiment / "short.bin").read_bytes()
        wal = (experiment / "wal.bin").read_bytes()
        control = (experiment / "control.bin").read_bytes()
    except OSError as error:
        fail(f"could not independently read private repair artifacts: {error}")

    if len(expected) != DATA_BYTES:
        fail(f"expected canonical image length {DATA_BYTES}, found {len(expected)}")
    if actual != expected:
        fail("closed and reopened data file differs from the canonical image")
    if untouched != bytes([0x39]) * DATA_BYTES:
        fail("read-only write-error destination changed")
    if short != bytes([0x6D]) * 17:
        fail("invalid-length destination changed")
    if not wal or len(wal) > 1_048_576:
        fail(f"WAL fixture length is outside the experiment bound: {len(wal)}")
    if len(control) != DATA_BYTES:
        fail(f"control file length is not fixed: {len(control)}")


def main() -> None:
    if not sys.platform.startswith("linux"):
        fail(f"the runtime repair preflight requires Linux; found {sys.platform}")

    requested_blood = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    blood = Path(requested_blood).expanduser().resolve(strict=True)
    if not blood.is_file() or not os.access(blood, os.X_OK):
        fail(f"required executable is missing or not executable: {blood}")

    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-repair-") as temporary:
        root = Path(temporary).resolve(strict=True)
        require_mode(root, 0o700, "directory")
        environment = clean_environment(root)
        version = run_tool(
            [str(blood), "--version"],
            cwd=root,
            environment=environment,
            timeout=10,
        )
        version_text = version.stdout.decode("utf-8", errors="replace").strip()
        if version_text != BLOOD_VERSION:
            fail(f"Blood version guard rejected {version_text!r}; required {BLOOD_VERSION!r}")

        binary = build_probe(root, blood, environment)
        result = run_tool(
            [str(binary), str(root)],
            cwd=root,
            environment=environment,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=0,
        )
        stdout = result.stdout.decode("utf-8", errors="replace").strip()
        stderr = result.stderr.decode("utf-8", errors="replace").strip()
        if stdout != SUCCESS or stderr:
            fail(f"unexpected probe output: stdout={stdout!r}, stderr={stderr!r}")
        verify_artifacts(root)

    if root.exists():
        fail(f"temporary probe directory was not removed: {root}")
    print("linux_repair runtime preflight passed: validated history, recovery, readback, and errors")


if __name__ == "__main__":
    try:
        main()
    except CheckError as error:
        print(f"linux_repair check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
