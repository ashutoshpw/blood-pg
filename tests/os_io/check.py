#!/usr/bin/env python3
"""Build and run the pinned Blood OS filesystem preflight in a private temp dir."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile


EXPECTED_BLOOD = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
EXPECTED_BYTES = b"\x10\x20\x30\x40\x50\x60"
SOURCE = Path(__file__).with_name("main.blood")
SUCCESS = "Blood OS I/O runtime preflight passed"


class CheckError(Exception):
    """An actionable failure in the isolated local runtime preflight."""


def fail(message: str) -> None:
    raise CheckError(message)


def clean_environment(private_tmp: Path) -> dict[str, str]:
    environment = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", ""),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
        "TMPDIR": str(private_tmp),
    }
    return environment


def run_tool(
    command: list[str],
    *,
    cwd: Path,
    environment: dict[str, str],
    timeout: int,
    umask: int | None = None,
) -> subprocess.CompletedProcess[str]:
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            umask=umask if umask is not None else -1,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not complete {command[0]}: {error}")
    if result.returncode != 0:
        combined = (result.stdout + result.stderr).strip()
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


def verify_artifacts(root: Path) -> None:
    parent = root / "parent"
    experiment = parent / "experiment"
    payload = experiment / "payload.bin"
    link = experiment / "payload-link"

    require_mode(root, 0o700, "directory")
    require_mode(parent, 0o700, "directory")
    require_mode(experiment, 0o700, "directory")
    require_mode(payload, 0o600, "regular file")
    try:
        actual = payload.read_bytes()
    except OSError as error:
        fail(f"could not independently read the payload: {error}")
    if actual != EXPECTED_BYTES:
        fail(f"independent payload mismatch: expected {EXPECTED_BYTES!r}, found {actual!r}")

    try:
        link_info = link.lstat()
        target = os.readlink(link)
    except OSError as error:
        fail(f"missing or unreadable no-follow symlink evidence: {error}")
    if not stat.S_ISLNK(link_info.st_mode):
        fail(f"expected payload-link to be a symlink: {link}")
    if target != str(payload):
        fail(f"symlink target mismatch: expected {str(payload)!r}, found {target!r}")

    expected_names = {"payload.bin", "payload-link"}
    if {entry.name for entry in experiment.iterdir()} != expected_names:
        fail("Blood left unexpected entries in the experiment directory")


def main() -> None:
    if not sys.platform.startswith("linux"):
        fail(f"this runtime preflight requires Linux; found {sys.platform}")
    if not SOURCE.is_file():
        fail(f"missing Blood fixture: {SOURCE}")

    blood_value = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    blood = Path(blood_value).expanduser().resolve(strict=True)
    if not blood.is_file() or not os.access(blood, os.X_OK):
        fail(f"required executable is missing or not executable: {blood}")

    with tempfile.TemporaryDirectory(prefix="blood-os-io-") as temporary:
        root = Path(temporary).resolve(strict=True)
        require_mode(root, 0o700, "directory")
        environment = clean_environment(root)
        version = run_tool(
            [str(blood), "--version"],
            cwd=root,
            environment=environment,
            timeout=10,
        )
        if version.stdout.strip() != EXPECTED_BLOOD:
            fail(f"Blood version guard rejected {version.stdout.strip()!r}; required {EXPECTED_BLOOD!r}")

        package = root / "package.blood"
        staged_source = root / "main.blood"
        binary = root / "os-io-probe"
        package.write_text(
            'Package {\n    name: "os_io_probe"\n    entry: "os_io_probe.main"\n    toolchain: "0.0.26"\n}\n',
            encoding="utf-8",
        )
        shutil.copyfile(SOURCE, staged_source)

        run_tool(
            [str(blood), "build", "os_io_probe.main", "--offline", "-o", str(binary)],
            cwd=root,
            environment=environment,
            timeout=120,
        )
        result = run_tool(
            [str(binary), str(root)],
            cwd=root,
            environment=environment,
            timeout=20,
            umask=0o000,
        )
        if result.stdout.strip() != SUCCESS or result.stderr.strip():
            fail(
                "Blood probe emitted unexpected output: "
                f"stdout={result.stdout.strip()!r}, stderr={result.stderr.strip()!r}"
            )
        verify_artifacts(root)

    if root.exists():
        fail(f"temporary probe directory was not removed: {root}")
    print("os_io runtime preflight passed: pinned Blood, file I/O, sync, modes, and cleanup")


if __name__ == "__main__":
    try:
        main()
    except CheckError as error:
        print(f"os_io check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
