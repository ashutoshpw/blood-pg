"""Staged Blood integration checks for the bounded Linux file lifecycle."""

from __future__ import annotations

import os
from pathlib import Path
import selectors
import shutil
import stat
import subprocess
import sys
import tempfile
import time


EXPECTED_BLOOD = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
CONTROL_BYTES = 65_536
DATA_BYTES = 65_536
MAX_WAL_BYTES = 1_048_576
DATABASE_NAME = "database"
FILE_NAMES = {"lock", "control", "wal", "data"}
PROCESS_TIMEOUT = 5
BUILD_TIMEOUT = 120
SOURCE_ROOT = Path(__file__).resolve().parents[2]


class CheckError(Exception):
    """An actionable failure in the isolated local runtime check."""


def fail(message: str) -> None:
    raise CheckError(message)


def env_for(private_tmp: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", ""),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
        "TMPDIR": str(private_tmp),
    }


def run(
    command: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout: int = PROCESS_TIMEOUT,
    expected: bytes | None = None,
    umask: int | None = None,
) -> subprocess.CompletedProcess[bytes]:
    try:
        result = subprocess.run(
            command,
            cwd=cwd,
            env=env,
            capture_output=True,
            check=False,
            timeout=timeout,
            umask=umask if umask is not None else -1,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not complete {' '.join(command)}: {error}")
    if expected is not None and (
        result.returncode != 0 or result.stdout != expected or result.stderr
    ):
        fail(
            f"unexpected command result for {' '.join(command)}: "
            f"status={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
        )
    return result


def build_driver(work_root: Path) -> tuple[Path, Path]:
    requested_blood = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    blood = Path(requested_blood).expanduser().resolve(strict=True)
    version = run(
        [str(blood), "--version"],
        cwd=work_root,
        env=env_for(work_root),
        expected=(EXPECTED_BLOOD + "\n").encode(),
    )
    del version

    stage = work_root / "staged-storage"
    stage.mkdir(mode=0o700)
    package_source = SOURCE_ROOT / "src" / "storage"
    for source in sorted(package_source.glob("*.blood")):
        if source.stem.endswith("_tests") or source.name == "wal_crash_tests.blood":
            continue
        shutil.copyfile(source, stage / source.name)
    shutil.copyfile(Path(__file__).with_name("driver.blood"), stage / "linux_files_driver.blood")
    shutil.copyfile(package_source / "package.blood", stage / "package.blood")

    binary = work_root / "linux-files-driver"
    result = run(
        [
            str(blood),
            "--db",
            str(work_root / "blood-map-db"),
            "build",
            "storage.linux_files_driver.main",
            "--offline",
            "-o",
            str(binary),
        ],
        cwd=stage,
        env=env_for(work_root),
        timeout=BUILD_TIMEOUT,
    )
    if result.returncode != 0:
        fail(
            "staged Blood driver build failed: "
            f"status={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
        )
    return binary, blood


def database(root: Path) -> Path:
    return root / DATABASE_NAME


def require_mode(path: Path, expected: int, kind: str) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"missing {kind} {path}: {error}")
    matches = stat.S_ISDIR(info.st_mode) if kind == "directory" else stat.S_ISREG(info.st_mode)
    if not matches:
        fail(f"expected {kind} at {path}, found another type")
    actual = stat.S_IMODE(info.st_mode)
    if actual != expected:
        fail(f"mode for {path}: expected {expected:04o}, found {actual:04o}")
    return info


def artifact_bytes(root: Path) -> dict[str, bytes]:
    directory = database(root)
    if {entry.name for entry in directory.iterdir()} != FILE_NAMES:
        fail(f"database has unexpected entries: {sorted(entry.name for entry in directory.iterdir())}")
    require_mode(root, 0o700, "directory")
    require_mode(directory, 0o700, "directory")
    expected_control = b"BPGCTL01" + bytes(CONTROL_BYTES - 8)
    expected_data = bytes(DATA_BYTES)
    expected = {"lock": b"", "control": expected_control, "wal": b"", "data": expected_data}
    actual: dict[str, bytes] = {}
    for name in sorted(FILE_NAMES):
        path = directory / name
        require_mode(path, 0o600, "regular file")
        actual[name] = path.read_bytes()
        if actual[name] != expected[name]:
            fail(f"fresh {name} bytes differ from the expected fixed image")
    return actual


def run_mode(
    binary: Path,
    root: Path,
    mode: str,
    *,
    env: dict[str, str],
    expected: bytes | None,
    umask: int | None = None,
) -> subprocess.CompletedProcess[bytes]:
    return run(
        [str(binary), mode, str(root)],
        cwd=root.parent,
        env=env,
        expected=expected,
        umask=umask,
    )


def clone_fixture(source: Path, destination: Path) -> None:
    shutil.copytree(source, destination, copy_function=shutil.copy2, symlinks=True)


def resize(path: Path, length: int) -> None:
    with path.open("r+b") as handle:
        handle.truncate(length)


def replace_with_directory(path: Path) -> None:
    path.unlink()
    path.mkdir(mode=0o700)


def replace_with_symlink(path: Path, target: str) -> None:
    path.unlink()
    path.symlink_to(target)


def replace_with_hardlink(target: Path, path: Path) -> None:
    path.unlink()
    os.link(target, path)


def database_symlink(root: Path) -> None:
    database(root).rename(root / "database-saved")
    (root / DATABASE_NAME).symlink_to("database-saved")


def tree_fingerprint(root: Path) -> dict[str, tuple[object, ...]]:
    records: dict[str, tuple[object, ...]] = {}

    def visit(path: Path) -> None:
        info = path.lstat()
        relative = path.relative_to(root).as_posix() or "."
        base: tuple[object, ...] = (
            stat.S_IFMT(info.st_mode),
            stat.S_IMODE(info.st_mode),
            info.st_size,
            info.st_nlink,
            info.st_dev,
            info.st_ino,
        )
        if stat.S_ISDIR(info.st_mode):
            records[relative] = base
            for child in sorted(path.iterdir()):
                visit(child)
        elif stat.S_ISREG(info.st_mode):
            records[relative] = base + (path.read_bytes(),)
        elif stat.S_ISLNK(info.st_mode):
            records[relative] = base + (os.readlink(path),)
        else:
            records[relative] = base

    visit(root)
    return records


def expect_reopen_failure(
    binary: Path,
    root: Path,
    env: dict[str, str],
    description: str,
    expected_error: bytes,
    *,
    mode: str = "reopen",
) -> None:
    result = run_mode(binary, root, mode, env=env, expected=None)
    expected_output = b"REJECTED " + expected_error + b"\n"
    if result.returncode != 0 or result.stdout != expected_output or result.stderr:
        fail(
            f"invalid {description} did not produce its exact checked rejection: "
            f"status={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
        )


def require_empty_fresh_files(root: Path, names: set[str]) -> None:
    require_mode(root, 0o700, "directory")
    directory = database(root)
    require_mode(directory, 0o700, "directory")
    if {entry.name for entry in directory.iterdir()} != names:
        fail(f"rejected fresh setup left unexpected entries: {sorted(entry.name for entry in directory.iterdir())}")
    for name in sorted(names):
        path = directory / name
        require_mode(path, 0o600, "regular file")
        if path.read_bytes():
            fail(f"rejected fresh setup wrote bytes to {name}")


def expect_line(child: subprocess.Popen[bytes], expected: bytes) -> None:
    if child.stdout is None:
        fail("lock holder has no stdout pipe")
    fd = child.stdout.fileno()
    was_blocking = os.get_blocking(fd)
    os.set_blocking(fd, False)
    data = bytearray()
    deadline = time.monotonic() + PROCESS_TIMEOUT
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(fd, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    fail(f"lock holder did not produce {expected!r} before timeout")
                chunk = os.read(fd, 256)
                if not chunk:
                    fail("lock holder closed stdout during its handshake")
                data.extend(chunk)
                if b"\n" in data:
                    if bytes(data) != expected:
                        fail(f"expected lock handshake {expected!r}, received {bytes(data)!r}")
                    return
                if len(data) > 256:
                    fail("lock holder handshake exceeded the bound")
    finally:
        os.set_blocking(fd, was_blocking)


def stop_holder(child: subprocess.Popen[bytes]) -> None:
    if child.poll() is None:
        child.terminate()
        try:
            child.communicate(timeout=PROCESS_TIMEOUT)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate(timeout=PROCESS_TIMEOUT)
    else:
        child.communicate(timeout=PROCESS_TIMEOUT)


def verify_lock_exclusion(binary: Path, root: Path, env: dict[str, str]) -> None:
    child = subprocess.Popen(
        [str(binary), "hold", str(root)],
        cwd=root.parent,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
        bufsize=0,
    )
    try:
        expect_line(child, b"READY\n")
        if child.poll() is not None:
            fail(f"lock holder exited early with status {child.returncode}")
        run_mode(binary, root, "reopen", env=env, expected=b"CONTENDED\n")
        if child.stdin is None:
            fail("lock holder has no stdin pipe")
        if child.stdin.write(b"R") != 1:
            fail("could not send the bounded release token")
        child.stdin.flush()
        expect_line(child, b"RELEASED\n")

        # The holder process remains alive while a new process acquires the
        # released lock, so the assertion proves descriptor close released it.
        run_mode(binary, root, "reopen", env=env, expected=b"REOPEN_OK\n")
        if child.poll() is not None:
            fail("lock holder exited before the post-close contender")
        child.stdin.close()
        child.stdin = None
        stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT)
        if child.returncode != 0 or stdout or stderr:
            fail(
                f"lock holder did not exit cleanly: status={child.returncode}, "
                f"stdout={stdout!r}, stderr={stderr!r}"
            )
    finally:
        stop_holder(child)


def run_invalid_cases(binary: Path, fixture: Path, work_root: Path, env: dict[str, str]) -> int:
    cases = [
        ("root-mode", lambda root: os.chmod(root, 0o755), b"InvalidDirectoryMode"),
        ("database-mode", lambda root: os.chmod(database(root), 0o755), b"InvalidDirectoryMode"),
        ("database-special-mode", lambda root: os.chmod(database(root), 0o1700), b"InvalidDirectoryMode"),
        ("database-symlink", database_symlink, b"InvalidDirectoryKind"),
        ("extra-entry", lambda root: (database(root) / "extra").write_bytes(b"x"), b"InvalidDirectoryEntryCount"),
        ("lock-mode", lambda root: os.chmod(database(root) / "lock", 0o644), b"InvalidFileMode"),
        ("lock-length", lambda root: (database(root) / "lock").write_bytes(b"x"), b"InvalidFileLength"),
        ("lock-symlink", lambda root: replace_with_symlink(database(root) / "lock", "wal"), b"ELOOP"),
        ("control-short", lambda root: resize(database(root) / "control", CONTROL_BYTES - 1), b"InvalidFileLength"),
        ("control-long", lambda root: resize(database(root) / "control", CONTROL_BYTES + 1), b"InvalidFileLength"),
        ("control-mode", lambda root: os.chmod(database(root) / "control", 0o644), b"InvalidFileMode"),
        ("control-directory", lambda root: replace_with_directory(database(root) / "control"), b"IsDir"),
        ("control-symlink", lambda root: replace_with_symlink(database(root) / "control", "data"), b"ELOOP"),
        ("wal-too-large", lambda root: resize(database(root) / "wal", MAX_WAL_BYTES + 1), b"WalTooLarge"),
        ("wal-mode", lambda root: os.chmod(database(root) / "wal", 0o644), b"InvalidFileMode"),
        ("wal-directory", lambda root: replace_with_directory(database(root) / "wal"), b"IsDir"),
        ("wal-symlink", lambda root: replace_with_symlink(database(root) / "wal", "control"), b"ELOOP"),
        ("data-short", lambda root: resize(database(root) / "data", DATA_BYTES - 1), b"InvalidFileLength"),
        ("data-long", lambda root: resize(database(root) / "data", DATA_BYTES + 1), b"InvalidFileLength"),
        ("data-mode", lambda root: os.chmod(database(root) / "data", 0o644), b"InvalidFileMode"),
        ("data-special-mode", lambda root: os.chmod(database(root) / "data", 0o4600), b"InvalidFileMode"),
        ("data-directory", lambda root: replace_with_directory(database(root) / "data"), b"IsDir"),
        ("data-symlink", lambda root: replace_with_symlink(database(root) / "data", "wal"), b"ELOOP"),
        ("data-hardlink-control", lambda root: replace_with_hardlink(database(root) / "control", database(root) / "data"), b"MultipleHardLinks"),
        ("wal-hardlink-lock", lambda root: replace_with_hardlink(database(root) / "lock", database(root) / "wal"), b"MultipleHardLinks"),
    ]
    case_dir = work_root / "invalid-cases"
    case_dir.mkdir(mode=0o700)
    for name, mutate, expected_error in cases:
        root = case_dir / name
        clone_fixture(fixture, root)
        mutate(root)
        before = tree_fingerprint(root)
        expect_reopen_failure(binary, root, env, name, expected_error, mode="reject-reopen")
        if tree_fingerprint(root) != before:
            fail(f"rejected reopen changed files for {name}")
    return len(cases)


def main() -> None:
    if not sys.platform.startswith("linux") or os.name != "posix":
        fail(f"tests/linux_files requires Linux; found {sys.platform}")

    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-files-") as temporary:
        work_root = Path(temporary).resolve(strict=True)
        os.chmod(work_root, 0o700)
        env = env_for(work_root)
        binary, blood = build_driver(work_root)

        root = work_root / "private-root"
        root.mkdir(mode=0o700)
        os.chmod(root, 0o700)
        run_mode(binary, root, "fresh", env=env, expected=b"FRESH_OK\n", umask=0)
        before = artifact_bytes(root)

        # A second fresh call must leave the existing database unchanged.
        run_mode(
            binary,
            root,
            "fresh-existing",
            env=env,
            expected=b"REJECTED Exists\n",
        )
        if artifact_bytes(root) != before:
            fail("rejected fresh create changed an existing file")

        fresh_extra_root = work_root / "fresh-extra-root"
        fresh_extra_root.mkdir(mode=0o700)
        os.chmod(fresh_extra_root, 0o700)
        expect_reopen_failure(
            binary,
            fresh_extra_root,
            env,
            "fresh extra entry",
            b"InvalidDirectoryEntryCount",
            mode="fresh-extra",
        )
        require_empty_fresh_files(
            fresh_extra_root,
            {"lock", "control", "wal", "data", "unexpected"},
        )

        fresh_repeat_root = work_root / "fresh-repeat-root"
        fresh_repeat_root.mkdir(mode=0o700)
        os.chmod(fresh_repeat_root, 0o700)
        expect_reopen_failure(
            binary,
            fresh_repeat_root,
            env,
            "fresh repeated descriptor",
            b"DuplicateFileIdentity",
            mode="fresh-repeat",
        )
        require_empty_fresh_files(fresh_repeat_root, FILE_NAMES)

        run_mode(binary, root, "reopen", env=env, expected=b"REOPEN_OK\n")
        if artifact_bytes(root) != before:
            fail("locked reopen changed file bytes")

        repeated_before = tree_fingerprint(root)
        expect_reopen_failure(
            binary,
            root,
            env,
            "reopen repeated descriptor",
            b"DuplicateFileIdentity",
            mode="repeat-control",
        )
        if tree_fingerprint(root) != repeated_before:
            fail("rejected repeated-descriptor reopen changed bytes")

        verify_lock_exclusion(binary, root, env)
        invalid_count = run_invalid_cases(binary, root, work_root, env)

        print(
            f"linux_files staged check passed with {blood}: fresh/reopen, unchanged bytes, "
            f"create-new, lock exclusion, {invalid_count} invalid type/mode/length cases, "
            "exact-entry and repeated-descriptor rejection"
        )


if __name__ == "__main__":
    try:
        main()
    except CheckError as error:
        print(f"linux_files check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
