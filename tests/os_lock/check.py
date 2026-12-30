"""Linux runtime preflight for pinned Blood std.sys.Fs.lock."""

from __future__ import annotations

import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import time


BLOOD_VERSION = "blood 0.0.26 (#9278c48e, store vintage #33f2e756)"
PROCESS_TIMEOUT_SECONDS = 5
BUILD_TIMEOUT_SECONDS = 60
READY_LINE = b"READY\n"
RELEASE_LINE = b"RELEASED\n"
CONTENDED_LINE = b"CONTENDED\n"
ACQUIRED_LINE = b"ACQUIRED\n"


def fail_process(message: str, returncode: int | None, stdout: bytes, stderr: bytes) -> AssertionError:
    return AssertionError(
        f"{message}: returncode={returncode}, stdout={stdout!r}, stderr={stderr!r}"
    )


def build_probe(work_root: Path) -> tuple[Path, Path]:
    requested_blood = os.environ.get("BLOOD", str(Path.home() / ".blood" / "blood"))
    blood = Path(requested_blood).expanduser().resolve(strict=True)
    version = subprocess.run(
        [str(blood), "--version"],
        capture_output=True,
        timeout=PROCESS_TIMEOUT_SECONDS,
        check=True,
    )
    version_text = version.stdout.decode("utf-8", errors="replace").strip()
    if version_text != BLOOD_VERSION:
        raise AssertionError(f"expected {BLOOD_VERSION!r}, got {version_text!r}")

    stage = work_root / "blood-package"
    stage.mkdir(mode=0o700)
    shutil.copyfile(Path(__file__).with_name("lock_probe.blood"), stage / "lock_probe.blood")
    (stage / "package.blood").write_text(
        'Package {\n'
        '    name: "os_lock_preflight"\n'
        '    entry: "os_lock_probe.main"\n'
        '    caps: [.Env, .Fs, .Stdio]\n'
        '}\n',
        encoding="utf-8",
    )
    binary = work_root / "os-lock-probe"
    env = os.environ.copy()
    env["BLOOD_NO_VERDICT_CACHE"] = "1"
    result = subprocess.run(
        [
            str(blood),
            "--db",
            str(work_root / "blood-db"),
            "build",
            "os_lock_probe.main",
            "-o",
            str(binary),
        ],
        cwd=stage,
        env=env,
        capture_output=True,
        timeout=BUILD_TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0:
        raise fail_process("Blood probe build failed", result.returncode, result.stdout, result.stderr)
    return binary, blood


def run_probe(binary: Path, path: Path) -> tuple[int, bytes, bytes, int]:
    child = subprocess.Popen(
        [str(binary), "probe", str(path)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
        bufsize=0,
    )
    try:
        stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        child.terminate()
        try:
            stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            child.kill()
            stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
        raise fail_process("Blood probe timed out", child.returncode, stdout, stderr)
    return child.returncode, stdout, stderr, child.pid


def assert_probe(binary: Path, path: Path, expected: bytes, holder_pid: int) -> None:
    returncode, stdout, stderr, pid = run_probe(binary, path)
    if pid == holder_pid:
        raise AssertionError("contender did not run in a separate process")
    if returncode != 0 or stdout != expected or stderr:
        raise fail_process("unexpected Blood lock probe result", returncode, stdout, stderr)


def expect_line(child: subprocess.Popen[bytes], expected: bytes) -> None:
    if child.stdout is None:
        raise AssertionError("holder stdout pipe is missing")
    fd = child.stdout.fileno()
    was_blocking = os.get_blocking(fd)
    os.set_blocking(fd, False)
    data = bytearray()
    deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(fd, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise TimeoutError("holder handshake timed out")
                chunk = os.read(fd, 256)
                if not chunk:
                    raise AssertionError("holder closed stdout during handshake")
                data.extend(chunk)
                if b"\n" in data:
                    if bytes(data) != expected:
                        raise AssertionError(f"expected {expected!r}, received {bytes(data)!r}")
                    return
                if len(data) > 256:
                    raise AssertionError("holder handshake output exceeded 256 bytes")
    finally:
        os.set_blocking(fd, was_blocking)


def start_holder(binary: Path, path: Path) -> subprocess.Popen[bytes]:
    child = subprocess.Popen(
        [str(binary), "hold", str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
        bufsize=0,
    )
    try:
        expect_line(child, READY_LINE)
        if child.poll() is not None:
            raise AssertionError(f"holder exited after readiness with status {child.returncode}")
    except BaseException:
        stop_owned_child(child)
        raise
    return child


def stop_owned_child(child: subprocess.Popen[bytes]) -> None:
    if child.poll() is None:
        child.terminate()
        try:
            child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
    else:
        child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)


def release_normally(child: subprocess.Popen[bytes], binary: Path, path: Path) -> None:
    if child.stdin is None:
        raise AssertionError("holder stdin pipe is missing")
    written = child.stdin.write(b"R")
    if written != 1:
        raise AssertionError(f"release handshake wrote {written!r} bytes")
    child.stdin.flush()
    expect_line(child, RELEASE_LINE)
    # Keep stdin open so process exit cannot release a leaked descriptor.
    assert_probe(binary, path, ACQUIRED_LINE, child.pid)
    if child.poll() is not None:
        raise AssertionError("holder exited before the post-close probe completed")
    child.stdin.close()
    child.stdin = None
    try:
        stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        stop_owned_child(child)
        raise TimeoutError("holder did not close normally before the deadline")
    if child.returncode != 0 or stdout or stderr:
        raise fail_process("normal holder close failed", child.returncode, stdout, stderr)


def terminate_holder(child: subprocess.Popen[bytes]) -> None:
    if child.poll() is not None:
        raise AssertionError(f"holder exited before termination with status {child.returncode}")
    owned_pid = child.pid
    child.terminate()
    try:
        stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        child.kill()
        stdout, stderr = child.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
        raise fail_process("terminated holder required SIGKILL fallback", child.returncode, stdout, stderr)
    if child.pid != owned_pid or child.returncode != -signal.SIGTERM:
        raise fail_process("only the harness-owned holder should receive SIGTERM", child.returncode, stdout, stderr)
    if stdout or stderr:
        raise fail_process("terminated holder emitted unexpected output", child.returncode, stdout, stderr)


def run_preflight(binary: Path, work_root: Path) -> None:
    lock_dir = work_root / "private-lock-dir"
    lock_dir.mkdir(mode=0o700)
    lock_path = lock_dir / "lock-file"
    fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    os.close(fd)

    holder = start_holder(binary, lock_path)
    try:
        assert_probe(binary, lock_path, CONTENDED_LINE, holder.pid)
        release_normally(holder, binary, lock_path)
    finally:
        stop_owned_child(holder)

    holder = start_holder(binary, lock_path)
    try:
        assert_probe(binary, lock_path, CONTENDED_LINE, holder.pid)
        terminate_holder(holder)
    finally:
        stop_owned_child(holder)
    assert_probe(binary, lock_path, ACQUIRED_LINE, holder.pid)

    missing_path = lock_dir / "not-created"
    returncode, stdout, stderr, _pid = run_probe(binary, missing_path)
    if returncode == 0 or stdout == CONTENDED_LINE or not stderr:
        raise fail_process("non-contention open error was misclassified", returncode, stdout, stderr)


def main() -> None:
    if os.name != "posix" or not sys.platform.startswith("linux"):
        raise SystemExit("tests/os_lock is a Linux-only runtime preflight")
    with tempfile.TemporaryDirectory(prefix="bloodpg-os-lock-") as temporary:
        work_root = Path(temporary)
        binary, blood = build_probe(work_root)
        run_preflight(binary, work_root)
        print(f"os_lock preflight passed with {blood}: contention, checked close, SIGTERM release, and error separation")


if __name__ == "__main__":
    main()
