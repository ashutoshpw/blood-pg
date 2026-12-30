#!/usr/bin/env python3
"""Exercise every staged Linux probe stop with private local child processes."""

from __future__ import annotations

import os
from pathlib import Path
import selectors
import signal
import stat
import struct
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time


PUBLISH_EVENTS = (
    "before_wal_write",
    "after_wal_write",
    "before_wal_sync",
    "after_wal_sync",
    "before_body_write",
    "after_body_write",
    "before_body_sync",
    "after_body_sync",
    "before_marker_write",
    "after_marker_write",
    "before_marker_sync",
    "after_marker_sync",
    "before_reply",
    "after_reply",
)
REPAIR_EVENTS = (
    "before_repair_write",
    "after_repair_write",
    "before_repair_sync",
    "after_repair_sync",
)
PROCESS_TIMEOUT_SECONDS = 8.0
CONTROL_BYTES = 65_536
DATA_BYTES = 65_536
QUERY_SCHEDULE = (
    "CREATE TABLE items (id int4, amount int4)",
    "INSERT INTO items (id, amount) VALUES (7, 70)",
    "BEGIN",
    "UPDATE items SET amount = 80 WHERE id = 7",
    "CREATE TABLE created (id int4, amount int4)",
    "INSERT INTO created (id, amount) VALUES (9, 90)",
    "COMMIT",
)
REOPEN_QUERIES = ("SELECT * FROM items", "SELECT * FROM created")


class CheckError(RuntimeError):
    """An actionable failure in the isolated process smoke check."""


def fail(message: str) -> None:
    raise CheckError(message)


def query_frame(query: str) -> bytes:
    try:
        payload = query.encode("ascii") + b"\0"
    except UnicodeEncodeError as error:
        fail(f"query is not ASCII: {query!r}: {error}")
    return b"Q" + struct.pack("!I", len(payload) + 4) + payload


def terminate_frame() -> bytes:
    return b"X" + struct.pack("!I", 4)


def query_stream(queries: tuple[str, ...]) -> bytes:
    return b"".join(query_frame(query) for query in queries) + terminate_frame()


def count_ready_frames(raw: bytes, context: str) -> int:
    """Count complete ReadyForQuery replies and reject malformed stdout."""
    offset = 0
    ready = 0
    while offset < len(raw):
        remaining = len(raw) - offset
        if remaining < 5:
            fail(f"{context}: truncated backend frame header at byte {offset}")
        length = struct.unpack_from("!I", raw, offset + 1)[0]
        if length < 4:
            fail(f"{context}: invalid backend frame length {length} at byte {offset}")
        end = offset + length + 1
        if end > len(raw):
            fail(
                f"{context}: frame at byte {offset} declares {length} bytes, "
                f"only {remaining - 1} remain"
            )
        if raw[offset : offset + 1] == b"Z":
            ready += 1
        offset = end
    return ready


def private_environment(parent: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(parent),
        "TMPDIR": str(parent),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
    }


def create_empty_root(root: Path) -> None:
    root.mkdir(mode=0o700)
    root.chmod(0o700)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700:
        fail(f"fresh root is not a private 0700 directory: {root}")
    if info.st_uid != os.geteuid():
        fail(f"fresh root is not owned by the smoke harness: {root}")
    if any(root.iterdir()):
        fail(f"fresh root was not empty before child start: {root}")


def drain_available(stream: object, destination: bytearray) -> bool:
    """Read all currently available pipe bytes; return whether EOF was seen."""
    descriptor = stream.fileno()  # type: ignore[attr-defined]
    while True:
        try:
            chunk = os.read(descriptor, 65_536)
        except BlockingIOError:
            return False
        except OSError as error:
            fail(f"could not read child pipe: {error}")
        if not chunk:
            return True
        destination.extend(chunk)


def run_stopped_child(
    executable: Path,
    mode: str,
    root: Path,
    event: str,
    queries: tuple[str, ...],
) -> bytes:
    command = [str(executable), mode, str(root), event]
    try:
        process = subprocess.Popen(
            command,
            cwd=root.parent,
            env=private_environment(root.parent),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            umask=0,
        )
    except OSError as error:
        fail(f"could not start child {' '.join(command)}: {error}")

    if process.stdin is None or process.stdout is None or process.stderr is None:
        fail("child pipes were not created")

    stdout = bytearray()
    stderr = bytearray()
    waiter: Thread | None = None
    selector = selectors.DefaultSelector()
    try:
        try:
            process.stdin.write(query_stream(queries))
            process.stdin.close()
        except OSError as error:
            fail(f"{event}: could not send the bounded query stream: {error}")
        for stream, label in ((process.stdout, "stdout"), (process.stderr, "stderr")):
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ, label)

        deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
        stop_line = f"STOP {event}\n".encode("ascii")
        while stop_line not in stderr:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail(f"{event}: child did not reach the selected boundary in time")
            ready_items = selector.select(remaining)
            if not ready_items:
                fail(f"{event}: child did not reach the selected boundary in time")
            for key, _ in ready_items:
                destination = stdout if key.data == "stdout" else stderr
                if drain_available(key.fileobj, destination):
                    selector.unregister(key.fileobj)
                    if key.data == "stderr" and stop_line not in stderr:
                        fail(f"{event}: child exited before writing the exact stop marker")

        # A marker is written just before kill(SIGSTOP); waitid proves the
        # process has crossed that call before the harness sends SIGKILL.
        result: list[os.waitid_result | BaseException] = []
        state_ready = Event()

        def wait_for_stop() -> None:
            try:
                result.append(
                    os.waitid(
                        os.P_PID,
                        process.pid,
                        os.WSTOPPED | os.WEXITED | os.WNOWAIT,
                    )
                )
            except BaseException as error:
                result.append(error)
            finally:
                state_ready.set()

        waiter = Thread(target=wait_for_stop, name="bloodpg-stop-confirm", daemon=True)
        waiter.start()
        if not state_ready.wait(PROCESS_TIMEOUT_SECONDS):
            fail(f"{event}: child did not enter a waitable stop state")
        waiter.join(timeout=1.0)
        if not result:
            fail(f"{event}: waitid returned no child state")
        status = result[0]
        if isinstance(status, BaseException):
            fail(f"{event}: could not confirm child stop state: {status}")
        if status.si_code != getattr(os, "CLD_STOPPED", 5) or status.si_status != signal.SIGSTOP:
            fail(
                f"{event}: child was not stopped with SIGSTOP: "
                f"si_code={status.si_code}, si_status={status.si_status}"
            )
        drain_available(process.stdout, stdout)
        drain_available(process.stderr, stderr)
        if bytes(stderr) != stop_line:
            fail(f"{event}: expected exactly {stop_line!r} on stderr, received {bytes(stderr)!r}")

        os.kill(process.pid, signal.SIGKILL)
        try:
            returncode = process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            fail(f"{event}: SIGKILL did not terminate the stopped child")
        drain_available(process.stdout, stdout)
        drain_available(process.stderr, stderr)
        if returncode != -signal.SIGKILL:
            fail(f"{event}: expected SIGKILL exit, received {returncode}")
        if bytes(stderr) != stop_line:
            fail(f"{event}: stderr changed after SIGKILL: {bytes(stderr)!r}")
        return bytes(stdout)
    finally:
        selector.close()
        if process.poll() is None:
            try:
                os.kill(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                fail(f"could not reap child for event {event}")
        if waiter is not None:
            waiter.join(timeout=1.0)
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                stream.close()


def run_clean_fresh(executable: Path, root: Path) -> bytes:
    command = [str(executable), "fresh", str(root), "none"]
    try:
        result = subprocess.run(
            command,
            input=query_stream(QUERY_SCHEDULE),
            cwd=root.parent,
            env=private_environment(root.parent),
            capture_output=True,
            check=False,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=0,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not complete fixture fresh process: {error}")
    if result.returncode != 0:
        fail(
            f"fixture fresh process exited {result.returncode}; "
            f"stdout={result.stdout[:256]!r}; stderr={result.stderr[:256]!r}"
        )
    if result.stderr:
        fail(f"fixture fresh process wrote stderr: {result.stderr!r}")
    return result.stdout


def seed_dirty_data(root: Path) -> None:
    data_path = root / "database" / "data"
    try:
        info = data_path.lstat()
    except OSError as error:
        fail(f"missing local data file for repair fixture: {error}")
    if not stat.S_ISREG(info.st_mode) or info.st_size != DATA_BYTES:
        fail(f"repair fixture has an invalid data file: {data_path}")
    dirty = bytes((index % 251) + 1 for index in range(DATA_BYTES))
    try:
        with data_path.open("r+b") as handle:
            handle.seek(0)
            view = memoryview(dirty)
            while view:
                written = handle.write(view)
                if written is None or written <= 0:
                    fail(f"repair fixture data write made no progress: {data_path}")
                view = view[written:]
            handle.flush()
        observed = data_path.read_bytes()
    except OSError as error:
        fail(f"could not seed private repair fixture: {error}")
    if observed != dirty:
        fail("private repair fixture dirty image did not read back exactly")


def check(executable: Path) -> tuple[int, int, int]:
    if not sys.platform.startswith("linux"):
        fail("tests/linux_interrupt/check.py requires Linux")
    if not executable.is_absolute():
        fail(f"binary path must be absolute: {executable}")
    try:
        executable = executable.resolve(strict=True)
    except OSError as error:
        fail(f"binary does not exist: {executable}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"binary is not an executable regular file: {executable}")

    before_terminal = 0
    after_terminal = 0
    repair_stops = 0
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-interrupt-") as temporary:
        parent = Path(temporary).resolve(strict=True)
        parent_info = parent.stat()
        if stat.S_IMODE(parent_info.st_mode) != 0o700:
            fail(f"temporary workspace is not private: {parent}")
        if parent_info.st_uid != os.geteuid():
            fail(f"temporary workspace is not owned by the smoke harness: {parent}")
        for event in PUBLISH_EVENTS:
            root = parent / f"fresh-{event}"
            create_empty_root(root)
            stdout = run_stopped_child(executable, "fresh", root, event, QUERY_SCHEDULE)
            replies = count_ready_frames(stdout, event)
            expected = 7 if event == "after_reply" else 6
            if replies != expected:
                fail(f"{event}: expected {expected} actual replies, received {replies}")
            if expected == 7:
                after_terminal += 1
            else:
                before_terminal += 1
            print(f"{event}: stopped child after {replies} actual replies and was SIGKILLed")

        for event in REPAIR_EVENTS:
            root = parent / f"reopen-{event}"
            create_empty_root(root)
            fixture_stdout = run_clean_fresh(executable, root)
            fixture_replies = count_ready_frames(fixture_stdout, f"fixture for {event}")
            if fixture_replies != 7:
                fail(f"fixture for {event}: expected 7 actual replies, received {fixture_replies}")
            seed_dirty_data(root)
            stdout = run_stopped_child(executable, "reopen", root, event, REOPEN_QUERIES)
            replies = count_ready_frames(stdout, event)
            if replies != 0:
                fail(f"{event}: expected zero replies before first repair completed, received {replies}")
            repair_stops += 1
            print(f"{event}: stopped first reopen repair before any reply and was SIGKILLed")

    return before_terminal, after_terminal, repair_stops


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        fail("usage: python3 tests/linux_interrupt/check.py ABSOLUTE_BINARY")
    before_terminal, after_terminal, repair_stops = check(Path(args[0]).expanduser())
    print(
        "linux interrupt smoke passed: "
        f"{before_terminal} stops had six replies, "
        f"{after_terminal} stop had seven, {repair_stops} repair stops had zero; "
        "no durability claim"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux interrupt check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
