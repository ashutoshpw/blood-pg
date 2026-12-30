"""Run the process-restart ledger against a private Linux BloodPG binary."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import tempfile

from ledger import (
    MAX_RESPONSE_BYTES,
    OPERATION_PREFIX,
    OperationResponse,
    Outcome,
    ProcessRun,
    RecoveryObservation,
    evaluate_process_run,
)


CONTROL_BYTES = 65_536
DATA_BYTES = 65_536
MAX_WAL_BYTES = 1_048_576
DATABASE_NAME = "database"
FILE_NAMES = frozenset(("lock", "control", "wal", "data"))
PROCESS_TIMEOUT_SECONDS = 10
QUERY_PREFIX = (
    "CREATE TABLE items (id int4, amount int4)",
    "INSERT INTO items (id, amount) VALUES (7, 70)",
    "BEGIN",
    "UPDATE items SET amount = 80 WHERE id = 7",
    "CREATE TABLE created (id int4, amount int4)",
    "INSERT INTO created (id, amount) VALUES (9, 90)",
)
RECOVERY_QUERIES = ("SELECT * FROM items", "SELECT * FROM created")


class CheckError(RuntimeError):
    """An actionable failure in the isolated process check."""


@dataclass(frozen=True)
class FileSnapshot:
    control: bytes
    wal: bytes
    data: bytes


Spawn = Callable[..., subprocess.CompletedProcess[bytes]]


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


def split_at_ready(raw: bytes, expected_count: int, context: str) -> tuple[bytes, ...]:
    """Split child output at backend ReadyForQuery frames and reject leftovers."""
    if type(raw) is not bytes:
        fail(f"{context}: stdout must be raw bytes")
    if len(raw) > expected_count * MAX_RESPONSE_BYTES:
        fail(f"{context}: stdout exceeds the bounded response size")

    replies: list[bytes] = []
    response_start = 0
    offset = 0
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
                f"{context}: backend frame at byte {offset} declares {length} bytes, "
                f"only {remaining - 1} remain"
            )
        if raw[offset : offset + 1] == b"Z":
            replies.append(raw[response_start:end])
            response_start = end
            if len(replies) > expected_count:
                fail(f"{context}: got more than {expected_count} responses")
        offset = end

    if len(replies) != expected_count:
        fail(f"{context}: expected {expected_count} ReadyForQuery responses, got {len(replies)}")
    if response_start != len(raw):
        fail(f"{context}: trailing stdout bytes after the last response")
    return tuple(replies)


def _owner_is_controller(info: os.stat_result, path: Path) -> None:
    if info.st_uid != os.geteuid():
        fail(f"{path}: owner uid {info.st_uid} differs from controller uid {os.geteuid()}")


def _require_directory(path: Path, expected_mode: int) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"missing directory {path}: {error}")
    if not stat.S_ISDIR(info.st_mode):
        fail(f"expected a directory at {path}")
    _owner_is_controller(info, path)
    mode = stat.S_IMODE(info.st_mode)
    if mode != expected_mode:
        fail(f"directory mode at {path}: expected {expected_mode:04o}, found {mode:04o}")
    return info


def _require_file(path: Path) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"missing regular file {path}: {error}")
    if not stat.S_ISREG(info.st_mode):
        fail(f"expected a regular, non-symlink file at {path}")
    _owner_is_controller(info, path)
    mode = stat.S_IMODE(info.st_mode)
    if mode != 0o600:
        fail(f"file mode at {path}: expected 0600, found {mode:04o}")
    if info.st_nlink != 1:
        fail(f"file {path} has {info.st_nlink} hard links, expected one")
    return info


def read_layout(root: Path) -> FileSnapshot:
    """Independently validate the private database directory and four files."""
    _require_directory(root, 0o700)
    try:
        root_entries = {entry.name for entry in root.iterdir()}
    except OSError as error:
        fail(f"cannot list private root {root}: {error}")
    if root_entries != {DATABASE_NAME}:
        fail(f"private root entries differ: expected {DATABASE_NAME!r}, found {sorted(root_entries)!r}")

    database = root / DATABASE_NAME
    _require_directory(database, 0o700)
    try:
        entries = {entry.name for entry in database.iterdir()}
    except OSError as error:
        fail(f"cannot list database directory {database}: {error}")
    if entries != FILE_NAMES:
        fail(f"database file set differs: expected {sorted(FILE_NAMES)!r}, found {sorted(entries)!r}")

    infos: dict[str, os.stat_result] = {}
    for name in sorted(FILE_NAMES):
        path = database / name
        infos[name] = _require_file(path)

    expected_sizes = {
        "lock": (0, 0),
        "control": (CONTROL_BYTES, CONTROL_BYTES),
        "wal": (1, MAX_WAL_BYTES),
        "data": (DATA_BYTES, DATA_BYTES),
    }
    for name, (minimum, maximum) in expected_sizes.items():
        size = infos[name].st_size
        if not minimum <= size <= maximum:
            fail(f"{name} file stat size {size} is outside {minimum}..{maximum} bytes")

    identities = {(info.st_dev, info.st_ino) for info in infos.values()}
    if len(identities) != len(FILE_NAMES):
        fail("database files do not have four distinct filesystem identities")

    try:
        images = {name: (database / name).read_bytes() for name in FILE_NAMES}
    except OSError as error:
        fail(f"cannot read private database files: {error}")

    if len(images["control"]) != CONTROL_BYTES:
        fail(f"control file has {len(images['control'])} bytes, expected {CONTROL_BYTES}")
    if not images["control"].startswith(b"BPGCTL01"):
        fail("control file does not start with the expected BPGCTL01 header")
    if not 0 < len(images["wal"]) <= MAX_WAL_BYTES:
        fail(f"WAL length {len(images['wal'])} is outside 1..{MAX_WAL_BYTES} bytes")
    if len(images["data"]) != DATA_BYTES:
        fail(f"data file has {len(images['data'])} bytes, expected {DATA_BYTES}")
    if images["lock"]:
        fail(f"lock file contains {len(images['lock'])} bytes, expected zero")
    return FileSnapshot(control=images["control"], wal=images["wal"], data=images["data"])


def _write_data_exact(path: Path, data: bytes) -> None:
    try:
        with path.open("r+b") as handle:
            handle.seek(0)
            view = memoryview(data)
            while view:
                count = handle.write(view)
                if count is None or count <= 0:
                    fail(f"write made no progress while seeding dirty derived data at {path}")
                view = view[count:]
            handle.flush()
    except OSError as error:
        fail(f"cannot seed dirty derived data at {path}: {error}")
    try:
        observed = path.read_bytes()
    except OSError as error:
        fail(f"cannot read back dirty derived data at {path}: {error}")
    if observed != data:
        fail(f"dirty derived data write did not persist in the local process view at {path}")


def seed_dirty_data(root: Path) -> bytes:
    """Install a full, known nonzero image without trusting fresh data bytes."""
    dirty = bytes((index % 251) + 1 for index in range(DATA_BYTES))
    _write_data_exact(root / DATABASE_NAME / "data", dirty)
    return dirty


def _environment(private_parent: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(private_parent),
        "TMPDIR": str(private_parent),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
    }


def run_child(
    executable: Path,
    mode: str,
    root: Path,
    queries: tuple[str, ...],
    *,
    spawn: Spawn | None = None,
) -> bytes:
    if mode not in ("fresh", "reopen"):
        fail(f"unsupported child mode {mode!r}")
    if not root.is_absolute():
        fail(f"private root must be absolute: {root}")
    command = [str(executable), mode, str(root)]
    launcher = subprocess.run if spawn is None else spawn
    try:
        result = launcher(
            command,
            input=query_stream(queries),
            cwd=root.parent,
            env=_environment(root.parent),
            capture_output=True,
            check=False,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=0,
        )
    except subprocess.TimeoutExpired as error:
        fail(f"{mode} child exceeded {PROCESS_TIMEOUT_SECONDS}s timeout: {error}")
    except OSError as error:
        fail(f"could not start {mode} child {' '.join(command)}: {error}")

    if result.returncode != 0:
        fail(
            f"{mode} child exited {result.returncode}; stdout={result.stdout[:512]!r}; "
            f"stderr={result.stderr[:512]!r}"
        )
    if type(result.stdout) is not bytes:
        fail(f"{mode} child stdout is not bytes")
    if type(result.stderr) is not bytes:
        fail(f"{mode} child stderr is not bytes")
    if result.stderr:
        fail(f"{mode} child wrote to stderr on success: {result.stderr[:512]!r}")
    return result.stdout


def _create_empty_root(path: Path) -> None:
    try:
        path.mkdir(mode=0o700)
        path.chmod(0o700)
    except OSError as error:
        fail(f"cannot create private fresh root {path}: {error}")
    _require_directory(path, 0o700)
    if any(path.iterdir()):
        fail(f"fresh root is not empty before the child starts: {path}")


def check_scenario(
    executable: Path,
    private_parent: Path,
    terminal: str,
    *,
    spawn: Spawn | None = None,
) -> str:
    if terminal not in ("COMMIT", "ROLLBACK"):
        fail(f"unsupported terminal operation {terminal!r}")

    root = private_parent / terminal.lower()
    _create_empty_root(root)
    root = root.resolve(strict=True)

    operation_queries = QUERY_PREFIX + (terminal,)
    operation_names = (*OPERATION_PREFIX, terminal.lower())
    initial_stdout = run_child(executable, "fresh", root, operation_queries, spawn=spawn)
    operation_raw = split_at_ready(initial_stdout, len(operation_names), "fresh process")
    initial = read_layout(root)

    dirty = seed_dirty_data(root)
    dirty_snapshot = read_layout(root)
    if dirty_snapshot.control != initial.control or dirty_snapshot.wal != initial.wal:
        fail("seeding dirty derived data changed the control or WAL file")
    if dirty_snapshot.data != dirty:
        fail("known dirty derived data was not present before the first reopen")

    observations: list[RecoveryObservation] = []
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        stdout = run_child(executable, "reopen", root, RECOVERY_QUERIES, spawn=spawn)
        replies = split_at_ready(stdout, len(RECOVERY_QUERIES), f"reopen process {pass_number}")
        after = read_layout(root)
        if after.control != initial.control:
            fail(f"control bytes changed during reopen process {pass_number}")
        if after.wal != initial.wal:
            fail(f"WAL bytes changed during reopen process {pass_number}")
        if pass_number == 1:
            if not any(after.data):
                fail("first reopen left an all-zero derived data file")
            if after.data == dirty:
                fail("first reopen did not replace the known dirty derived data")
            repaired_data = after.data
        else:
            if not any(after.data):
                fail("second reopen left an all-zero derived data file")
            if after.data != repaired_data:
                fail("derived data bytes changed across the second separate reopen")
        observations.append(RecoveryObservation(items=replies[0], created=replies[1]))

    outcome = Outcome.CLEAN if terminal == "COMMIT" else Outcome.ROLLED_BACK
    operations = tuple(
        OperationResponse(name, raw)
        for name, raw in zip(operation_names, operation_raw, strict=True)
    )
    report = evaluate_process_run(ProcessRun(outcome, operations, tuple(observations)))
    return report.recovered_state.value


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        fail("usage: python3 tests/process_ledger/check_linux.py ABSOLUTE_BINARY")
    if not sys.platform.startswith("linux"):
        fail("tests/process_ledger/check_linux.py requires Linux")

    supplied = Path(args[0]).expanduser()
    if not supplied.is_absolute():
        fail(f"binary path must be absolute: {supplied}")
    try:
        executable = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"binary does not exist: {supplied}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"binary is not an executable regular file: {executable}")

    workspace: Path | None = None
    with tempfile.TemporaryDirectory(prefix="bloodpg-process-ledger-") as temporary:
        workspace = Path(temporary).resolve(strict=True)
        _require_directory(workspace, 0o700)
        for terminal in ("COMMIT", "ROLLBACK"):
            state = check_scenario(executable, workspace, terminal)
            print(
                f"Blood {terminal} process schedule recovered {state} "
                "after two separate reopen processes"
            )
        entries = {entry.name for entry in workspace.iterdir()}
        if entries != {"commit", "rollback"}:
            fail(f"private workspace contains unexpected entries: {sorted(entries)!r}")

    if workspace is not None and workspace.exists():
        fail(f"temporary workspace was not removed: {workspace}")
    print("linux process-ledger check passed; no durability claim")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux process-ledger check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
