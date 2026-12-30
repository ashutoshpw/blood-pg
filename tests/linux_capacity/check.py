#!/usr/bin/env python3
"""Exercise the unmodified Linux probe at the ADR 0002 WAL byte limit."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import time


CONTROL_BYTES = 65_536
CONTROL_HEADER = b"BPGCTL01"
CONTROL_HEADER_BYTES = 8
CONTROL_SLOT_BYTES = 40
PUBLICATION_SLOTS = 251
PUBLICATION_MARKER = 0xA5
DATA_BYTES = 65_536
WAL_CAPACITY = 1_048_576
MAX_INPUT_BYTES = 8_192
PAGE_IMAGE_RECORD_BYTES = 4_136
TERMINAL_RECORD_BYTES = 32
ONE_IMAGE_TRANSACTION_BYTES = PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
TABLE_OID = 16_384
BATCH_UPDATES = 64
PROCESS_TIMEOUT_SECONDS = 60
SUCCESS = "BloodPG Linux WAL capacity check passed"
FILE_NAMES = ("control", "data", "lock", "wal")
STDIN_CAP_DIAGNOSTIC = b"blood failure: std.sys.IoError\n"
CAPACITY_DIAGNOSTIC = b"blood failure: storage.int4_delta.Error\n"


class CheckError(RuntimeError):
    """An actionable failure in the isolated capacity check."""


@dataclass(frozen=True)
class FileImage:
    contents: dict[str, bytes]
    identities: dict[str, tuple[int, int]]


@dataclass(frozen=True)
class ChildResult:
    returncode: int
    stdout: bytes
    stderr: bytes
    elapsed_seconds: float


def fail(message: str) -> None:
    raise CheckError(message)


def frame(kind: bytes, payload: bytes) -> bytes:
    if len(kind) != 1:
        fail(f"frame kind must be one byte, got {kind!r}")
    return kind + struct.pack("!I", len(payload) + 4) + payload


def query_frame(sql: str) -> bytes:
    try:
        payload = sql.encode("ascii") + b"\0"
    except UnicodeEncodeError as error:
        fail(f"SQL is not ASCII: {sql!r}: {error}")
    return frame(b"Q", payload)


def terminate_frame() -> bytes:
    return b"X" + struct.pack("!I", 4)


def query_stream(queries: tuple[str, ...]) -> bytes:
    return b"".join(query_frame(query) for query in queries) + terminate_frame()


def command_response(command: str, status: str) -> bytes:
    return frame(b"C", command.encode("ascii") + b"\0") + frame(b"Z", status.encode("ascii"))


def select_response(amount: int) -> bytes:
    description = bytearray(struct.pack("!H", 2))
    for column, attribute in ((b"id", 1), (b"amount", 2)):
        description.extend(column + b"\0")
        description.extend(struct.pack("!IhIhih", TABLE_OID, attribute, 23, 4, -1, 0))

    row = bytearray(struct.pack("!H", 2))
    for value in (7, amount):
        encoded = str(value).encode("ascii")
        row.extend(struct.pack("!i", len(encoded)))
        row.extend(encoded)

    return (
        frame(b"T", bytes(description))
        + frame(b"D", bytes(row))
        + frame(b"C", b"SELECT 1\0")
        + frame(b"Z", b"I")
    )


def query_mode_stream(queries: tuple[str, ...]) -> bytes:
    stream = query_stream(queries)
    if len(stream) > MAX_INPUT_BYTES:
        fail(f"planned stdin is {len(stream)} bytes, over the {MAX_INPUT_BYTES}-byte cap")
    return stream


def write_private(path: Path, contents: bytes) -> None:
    path.write_bytes(contents)
    path.chmod(0o600)


def record_child(
    workspace: Path,
    label: str,
    command: list[str],
    stdin: bytes,
    result: ChildResult,
) -> None:
    safe_label = "".join(character if character.isalnum() or character in "-_" else "_" for character in label)
    write_private(workspace / f"{safe_label}.stdin.bin", stdin)
    write_private(workspace / f"{safe_label}.stdout.bin", result.stdout)
    write_private(workspace / f"{safe_label}.stderr.bin", result.stderr)
    metadata = {
        "label": label,
        "command": command,
        "returncode": result.returncode,
        "elapsed_seconds": result.elapsed_seconds,
        "stdin_bytes": len(stdin),
        "stdout_bytes": len(result.stdout),
        "stderr_bytes": len(result.stderr),
    }
    destination = workspace / f"{safe_label}.json"
    destination.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    destination.chmod(0o600)


def run_child(
    executable: Path,
    mode: str,
    root: Path,
    stream: bytes,
    workspace: Path,
    label: str,
    *,
    umask: int | None = None,
) -> ChildResult:
    if mode not in ("fresh", "reopen"):
        fail(f"unsupported probe mode {mode!r}")
    if not root.is_absolute():
        fail(f"probe root must be absolute: {root}")
    if len(stream) > MAX_INPUT_BYTES and label != "stdin-cap-negative-control":
        fail(f"{label}: stdin is {len(stream)} bytes, over the {MAX_INPUT_BYTES}-byte cap")

    command = [str(executable), mode, str(root)]
    environment = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(workspace),
        "TMPDIR": str(workspace),
        "LC_ALL": "C",
        "LANG": "C",
        "TZ": "UTC",
        "BLOOD_NO_VERDICT_CACHE": "1",
    }
    started = time.perf_counter()
    try:
        process = subprocess.run(
            command,
            input=stream,
            cwd=workspace,
            env=environment,
            capture_output=True,
            check=False,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=umask if umask is not None else -1,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"{label}: could not finish {mode} probe within {PROCESS_TIMEOUT_SECONDS}s: {error}")
    result = ChildResult(
        returncode=process.returncode,
        stdout=process.stdout,
        stderr=process.stderr,
        elapsed_seconds=time.perf_counter() - started,
    )
    record_child(workspace, label, command, stream, result)
    return result


def expect_success(result: ChildResult, stdout: bytes, context: str) -> None:
    if result.returncode != 0 or result.stdout != stdout or result.stderr:
        fail(
            f"{context}: expected status 0 and exact stdout; got status {result.returncode}, "
            f"stdout={result.stdout[:128].hex()}, stderr={result.stderr[:512]!r}"
        )


def failure_matches(result: ChildResult, diagnostic: bytes) -> bool:
    return result.returncode == 1 and result.stdout == b"" and result.stderr == diagnostic


def expect_failure(result: ChildResult, diagnostic: bytes, context: str) -> None:
    if not failure_matches(result, diagnostic):
        fail(
            f"{context}: expected exit 1, empty stdout, and exact stderr {diagnostic!r}; "
            f"got status {result.returncode}, stdout={result.stdout[:128]!r}, "
            f"stderr={result.stderr[:512]!r}"
        )


def check_failure_classifier_controls() -> None:
    diagnostic = b"blood failure: expected\n"
    signal_exit = ChildResult(-9, b"", diagnostic, 0.0)
    wrong_stderr = ChildResult(1, b"", b"blood failure: other\n", 0.0)
    if failure_matches(signal_exit, diagnostic):
        fail("failure classifier accepted a SIGKILL-style negative return code")
    if failure_matches(wrong_stderr, diagnostic):
        fail("failure classifier accepted an unexpected stderr diagnostic")


def require_directory(path: Path, mode: int, context: str) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as error:
        fail(f"{context}: missing directory {path}: {error}")
    if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != mode:
        fail(f"{context}: expected directory mode {mode:04o} at {path}")
    if info.st_uid != os.geteuid():
        fail(f"{context}: directory owner differs from the current user at {path}")
    return info


def read_files(root: Path, context: str) -> FileImage:
    require_directory(root, 0o700, context)
    database = root / "database"
    require_directory(database, 0o700, context)
    try:
        names = tuple(sorted(entry.name for entry in database.iterdir()))
    except OSError as error:
        fail(f"{context}: could not list database files: {error}")
    if names != tuple(sorted(FILE_NAMES)):
        fail(f"{context}: unexpected database entries {names!r}")

    contents: dict[str, bytes] = {}
    identities: dict[str, tuple[int, int]] = {}
    bounds = {
        "control": (CONTROL_BYTES, CONTROL_BYTES),
        "data": (DATA_BYTES, DATA_BYTES),
        "lock": (0, 0),
        "wal": (0, WAL_CAPACITY),
    }
    for name in FILE_NAMES:
        path = database / name
        try:
            info = path.lstat()
        except OSError as error:
            fail(f"{context}: could not stat {path}: {error}")
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600:
            fail(f"{context}: {name} must be a mode-0600 regular file")
        if info.st_uid != os.geteuid() or info.st_nlink != 1:
            fail(f"{context}: {name} has unexpected owner or link count")
        minimum, maximum = bounds[name]
        if not minimum <= info.st_size <= maximum:
            fail(
                f"{context}: {name} size {info.st_size} is outside "
                f"the pre-read bound {minimum}..{maximum}"
            )
        try:
            image = path.read_bytes()
        except OSError as error:
            fail(f"{context}: could not read bounded {path}: {error}")
        if len(image) != info.st_size:
            fail(f"{context}: {name} changed size between stat and read")
        contents[name] = image
        identities[name] = (info.st_dev, info.st_ino)

    if len(set(identities.values())) != len(FILE_NAMES):
        fail(f"{context}: database files do not have distinct file identities")
    if contents["control"][:CONTROL_HEADER_BYTES] != CONTROL_HEADER:
        fail(f"{context}: control header mismatch")
    if len(contents["control"]) != CONTROL_BYTES:
        fail(f"{context}: control size is {len(contents['control'])}, expected {CONTROL_BYTES}")
    if not 0 <= len(contents["wal"]) <= WAL_CAPACITY:
        fail(f"{context}: WAL size {len(contents['wal'])} exceeds {WAL_CAPACITY}")
    if len(contents["data"]) != DATA_BYTES:
        fail(f"{context}: data size is {len(contents['data'])}, expected {DATA_BYTES}")
    if contents["lock"]:
        fail(f"{context}: lock file unexpectedly contains bytes")
    return FileImage(contents, identities)


def control_state(control: bytes, wal_size: int, context: str) -> tuple[int, int]:
    if len(control) != CONTROL_BYTES or control[:CONTROL_HEADER_BYTES] != CONTROL_HEADER:
        fail(f"{context}: malformed control file")
    count = 0
    last_end = 0
    previous_end = 0
    for index in range(PUBLICATION_SLOTS):
        offset = CONTROL_HEADER_BYTES + index * CONTROL_SLOT_BYTES
        slot = control[offset : offset + CONTROL_SLOT_BYTES]
        marker = slot[39]
        if marker == PUBLICATION_MARKER:
            generation, end = struct.unpack_from("!II", slot)
            if generation != index + 1:
                fail(f"{context}: slot {index} generation {generation}, expected {index + 1}")
            if end <= previous_end or end > WAL_CAPACITY:
                fail(f"{context}: slot {index} end {end} is not a bounded increase")
            count += 1
            previous_end = end
            last_end = end
        elif marker == 0:
            if any(slot):
                fail(f"{context}: unused slot {index} contains nonzero staged bytes")
            if any(control[CONTROL_HEADER_BYTES + (index + 1) * CONTROL_SLOT_BYTES :
                      CONTROL_HEADER_BYTES + PUBLICATION_SLOTS * CONTROL_SLOT_BYTES]):
                fail(f"{context}: published marker hole after slot {index}")
            break
        else:
            fail(f"{context}: slot {index} has unknown marker 0x{marker:02x}")

    padding_start = CONTROL_HEADER_BYTES + PUBLICATION_SLOTS * CONTROL_SLOT_BYTES
    if any(control[padding_start:]):
        fail(f"{context}: control padding is not zero")
    if last_end != wal_size:
        fail(f"{context}: certified WAL end {last_end} differs from file size {wal_size}")
    return count, last_end


def expect_publication_state(
    image: FileImage,
    *,
    expected_count: int,
    expected_end: int,
    context: str,
) -> None:
    count, end = control_state(image.contents["control"], len(image.contents["wal"]), context)
    if (count, end) != (expected_count, expected_end):
        fail(
            f"{context}: expected {expected_count} publications ending at {expected_end}, "
            f"found {count} ending at {end}"
        )


def expected_update_count() -> int:
    create_bytes = 2 * PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
    insert_bytes = ONE_IMAGE_TRANSACTION_BYTES
    seed_bytes = create_bytes + insert_bytes
    remaining = WAL_CAPACITY - seed_bytes
    return remaining // ONE_IMAGE_TRANSACTION_BYTES


def check_input_cap(executable: Path, workspace: Path) -> None:
    root = workspace / "oversized-input-root"
    root.mkdir(mode=0o700)
    if root.stat().st_mode & 0o777 != 0o700:
        fail("stdin-cap control root is not private")
    result = run_child(
        executable,
        "fresh",
        root,
        bytes(MAX_INPUT_BYTES + 1),
        workspace,
        "stdin-cap-negative-control",
        umask=0,
    )
    expect_failure(result, STDIN_CAP_DIAGNOSTIC, "stdin-cap negative control")
    if tuple(root.iterdir()):
        fail("stdin-cap negative control reached fresh database setup")


def run_capacity(executable: Path, workspace: Path) -> dict[str, object]:
    database_root = workspace / "database-root"
    database_root.mkdir(mode=0o700)

    create = "CREATE TABLE items (id int4, amount int4)"
    insert = "INSERT INTO items (id, amount) VALUES (7, 0)"
    no_op = "UPDATE items SET amount = 0 WHERE id = 7"
    initial_select = "SELECT * FROM items"
    seed_queries = (create, insert, no_op, initial_select)
    seed = query_mode_stream(seed_queries)
    expected_seed_output = (
        command_response("CREATE TABLE", "I")
        + command_response("INSERT 0 1", "I")
        + command_response("UPDATE 1", "I")
        + select_response(0)
    )
    seed_result = run_child(
        executable,
        "fresh",
        database_root,
        seed,
        workspace,
        "seed-and-noop-control",
        umask=0,
    )
    expect_success(seed_result, expected_seed_output, "seed and unchanged-update control")

    create_bytes = 2 * PAGE_IMAGE_RECORD_BYTES + TERMINAL_RECORD_BYTES
    insert_bytes = ONE_IMAGE_TRANSACTION_BYTES
    seed_bytes = create_bytes + insert_bytes
    updates_that_fit = expected_update_count()
    final_wal_end = seed_bytes + updates_that_fit * ONE_IMAGE_TRANSACTION_BYTES
    remaining = WAL_CAPACITY - final_wal_end
    expected_publications = 2 + updates_that_fit
    if updates_that_fit != 248:
        fail(f"capacity arithmetic changed: expected 248 updates, got {updates_that_fit}")
    if (seed_bytes, final_wal_end, remaining, expected_publications) != (
        12_472,
        1_046_136,
        2_440,
        250,
    ):
        fail("derived WAL boundary differs from the ADR 0002 workload calculation")

    image = read_files(database_root, "initial seed")
    expect_publication_state(
        image,
        expected_count=2,
        expected_end=seed_bytes,
        context="CREATE TABLE and INSERT seed",
    )
    if len(image.contents["wal"]) != seed_bytes:
        fail(f"seed WAL length {len(image.contents['wal'])}, expected {seed_bytes}")

    timings: list[dict[str, object]] = [
        {"label": "seed-and-noop-control", "elapsed_seconds": seed_result.elapsed_seconds,
         "stdin_bytes": len(seed), "queries": len(seed_queries)},
    ]
    acknowledged_amount = 0
    batch_start = 1
    batch_index = 0
    while batch_start <= updates_that_fit:
        batch_end = min(batch_start + BATCH_UPDATES - 1, updates_that_fit)
        amounts = tuple(range(batch_start, batch_end + 1))
        queries = tuple(
            f"UPDATE items SET amount = {amount} WHERE id = 7" for amount in amounts
        )
        stream = query_mode_stream(queries)
        result = run_child(
            executable,
            "reopen",
            database_root,
            stream,
            workspace,
            f"update-batch-{batch_index + 1}",
        )
        wanted = b"".join(command_response("UPDATE 1", "I") for _ in amounts)
        expect_success(result, wanted, f"updates {batch_start} through {batch_end}")
        acknowledged_amount = batch_end
        expected_end = seed_bytes + acknowledged_amount * ONE_IMAGE_TRANSACTION_BYTES
        image = read_files(database_root, f"after update batch {batch_index + 1}")
        expect_publication_state(
            image,
            expected_count=2 + acknowledged_amount,
            expected_end=expected_end,
            context=f"after acknowledged updates through {acknowledged_amount}",
        )
        if len(stream) > MAX_INPUT_BYTES:
            fail(f"batch {batch_index + 1} exceeded the stdin cap")
        timings.append(
            {
                "label": f"update-batch-{batch_index + 1}",
                "elapsed_seconds": result.elapsed_seconds,
                "stdin_bytes": len(stream),
                "queries": len(amounts),
            }
        )
        batch_start = batch_end + 1
        batch_index += 1

    if acknowledged_amount != updates_that_fit:
        fail(f"acknowledged {acknowledged_amount} updates, expected {updates_that_fit}")
    if len(image.contents["wal"]) != final_wal_end:
        fail(f"last fitting WAL size {len(image.contents['wal'])}, expected {final_wal_end}")

    pre_repair_data = image.contents["data"]
    pre_overflow = run_child(
        executable,
        "reopen",
        database_root,
        query_mode_stream(("SELECT * FROM items",)),
        workspace,
        "last-fit-readonly-repair",
    )
    expect_success(pre_overflow, select_response(acknowledged_amount), "last-fit repair SELECT")
    repaired = read_files(database_root, "last-fit read-only repair")
    if repaired.contents["control"] != image.contents["control"]:
        fail("pre-overflow read-only SELECT changed the control file")
    if repaired.contents["wal"] != image.contents["wal"]:
        fail("pre-overflow read-only SELECT changed the WAL file")
    if repaired.identities != image.identities:
        fail("pre-overflow read-only SELECT replaced or aliased a database file")
    expect_publication_state(
        repaired,
        expected_count=expected_publications,
        expected_end=final_wal_end,
        context="after read-only repair SELECT",
    )
    if repaired.contents["data"] == pre_repair_data:
        fail("read-only reopen SELECT did not repair stale derived data to the last acknowledged row")
    timings.append(
        {
            "label": "last-fit-readonly-repair",
            "elapsed_seconds": pre_overflow.elapsed_seconds,
            "stdin_bytes": len(query_mode_stream(("SELECT * FROM items",))),
            "queries": 1,
        }
    )

    overflow_amount = acknowledged_amount + 1
    overflow_stream = query_mode_stream(
        (
            f"UPDATE items SET amount = {overflow_amount} WHERE id = 7",
            "SELECT * FROM items",
        )
    )
    overflow = run_child(
        executable,
        "reopen",
        database_root,
        overflow_stream,
        workspace,
        "first-nonfitting-update",
    )
    expect_failure(overflow, CAPACITY_DIAGNOSTIC, "first non-fitting update")

    after_overflow = read_files(database_root, "after deterministic capacity rejection")
    if after_overflow.contents != repaired.contents:
        changed = [
            name for name in FILE_NAMES
            if after_overflow.contents[name] != repaired.contents[name]
        ]
        fail(f"capacity rejection changed file bytes: {changed!r}")
    if after_overflow.identities != repaired.identities:
        fail("capacity rejection replaced or aliased a database file")
    expect_publication_state(
        after_overflow,
        expected_count=expected_publications,
        expected_end=final_wal_end,
        context="after first non-fitting update",
    )
    timings.append(
        {
            "label": "first-nonfitting-update",
            "elapsed_seconds": overflow.elapsed_seconds,
            "stdin_bytes": len(overflow_stream),
            "queries": 2,
        }
    )

    recovered_select = run_child(
        executable,
        "reopen",
        database_root,
        query_mode_stream(("SELECT * FROM items",)),
        workspace,
        "post-rejection-readonly-reopen",
    )
    expect_success(
        recovered_select,
        select_response(acknowledged_amount),
        "clean reopen after deterministic capacity rejection",
    )
    after_reopen = read_files(database_root, "clean reopen after capacity rejection")
    if after_reopen.contents != repaired.contents:
        changed = [
            name for name in FILE_NAMES
            if after_reopen.contents[name] != repaired.contents[name]
        ]
        fail(f"post-rejection SELECT changed file bytes: {changed!r}")
    if after_reopen.identities != repaired.identities:
        fail("post-rejection SELECT replaced or aliased a database file")
    expect_publication_state(
        after_reopen,
        expected_count=expected_publications,
        expected_end=final_wal_end,
        context="after clean post-rejection SELECT",
    )
    timings.append(
        {
            "label": "post-rejection-readonly-reopen",
            "elapsed_seconds": recovered_select.elapsed_seconds,
            "stdin_bytes": len(query_mode_stream(("SELECT * FROM items",))),
            "queries": 1,
        }
    )

    return {
        "wal_capacity_bytes": WAL_CAPACITY,
        "page_image_record_bytes": PAGE_IMAGE_RECORD_BYTES,
        "terminal_record_bytes": TERMINAL_RECORD_BYTES,
        "one_changed_heap_update_bytes": ONE_IMAGE_TRANSACTION_BYTES,
        "seed_bytes": seed_bytes,
        "acknowledged_updates": acknowledged_amount,
        "final_wal_bytes": final_wal_end,
        "remaining_wal_bytes": remaining,
        "publication_count": expected_publications,
        "publication_slots": PUBLICATION_SLOTS,
        "overflow_required_bytes": ONE_IMAGE_TRANSACTION_BYTES,
        "overflow_expected_end": final_wal_end + ONE_IMAGE_TRANSACTION_BYTES,
        "batch_update_limit": BATCH_UPDATES,
        "timings": timings,
    }


def main() -> None:
    if not sys.platform.startswith("linux"):
        fail(f"the capacity check requires Linux; found {sys.platform}")
    if len(sys.argv) != 2:
        fail("usage: check.py /absolute/path/to/unmodified-int4-linux-probe")
    executable = Path(sys.argv[1]).expanduser().resolve(strict=True)
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"probe is not an executable regular file: {executable}")

    artifact_parent = os.environ.get("BLOOD_CAPACITY_FAILURE_DIR")
    if artifact_parent:
        parent = Path(artifact_parent).expanduser().resolve(strict=True)
        require_directory(parent, stat.S_IMODE(parent.stat().st_mode), "failure artifact parent")
        workspace = Path(tempfile.mkdtemp(prefix="bloodpg-capacity-", dir=parent))
    else:
        workspace = Path(tempfile.mkdtemp(prefix="bloodpg-capacity-"))
    workspace.chmod(0o700)

    started = time.perf_counter()
    try:
        check_failure_classifier_controls()
        check_input_cap(executable, workspace)
        evidence = run_capacity(executable, workspace)
        evidence["total_elapsed_seconds"] = time.perf_counter() - started
        evidence["platform"] = sys.platform
        evidence["python"] = sys.version.split()[0]
        evidence["probe"] = str(executable)
        print(SUCCESS)
        print(
            "derived boundary: "
            f"{evidence['acknowledged_updates']} updates, "
            f"{evidence['final_wal_bytes']}/{WAL_CAPACITY} WAL bytes, "
            f"{evidence['remaining_wal_bytes']} bytes remaining, "
            f"{evidence['publication_count']}/{PUBLICATION_SLOTS} control slots"
        )
        print(
            f"stdin: max {max(item['stdin_bytes'] for item in evidence['timings'])}/"
            f"{MAX_INPUT_BYTES} bytes; batches up to {BATCH_UPDATES} updates"
        )
        print(f"timing: total {evidence['total_elapsed_seconds']:.3f}s")
        for item in evidence["timings"]:
            print(
                f"  {item['label']}: {item['elapsed_seconds']:.3f}s, "
                f"{item['stdin_bytes']} stdin bytes, {item['queries']} queries"
            )
        print("controls: exact oversized-input failure; no-op UPDATE adds no WAL; overflow type is exact; signal and wrong-stderr controls rejected")
        shutil.rmtree(workspace)
    except Exception as error:
        summary = {
            "error": f"{type(error).__name__}: {error}",
            "elapsed_seconds": time.perf_counter() - started,
            "probe": str(executable),
        }
        destination = workspace / "failure.json"
        try:
            destination.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            destination.chmod(0o600)
        except Exception as artifact_error:
            print(
                f"failure artifacts retained in private directory: {workspace}; "
                f"original failure: {type(error).__name__}: {error}; "
                f"failure.json write failed: {type(artifact_error).__name__}: {artifact_error}",
                file=sys.stderr,
            )
        else:
            print(
                f"failure artifacts retained in private directory: {workspace}; "
                f"original failure: {type(error).__name__}: {error}",
                file=sys.stderr,
            )
        raise


if __name__ == "__main__":
    try:
        main()
    except CheckError as error:
        print(f"capacity check failed: {error}", file=sys.stderr)
        raise SystemExit(1)
