#!/usr/bin/env python3
"""Check fail-closed Linux reopen behavior on private published-state copies."""

from __future__ import annotations

from dataclasses import dataclass
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import os
from pathlib import Path
import shutil
import stat
import struct
import subprocess
import sys
import tempfile


PROCESS_LEDGER_DIR = Path(__file__).resolve().parents[1] / "process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))
LINUX_HISTORY_CHECK_PATH = Path(__file__).resolve().parents[1] / "linux_history" / "check.py"

import check_linux as process_check  # noqa: E402
import ledger as process_ledger  # noqa: E402

_history_loader = SourceFileLoader("bloodpg_linux_history_check", str(LINUX_HISTORY_CHECK_PATH))
_history_spec = spec_from_loader(_history_loader.name, _history_loader)
if _history_spec is None:
    raise RuntimeError(f"cannot load local SQL row checker at {LINUX_HISTORY_CHECK_PATH}")
linux_history_check = module_from_spec(_history_spec)
sys.modules[_history_loader.name] = linux_history_check
_history_loader.exec_module(linux_history_check)


CONTROL_BYTES = 65_536
CONTROL_FILE_NAME = "control"
WAL_FILE_NAME = "wal"
DATA_FILE_NAME = "data"
CONTROL_HEADER_BYTES = 8
CONTROL_SLOT_BYTES = 40
CONTROL_SLOT_COUNT = 251
PUBLICATION_MARKER = 0xA5
MAX_WAL_BYTES = 1_048_576
PROCESS_TIMEOUT_SECONDS = 10
FRESH_QUERIES = process_check.QUERY_PREFIX + ("COMMIT",)
CHANGING_QUERY = "INSERT INTO items (id, amount) VALUES (10, 100)"
FAILURE_DIAGNOSTIC = b"blood failure: storage.redo_apply.Error\n"


class CheckError(RuntimeError):
    """An actionable failure in the isolated corruption check."""


@dataclass(frozen=True)
class RootSnapshot:
    files: dict[str, bytes]
    file_stats: dict[str, tuple[int, int, int, int, int, int, int]]
    directory_stats: dict[str, tuple[int, int, int, int, int, int, int]]
    root_entries: tuple[str, ...]
    database_entries: tuple[str, ...]


def fail(message: str) -> None:
    raise CheckError(message)


def _stat_signature(info: os.stat_result) -> tuple[int, int, int, int, int, int, int]:
    return (
        info.st_dev,
        info.st_ino,
        stat.S_IMODE(info.st_mode),
        info.st_size,
        info.st_nlink,
        info.st_uid,
        info.st_gid,
    )


def snapshot_root(root: Path) -> RootSnapshot:
    """Validate the known private layout and retain bytes plus file identities."""
    process_check.read_layout(root)
    database = root / process_check.DATABASE_NAME
    files = {
        name: (database / name).read_bytes()
        for name in sorted(process_check.FILE_NAMES)
    }
    file_stats = {
        name: _stat_signature((database / name).lstat())
        for name in sorted(process_check.FILE_NAMES)
    }
    directory_stats = {
        "root": _stat_signature(root.lstat()),
        "database": _stat_signature(database.lstat()),
    }
    return RootSnapshot(
        files=files,
        file_stats=file_stats,
        directory_stats=directory_stats,
        root_entries=tuple(sorted(entry.name for entry in root.iterdir())),
        database_entries=tuple(sorted(entry.name for entry in database.iterdir())),
    )


def _inode_pairs(snapshot: RootSnapshot) -> set[tuple[int, int]]:
    return {
        (signature[0], signature[1])
        for signature in (*snapshot.file_stats.values(), *snapshot.directory_stats.values())
    }


def copy_private_root(source: Path, destination: Path, context: str) -> RootSnapshot:
    """Copy the successful fixture into a new private root with new identities."""
    source_snapshot = snapshot_root(source)
    try:
        shutil.copytree(source, destination, copy_function=shutil.copy2)
    except OSError as error:
        fail(f"{context}: could not copy the successful fixture: {error}")
    copied = snapshot_root(destination)
    shared = _inode_pairs(source_snapshot) & _inode_pairs(copied)
    if shared:
        fail(f"{context}: copied fixture shares filesystem identities: {sorted(shared)!r}")
    if copied.files != source_snapshot.files:
        fail(f"{context}: copied fixture bytes differ from the successful source")
    return copied


def extract_boundary(control: bytes, wal_length: int, context: str) -> tuple[int, int]:
    """Read the final published end from the fixture's ADR 0002 slot layout."""
    if len(control) != CONTROL_BYTES or not control.startswith(b"BPGCTL01"):
        fail(f"{context}: source control file has an unexpected length or header")
    published_count = 0
    saw_unused = False
    for slot in range(CONTROL_SLOT_COUNT):
        marker_offset = CONTROL_HEADER_BYTES + slot * CONTROL_SLOT_BYTES + CONTROL_SLOT_BYTES - 1
        marker = control[marker_offset]
        if marker == PUBLICATION_MARKER:
            if saw_unused:
                fail(f"{context}: source control markers contain a hole at slot {slot}")
            published_count += 1
        elif marker == 0:
            saw_unused = True
        else:
            fail(f"{context}: source control has unknown marker 0x{marker:02x} in slot {slot}")
    if published_count == 0:
        fail(f"{context}: successful fixture has no published slot")

    last_slot_offset = CONTROL_HEADER_BYTES + (published_count - 1) * CONTROL_SLOT_BYTES
    certified_end = struct.unpack_from("!I", control, last_slot_offset + 4)[0]
    if not 0 < certified_end <= wal_length:
        fail(
            f"{context}: certified end {certified_end} is outside WAL length {wal_length}"
        )
    return published_count, certified_end


def operation_responses(raw: bytes) -> tuple[process_ledger.OperationResponse, ...]:
    replies = process_check.split_at_ready(raw, 7, "successful COMMIT fixture")
    names = (*process_ledger.OPERATION_PREFIX, "commit")
    return tuple(
        process_ledger.OperationResponse(name, response)
        for name, response in zip(names, replies, strict=True)
    )


def require_failure_envelope(
    result: subprocess.CompletedProcess[bytes],
    context: str,
) -> None:
    """Require the complete normal failure envelope, including its newline."""
    if result.returncode != 1:
        fail(f"{context}: expected normal failure status 1, got {result.returncode}")
    if result.stdout != b"":
        fail(f"{context}: corrupt reopen emitted SQL stdout: {result.stdout[:256]!r}")
    if result.stderr != FAILURE_DIAGNOSTIC:
        fail(
            f"{context}: expected complete diagnostic bytes {FAILURE_DIAGNOSTIC!r}, "
            f"got {result.stderr!r}"
        )


def evaluate_successful_ledger(
    operations: tuple[process_ledger.OperationResponse, ...],
    observations: list[process_ledger.RecoveryObservation],
    context: str,
) -> process_ledger.LedgerReport:
    try:
        report = process_ledger.evaluate_process_run(
            process_ledger.ProcessRun(
                process_ledger.Outcome.CLEAN,
                operations,
                tuple(observations),
            )
        )
    except process_ledger.LedgerMismatch as error:
        fail(f"{context}: independent SQL ledger rejected actual responses: {error}")
    if report.recovered_state is not process_ledger.RecoveryState.PUBLISHED:
        fail(f"{context}: ledger recovered {report.recovered_state.value}, expected published")
    if report.recovery_pass_count != 2 or not report.commit_acknowledged:
        fail(f"{context}: ledger did not accept the acknowledged two-pass schedule")
    return report


def create_successful_fixture(
    executable: Path,
    workspace: Path,
) -> tuple[Path, RootSnapshot, tuple[process_ledger.OperationResponse, ...]]:
    root = workspace / "successful-commit"
    process_check._create_empty_root(root)
    raw = process_check.run_child(executable, "fresh", root, FRESH_QUERIES)
    operations = operation_responses(raw)
    snapshot = snapshot_root(root)
    published_count, certified_end = extract_boundary(
        snapshot.files[CONTROL_FILE_NAME],
        len(snapshot.files[WAL_FILE_NAME]),
        "successful COMMIT fixture",
    )
    if published_count < 2:
        fail("successful COMMIT fixture needs an older published state for no-fallback checks")
    if certified_end != len(snapshot.files[WAL_FILE_NAME]):
        fail("successful COMMIT fixture unexpectedly contains an unpublished WAL suffix")
    return root, snapshot, operations


def _write_append_exact(path: Path, data: bytes, context: str) -> None:
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | getattr(os, "O_CLOEXEC", 0))
    except OSError as error:
        fail(f"{context}: could not open private WAL: {error}")
    try:
        view = memoryview(data)
        while view:
            try:
                count = os.write(descriptor, view)
            except OSError as error:
                fail(f"{context}: could not append valid WAL suffix: {error}")
            if count <= 0:
                fail(f"{context}: WAL suffix append made no progress")
            view = view[count:]
    finally:
        os.close(descriptor)
    if path.read_bytes()[-len(data) :] != data:
        fail(f"{context}: appended WAL suffix differs from the source bytes")


def build_valid_unpublished_suffix(
    executable: Path,
    workspace: Path,
    fixture_root: Path,
    fixture: RootSnapshot,
) -> bytes:
    """Get a real later committed transaction, then return only its WAL bytes."""
    source = workspace / "published-suffix-source"
    copied = copy_private_root(fixture_root, source, "valid suffix source")
    if copied.files != fixture.files:
        fail("valid suffix source did not begin as an independent successful fixture copy")

    raw = process_check.run_child(executable, "reopen", source, (CHANGING_QUERY,))
    reply = process_check.split_at_ready(raw, 1, "valid suffix source INSERT")[0]
    try:
        parsed = process_ledger._parse_response(reply, "valid suffix source INSERT")
    except process_ledger.LedgerMismatch as error:
        fail(f"valid suffix source returned a malformed SQL reply: {error}")
    if (
        parsed["command"] != "INSERT 0 1"
        or parsed["error"] is not None
        or parsed["protocol"]["ready_status"] != "I"
    ):
        fail(f"valid suffix source did not acknowledge one idle INSERT: {parsed!r}")

    source_after_publish = snapshot_root(source)
    base_count, base_end = extract_boundary(
        fixture.files[CONTROL_FILE_NAME],
        len(fixture.files[WAL_FILE_NAME]),
        "successful COMMIT fixture",
    )
    source_count, source_end = extract_boundary(
        source_after_publish.files[CONTROL_FILE_NAME],
        len(source_after_publish.files[WAL_FILE_NAME]),
        "published suffix source",
    )
    base_wal = fixture.files[WAL_FILE_NAME]
    source_wal = source_after_publish.files[WAL_FILE_NAME]
    if source_count != base_count + 1:
        fail(
            f"valid suffix source added {source_count - base_count} published slots, expected one"
        )
    if source_wal[:base_end] != base_wal or len(base_wal) != base_end:
        fail("valid suffix source changed the preceding certified WAL prefix")
    if source_end != len(source_wal) or source_end <= base_end:
        fail("valid suffix source did not publish one nonempty contiguous WAL extension")
    suffix = source_wal[base_end:source_end]
    if not suffix:
        fail("valid suffix source produced an empty transaction extension")

    recovery_raw = process_check.run_child(
        executable,
        "reopen",
        source,
        process_check.RECOVERY_QUERIES,
    )
    recovery_replies = process_check.split_at_ready(
        recovery_raw,
        len(process_check.RECOVERY_QUERIES),
        "published suffix source SQL verification",
    )
    try:
        linux_history_check.expect_select(
            recovery_replies[0],
            {7: 80, 10: 100},
            "I",
            "published suffix source items",
        )
        created_state = process_ledger._classify_created(recovery_replies[1])
    except (linux_history_check.CheckError, process_ledger.LedgerMismatch) as error:
        fail(f"published suffix source failed its separate SQL reopen: {error}")
    if created_state is not process_ledger.RecoveryState.PUBLISHED:
        fail("published suffix source changed the created table from its committed state")

    source_after_verification = snapshot_root(source)
    if (
        source_after_verification.files[CONTROL_FILE_NAME]
        != source_after_publish.files[CONTROL_FILE_NAME]
        or source_after_verification.files[WAL_FILE_NAME] != source_after_publish.files[WAL_FILE_NAME]
    ):
        fail("separate SQL verification changed the published suffix source control or WAL")
    for name in (CONTROL_FILE_NAME, WAL_FILE_NAME):
        if source_after_verification.file_stats[name] != source_after_publish.file_stats[name]:
            fail(f"separate SQL verification changed the {name} file identity")
    return suffix


def install_unpublished_suffix(root: Path, suffix: bytes, expected_wal: bytes) -> bytes:
    if len(expected_wal) + len(suffix) > MAX_WAL_BYTES:
        fail("valid unpublished suffix would exceed the 1 MiB WAL bound")
    if (root / "database" / "wal").read_bytes() != expected_wal:
        fail("suffix target WAL does not match the successful certified fixture")
    _write_append_exact(root / "database" / "wal", suffix, "valid unpublished suffix")
    observed = (root / "database" / "wal").read_bytes()
    if observed != expected_wal + suffix:
        fail("suffix target WAL does not retain the exact valid unpublished extension")
    return observed


def run_positive_recovery(
    executable: Path,
    root: Path,
    operations: tuple[process_ledger.OperationResponse, ...],
    expected_control: bytes,
    expected_wal: bytes,
    context: str,
) -> None:
    dirty = process_check.seed_dirty_data(root)
    before = snapshot_root(root)
    if before.files[CONTROL_FILE_NAME] != expected_control:
        fail(f"{context}: setup changed the control file")
    if before.files[WAL_FILE_NAME] != expected_wal:
        fail(f"{context}: setup changed the WAL file")
    if before.files[DATA_FILE_NAME] != dirty:
        fail(f"{context}: known dirty derived data is absent before recovery")

    observations: list[process_ledger.RecoveryObservation] = []
    repaired_data: bytes | None = None
    for pass_number in (1, 2):
        raw = process_check.run_child(
            executable,
            "reopen",
            root,
            process_check.RECOVERY_QUERIES,
        )
        replies = process_check.split_at_ready(
            raw,
            len(process_check.RECOVERY_QUERIES),
            f"{context} actual SQL recovery observation {pass_number}",
        )
        after = snapshot_root(root)
        if after.files[CONTROL_FILE_NAME] != expected_control:
            fail(f"{context}: control bytes changed during recovery observation {pass_number}")
        if after.files[WAL_FILE_NAME] != expected_wal:
            fail(f"{context}: WAL bytes changed during recovery observation {pass_number}")
        if after.files[DATA_FILE_NAME] == dirty:
            fail(f"{context}: recovery observation {pass_number} did not repair dirty data")
        if not any(after.files[DATA_FILE_NAME]):
            fail(f"{context}: recovery observation {pass_number} left all-zero derived data")
        if after.file_stats != before.file_stats or after.directory_stats != before.directory_stats:
            fail(f"{context}: successful recovery replaced or changed a file or directory identity")
        if repaired_data is None:
            repaired_data = after.files[DATA_FILE_NAME]
        elif after.files[DATA_FILE_NAME] != repaired_data:
            fail(f"{context}: derived data changed between recovery observations")
        observations.append(
            process_ledger.RecoveryObservation(items=replies[0], created=replies[1])
        )

    report = evaluate_successful_ledger(operations, observations, context)
    print(
        f"{context}: ledger accepted {report.recovered_state.value} state after "
        f"{report.recovery_pass_count} actual SQL recovery observations"
    )


def _write_file_exact(path: Path, data: bytes, context: str) -> None:
    try:
        with path.open("r+b", buffering=0) as handle:
            handle.seek(0)
            view = memoryview(data)
            while view:
                count = handle.write(view)
                if count is None or count <= 0:
                    fail(f"{context}: private mutation write made no progress")
                view = view[count:]
            handle.truncate(len(data))
    except OSError as error:
        fail(f"{context}: could not apply private mutation: {error}")
    if path.read_bytes() != data:
        fail(f"{context}: private mutation did not read back exactly")


def _mutate_wal_prefix(root: Path, _snapshot: RootSnapshot, _boundary: int) -> None:
    path = root / "database" / "wal"
    data = bytearray(path.read_bytes())
    data[-1] ^= 0x01
    _write_file_exact(path, bytes(data), "certified WAL prefix corruption")


def _truncate_certified_wal(root: Path, _snapshot: RootSnapshot, boundary: int) -> None:
    if boundary < 1:
        fail("cannot exercise truncated certified bytes with an empty published prefix")
    path = root / "database" / "wal"
    _write_file_exact(path, path.read_bytes()[: boundary - 1], "truncated certified WAL")


def _mutate_final_slot_checksum(root: Path, snapshot: RootSnapshot, _boundary: int) -> None:
    control = bytearray(snapshot.files[CONTROL_FILE_NAME])
    count, _ = extract_boundary(
        bytes(control), len(snapshot.files[WAL_FILE_NAME]), "slot checksum case"
    )
    checksum_offset = CONTROL_HEADER_BYTES + (count - 1) * CONTROL_SLOT_BYTES + 28
    control[checksum_offset] ^= 0x01
    _write_file_exact(root / "database" / "control", bytes(control), "published slot checksum")


def _mutate_final_marker(root: Path, snapshot: RootSnapshot, _boundary: int) -> None:
    control = bytearray(snapshot.files[CONTROL_FILE_NAME])
    count, _ = extract_boundary(
        bytes(control), len(snapshot.files[WAL_FILE_NAME]), "invalid marker case"
    )
    marker_offset = CONTROL_HEADER_BYTES + count * CONTROL_SLOT_BYTES - 1
    control[marker_offset] = 0x7F
    _write_file_exact(root / "database" / "control", bytes(control), "invalid published marker")


def _create_slot_hole(root: Path, snapshot: RootSnapshot, _boundary: int) -> None:
    control = bytearray(snapshot.files[CONTROL_FILE_NAME])
    count, _ = extract_boundary(
        bytes(control), len(snapshot.files[WAL_FILE_NAME]), "slot hole case"
    )
    if count < 2:
        fail("slot-hole case requires a later published marker")
    first_marker_offset = CONTROL_HEADER_BYTES + CONTROL_SLOT_BYTES - 1
    control[first_marker_offset] = 0
    _write_file_exact(root / "database" / "control", bytes(control), "published slot hole")


def run_corruption_case(
    executable: Path,
    workspace: Path,
    fixture_root: Path,
    label: str,
    mutator,
) -> None:
    root = workspace / f"corrupt-{label}"
    copied = copy_private_root(fixture_root, root, f"{label} corruption")
    dirty = process_check.seed_dirty_data(root)
    count, boundary = extract_boundary(
        copied.files[CONTROL_FILE_NAME],
        len(copied.files[WAL_FILE_NAME]),
        f"{label} corruption source",
    )
    if count < 2:
        fail(f"{label}: fixture lacks an older published slot for a no-fallback check")
    mutator(root, copied, boundary)
    before = snapshot_root(root)
    if before.files[DATA_FILE_NAME] != dirty:
        fail(f"{label}: dirty data changed while preparing the corrupt root")

    try:
        result = subprocess.run(
            [str(executable), "reopen", str(root)],
            input=process_check.query_stream((CHANGING_QUERY,)),
            cwd=workspace,
            env=process_check._environment(workspace),
            capture_output=True,
            check=False,
            timeout=PROCESS_TIMEOUT_SECONDS,
            umask=0,
        )
    except subprocess.TimeoutExpired as error:
        fail(f"{label}: failed reopen exceeded {PROCESS_TIMEOUT_SECONDS}s: {error}")
    except OSError as error:
        fail(f"{label}: could not start failed reopen: {error}")

    require_failure_envelope(result, label)

    after = snapshot_root(root)
    if after != before:
        changed_files = sorted(
            name for name in before.files if before.files[name] != after.files[name]
        )
        changed_file_identities = sorted(
            name for name in before.file_stats if before.file_stats[name] != after.file_stats[name]
        )
        changed_directory_identities = sorted(
            name
            for name in before.directory_stats
            if before.directory_stats[name] != after.directory_stats[name]
        )
        fail(
            f"{label}: failed reopen changed private root state; bytes={changed_files!r}, "
            f"file_identities={changed_file_identities!r}, "
            f"directory_identities={changed_directory_identities!r}"
        )
    print(
        f"{label}: status 1, empty stdout, exact available diagnostic, "
        "and unchanged corrupt bytes and identities"
    )


def require_executable(path: Path) -> Path:
    if not path.is_absolute():
        fail(f"binary path must be absolute: {path}")
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        fail(f"binary does not exist: {path}: {error}")
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        fail(f"binary is not an executable regular file: {resolved}")
    return resolved


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        fail("usage: python3 tests/linux_corruption/check.py ABSOLUTE_BINARY")
    if not sys.platform.startswith("linux"):
        fail("tests/linux_corruption/check.py requires Linux")
    executable = require_executable(Path(args[0]).expanduser())

    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-corruption-")).resolve(strict=True)
    workspace.chmod(0o700)
    try:
        fixture_root, fixture, operations = create_successful_fixture(executable, workspace)

        dirty_root = workspace / "positive-dirty-data"
        copied = copy_private_root(fixture_root, dirty_root, "dirty-data positive control")
        if copied.files != fixture.files:
            fail("dirty-data positive control did not start as the successful fixture")
        run_positive_recovery(
            executable,
            dirty_root,
            operations,
            fixture.files[CONTROL_FILE_NAME],
            fixture.files[WAL_FILE_NAME],
            "dirty-derived-data positive control",
        )

        suffix = build_valid_unpublished_suffix(executable, workspace, fixture_root, fixture)
        suffix_root = workspace / "positive-unpublished-suffix"
        copied = copy_private_root(fixture_root, suffix_root, "unpublished-suffix positive control")
        if copied.files != fixture.files:
            fail("unpublished-suffix positive control did not start as the successful fixture")
        suffix_wal = install_unpublished_suffix(
            suffix_root,
            suffix,
            fixture.files[WAL_FILE_NAME],
        )
        run_positive_recovery(
            executable,
            suffix_root,
            operations,
            fixture.files[CONTROL_FILE_NAME],
            suffix_wal,
            "valid-unpublished-suffix plus dirty-data positive control",
        )

        cases = (
            ("certified-wal-prefix", _mutate_wal_prefix),
            ("truncated-certified-bytes", _truncate_certified_wal),
            ("published-slot-checksum", _mutate_final_slot_checksum),
            ("invalid-published-marker", _mutate_final_marker),
            ("published-slot-hole", _create_slot_hole),
        )
        for label, mutator in cases:
            run_corruption_case(executable, workspace, fixture_root, label, mutator)

        expected_entries = {
            "successful-commit",
            "published-suffix-source",
            "positive-dirty-data",
            "positive-unpublished-suffix",
            *(f"corrupt-{label}" for label, _ in cases),
        }
        actual_entries = {entry.name for entry in workspace.iterdir()}
        if actual_entries != expected_entries:
            fail(
                f"private workspace entries differ: expected {sorted(expected_entries)!r}, "
                f"found {sorted(actual_entries)!r}"
            )
    except Exception as error:
        print(
            f"linux_corruption check failed: {error}; private workspace retained at {workspace}",
            file=sys.stderr,
        )
        return 1

    try:
        shutil.rmtree(workspace)
    except OSError as error:
        print(
            f"linux_corruption check failed: could not remove private workspace {workspace}: {error}",
            file=sys.stderr,
        )
        return 1
    if workspace.exists():
        print(
            f"linux_corruption check failed: private workspace remains at {workspace}",
            file=sys.stderr,
        )
        return 1
    print("linux_corruption check passed; no filesystem durability claim")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux_corruption check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
