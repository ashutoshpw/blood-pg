#!/usr/bin/env python3
"""Run seeded acknowledged SQL histories on the real Linux int4 probe."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import random
import stat
import struct
import sys
import tempfile
from typing import Any


PROCESS_LEDGER_DIR = Path(__file__).resolve().parents[1] / "process_ledger"
if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))

import check_linux as process_ledger_linux  # noqa: E402
from ledger import LedgerMismatch, MAX_RESPONSE_BYTES, _parse_response  # noqa: E402


SEEDS = (3, 13, 29)
MAX_QUERY_STREAM_BYTES = 8_192
MAX_WAL_BYTES = 1_048_576
DATA_BYTES = 65_536
TABLE_OID = 16_384
RECOVERY_PASSES = 3


class CheckError(RuntimeError):
    """An actionable failure in a real-process history schedule."""


def fail(message: str) -> None:
    raise CheckError(message)


def frame(kind: bytes, payload: bytes) -> bytes:
    if len(kind) != 1:
        fail(f"backend frame kind must be one byte, got {kind!r}")
    return kind + struct.pack("!I", len(payload) + 4) + payload


def command_response(command: str, status: str) -> bytes:
    return frame(b"C", command.encode("ascii") + b"\0") + frame(b"Z", status.encode("ascii"))


def error_response(sqlstate: str, message: str, status: str, position: str | None = None) -> bytes:
    fields = [
        (b"S", "ERROR"),
        (b"V", "ERROR"),
        (b"C", sqlstate),
        (b"M", message),
    ]
    if position is not None:
        fields.append((b"P", position))
    payload = bytearray()
    for code, value in fields:
        payload.extend(code)
        payload.extend(value.encode("utf-8"))
        payload.append(0)
    payload.append(0)
    return frame(b"E", bytes(payload)) + frame(b"Z", status.encode("ascii"))


def row_description() -> bytes:
    payload = bytearray(struct.pack("!H", 2))
    for name, attribute in ((b"id", 1), (b"amount", 2)):
        payload.extend(name + b"\0")
        payload.extend(struct.pack("!IhIhih", TABLE_OID, attribute, 23, 4, -1, 0))
    return frame(b"T", bytes(payload))


def data_row(row: tuple[int, int]) -> bytes:
    payload = bytearray(struct.pack("!H", 2))
    for value in row:
        encoded = str(value).encode("ascii")
        payload.extend(struct.pack("!i", len(encoded)))
        payload.extend(encoded)
    return frame(b"D", bytes(payload))


def rows_response(rows: Sequence[tuple[int, int]], status: str) -> bytes:
    return (
        row_description()
        + b"".join(data_row(row) for row in rows)
        + frame(b"C", f"SELECT {len(rows)}".encode("ascii") + b"\0")
        + frame(b"Z", status.encode("ascii"))
    )


def expected_rows_response(rows: dict[int, int], status: str) -> bytes:
    return rows_response(tuple(sorted(rows.items())), status)


def _raw_preview(raw: bytes) -> str:
    shown = raw[:96].hex()
    suffix = "..." if len(raw) > 96 else ""
    return f"{len(raw)} bytes: {shown}{suffix}"


def expect_command(raw: bytes, command: str, status: str, context: str) -> None:
    if len(raw) > MAX_RESPONSE_BYTES:
        fail(f"{context}: response exceeds {MAX_RESPONSE_BYTES} bytes")
    expected = command_response(command, status)
    if raw != expected:
        fail(
            f"{context}: raw command response mismatch; expected {_raw_preview(expected)}, "
            f"got {_raw_preview(raw)}"
        )


def expect_error(raw: bytes, expected: bytes, context: str) -> None:
    try:
        actual_fields = _parse_response(raw, context)
        expected_fields = _parse_response(expected, f"{context} expected response")
    except LedgerMismatch as error:
        fail(f"{context}: malformed error response: {error}")
    if actual_fields != expected_fields or raw != expected:
        fail(
            f"{context}: raw error response mismatch; expected {_raw_preview(expected)}, "
            f"got {_raw_preview(raw)}"
        )


def expect_select(raw: bytes, rows: dict[int, int], status: str, context: str) -> None:
    try:
        parsed = _parse_response(raw, context)
    except LedgerMismatch as error:
        fail(f"{context}: malformed SELECT response: {error}")

    expected_descriptor = [
        {
            "name": "id",
            "table_oid": TABLE_OID,
            "attribute_number": 1,
            "type_oid": 23,
            "type_size": 4,
            "type_modifier": -1,
            "format_code": 0,
        },
        {
            "name": "amount",
            "table_oid": TABLE_OID,
            "attribute_number": 2,
            "type_oid": 23,
            "type_size": 4,
            "type_modifier": -1,
            "format_code": 0,
        },
    ]
    expected_row_multiset = Counter((str(row_id), str(amount)) for row_id, amount in rows.items())
    actual_row_multiset = Counter(tuple(row) for row in parsed["rows"])
    expected_kinds = ["T", *(["D"] * len(rows)), "C", "Z"]
    differences: list[str] = []
    if parsed["descriptor"] != expected_descriptor:
        differences.append(f"descriptor expected {expected_descriptor!r}, got {parsed['descriptor']!r}")
    if actual_row_multiset != expected_row_multiset:
        differences.append(
            f"row multiset expected {expected_row_multiset!r}, got {actual_row_multiset!r}"
        )
    if parsed["command"] != f"SELECT {len(rows)}":
        differences.append(f"command expected 'SELECT {len(rows)}', got {parsed['command']!r}")
    if parsed["error"] is not None or parsed["notices"]:
        differences.append(f"unexpected error or notices: {parsed['error']!r}, {parsed['notices']!r}")
    if parsed["protocol"] != {"message_kinds": expected_kinds, "ready_status": status}:
        differences.append(
            f"protocol expected kinds/status {expected_kinds!r}/{status!r}, got {parsed['protocol']!r}"
        )

    # Row order has no SQL contract without ORDER BY. Compare every frame byte,
    # while allowing only the DataRow frames to arrive in a different order.
    actual_frames = [bytes.fromhex(encoded) for encoded in parsed["raw_backend_frames"]]
    wanted_frames = [
        row_description(),
        *[data_row((row_id, amount)) for row_id, amount in sorted(rows.items())],
        frame(b"C", f"SELECT {len(rows)}".encode("ascii") + b"\0"),
        frame(b"Z", status.encode("ascii")),
    ]
    if not actual_frames or actual_frames[0] != wanted_frames[0]:
        differences.append("raw RowDescription frame differs")
    if Counter(actual_frames[1:-2]) != Counter(wanted_frames[1:-2]):
        differences.append("raw DataRow frame multiset differs")
    if actual_frames[-2:] != wanted_frames[-2:]:
        differences.append("raw CommandComplete or ReadyForQuery frame differs")
    if differences:
        fail(f"{context}: " + "; ".join(differences))


@dataclass(frozen=True)
class Statement:
    label: str
    sql: str
    action: str
    row_id: int | None = None
    amount: int | None = None


@dataclass(frozen=True)
class SessionSchedule:
    name: str
    mode: str
    statements: tuple[Statement, ...]


@dataclass(frozen=True)
class History:
    seed: int
    sessions: tuple[SessionSchedule, ...]

    def manifest(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "sessions": [
                {
                    "name": session.name,
                    "mode": session.mode,
                    "statements": [
                        {"label": statement.label, "sql": statement.sql, "action": statement.action}
                        for statement in session.statements
                    ],
                }
                for session in self.sessions
            ],
        }


@dataclass
class TransactionView:
    rows: dict[int, int]
    new_insert_ids: set[int] = field(default_factory=set)
    failed: bool = False


@dataclass
class AcknowledgedModel:
    rows: dict[int, int] = field(default_factory=dict)
    committed_insert_ids: set[int] = field(default_factory=set)
    aborted_insert_ids: set[int] = field(default_factory=set)
    transaction: TransactionView | None = None
    table_created: bool = False


def _statement(label: str, action: str, sql: str, row_id: int | None = None, amount: int | None = None) -> Statement:
    return Statement(label=label, sql=sql, action=action, row_id=row_id, amount=amount)


def _insert(label: str, row_id: int, amount: int) -> Statement:
    return _statement(
        label,
        "insert",
        f"INSERT INTO history (id, amount) VALUES ({row_id}, {amount})",
        row_id,
        amount,
    )


def _select(label: str) -> Statement:
    return _statement(label, "select", "SELECT id, amount FROM history")


def _begin(label: str) -> Statement:
    return _statement(label, "begin", "BEGIN")


def _commit(label: str) -> Statement:
    return _statement(label, "commit", "COMMIT")


def _rollback(label: str) -> Statement:
    return _statement(label, "rollback", "ROLLBACK")


def build_history(seed: int) -> History:
    random_source = random.Random(seed)
    next_id = random_source.randrange(20_000, 100_000)

    def new_row() -> tuple[int, int]:
        nonlocal next_id
        row_id = next_id
        next_id += 1
        amount = random_source.randrange(-1_000_000, 1_000_000)
        return row_id, amount

    fresh: list[Statement] = [
        _statement(
            "create-history-table",
            "create",
            "CREATE TABLE history (id int4, amount int4)",
        ),
        _begin("commit-inserts-begin"),
    ]
    committed_ids: list[int] = []
    for index in range(2 + random_source.randrange(3)):
        row_id, amount = new_row()
        committed_ids.append(row_id)
        fresh.append(_insert(f"commit-insert-{index + 1}", row_id, amount))
    fresh.extend((_select("commit-inserts-staged-select"), _commit("commit-inserts-commit")))

    fresh.append(_begin("rollback-inserts-begin"))
    for index in range(1 + random_source.randrange(2)):
        row_id, amount = new_row()
        fresh.append(_insert(f"rollback-insert-{index + 1}", row_id, amount))
    fresh.extend((_select("rollback-inserts-staged-select"), _rollback("rollback-inserts-rollback")))

    first_reopen: list[Statement] = [
        _statement("reopen-1-committed-select", "select-idle", "SELECT id, amount FROM history"),
        _begin("failed-insert-begin"),
    ]
    failed_id, failed_amount = new_row()
    first_reopen.extend(
        (
            _insert("failed-insert-staged", failed_id, failed_amount),
            _statement(
                "missing-relation-error",
                "missing",
                "SELECT * FROM absent_history",
            ),
        )
    )
    ignored_id = committed_ids[0]
    ignored_amount = random_source.randrange(-1_000_000, 1_000_000)
    first_reopen.extend(
        (
            _statement(
                "failed-block-update-rejected",
                "failed-update",
                f"UPDATE history SET amount = {ignored_amount} WHERE id = {ignored_id}",
                ignored_id,
                ignored_amount,
            ),
            _rollback("failed-insert-rollback"),
            _begin("commit-update-begin"),
        )
    )
    update_targets = random_source.sample(committed_ids, min(2, len(committed_ids)))
    for index, row_id in enumerate(update_targets, start=1):
        _, amount = new_row()
        first_reopen.append(
            _statement(
                f"commit-update-{index}",
                "update",
                f"UPDATE history SET amount = {amount} WHERE id = {row_id}",
                row_id,
                amount,
            )
        )
    first_reopen.extend((_select("commit-update-staged-select"), _commit("commit-update-commit")))

    second_reopen: list[Statement] = [
        _statement("reopen-2-committed-select", "select-idle", "SELECT id, amount FROM history"),
        _begin("rollback-delete-begin"),
    ]
    delete_id = random_source.choice(committed_ids)
    second_reopen.extend(
        (
            _statement(
                "rollback-delete",
                "delete",
                f"DELETE FROM history WHERE id = {delete_id}",
                delete_id,
            ),
        )
    )
    rolled_back_id, rolled_back_amount = new_row()
    second_reopen.extend(
        (
            _insert("rollback-delete-insert", rolled_back_id, rolled_back_amount),
            _select("rollback-delete-staged-select"),
            _rollback("rollback-delete-rollback"),
            _begin("second-commit-inserts-begin"),
        )
    )
    for index in range(1 + random_source.randrange(3)):
        row_id, amount = new_row()
        second_reopen.append(_insert(f"second-commit-insert-{index + 1}", row_id, amount))
    second_reopen.extend((_select("second-commit-inserts-staged-select"), _commit("second-commit-inserts-commit")))

    return History(
        seed=seed,
        sessions=(
            SessionSchedule("fresh-writer", "fresh", tuple(fresh)),
            SessionSchedule("reopen-writer-1", "reopen", tuple(first_reopen)),
            SessionSchedule("reopen-writer-2", "reopen", tuple(second_reopen)),
        ),
    )


def _visible_rows(model: AcknowledgedModel, context: str) -> dict[int, int]:
    transaction = model.transaction
    if transaction is None:
        fail(f"{context}: expected an active transaction")
    if transaction.failed:
        fail(f"{context}: model cannot execute a normal statement in a failed transaction")
    return transaction.rows


def _apply_acknowledged_statement(model: AcknowledgedModel, statement: Statement, raw: bytes, context: str) -> None:
    action = statement.action
    transaction = model.transaction

    if action == "create":
        expect_command(raw, "CREATE TABLE", "I", context)
        if model.table_created:
            fail(f"{context}: schedule created the table more than once")
        model.table_created = True
        return

    if action == "select-idle":
        if transaction is not None:
            fail(f"{context}: first reopen observation unexpectedly started a transaction")
        expect_select(raw, model.rows, "I", context)
        return

    if action == "begin":
        expect_command(raw, "BEGIN", "T", context)
        if transaction is not None:
            fail(f"{context}: parent model saw nested BEGIN")
        model.transaction = TransactionView(rows=dict(model.rows))
        return

    if action == "insert":
        if statement.row_id is None or statement.amount is None:
            fail(f"{context}: insert schedule is missing its row values")
        rows = _visible_rows(model, context)
        if statement.row_id in rows:
            fail(f"{context}: schedule reuses inserted id {statement.row_id}")
        expect_command(raw, "INSERT 0 1", "T", context)
        rows[statement.row_id] = statement.amount
        if model.transaction is None:
            fail(f"{context}: acknowledged insert lost its transaction view")
        model.transaction.new_insert_ids.add(statement.row_id)
        return

    if action == "update":
        if statement.row_id is None or statement.amount is None:
            fail(f"{context}: update schedule is missing its row values")
        rows = _visible_rows(model, context)
        if statement.row_id not in rows:
            fail(f"{context}: update target {statement.row_id} is absent from the model")
        expect_command(raw, "UPDATE 1", "T", context)
        rows[statement.row_id] = statement.amount
        return

    if action == "delete":
        if statement.row_id is None:
            fail(f"{context}: delete schedule is missing its row id")
        rows = _visible_rows(model, context)
        if statement.row_id not in rows:
            fail(f"{context}: delete target {statement.row_id} is absent from the model")
        expect_command(raw, "DELETE 1", "T", context)
        del rows[statement.row_id]
        return

    if action == "select":
        rows = _visible_rows(model, context)
        expect_select(raw, rows, "T", context)
        return

    if action == "missing":
        if transaction is None:
            fail(f"{context}: missing-relation control must be inside a transaction")
        expect_error(
            raw,
            error_response("42P01", 'relation "absent_history" does not exist', "E", "15"),
            context,
        )
        transaction.failed = True
        return

    if action == "failed-update":
        if transaction is None or not transaction.failed:
            fail(f"{context}: failed-transaction control was not scheduled after an error")
        expect_error(
            raw,
            error_response(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
                "E",
            ),
            context,
        )
        return

    if action == "commit":
        if transaction is None:
            fail(f"{context}: parent model saw COMMIT without BEGIN")
        terminal_tag = "ROLLBACK" if transaction.failed else "COMMIT"
        expect_command(raw, terminal_tag, "I", context)
        if not transaction.failed:
            model.rows = dict(transaction.rows)
            model.committed_insert_ids.update(transaction.new_insert_ids)
        else:
            model.aborted_insert_ids.update(transaction.new_insert_ids)
        model.transaction = None
        return

    if action == "rollback":
        if transaction is None:
            fail(f"{context}: parent model saw ROLLBACK without BEGIN")
        expect_command(raw, "ROLLBACK", "I", context)
        model.aborted_insert_ids.update(transaction.new_insert_ids)
        model.transaction = None
        return

    fail(f"{context}: unsupported scheduled action {action!r}")


def _verify_session(
    executable: Path,
    root: Path,
    session: SessionSchedule,
    model: AcknowledgedModel,
    seed: int,
) -> int:
    queries = tuple(statement.sql for statement in session.statements)
    stream = process_ledger_linux.query_stream(queries)
    if len(stream) > MAX_QUERY_STREAM_BYTES:
        fail(
            f"seed {seed} {session.name}: {len(stream)} input bytes exceed "
            f"the {MAX_QUERY_STREAM_BYTES}-byte probe cap"
        )
    try:
        raw = process_ledger_linux.run_child(executable, session.mode, root, queries)
        replies = process_ledger_linux.split_at_ready(raw, len(queries), f"seed {seed} {session.name}")
    except process_ledger_linux.CheckError as error:
        fail(f"seed {seed} {session.name}: {error}")
    if len(replies) != len(session.statements):
        fail(
            f"seed {seed} {session.name}: expected {len(session.statements)} responses, "
            f"got {len(replies)}"
        )
    for index, (statement, response) in enumerate(zip(session.statements, replies, strict=True), start=1):
        context = f"seed {seed} {session.name} statement {index} ({statement.label}: {statement.sql})"
        try:
            _apply_acknowledged_statement(model, statement, response, context)
        except CheckError as error:
            fail(str(error))
        except LedgerMismatch as error:
            fail(f"{context}: {error}")
    if model.transaction is not None:
        fail(f"seed {seed} {session.name}: process boundary left a transaction open in the parent model")
    try:
        snapshot = process_ledger_linux.read_layout(root)
    except process_ledger_linux.CheckError as error:
        fail(f"seed {seed} {session.name}: {error}")
    if len(snapshot.wal) > MAX_WAL_BYTES or len(snapshot.data) != DATA_BYTES:
        fail(
            f"seed {seed} {session.name}: file bounds exceeded, WAL={len(snapshot.wal)}, "
            f"data={len(snapshot.data)}"
        )
    return len(snapshot.wal)


def _assert_model_invariants(model: AcknowledgedModel, seed: int) -> None:
    if model.transaction is not None:
        fail(f"seed {seed}: parent model ended with an open transaction")
    if not model.table_created:
        fail(f"seed {seed}: parent model never acknowledged table creation")
    if not model.committed_insert_ids:
        fail(f"seed {seed}: parent model never acknowledged an inserted row")
    missing_committed = sorted(model.committed_insert_ids - model.rows.keys())
    present_aborted = sorted(model.aborted_insert_ids & model.rows.keys())
    if missing_committed:
        fail(f"seed {seed}: committed inserts disappeared from the parent model: {missing_committed}")
    if present_aborted:
        fail(f"seed {seed}: aborted inserts leaked into the parent model: {present_aborted}")


def _verify_recoveries(executable: Path, root: Path, model: AcknowledgedModel, seed: int) -> int:
    _assert_model_invariants(model, seed)
    stable = process_ledger_linux.read_layout(root)
    repaired_data: bytes | None = None
    maximum_wal = len(stable.wal)

    for pass_number in range(1, RECOVERY_PASSES + 1):
        context = f"seed {seed} recovery pass {pass_number}"
        try:
            dirty = process_ledger_linux.seed_dirty_data(root)
            before = process_ledger_linux.read_layout(root)
        except process_ledger_linux.CheckError as error:
            fail(f"{context}: {error}")
        if before.control != stable.control or before.wal != stable.wal:
            fail(f"{context}: dirty-data setup changed control or WAL bytes")
        if before.data != dirty:
            fail(f"{context}: dirty data was not present before the reopen")
        if dirty == repaired_data:
            fail(f"{context}: dirty data unexpectedly equals the last repaired data image")

        queries = ("SELECT id, amount FROM history", "SELECT id, amount FROM history")
        try:
            stdout = process_ledger_linux.run_child(executable, "reopen", root, queries)
            replies = process_ledger_linux.split_at_ready(stdout, len(queries), context)
        except process_ledger_linux.CheckError as error:
            fail(f"{context}: {error}")
        for repeat, raw in enumerate(replies, start=1):
            expect_select(raw, model.rows, "I", f"{context} SELECT repeat {repeat}")

        try:
            after = process_ledger_linux.read_layout(root)
        except process_ledger_linux.CheckError as error:
            fail(f"{context}: {error}")
        if after.control != stable.control:
            fail(f"{context}: control bytes changed during clean reopen")
        if after.wal != stable.wal:
            fail(f"{context}: WAL bytes changed during clean reopen")
        if after.data == dirty:
            fail(f"{context}: clean reopen left the known dirty data image in place")
        if len(after.wal) > MAX_WAL_BYTES or len(after.data) != DATA_BYTES:
            fail(f"{context}: post-repair files exceed the documented bounds")
        if repaired_data is not None and after.data != repaired_data:
            fail(f"{context}: repeated dirty-data repair produced different data bytes")
        repaired_data = after.data
        maximum_wal = max(maximum_wal, len(after.wal))
        _assert_model_invariants(model, seed)

    return maximum_wal


def run_history(executable: Path, private_parent: Path, history: History) -> tuple[int, int]:
    root = private_parent / f"seed-{history.seed}"
    try:
        process_ledger_linux._create_empty_root(root)
        root = root.resolve(strict=True)
    except process_ledger_linux.CheckError as error:
        fail(f"seed {history.seed}: cannot create fresh private database root: {error}")

    model = AcknowledgedModel()
    maximum_wal = 0
    process_count = 0
    for session in history.sessions:
        wal_size = _verify_session(executable, root, session, model, history.seed)
        maximum_wal = max(maximum_wal, wal_size)
        process_count += 1

    maximum_wal = max(maximum_wal, _verify_recoveries(executable, root, model, history.seed))
    process_count += RECOVERY_PASSES
    return process_count, maximum_wal


def _expect_rejected(label: str, callback: Any) -> None:
    try:
        callback()
    except (CheckError, LedgerMismatch, process_ledger_linux.CheckError):
        return
    fail(f"negative control was accepted: {label}")


def _expect_accepted(label: str, callback: Any) -> None:
    try:
        callback()
    except Exception as error:
        fail(f"positive control was rejected: {label}: {error}")


def _test_failure_artifact_permissions() -> None:
    environment_name = "BLOOD_HISTORY_FAILURE_DIR"
    prior_directory = os.environ.get(environment_name)
    with tempfile.TemporaryDirectory(prefix="bloodpg-history-failure-control-") as temporary:
        root = Path(temporary)
        supplied = root / "provided-failure-parent"
        supplied.mkdir(mode=0o750)
        supplied_mode = stat.S_IMODE(supplied.stat().st_mode)
        history = build_history(SEEDS[0])
        try:
            os.environ[environment_name] = str(supplied)
            artifact = preserve_failure(history, CheckError("permission regression sentinel"))
        except CheckError as error:
            fail(f"failure-artifact permission control could not write its private child: {error}")
        finally:
            if prior_directory is None:
                os.environ.pop(environment_name, None)
            else:
                os.environ[environment_name] = prior_directory

        if stat.S_IMODE(supplied.stat().st_mode) != supplied_mode:
            fail("failure-artifact control changed the supplied directory mode")
        if stat.S_IMODE(artifact.parent.stat().st_mode) != 0o700:
            fail("failure-artifact control did not create its unique child as 0700")
        if stat.S_IMODE(artifact.stat().st_mode) != 0o600:
            fail("failure-artifact control did not create the schedule as 0600")

        invalid_parent = root / "not-a-directory"
        invalid_parent.write_bytes(b"sentinel")
        try:
            os.environ[environment_name] = str(invalid_parent)
            preserve_failure(history, CheckError("original schedule failure sentinel"))
        except CheckError as error:
            message = str(error)
            if "original schedule failure sentinel" not in message:
                fail("failure-artifact setup error hid the original test failure")
            if "failure schedule preservation failed" not in message:
                fail("failure-artifact setup error did not describe the preservation failure")
        else:
            fail("failure-artifact control accepted a non-directory parent")
        finally:
            if prior_directory is None:
                os.environ.pop(environment_name, None)
            else:
                os.environ[environment_name] = prior_directory


def run_negative_controls() -> None:
    good = command_response("BEGIN", "T")
    _expect_rejected(
        "wrong command tag",
        lambda: expect_command(command_response("START TRANSACTION", "T"), "BEGIN", "T", "negative tag"),
    )
    _expect_rejected(
        "wrong ReadyForQuery status",
        lambda: expect_command(command_response("BEGIN", "I"), "BEGIN", "T", "negative status"),
    )

    rows = {42: 7}
    wrong_rows = expected_rows_response({}, "I")
    _expect_rejected("omitted committed row", lambda: expect_select(wrong_rows, rows, "I", "negative missing row"))
    high_id_rows = {99_999: 1, 100_000: 2}
    _expect_accepted(
        "adjacent high IDs",
        lambda: expect_select(
            expected_rows_response(high_id_rows, "I"),
            high_id_rows,
            "I",
            "positive adjacent high IDs",
        ),
    )
    _expect_accepted(
        "reversed SELECT row order",
        lambda: expect_select(
            rows_response(((100_000, 2), (99_999, 1)), "I"),
            high_id_rows,
            "I",
            "positive reversed row order",
        ),
    )
    _expect_rejected(
        "duplicate SELECT row",
        lambda: expect_select(
            rows_response(((99_999, 1), (99_999, 1)), "I"),
            {99_999: 1},
            "I",
            "negative duplicate row",
        ),
    )
    _expect_rejected(
        "truncated backend response",
        lambda: process_ledger_linux.split_at_ready(good[:-1], 1, "negative truncated response"),
    )
    _expect_rejected(
        "wrong error SQLSTATE",
        lambda: expect_error(
            error_response(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
                "E",
            ),
            error_response("42P01", 'relation "absent_history" does not exist', "E", "15"),
            "negative SQLSTATE",
        ),
    )
    _test_failure_artifact_permissions()


def _failure_path(seed: int) -> Path:
    requested = os.environ.get("BLOOD_HISTORY_FAILURE_DIR")
    directory = Path(requested).expanduser() if requested else Path(__file__).resolve().with_name("failures")
    directory.mkdir(mode=0o700, exist_ok=True)
    if not directory.is_dir():
        raise NotADirectoryError(f"failure artifact parent is not a directory: {directory}")
    private_child = Path(tempfile.mkdtemp(prefix=f"seed-{seed}-", dir=directory))
    return private_child / "schedule.json"


def preserve_failure(history: History, error: Exception) -> Path:
    body = {
        "format": "bloodpg-linux-history-failure-v1",
        **history.manifest(),
        "failure": f"{type(error).__name__}: {error}",
    }
    descriptor: int | None = None
    try:
        path = _failure_path(history.seed)
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            descriptor = None
            handle.write(json.dumps(body, indent=2, sort_keys=True) + "\n")
    except OSError as write_error:
        fail(
            f"seed {history.seed}: original test failure {type(error).__name__}: {error}; "
            f"failure schedule preservation failed: {write_error}"
        )
    finally:
        if descriptor is not None:
            os.close(descriptor)
    return path


def validate_binary(argument: str) -> Path:
    supplied = Path(argument).expanduser()
    if not supplied.is_absolute():
        fail(f"binary path must be absolute: {supplied}")
    try:
        executable = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"binary does not exist: {supplied}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"binary is not an executable regular file: {executable}")
    return executable


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        fail("usage: python3 tests/linux_history/check.py ABSOLUTE_INT4_LINUX_PROBE")
    if not sys.platform.startswith("linux"):
        fail("tests/linux_history/check.py requires Linux")

    executable = validate_binary(args[0])
    run_negative_controls()
    print(
        "history response controls passed: wrong tag/status, omitted/duplicate row, wrong SQLSTATE, "
        "and truncated frame rejected; adjacent high IDs, reversed row order, and private failure "
        "artifacts accepted"
    )

    total_processes = 0
    maximum_wal = 0
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-history-") as temporary:
        private_parent = Path(temporary).resolve(strict=True)
        for seed in SEEDS:
            history = build_history(seed)
            try:
                process_count, seed_maximum_wal = run_history(executable, private_parent, history)
            except Exception as error:
                artifact = preserve_failure(history, error)
                fail(f"seed {seed}: {error}; exact seed schedule preserved at {artifact}")
            total_processes += process_count
            maximum_wal = max(maximum_wal, seed_maximum_wal)
            print(
                f"seed {seed}: {process_count} fresh/reopen processes, "
                f"{RECOVERY_PASSES} dirty-data repair reopens, max WAL {seed_maximum_wal} bytes"
            )

    print(
        f"linux history check passed: {len(SEEDS)} recorded seeds, {total_processes} processes, "
        f"maximum WAL {maximum_wal}/{MAX_WAL_BYTES} bytes; clean-exit evidence only"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except CheckError as error:
        print(f"linux history check failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
