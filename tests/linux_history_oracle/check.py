#!/usr/bin/env python3
"""Differentially replay seeded Linux SQL histories against private PostgreSQL 18.6."""

from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
import hashlib
import importlib.machinery
import importlib.util
import json
import os
from pathlib import Path
import platform
import pwd
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time
from types import ModuleType
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
ORACLE_CHECK_PATH = ROOT / "tests" / "oracle" / "check"
HISTORY_CHECK_PATH = ROOT / "tests" / "linux_history" / "check.py"
PROCESS_LEDGER_DIR = ROOT / "tests" / "process_ledger"
TRANSACTION_COMPARATOR_PATH = ROOT / "tests" / "transaction" / "comparator.py"
SEEDS = (3, 13, 29)
RECOVERY_PASSES = 3
FINAL_READ_QUERIES = ("SELECT id, amount FROM history", "SELECT id, amount FROM history")
MIN_USER_RELATION_OID = 16_384
CANONICAL_RELATION_OID = 16_384
MAX_QUERY_STREAM_BYTES = 8_192
MAX_RESPONSE_BYTES = 64 * 1024
PG_PORT = 55_432
PG_VERSION = "18.6"
PG_VERSION_NUM = "180006"


class DifferentialMismatch(RuntimeError):
    """The PostgreSQL reference and Linux probe returned different replies."""


def fail(message: str) -> None:
    raise DifferentialMismatch(message)


@dataclass(frozen=True)
class ProbeExecution:
    raw_output: bytes
    returncode: int | None
    stderr: bytes
    execution_error: str | None
    timed_out: bool = False


def _load_module(name: str, path: Path) -> ModuleType:
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    if spec is None:
        fail(f"cannot load local helper module {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    loader.exec_module(module)
    return module


if str(PROCESS_LEDGER_DIR) not in sys.path:
    sys.path.insert(0, str(PROCESS_LEDGER_DIR))
if str(ORACLE_CHECK_PATH.parent) not in sys.path:
    sys.path.insert(0, str(ORACLE_CHECK_PATH.parent))

oracle = _load_module("bloodpg_linux_history_oracle_check_oracle", ORACLE_CHECK_PATH)
history = _load_module("bloodpg_linux_history_oracle_check_history", HISTORY_CHECK_PATH)
transaction_comparator = _load_module(
    "bloodpg_linux_history_oracle_check_transaction_comparator", TRANSACTION_COMPARATOR_PATH
)
process_ledger_linux = history.process_ledger_linux


def _frame_parts(stream: bytes, context: str) -> list[bytes]:
    try:
        split = process_ledger_linux.split_at_ready(stream, 1, context)
    except process_ledger_linux.CheckError as error:
        fail(f"{context}: invalid raw response: {error}")
    if len(split) != 1:
        fail(f"{context}: expected one response ending at ReadyForQuery")
    raw = split[0]
    frames: list[bytes] = []
    offset = 0
    while offset < len(raw):
        if len(raw) - offset < 5:
            fail(f"{context}: truncated backend frame header at byte {offset}")
        length = struct.unpack_from("!I", raw, offset + 1)[0]
        end = offset + length + 1
        if length < 4 or end > len(raw):
            fail(f"{context}: invalid backend frame length {length} at byte {offset}")
        frames.append(raw[offset:end])
        offset = end
    return frames


def _capture(raw: bytes, context: str) -> tuple[dict[str, Any], list[bytes]]:
    frames = _frame_parts(raw, context)
    try:
        capture = oracle.parse_simple_query_response(
            oracle.decode_backend_frames([frame.hex() for frame in frames])
        )
    except oracle.OracleError as error:
        fail(f"{context}: malformed simple Query response: {error}")
    return capture, frames


def _normalize_postgres_source_fields(frames: list[bytes], context: str) -> list[bytes]:
    """Apply the transaction comparator's PostgreSQL-only F/L/R exclusion."""
    return [
        transaction_comparator._without_postgres_source_fields(frame, context)
        if frame[:1] == b"E"
        else frame
        for frame in frames
    ]


def _normalize_relation_oid(
    capture: dict[str, Any],
    frames: list[bytes],
    side: str,
    oid_state: dict[str, int | None],
    context: str,
) -> list[bytes]:
    descriptor = capture["descriptor"]
    field_indexes = [0, 1]
    if len(descriptor) != 2 or [field.get("name") for field in descriptor] != ["id", "amount"]:
        fail(f"{context}: mapped history SELECT must describe exactly id and amount")
    relation_oids = [descriptor[index]["table_oid"] for index in field_indexes]
    actual_oid = relation_oids[0]
    if type(actual_oid) is not int or actual_oid < MIN_USER_RELATION_OID:
        fail(f"{context}: {side} history relation OID is not a user relation: {actual_oid!r}")
    if any(oid != actual_oid for oid in relation_oids[1:]):
        fail(f"{context}: {side} RowDescription fields use different relation OIDs: {relation_oids!r}")
    previous_oid = oid_state.get(side)
    if previous_oid is not None and previous_oid != actual_oid:
        fail(f"{context}: {side} history relation OID changed from {previous_oid} to {actual_oid}")
    oid_state[side] = actual_oid

    for field_index in field_indexes:
        descriptor[field_index]["table_oid"] = CANONICAL_RELATION_OID

    normalized_frames: list[bytes] = []
    descriptions = 0
    for frame in frames:
        if frame[:1] != b"T":
            normalized_frames.append(frame)
            continue
        descriptions += 1
        try:
            rewritten = oracle.rewrite_row_description_table_oids(
                frame.hex(), field_indexes, actual_oid, CANONICAL_RELATION_OID
            )
        except oracle.OracleError as error:
            fail(f"{context}: {side} relation OID mapping failed: {error}")
        normalized_frames.append(bytes.fromhex(rewritten))
    if descriptions != 1:
        fail(f"{context}: {side} mapped SELECT needs exactly one RowDescription, got {descriptions}")
    return normalized_frames


def compare_query_responses(
    postgres_raw: bytes,
    probe_raw: bytes,
    *,
    table_select: bool,
    oid_state: dict[str, int | None],
    context: str,
) -> None:
    """Compare a pair of raw Query replies under the documented narrow policy."""
    postgres_capture, postgres_frames = _capture(postgres_raw, f"{context} PostgreSQL")
    probe_capture, probe_frames = _capture(probe_raw, f"{context} Linux probe")

    # PostgreSQL's C source file, line, and routine fields describe its own
    # implementation. The candidate stream is never normalized.
    postgres_frames = _normalize_postgres_source_fields(postgres_frames, context)
    try:
        postgres_capture = oracle.parse_simple_query_response(
            oracle.decode_backend_frames([frame.hex() for frame in postgres_frames])
        )
    except oracle.OracleError as error:
        fail(f"{context}: PostgreSQL response failed after source-field normalization: {error}")

    if table_select:
        postgres_frames = _normalize_relation_oid(postgres_capture, postgres_frames, "PostgreSQL", oid_state, context)
        probe_frames = _normalize_relation_oid(probe_capture, probe_frames, "Linux probe", oid_state, context)
        # Keep parsed frame hex in sync with the narrowly rewritten RowDescription.
        postgres_capture["raw_backend_frames"] = [frame.hex() for frame in postgres_frames]
        probe_capture["raw_backend_frames"] = [frame.hex() for frame in probe_frames]

    scalar_keys = ("command", "descriptor", "error", "notices", "protocol")
    differences = [
        f"{key}: PostgreSQL={postgres_capture[key]!r}; Linux probe={probe_capture[key]!r}"
        for key in scalar_keys
        if postgres_capture[key] != probe_capture[key]
    ]

    postgres_rows = Counter(tuple(row) for row in postgres_capture["rows"])
    probe_rows = Counter(tuple(row) for row in probe_capture["rows"])
    if postgres_rows != probe_rows:
        differences.append(f"complete row multiset: PostgreSQL={postgres_rows!r}; Linux probe={probe_rows!r}")

    postgres_data_frames = Counter(frame for frame in postgres_frames if frame[:1] == b"D")
    probe_data_frames = Counter(frame for frame in probe_frames if frame[:1] == b"D")
    if postgres_data_frames != probe_data_frames:
        differences.append(
            "complete DataRow frame multiset differs: "
            f"PostgreSQL={[frame.hex() for frame in postgres_data_frames.elements()]!r}; "
            f"Linux probe={[frame.hex() for frame in probe_data_frames.elements()]!r}"
        )

    postgres_non_data_frames = [frame for frame in postgres_frames if frame[:1] != b"D"]
    probe_non_data_frames = [frame for frame in probe_frames if frame[:1] != b"D"]
    if postgres_non_data_frames != probe_non_data_frames:
        differences.append(
            "ordered non-DataRow backend frames differ: "
            f"PostgreSQL={[frame.hex() for frame in postgres_non_data_frames]!r}; "
            f"Linux probe={[frame.hex() for frame in probe_non_data_frames]!r}"
        )

    if differences:
        fail(f"{context}: " + "; ".join(differences))


def _change_row_description_field(frame: bytes, field_index: int, *, oid: int | None = None, type_oid: int | None = None) -> bytes:
    if frame[:1] != b"T" or len(frame) < 7:
        raise ValueError("test setup expected a complete RowDescription frame")
    payload = bytearray(frame[5:])
    field_count = struct.unpack_from("!H", payload)[0]
    if field_index < 0 or field_index >= field_count:
        raise ValueError("test setup field index is outside the RowDescription")
    offset = 2
    for index in range(field_count):
        end = payload.find(b"\0", offset)
        if end < 0:
            raise ValueError("test setup found an unterminated field name")
        offset = end + 1
        if index == field_index:
            if oid is not None:
                struct.pack_into("!I", payload, offset, oid)
            if type_oid is not None:
                struct.pack_into("!I", payload, offset + 6, type_oid)
        offset += 18
    return history.frame(b"T", bytes(payload))


def _append_postgres_source_fields(raw: bytes) -> bytes:
    frames = _frame_parts(raw, "negative-control source field setup")
    for index, frame in enumerate(frames):
        if frame[:1] != b"E":
            continue
        payload = frame[5:]
        if not payload.endswith(b"\0\0"):
            raise ValueError("test setup expected ErrorResponse field and message terminators")
        payload = (
            payload[:-1]
            + b"Fparse_relation.c\0L1498\0RparserOpenTable\0\0"
        )
        frames[index] = history.frame(b"E", payload)
        return b"".join(frames)
    raise ValueError("test setup expected an ErrorResponse")


def _expect_accepted(label: str, callback: Any) -> None:
    try:
        callback()
    except Exception as error:
        fail(f"negative-control positive case {label!r} was rejected: {error}")


def _expect_rejected(label: str, callback: Any) -> None:
    try:
        callback()
    except DifferentialMismatch:
        return
    fail(f"negative control was accepted: {label}")


def run_negative_controls() -> tuple[int, int]:
    """Prove the allowed differences pass and representative drift is rejected."""
    select_statement = history.Statement("control-select", "SELECT id, amount FROM history", "select")
    error_statement = history.Statement("control-missing", "SELECT * FROM absent_history", "missing")
    command_statement = history.Statement("control-command", "BEGIN", "begin")

    pg_rows = history.rows_response(((2, 20), (1, 10), (1, 10)), "T")
    probe_rows = history.rows_response(((1, 10), (1, 10), (2, 20)), "T")
    pg_frames = _frame_parts(pg_rows, "positive-control PG row setup")
    pg_frames[0] = _change_row_description_field(pg_frames[0], 0, oid=42_001)
    pg_frames[0] = _change_row_description_field(pg_frames[0], 1, oid=42_001)
    pg_rows = b"".join(pg_frames)

    pg_error = _append_postgres_source_fields(
        history.error_response("42P01", 'relation "absent_history" does not exist', "E", "15")
    )
    probe_error = history.error_response("42P01", 'relation "absent_history" does not exist', "E", "15")

    accepted = 0
    _expect_accepted(
        "mapped relation OID, PG F/L/R fields, reversed full rows with a duplicate",
        lambda: compare_query_responses(
            pg_rows,
            probe_rows,
            table_select=True,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control allowed-normalizations",
        ),
    )
    accepted += 1
    _expect_accepted(
        "PostgreSQL-only ErrorResponse F/L/R fields",
        lambda: compare_query_responses(
            pg_error,
            probe_error,
            table_select=False,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control source-only-error-fields",
        ),
    )
    accepted += 1

    rejected = 0
    _expect_rejected(
        "changed command tag",
        lambda: compare_query_responses(
            history.command_response("BEGIN", "T"),
            history.command_response("START TRANSACTION", "T"),
            table_select=False,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control changed-command-tag",
        ),
    )
    rejected += 1
    _expect_rejected(
        "changed int4 type OID",
        lambda: compare_query_responses(
            history.frame(b"T", _row_description_payload_with_type(0, 25))
            + b"".join(_frame_parts(history.rows_response(((1, 10),), "T"), "control type PG setup")[1:]),
            history.rows_response(((1, 10),), "T"),
            table_select=True,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control changed-type-oid",
        ),
    )
    rejected += 1
    _expect_rejected(
        "omitted duplicate row",
        lambda: compare_query_responses(
            pg_rows,
            history.rows_response(((1, 10), (2, 20)), "T"),
            table_select=True,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control omitted-duplicate-row",
        ),
    )
    rejected += 1
    _expect_rejected(
        "changed SQLSTATE",
        lambda: compare_query_responses(
            pg_error,
            history.error_response("42P01", 'relation "absent_history" does not exist', "E", "15").replace(
                b"42P01", b"42P02", 1
            ),
            table_select=False,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control changed-sqlstate",
        ),
    )
    rejected += 1
    _expect_rejected(
        "source fields added to the Linux probe reply",
        lambda: compare_query_responses(
            probe_error,
            pg_error,
            table_select=False,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control candidate-source-fields",
        ),
    )
    rejected += 1

    bad_field_oid = _frame_parts(probe_rows, "control inconsistent OID setup")
    bad_field_oid[0] = _change_row_description_field(bad_field_oid[0], 1, oid=42_002)
    _expect_rejected(
        "different table OIDs in one RowDescription",
        lambda: compare_query_responses(
            pg_rows,
            b"".join(bad_field_oid),
            table_select=True,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control inconsistent-field-oids",
        ),
    )
    rejected += 1

    _expect_rejected(
        "relation OID changed within one database",
        lambda: _control_cross_query_oid_change(pg_rows, probe_rows, select_statement),
    )
    rejected += 1

    _expect_rejected(
        "changed ReadyForQuery transaction status",
        lambda: compare_query_responses(
            history.command_response("BEGIN", "T"),
            history.command_response("BEGIN", "I"),
            table_select=False,
            oid_state={"PostgreSQL": None, "Linux probe": None},
            context="control changed-ready-status",
        ),
    )
    rejected += 1

    if not select_statement.sql or not error_statement.sql or not command_statement.sql:
        fail("negative-control setup did not construct all intended SQL shapes")
    return accepted, rejected


def _row_description_payload_with_type(field_index: int, type_oid: int) -> bytes:
    rows = _frame_parts(history.rows_response(((1, 10),), "T"), "control typed row setup")
    changed = _change_row_description_field(rows[0], field_index, type_oid=type_oid)
    return changed[5:]


def _control_cross_query_oid_change(pg_raw: bytes, probe_raw: bytes, statement: Any) -> None:
    state: dict[str, int | None] = {"PostgreSQL": None, "Linux probe": None}
    compare_query_responses(
        pg_raw,
        probe_raw,
        table_select=True,
        oid_state=state,
        context="control first SELECT",
    )
    changed_pg = _frame_parts(pg_raw, "control changed PG OID setup")
    changed_probe = _frame_parts(probe_raw, "control changed probe OID setup")
    for frames in (changed_pg, changed_probe):
        for index, frame in enumerate(frames):
            if frame[:1] == b"T":
                frames[index] = _change_row_description_field(frame, 0, oid=42_099)
                frames[index] = _change_row_description_field(frames[index], 1, oid=42_099)
    compare_query_responses(
        b"".join(changed_pg),
        b"".join(changed_probe),
        table_select=True,
        oid_state=state,
        context=f"control changed OID in {statement.label}",
    )


def _private_directory(path: Path) -> None:
    if path.exists():
        if not path.is_dir():
            fail(f"private evidence parent is not a directory: {path}")
        if stat.S_IMODE(path.stat().st_mode) & 0o077:
            fail(f"private evidence parent must not grant group or other access: {path}")
        return
    path.mkdir(parents=True, mode=0o700)
    path.chmod(0o700)


def create_evidence_directory() -> Path:
    configured = os.environ.get("BLOOD_HISTORY_ORACLE_EVIDENCE_DIR")
    parent = (
        Path(configured).expanduser()
        if configured
        else ROOT / "tests" / "linux_history_oracle" / "evidence"
    )
    if not parent.is_absolute():
        fail("BLOOD_HISTORY_ORACLE_EVIDENCE_DIR must be an absolute path")
    _private_directory(parent)
    run_path = Path(tempfile.mkdtemp(prefix="run-", dir=parent))
    run_path.chmod(0o700)
    return run_path.resolve(strict=True)


def write_private_json(path: Path, payload: Any) -> None:
    try:
        with path.open("x", encoding="utf-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2, sort_keys=True)
            output.write("\n")
        path.chmod(0o600)
    except OSError as error:
        fail(f"could not preserve private evidence at {path}: {error}")


def validate_probe(argument: str) -> Path:
    supplied = Path(argument).expanduser()
    if not supplied.is_absolute():
        fail(f"probe path must be absolute: {supplied}")
    try:
        executable = supplied.resolve(strict=True)
    except OSError as error:
        fail(f"probe does not exist: {supplied}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"probe is not an executable regular file: {executable}")
    return executable


def validate_pg_bin(argument: str | None) -> Path:
    if not argument:
        fail("set PG_BIN to the PostgreSQL 18.6 bin directory")
    pg_bin = Path(argument).expanduser().resolve()
    if not pg_bin.is_dir():
        fail(f"PG_BIN is not a directory: {pg_bin}")
    environment = oracle.clean_environment()
    for name in ("postgres", "initdb", "pg_ctl", "pg_config"):
        tool = pg_bin / name
        if not tool.is_file() or not os.access(tool, os.X_OK):
            fail(f"required PostgreSQL executable is missing or not executable: {tool}")
        output = oracle.run_tool([str(tool), "--version"], environment)
        try:
            oracle.require_version_output(name, output, PG_VERSION)
        except oracle.OracleError as error:
            fail(str(error))
    return pg_bin


def _pg_environment(private_root: Path) -> dict[str, str]:
    environment = oracle.clean_environment()
    environment["HOME"] = str(private_root)
    environment["TMPDIR"] = str(private_root)
    return environment


def connect_pg_database(socket_path: Path, user: str, database: str) -> Any:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(10)
    try:
        connection.connect(str(socket_path))
        parameters = {
            "user": user,
            "database": database,
            "client_encoding": "UTF8",
            "options": "-c TimeZone=UTC -c DateStyle=ISO,MDY",
            "application_name": "bloodpg-linux-history-oracle",
        }
        body = struct.pack("!I", 196_608) + b"".join(
            key.encode("ascii") + b"\0" + value.encode("utf-8") + b"\0"
            for key, value in parameters.items()
        ) + b"\0"
        connection.sendall(struct.pack("!I", len(body) + 4) + body)
        server_parameters: dict[str, str] = {}
        while True:
            kind, payload, _frame = oracle.receive_message(connection)
            if kind == b"R":
                if len(payload) != 4 or struct.unpack("!I", payload)[0] != 0:
                    fail("private trust-authenticated oracle requested an unexpected authentication method")
            elif kind == b"S":
                key, offset = oracle.cstring(payload, 0)
                value, offset = oracle.cstring(payload, offset)
                if offset != len(payload):
                    fail("trailing bytes in PostgreSQL ParameterStatus")
                server_parameters[oracle.decode_text(key)] = oracle.decode_text(value)
            elif kind == b"E":
                fail(f"PostgreSQL startup error for private database {database}: {oracle.parse_error(payload)}")
            elif kind == b"Z":
                startup_status = oracle.require_startup_idle(payload)
                break
            elif kind in {b"K", b"N"}:
                continue
            else:
                fail(f"unexpected PostgreSQL startup message {kind!r}")
    except BaseException:
        connection.close()
        raise

    pg_connection = oracle.PgConnection.__new__(oracle.PgConnection)
    pg_connection.connection = connection
    pg_connection.server_parameters = server_parameters
    pg_connection.startup_ready_status = startup_status
    return pg_connection


def _raw_from_capture(capture: dict[str, Any]) -> bytes:
    return b"".join(bytes.fromhex(frame) for frame in capture["raw_backend_frames"])


def replay_pg_session(socket_path: Path, user: str, database: str, queries: tuple[str, ...]) -> tuple[bytes, ...]:
    connection = connect_pg_database(socket_path, user, database)
    try:
        if connection.server_parameters.get("server_version") != PG_VERSION:
            fail(
                f"database session reports PostgreSQL {connection.server_parameters.get('server_version')!r}; "
                f"required {PG_VERSION}"
            )
        responses = []
        for index, query in enumerate(queries, start=1):
            capture = connection.query(query)
            responses.append(_raw_from_capture(capture))
            if len(responses[-1]) > MAX_RESPONSE_BYTES:
                fail(f"PostgreSQL database session query {index} exceeded the {MAX_RESPONSE_BYTES}-byte response cap")
        return tuple(responses)
    finally:
        connection.close()


def create_database(socket_path: Path, user: str, database: str) -> None:
    connection = oracle.PgConnection(socket_path, user)
    try:
        if connection.server_parameters.get("server_version") != PG_VERSION:
            fail(f"private server reported {connection.server_parameters.get('server_version')!r}, expected {PG_VERSION}")
        version = connection.query("SHOW server_version_num")
        if version["rows"] != [[PG_VERSION_NUM]] or version["command"] != "SHOW":
            fail(f"private server version number mismatch: {version!r}")
        result = connection.query(f"CREATE DATABASE {database}")
        if result["command"] != "CREATE DATABASE" or result["error"] is not None:
            fail(f"could not create fresh private database {database}: {result!r}")
    finally:
        connection.close()


def _statement_queries(session: Any) -> tuple[str, ...]:
    queries = tuple(statement.sql for statement in session.statements)
    stream = process_ledger_linux.query_stream(queries)
    if len(stream) > MAX_QUERY_STREAM_BYTES:
        fail(f"seed {session.name}: query stream size {len(stream)} exceeds {MAX_QUERY_STREAM_BYTES} bytes")
    return queries


def _write_session_evidence(
    evidence_dir: Path,
    *,
    seed: int,
    name: str,
    mode: str,
    statements: tuple[Any, ...],
    postgres_responses: tuple[bytes, ...],
    probe_execution: ProbeExecution,
    probe_responses: tuple[bytes, ...] | None,
    validation_error: str | None = None,
) -> Path:
    if len(statements) != len(postgres_responses):
        fail(
            f"seed {seed} {name}: cannot preserve {len(statements)} statements and "
            f"{len(postgres_responses)} PostgreSQL replies"
        )
    if probe_responses is not None and len(statements) != len(probe_responses):
        fail(
            f"seed {seed} {name}: cannot preserve {len(statements)} statements and "
            f"{len(probe_responses)} probe replies"
        )

    stdout_limit = max(1, len(statements)) * MAX_RESPONSE_BYTES
    stderr_limit = 4_096
    bounded_stdout = probe_execution.raw_output[:stdout_limit]
    bounded_stderr = probe_execution.stderr[:stderr_limit]
    payload = {
        "seed": seed,
        "session": name,
        "mode": mode,
        "query_count": len(statements),
        "probe": {
            "returncode": probe_execution.returncode,
            "timed_out": probe_execution.timed_out,
            "execution_error": probe_execution.execution_error,
            "validation_error": validation_error,
            "reply_count": None if probe_responses is None else len(probe_responses),
            "raw_stdout_hex": bounded_stdout.hex(),
            "raw_stdout_total_bytes": len(probe_execution.raw_output),
            "raw_stdout_limit_bytes": stdout_limit,
            "raw_stdout_truncated": len(probe_execution.raw_output) > stdout_limit,
            "stderr_hex": bounded_stderr.hex(),
            "stderr_total_bytes": len(probe_execution.stderr),
            "stderr_limit_bytes": stderr_limit,
            "stderr_truncated": len(probe_execution.stderr) > stderr_limit,
        },
        "statements": [
            {
                "label": statement.label,
                "sql": statement.sql,
                "postgres_raw_reply_hex": postgres_raw.hex(),
                "linux_probe_raw_reply_hex": (
                    None if probe_responses is None else probe_responses[index].hex()
                ),
            }
            for index, (statement, postgres_raw) in enumerate(
                zip(statements, postgres_responses, strict=True)
            )
        ],
    }
    path = evidence_dir / f"seed-{seed}-{name}.json"
    write_private_json(path, payload)
    return path


def _bytes_or_empty(value: Any) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8", errors="replace")
    return b""


def capture_probe_execution(
    executable: Path,
    mode: str,
    root: Path,
    queries: tuple[str, ...],
) -> ProbeExecution:
    completed: dict[str, Any] = {}

    def spawn(command: list[str], **kwargs: Any) -> Any:
        try:
            result = subprocess.run(command, **kwargs)
        except subprocess.TimeoutExpired as error:
            completed["stdout"] = _bytes_or_empty(error.stdout)
            completed["stderr"] = _bytes_or_empty(error.stderr)
            completed["timed_out"] = True
            raise
        except OSError as error:
            completed["launch_error"] = str(error)
            raise
        completed["stdout"] = _bytes_or_empty(result.stdout)
        completed["stderr"] = _bytes_or_empty(result.stderr)
        completed["returncode"] = result.returncode
        completed["timed_out"] = False
        return result

    try:
        stdout = process_ledger_linux.run_child(executable, mode, root, queries, spawn=spawn)
    except process_ledger_linux.CheckError as error:
        return ProbeExecution(
            raw_output=completed.get("stdout", b""),
            returncode=completed.get("returncode"),
            stderr=completed.get("stderr", b""),
            execution_error=str(error),
            timed_out=bool(completed.get("timed_out", False)),
        )
    return ProbeExecution(
        raw_output=stdout,
        returncode=completed.get("returncode", 0),
        stderr=completed.get("stderr", b""),
        execution_error=None,
        timed_out=False,
    )


def split_probe_session_and_preserve(
    executable: Path,
    mode: str,
    root: Path,
    queries: tuple[str, ...],
    *,
    evidence_dir: Path,
    seed: int,
    name: str,
    statements: tuple[Any, ...],
    postgres_responses: tuple[bytes, ...],
) -> tuple[bytes, ...]:
    probe_execution = capture_probe_execution(executable, mode, root, queries)
    validation_error = probe_execution.execution_error
    probe_responses: tuple[bytes, ...] | None = None
    if validation_error is None:
        try:
            probe_responses = process_ledger_linux.split_at_ready(
                probe_execution.raw_output,
                len(queries),
                f"seed {seed} {name} Linux probe",
            )
        except process_ledger_linux.CheckError as error:
            validation_error = str(error)

    if validation_error is not None:
        path = _write_session_evidence(
            evidence_dir,
            seed=seed,
            name=name,
            mode=mode,
            statements=statements,
            postgres_responses=postgres_responses,
            probe_execution=probe_execution,
            probe_responses=None,
            validation_error=validation_error,
        )
        fail(
            f"seed {seed} {name}: {validation_error}; raw probe output and PostgreSQL replies "
            f"preserved at {path}"
        )

    if probe_responses is None:
        fail(f"seed {seed} {name}: response splitter returned no replies and no error")
    _write_session_evidence(
        evidence_dir,
        seed=seed,
        name=name,
        mode=mode,
        statements=statements,
        postgres_responses=postgres_responses,
        probe_execution=probe_execution,
        probe_responses=probe_responses,
    )
    return probe_responses


def _compare_session(
    *,
    seed: int,
    name: str,
    statements: tuple[Any, ...],
    postgres_responses: tuple[bytes, ...],
    probe_responses: tuple[bytes, ...],
    oid_state: dict[str, int | None],
) -> None:
    if len(statements) != len(postgres_responses) or len(statements) != len(probe_responses):
        fail(
            f"seed {seed} {name}: response count mismatch; statements={len(statements)}, "
            f"PostgreSQL={len(postgres_responses)}, Linux probe={len(probe_responses)}"
        )
    for index, (statement, postgres_raw, probe_raw) in enumerate(
        zip(statements, postgres_responses, probe_responses, strict=True), start=1
    ):
        context = f"seed {seed} {name} query {index} ({statement.label}: {statement.sql})"
        compare_query_responses(
            postgres_raw,
            probe_raw,
            table_select=statement.action in {"select", "select-idle"},
            oid_state=oid_state,
            context=context,
        )


def _replay_seed(
    executable: Path,
    socket_path: Path,
    user: str,
    private_root: Path,
    evidence_dir: Path,
    seed: int,
) -> dict[str, Any]:
    history_schedule = history.build_history(seed)
    database = f"blood_history_seed_{seed}"
    create_database(socket_path, user, database)
    root = private_root / f"probe-seed-{seed}"
    try:
        process_ledger_linux._create_empty_root(root)
        root = root.resolve(strict=True)
    except process_ledger_linux.CheckError as error:
        fail(f"seed {seed}: cannot create private probe root: {error}")

    oid_state: dict[str, int | None] = {"PostgreSQL": None, "Linux probe": None}
    total_queries = 0
    session_names: list[str] = []
    for session in history_schedule.sessions:
        queries = _statement_queries(session)
        postgres_responses = replay_pg_session(socket_path, user, database, queries)
        probe_responses = split_probe_session_and_preserve(
            executable,
            session.mode,
            root,
            queries,
            evidence_dir=evidence_dir,
            seed=seed,
            name=session.name,
            statements=session.statements,
            postgres_responses=postgres_responses,
        )
        _compare_session(
            seed=seed,
            name=session.name,
            statements=session.statements,
            postgres_responses=postgres_responses,
            probe_responses=probe_responses,
            oid_state=oid_state,
        )
        total_queries += len(queries)
        session_names.append(session.name)

    final_read_statement = tuple(
        history.Statement(f"final-read-{index}", query, "select-idle")
        for index, query in enumerate(FINAL_READ_QUERIES, start=1)
    )
    for pass_number in range(1, RECOVERY_PASSES + 1):
        session_name = f"final-read-{pass_number}"
        try:
            process_ledger_linux.seed_dirty_data(root)
        except process_ledger_linux.CheckError as error:
            fail(f"seed {seed} {session_name}: {error}")
        postgres_responses = replay_pg_session(socket_path, user, database, FINAL_READ_QUERIES)
        probe_responses = split_probe_session_and_preserve(
            executable,
            "reopen",
            root,
            FINAL_READ_QUERIES,
            evidence_dir=evidence_dir,
            seed=seed,
            name=session_name,
            statements=final_read_statement,
            postgres_responses=postgres_responses,
        )
        _compare_session(
            seed=seed,
            name=session_name,
            statements=final_read_statement,
            postgres_responses=postgres_responses,
            probe_responses=probe_responses,
            oid_state=oid_state,
        )
        total_queries += len(FINAL_READ_QUERIES)
        session_names.append(session_name)

    return {
        "seed": seed,
        "database": database,
        "probe_root": str(root),
        "session_count": len(session_names),
        "session_names": session_names,
        "query_count": total_queries,
        "final_read_passes": RECOVERY_PASSES,
        "relation_oid_postgres": oid_state["PostgreSQL"],
        "relation_oid_linux_probe": oid_state["Linux probe"],
    }


def _tool_environment(private_root: Path) -> dict[str, str]:
    return _pg_environment(private_root)


def run_live(executable: Path, pg_bin: Path, evidence_dir: Path, controls: tuple[int, int]) -> dict[str, Any]:
    tool_paths = {name: pg_bin / name for name in ("postgres", "initdb", "pg_ctl", "pg_config")}
    user = pwd.getpwuid(os.getuid()).pw_name
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-history-oracle-") as temporary:
        private_root = Path(temporary).resolve(strict=True)
        private_root.chmod(0o700)
        data_dir = private_root / "data"
        socket_dir = private_root / "socket"
        socket_dir.mkdir(mode=0o700)
        environment = _tool_environment(private_root)
        init_command = [
            str(tool_paths["initdb"]),
            "--pgdata",
            str(data_dir),
            "--username",
            user,
            "--auth-local=trust",
            "--auth-host=reject",
            "--encoding=UTF8",
            "--locale=C",
            "--no-instructions",
        ]
        oracle.run_tool(init_command, environment, timeout=60)
        options = " ".join(
            (
                "-c listen_addresses=",
                f"-c unix_socket_directories={socket_dir}",
                "-c unix_socket_permissions=0700",
                f"-c port={PG_PORT}",
                "-c timezone=UTC",
                "-c datestyle=ISO,MDY",
                "-c lc_messages=C",
                "-c max_connections=5",
                "-c fsync=on",
                "-c synchronous_commit=on",
            )
        )
        log_path = private_root / "postgres.log"
        started = False
        try:
            oracle.run_tool(
                [
                    str(tool_paths["pg_ctl"]),
                    "--pgdata",
                    str(data_dir),
                    "--log",
                    str(log_path),
                    "--options",
                    options,
                    "--wait",
                    "start",
                ],
                environment,
                timeout=60,
            )
            started = True
            socket_path = socket_dir / f".s.PGSQL.{PG_PORT}"
            seed_reports = [
                _replay_seed(executable, socket_path, user, private_root, evidence_dir, seed)
                for seed in SEEDS
            ]
        finally:
            if started:
                oracle.run_tool(
                    [str(tool_paths["pg_ctl"]), "--pgdata", str(data_dir), "--mode=fast", "--wait", "stop"],
                    environment,
                    timeout=60,
                )

    probe_digest = hashlib.sha256(executable.read_bytes()).hexdigest()
    return {
        "postgres_version": PG_VERSION,
        "postgres_version_num": PG_VERSION_NUM,
        "pg_bin": str(pg_bin),
        "probe": str(executable),
        "probe_sha256": probe_digest,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "seeds": seed_reports,
        "negative_controls": {"accepted_allowed_cases": controls[0], "rejected_drift_cases": controls[1]},
        "policy": {
            "relation_oid_fields": [0, 1],
            "relation_oid_minimum": MIN_USER_RELATION_OID,
            "relation_oid_canonical_value": CANONICAL_RELATION_OID,
            "postgres_source_fields_removed_from_reference_errors": ["file", "line", "routine"],
            "unordered_frame_kind": "DataRow",
            "row_comparison": "complete rows and complete DataRow frames as multisets with multiplicity",
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("probe", help="absolute path to the unmodified int4_probe.linux.main executable")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    evidence_dir: Path | None = None
    try:
        if not sys.platform.startswith("linux"):
            fail("tests/linux_history_oracle/check.py requires Linux")
        executable = validate_probe(args.probe)
        pg_bin = validate_pg_bin(os.environ.get("PG_BIN"))
        evidence_dir = create_evidence_directory()
        controls = run_negative_controls()
        report = run_live(executable, pg_bin, evidence_dir, controls)
        report["source_commit"] = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True, timeout=10
        ).strip()
        report["evidence_directory"] = str(evidence_dir)
        report["session_transcripts"] = sum(seed["session_count"] for seed in report["seeds"])
        report["query_replies"] = sum(seed["query_count"] for seed in report["seeds"])
        write_private_json(evidence_dir / "summary.json", report)
        for seed in report["seeds"]:
            print(
                f"seed {seed['seed']}: database={seed['database']} sessions={seed['session_count']} "
                f"queries={seed['query_count']} relation_oid_pg={seed['relation_oid_postgres']} "
                f"relation_oid_probe={seed['relation_oid_linux_probe']}"
            )
        print(
            "linux history PostgreSQL differential passed: "
            f"seeds={len(report['seeds'])} sessions={report['session_transcripts']} "
            f"query_replies={report['query_replies']} "
            f"controls={controls[0]} accepted/{controls[1]} drift cases rejected"
        )
        print(f"private raw evidence: {evidence_dir}")
        return 0
    except Exception as error:
        if evidence_dir is not None:
            failure = {
                "error_type": type(error).__name__,
                "error": str(error),
                "recorded_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "evidence_directory": str(evidence_dir),
            }
            try:
                write_private_json(evidence_dir / "failure.json", failure)
            except Exception as evidence_error:
                print(f"could not preserve failure summary: {evidence_error}", file=sys.stderr)
        location = f"; private evidence: {evidence_dir}" if evidence_dir is not None else ""
        print(f"linux history PostgreSQL differential failed: {error}{location}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
