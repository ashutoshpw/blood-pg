#!/usr/bin/env python3
"""Exercise bounded PostgreSQL 18.6 multi-session schedules over Unix sockets."""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.machinery
import importlib.util
import json
import os
import pwd
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any, BinaryIO

ROOT = Path(__file__).resolve().parents[2]
ORACLE_CHECK_PATH = ROOT / "tests" / "oracle" / "check"
EXPECTED_VERSION = "18.6"
EXPECTED_SERVER_VERSION_NUM = "180006"
PORT = 55433
QUERY_TIMEOUT_SECONDS = 20.0
OBSERVER_QUERY_TIMEOUT_SECONDS = 3.0
BLOCK_WAIT_TIMEOUT_SECONDS = 6.0
DISJOINT_QUERY_TIMEOUT_SECONDS = 5.0
SERVER_STATEMENT_TIMEOUT_MS = 15000
SESSION_STARTUP_TIMEOUT_SECONDS = 10.0
SERVER_STARTUP_TIMEOUT_SECONDS = 15.0
SERVER_STARTUP_RETRY_SECONDS = 0.05
SERVER_CONNECT_ATTEMPT_TIMEOUT_SECONDS = 0.5
SERVER_STOP_VERIFY_SECONDS = 0.25
SERVER_CLEANUP_TIMEOUT_SECONDS = 20.0
PG_CTL_STATUS_TIMEOUT_SECONDS = 1.5
MAX_MESSAGE_SIZE = 64 * 1024 * 1024
SCHEMA = "bloodpg_multisession"
TABLE = f"{SCHEMA}.items"


class HarnessError(Exception):
    """A deterministic oracle harness failure."""


class PostgresStartupError(HarnessError):
    """A structured ErrorResponse received during PostgreSQL startup."""

    def __init__(self, session: str, fields: dict[str, str]) -> None:
        self.fields = dict(fields)
        self.sqlstate = self.fields.get("sqlstate")
        super().__init__(f"{session}: PostgreSQL startup error: {self.fields}")


def fail(message: str) -> None:
    raise HarnessError(message)


def _load_module(name: str, path: Path) -> ModuleType:
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    if spec is None:
        fail(f"cannot load local oracle helper {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    loader.exec_module(module)
    return module


if str(ORACLE_CHECK_PATH.parent) not in sys.path:
    sys.path.insert(0, str(ORACLE_CHECK_PATH.parent))
oracle = _load_module("bloodpg_multisession_oracle_check", ORACLE_CHECK_PATH)


def _deadline(timeout: float, context: str) -> float:
    if timeout <= 0:
        fail(f"{context}: deadline must be positive")
    return time.monotonic() + timeout


def _receive_exact_until(
    connection: socket.socket,
    count: int,
    deadline: float,
    context: str,
) -> bytes:
    if count < 0:
        fail(f"{context}: negative receive length {count}")
    if time.monotonic() > deadline:
        fail(f"{context}: deadline expired while waiting for PostgreSQL")
    chunks = bytearray()
    while len(chunks) < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{context}: deadline expired while waiting for PostgreSQL")
        connection.settimeout(remaining)
        try:
            part = connection.recv(count - len(chunks))
        except socket.timeout as error:
            raise HarnessError(f"{context}: deadline expired while waiting for PostgreSQL") from error
        except OSError as error:
            raise HarnessError(f"{context}: PostgreSQL socket read failed: {error}") from error
        if time.monotonic() > deadline:
            fail(f"{context}: deadline expired while receiving PostgreSQL bytes")
        if not part:
            fail(f"{context}: PostgreSQL closed the local socket before a complete protocol message")
        chunks.extend(part)
    return bytes(chunks)


def _receive_message(connection: socket.socket, deadline: float, context: str) -> tuple[bytes, bytes, bytes]:
    kind = _receive_exact_until(connection, 1, deadline, context)
    size_bytes = _receive_exact_until(connection, 4, deadline, context)
    size = struct.unpack("!I", size_bytes)[0]
    if size < 4 or size > MAX_MESSAGE_SIZE:
        fail(f"{context}: invalid PostgreSQL message length {size}")
    payload = _receive_exact_until(connection, size - 4, deadline, context)
    frame = kind + size_bytes + payload
    return kind, payload, frame


class Trace:
    """Append-only private event log. Startup frames are deliberately omitted."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.handle = path.open("x", encoding="utf-8")
        os.chmod(path, 0o600)
        self.lock = threading.Lock()
        self.sequence = 0

    def record(
        self,
        kind: str,
        *,
        session: str | None = None,
        pid: int | None = None,
        sql: str | None = None,
        response: dict[str, Any] | None = None,
        details: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> None:
        with self.lock:
            self.sequence += 1
            item: dict[str, Any] = {
                "sequence": self.sequence,
                "monotonic_ns": time.monotonic_ns(),
                "event": kind,
            }
            if session is not None:
                item["session"] = session
            if pid is not None:
                item["pid"] = pid
            if sql is not None:
                item["sql"] = sql
            if response is not None:
                item["response"] = response
            if details is not None:
                item["details"] = details
            if error is not None:
                item["error"] = error
            self.handle.write(json.dumps(item, ensure_ascii=False, sort_keys=True) + "\n")
            self.handle.flush()

    def close(self) -> None:
        self.handle.close()


class Session:
    """Small deadline-aware simple-Query connection with raw backend capture."""

    def __init__(
        self,
        socket_path: Path,
        user: str,
        name: str,
        trace: Trace,
        *,
        startup_timeout: float = SESSION_STARTUP_TIMEOUT_SECONDS,
    ) -> None:
        self.name = name
        self.trace = trace
        startup_deadline = _deadline(startup_timeout, f"{name} startup")
        self.connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.backend_pid: int | None = None
        self.ready_status = "?"
        self.closed = False
        self.active_worker: QueryWorker | None = None
        try:
            self.connection.settimeout(max(0.0, startup_deadline - time.monotonic()))
            self.connection.connect(str(socket_path))
            parameters = {
                "user": user,
                "database": "postgres",
                "client_encoding": "UTF8",
                "options": (
                    "-c TimeZone=UTC -c DateStyle=ISO,MDY "
                    f"-c statement_timeout={SERVER_STATEMENT_TIMEOUT_MS}"
                ),
                "application_name": f"bloodpg-m4-{name}",
            }
            body = struct.pack("!I", 196608) + b"".join(
                key.encode("utf-8") + b"\0" + value.encode("utf-8") + b"\0"
                for key, value in parameters.items()
            ) + b"\0"
            remaining = startup_deadline - time.monotonic()
            if remaining <= 0:
                fail(f"{name} startup: deadline expired before sending StartupMessage")
            self.connection.settimeout(remaining)
            self.connection.sendall(struct.pack("!I", len(body) + 4) + body)
            if time.monotonic() > startup_deadline:
                fail(f"{name} startup: deadline expired while sending StartupMessage")
            self._read_startup(startup_deadline)
        except BaseException:
            self.connection.close()
            self.closed = True
            raise

    def _read_startup(self, deadline: float) -> None:
        while True:
            kind, payload, _frame = _receive_message(self.connection, deadline, f"{self.name} startup")
            if kind == b"R":
                if len(payload) != 4 or struct.unpack("!I", payload)[0] != 0:
                    fail(f"{self.name}: unexpected authentication method on private trust socket")
            elif kind == b"S":
                continue
            elif kind == b"K":
                # BackendKeyData contains cancellation secrets. Never retain it.
                continue
            elif kind == b"N":
                continue
            elif kind == b"E":
                raise PostgresStartupError(self.name, oracle.parse_error(payload))
            elif kind == b"Z":
                status = oracle.parse_ready_status(payload, f"{self.name} startup")
                if status != "I":
                    fail(f"{self.name}: startup ReadyForQuery was {status!r}, expected 'I'")
                self.ready_status = status
                return
            else:
                fail(f"{self.name}: unexpected startup message {kind!r}")

    def query(
        self,
        sql: str,
        *,
        timeout: float = QUERY_TIMEOUT_SECONDS,
        sent: threading.Event | None = None,
    ) -> dict[str, Any]:
        if self.closed:
            fail(f"{self.name}: query attempted on a closed connection")
        if "\0" in sql:
            fail(f"{self.name}: SQL contains a NUL byte")
        encoded = sql.encode("utf-8")
        frame = b"Q" + struct.pack("!I", len(encoded) + 5) + encoded + b"\0"
        deadline = _deadline(timeout, f"{self.name} query")
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail(f"{self.name} query: deadline expired before sending Query")
            self.connection.settimeout(remaining)
            self.connection.sendall(frame)
            if time.monotonic() > deadline:
                fail(f"{self.name} query: deadline expired while sending Query")
            self.trace.record("query_sent", session=self.name, pid=self.backend_pid, sql=sql)
            if sent is not None:
                sent.set()
            messages = []
            while True:
                kind, payload, raw = _receive_message(
                    self.connection,
                    deadline,
                    f"{self.name} query {sql!r}",
                )
                messages.append((kind, payload, raw))
                if kind == b"Z":
                    break
            try:
                result = oracle.parse_simple_query_response(messages)
            except oracle.OracleError as error:
                raise HarnessError(f"{self.name}: malformed PostgreSQL response: {error}") from error
            self.ready_status = result["protocol"]["ready_status"]
            self.trace.record(
                "query_result",
                session=self.name,
                pid=self.backend_pid,
                sql=sql,
                response=result,
            )
            return result
        except BaseException as error:
            if sent is not None and not sent.is_set():
                sent.set()
            self.trace.record(
                "query_exception",
                session=self.name,
                pid=self.backend_pid,
                sql=sql,
                error=f"{type(error).__name__}: {error}",
            )
            if isinstance(error, HarnessError):
                raise
            if isinstance(error, (OSError, oracle.OracleError)):
                raise HarnessError(f"{self.name}: query failed: {error}") from error
            raise

    def identify(self) -> int:
        result = self.query("SELECT pg_backend_pid()")
        if len(result["rows"]) != 1 or len(result["rows"][0]) != 1:
            fail(f"{self.name}: pg_backend_pid() returned malformed rows: {result['rows']!r}")
        require_select(result, "identify backend", result["rows"], "I", ["pg_backend_pid"])
        try:
            pid = int(result["rows"][0][0])
        except (TypeError, ValueError) as error:
            raise HarnessError(f"{self.name}: invalid backend PID: {result['rows']!r}") from error
        if pid <= 0:
            fail(f"{self.name}: backend PID must be positive, got {pid}")
        self.backend_pid = pid
        self.trace.record("backend_identity", session=self.name, pid=pid)
        return pid

    def close(self) -> None:
        if self.closed:
            return
        try:
            self.connection.sendall(b"X\0\0\0\4")
        except OSError:
            pass
        finally:
            self.connection.close()
            self.closed = True


class QueryWorker:
    """Run one query on an independent session and expose explicit barriers."""

    def __init__(self, session: Session, sql: str, timeout: float = QUERY_TIMEOUT_SECONDS) -> None:
        self.session = session
        self.sql = sql
        self.timeout = timeout
        self.sent = threading.Event()
        self.done = threading.Event()
        self.result: dict[str, Any] | None = None
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, name=f"pg-query-{session.name}", daemon=True)

    def _run(self) -> None:
        try:
            self.result = self.session.query(self.sql, timeout=self.timeout, sent=self.sent)
        except BaseException as error:
            self.error = error
        finally:
            self.session.active_worker = None
            self.done.set()

    def start(self) -> None:
        if self.session.active_worker is not None:
            fail(f"{self.session.name}: an asynchronous query is already active")
        self.session.active_worker = self
        self.thread.start()
        if not self.sent.wait(timeout=2.0):
            fail(f"{self.session.name}: query-send barrier timed out")

    def wait(self, timeout: float) -> dict[str, Any]:
        self.thread.join(timeout)
        if self.thread.is_alive():
            fail(f"{self.session.name}: query did not finish within {timeout:.3f}s")
        if self.error is not None:
            if isinstance(self.error, HarnessError):
                raise self.error
            raise HarnessError(f"{self.session.name}: background query failed: {self.error}") from self.error
        if self.result is None:
            fail(f"{self.session.name}: background query finished without a response")
        return self.result


def require_command(
    result: dict[str, Any],
    context: str,
    tag: str,
    status: str,
) -> None:
    if result.get("error") is not None:
        fail(f"{context}: unexpected PostgreSQL error: {result['error']!r}")
    if result.get("command") != tag:
        fail(f"{context}: command tag {result.get('command')!r}, expected {tag!r}")
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != status:
        fail(
            f"{context}: ReadyForQuery status {protocol.get('ready_status')!r}, expected {status!r}"
        )
    expected_kinds = ["C", "Z"]
    if protocol.get("message_kinds") != expected_kinds:
        fail(f"{context}: backend message order {protocol.get('message_kinds')!r}, expected {expected_kinds!r}")
    if result.get("notices"):
        fail(f"{context}: unexpected notice: {result['notices']!r}")


def require_select(
    result: dict[str, Any],
    context: str,
    rows: list[list[str | None]],
    status: str,
    field_names: list[str] | None = None,
) -> None:
    if result.get("error") is not None:
        fail(f"{context}: unexpected PostgreSQL error: {result['error']!r}")
    if result.get("command") != f"SELECT {len(rows)}":
        fail(f"{context}: command tag {result.get('command')!r}, expected {f'SELECT {len(rows)}'!r}")
    if result.get("rows") != rows:
        fail(f"{context}: rows {result.get('rows')!r}, expected {rows!r}")
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != status:
        fail(
            f"{context}: ReadyForQuery status {protocol.get('ready_status')!r}, expected {status!r}"
        )
    if protocol.get("message_kinds") != ["T", *(["D"] * len(rows)), "C", "Z"]:
        fail(f"{context}: backend message order is invalid: {protocol.get('message_kinds')!r}")
    if field_names is not None:
        actual_names = [field.get("name") for field in result.get("descriptor", [])]
        if actual_names != field_names:
            fail(f"{context}: descriptor names {actual_names!r}, expected {field_names!r}")
    if result.get("notices"):
        fail(f"{context}: unexpected notice: {result['notices']!r}")


def require_show(
    result: dict[str, Any],
    context: str,
    rows: list[list[str | None]],
    field_name: str,
) -> None:
    if result.get("error") is not None:
        fail(f"{context}: unexpected PostgreSQL error: {result['error']!r}")
    if result.get("command") != "SHOW":
        fail(f"{context}: command tag {result.get('command')!r}, expected 'SHOW'")
    if result.get("rows") != rows:
        fail(f"{context}: rows {result.get('rows')!r}, expected {rows!r}")
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != "I":
        fail(f"{context}: ReadyForQuery status {protocol.get('ready_status')!r}, expected 'I'")
    if protocol.get("message_kinds") != ["T", *(["D"] * len(rows)), "C", "Z"]:
        fail(f"{context}: backend message order is invalid: {protocol.get('message_kinds')!r}")
    names = [field.get("name") for field in result.get("descriptor", [])]
    if names != [field_name]:
        fail(f"{context}: descriptor names {names!r}, expected {[field_name]!r}")


def require_error(result: dict[str, Any], context: str, sqlstate: str, status: str) -> None:
    if result.get("command") is not None:
        fail(f"{context}: error response also carried command tag {result['command']!r}")
    error = result.get("error")
    if not isinstance(error, dict) or error.get("sqlstate") != sqlstate:
        fail(
            f"{context}: SQLSTATE {error.get('sqlstate') if isinstance(error, dict) else None!r}, "
            f"expected {sqlstate!r}"
        )
    if error.get("severity") != "ERROR":
        fail(f"{context}: error severity {error.get('severity')!r}, expected 'ERROR'")
    if sqlstate == "40001" and error.get("message") != "could not serialize access due to concurrent update":
        fail(f"{context}: unexpected serialization message {error.get('message')!r}")
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != status:
        fail(f"{context}: ReadyForQuery status {protocol.get('ready_status')!r}, expected {status!r}")
    if protocol.get("message_kinds") != ["E", "Z"]:
        fail(f"{context}: backend message order {protocol.get('message_kinds')!r}, expected ['E', 'Z']")


def parse_blocker_ids(value: str) -> set[int]:
    if not isinstance(value, str) or not value.startswith("{") or not value.endswith("}"):
        fail(f"pg_blocking_pids() text is malformed: {value!r}")
    contents = value[1:-1]
    if not contents:
        return set()
    blockers: set[int] = set()
    for item in contents.split(","):
        try:
            pid = int(item)
        except ValueError as error:
            raise HarnessError(f"pg_blocking_pids() contains invalid PID {item!r}") from error
        if pid <= 0:
            fail(f"pg_blocking_pids() contains non-positive PID {pid}")
        if pid in blockers:
            fail(f"pg_blocking_pids() repeated PID {pid}")
        blockers.add(pid)
    return blockers


def validate_blocked_activity(
    row: list[str | None],
    *,
    holder_pid: int,
    waiter_pid: int,
    expected_sql: str,
) -> set[int]:
    if len(row) != 6:
        fail(f"lock observation returned {len(row)} columns, expected 6: {row!r}")
    pid_text, state, wait_type, wait_event, query, blockers_text = row
    if pid_text != str(waiter_pid):
        fail(f"lock observation PID {pid_text!r}, expected waiter PID {waiter_pid}")
    if holder_pid <= 0 or waiter_pid <= 0 or holder_pid == waiter_pid:
        fail(f"invalid or aliased holder/waiter PIDs: holder={holder_pid} waiter={waiter_pid}")
    if state != "active":
        fail(f"waiter state {state!r}, expected 'active'")
    if wait_type != "Lock" or not wait_event:
        fail(f"waiter wait event was ({wait_type!r}, {wait_event!r}), expected a Lock wait")
    if query != expected_sql:
        fail(f"waiter active SQL {query!r}, expected {expected_sql!r}")
    blockers = parse_blocker_ids(blockers_text or "")
    expected = {holder_pid}
    if blockers != expected:
        fail(f"direct blocker set {sorted(blockers)!r}, expected exactly {sorted(expected)!r}")
    return blockers


def observe_blocked_update(
    observer: Session,
    worker: QueryWorker,
    *,
    holder_pid: int,
    waiter_pid: int,
    expected_sql: str,
    timeout: float = BLOCK_WAIT_TIMEOUT_SECONDS,
) -> list[str | None]:
    deadline = _deadline(timeout, "blocked UPDATE observation")
    activity_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {waiter_pid}"
    )
    while True:
        if worker.done.is_set():
            result = worker.wait(0.1)
            fail(f"waiter completed before PostgreSQL reported a lock wait: {result!r}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"waiter PID {waiter_pid} never reached the expected Lock wait")
        result = observer.query(activity_sql, timeout=min(OBSERVER_QUERY_TIMEOUT_SECONDS, remaining))
        require_select(result, "observe pg_stat_activity", result.get("rows", []), "I")
        if not result["rows"]:
            fail(f"observer could not find waiter PID {waiter_pid}")
        row = result["rows"][0]
        if row[1] == "active" and row[2] == "Lock":
            blockers = validate_blocked_activity(
                row,
                holder_pid=holder_pid,
                waiter_pid=waiter_pid,
                expected_sql=expected_sql,
            )
            if worker.done.is_set():
                fail("waiter returned a response before the blocker release")
            observer.trace.record(
                "blocker_verified",
                session=observer.name,
                pid=observer.backend_pid,
                sql=activity_sql,
                details={
                    "holder_pid": holder_pid,
                    "waiter_pid": waiter_pid,
                    "blockers": sorted(blockers),
                    "wait_event": row[3],
                    "query": row[4],
                },
            )
            return row
        time.sleep(min(0.02, max(0.0, deadline - time.monotonic())))


def verify_rows(observer: Session, expected: list[list[str]], context: str) -> None:
    sql = f"SELECT id, value FROM {TABLE} ORDER BY id"
    result = observer.query(sql)
    require_select(result, context, expected, "I", ["id", "value"])


def verify_holder_open(observer: Session, holder_pid: int, context: str) -> None:
    sql = (
        "SELECT pid::text, state, (xact_start IS NOT NULL)::text "
        f"FROM pg_stat_activity WHERE pid = {holder_pid}"
    )
    result = observer.query(sql)
    require_select(result, context, [[str(holder_pid), "idle in transaction", "true"]], "I")


def reset_rows(observer: Session) -> None:
    require_command(observer.query(f"UPDATE {TABLE} SET value = 10 WHERE id = 1"), "reset row 1", "UPDATE 1", "I")
    require_command(observer.query(f"UPDATE {TABLE} SET value = 200 WHERE id = 2"), "reset row 2", "UPDATE 1", "I")


def check_session_identities(observer: Session, session_a: Session, session_b: Session) -> None:
    pids = [observer.backend_pid, session_a.backend_pid, session_b.backend_pid]
    if any(pid is None or pid <= 0 for pid in pids):
        fail(f"session PID identity is incomplete: {pids!r}")
    if len(set(pids)) != 3:
        fail(f"observer and sessions do not have three independent backend PIDs: {pids!r}")
    expected = {
        observer.backend_pid: "bloodpg-m4-O",
        session_a.backend_pid: "bloodpg-m4-A",
        session_b.backend_pid: "bloodpg-m4-B",
    }
    query = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({observer.backend_pid}, {session_a.backend_pid}, {session_b.backend_pid}) ORDER BY pid"
    )
    result = observer.query(query)
    rows = result.get("rows", [])
    if result.get("error") is not None or len(rows) != 3:
        fail(f"could not verify all three session identities: {result!r}")
    found = {int(row[0]): row[1] for row in rows}
    if found != expected:
        fail(f"pg_stat_activity session identities differ: {found!r}, expected {expected!r}")


def run_disjoint_row_control(observer: Session, session_a: Session, session_b: Session) -> None:
    reset_rows(observer)
    require_command(session_a.query("BEGIN ISOLATION LEVEL READ COMMITTED"), "disjoint A begin", "BEGIN", "T")
    require_command(session_a.query(f"UPDATE {TABLE} SET value = 11 WHERE id = 1"), "disjoint A lock row 1", "UPDATE 1", "T")
    require_command(session_b.query("BEGIN ISOLATION LEVEL READ COMMITTED"), "disjoint B begin", "BEGIN", "T")
    sql = f"UPDATE {TABLE} SET value = 201 WHERE id = 2"
    worker = QueryWorker(session_b, sql, DISJOINT_QUERY_TIMEOUT_SECONDS)
    try:
        worker.start()
        result = worker.wait(DISJOINT_QUERY_TIMEOUT_SECONDS)
        require_command(result, "disjoint B update while A holds row 1", "UPDATE 1", "T")
        if session_a.ready_status != "T":
            fail(f"A left its transaction before disjoint B completed: {session_a.ready_status!r}")
        require_command(session_b.query("COMMIT"), "disjoint B commit while A holds row 1", "COMMIT", "I")
        verify_holder_open(observer, session_a.backend_pid or 0, "A remains idle in transaction after B commit")
        verify_rows(observer, [["1", "10"], ["2", "201"]], "disjoint committed rows while A remains open")
        if session_a.ready_status != "T":
            fail("A holder transaction ended before its explicit rollback")
    finally:
        if session_a.ready_status != "I":
            try:
                require_command(session_a.query("ROLLBACK"), "disjoint A cleanup rollback", "ROLLBACK", "I")
            except BaseException as error:
                observer.trace.record("cleanup_error", session=session_a.name, error=f"{type(error).__name__}: {error}")
        if worker.thread.is_alive():
            worker.thread.join(QUERY_TIMEOUT_SECONDS + 1.0)
    verify_rows(observer, [["1", "10"], ["2", "201"]], "disjoint final rows")


def run_read_committed_recheck(
    observer: Session,
    session_a: Session,
    session_b: Session,
    *,
    release: str,
) -> None:
    reset_rows(observer)
    require_command(session_a.query("BEGIN ISOLATION LEVEL READ COMMITTED"), f"RC {release} A begin", "BEGIN", "T")
    require_command(session_a.query(f"UPDATE {TABLE} SET value = 11 WHERE id = 1"), f"RC {release} A update", "UPDATE 1", "T")
    require_command(session_b.query("BEGIN ISOLATION LEVEL READ COMMITTED"), f"RC {release} B begin", "BEGIN", "T")
    sql = f"UPDATE {TABLE} SET value = 20 WHERE id = 1 AND value = 10"
    worker = QueryWorker(session_b, sql)
    try:
        worker.start()
        observe_blocked_update(
            observer,
            worker,
            holder_pid=session_a.backend_pid or 0,
            waiter_pid=session_b.backend_pid or 0,
            expected_sql=sql,
        )
        if release == "commit":
            require_command(session_a.query("COMMIT"), "RC commit holder release", "COMMIT", "I")
            expected_tag = "UPDATE 0"
            expected_rows = [["1", "11"], ["2", "200"]]
        elif release == "rollback":
            require_command(session_a.query("ROLLBACK"), "RC rollback holder release", "ROLLBACK", "I")
            expected_tag = "UPDATE 1"
            expected_rows = [["1", "20"], ["2", "200"]]
        else:
            fail(f"unknown holder release mode {release!r}")
        update_result = worker.wait(QUERY_TIMEOUT_SECONDS)
        require_command(update_result, f"RC waiter after holder {release}", expected_tag, "T")
        require_command(session_b.query("COMMIT"), f"RC waiter commit after holder {release}", "COMMIT", "I")
        verify_rows(observer, expected_rows, f"RC {release} final rows")
    finally:
        if session_a.ready_status != "I":
            try:
                require_command(session_a.query("ROLLBACK"), f"RC {release} A cleanup rollback", "ROLLBACK", "I")
            except BaseException as error:
                observer.trace.record("cleanup_error", session=session_a.name, error=f"{type(error).__name__}: {error}")
        if worker.thread.is_alive():
            worker.thread.join(QUERY_TIMEOUT_SECONDS + 1.0)
        if session_b.ready_status != "I" and not worker.thread.is_alive():
            try:
                require_command(session_b.query("ROLLBACK"), f"RC {release} B cleanup rollback", "ROLLBACK", "I")
            except BaseException as error:
                observer.trace.record("cleanup_error", session=session_b.name, error=f"{type(error).__name__}: {error}")


def run_non_dirty_reads(observer: Session, session_a: Session, session_b: Session) -> None:
    for isolation, staged_value in (("READ UNCOMMITTED", 77), ("READ COMMITTED", 88)):
        reset_rows(observer)
        require_command(session_a.query("BEGIN ISOLATION LEVEL READ COMMITTED"), f"{isolation} A begin", "BEGIN", "T")
        require_command(
            session_a.query(f"UPDATE {TABLE} SET value = {staged_value} WHERE id = 1"),
            f"{isolation} A staged update",
            "UPDATE 1",
            "T",
        )
        require_command(session_b.query(f"BEGIN ISOLATION LEVEL {isolation}"), f"{isolation} B begin", "BEGIN", "T")
        first = session_b.query(f"SELECT value FROM {TABLE} WHERE id = 1")
        require_select(first, f"{isolation} B pre-commit read", [["10"]], "T", ["value"])
        require_command(session_a.query("COMMIT"), f"{isolation} A commit", "COMMIT", "I")
        second = session_b.query(f"SELECT value FROM {TABLE} WHERE id = 1")
        require_select(second, f"{isolation} B post-commit read", [[str(staged_value)]], "T", ["value"])
        require_command(session_b.query("COMMIT"), f"{isolation} B commit", "COMMIT", "I")
        verify_rows(observer, [["1", str(staged_value)], ["2", "200"]], f"{isolation} final rows")


def run_repeatable_read_conflict(observer: Session, session_a: Session, session_b: Session) -> None:
    reset_rows(observer)
    require_command(session_a.query("BEGIN ISOLATION LEVEL REPEATABLE READ"), "RR A begin", "BEGIN", "T")
    first = session_a.query(f"SELECT value FROM {TABLE} WHERE id = 1")
    require_select(first, "RR A initial snapshot", [["10"]], "T", ["value"])
    require_command(session_b.query("BEGIN ISOLATION LEVEL READ COMMITTED"), "RR B begin", "BEGIN", "T")
    require_command(
        session_b.query(f"UPDATE {TABLE} SET value = 11 WHERE id = 1"),
        "RR B concurrent update",
        "UPDATE 1",
        "T",
    )
    require_command(session_b.query("COMMIT"), "RR B commit", "COMMIT", "I")
    second = session_a.query(f"SELECT value FROM {TABLE} WHERE id = 1")
    require_select(second, "RR A retained snapshot", [["10"]], "T", ["value"])
    conflict = session_a.query(f"UPDATE {TABLE} SET value = 12 WHERE id = 1")
    require_error(conflict, "RR concurrent update conflict", "40001", "E")
    require_command(session_a.query("ROLLBACK"), "RR A recover transaction", "ROLLBACK", "I")
    verify_rows(observer, [["1", "11"], ["2", "200"]], "RR final rows after serialization failure")


def write_json(path: Path, value: dict[str, Any]) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)


def run_tool(command: list[str], environment: dict[str, str], timeout: int) -> str:
    try:
        return oracle.run_tool(command, environment, timeout=timeout)
    except oracle.OracleError as error:
        raise HarnessError(str(error)) from error


def pg_ctl_server_running(pg_ctl: Path, data_dir: Path, environment: dict[str, str]) -> bool:
    command = [str(pg_ctl), "--pgdata", str(data_dir), "status"]
    try:
        result = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=environment,
            timeout=PG_CTL_STATUS_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise HarnessError(f"could not inspect owned PostgreSQL cluster status: {error}") from error
    if result.returncode == 0:
        return True
    if result.returncode == 3:
        return False
    output = (result.stdout + result.stderr).strip()
    fail(f"pg_ctl status returned {result.returncode} for owned cluster: {output}")


def start_postgres(
    postgres: Path,
    data_dir: Path,
    options: list[str],
    log_path: Path,
    environment: dict[str, str],
) -> tuple[subprocess.Popen[bytes], BinaryIO]:
    command = [str(postgres), "-D", str(data_dir), *options]
    log: BinaryIO | None = None
    try:
        log = log_path.open("wb")
        os.chmod(log_path, 0o600)
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=environment,
            close_fds=True,
            start_new_session=True,
        )
    except OSError as error:
        if log is not None:
            log.close()
        raise HarnessError(f"could not launch private PostgreSQL process: {error}") from error
    assert log is not None
    return process, log


def wait_for_postgres_ready(
    socket_path: Path,
    user: str,
    trace: Trace,
    process: subprocess.Popen[bytes],
    log_path: Path,
) -> Session:
    deadline = _deadline(SERVER_STARTUP_TIMEOUT_SECONDS, "private PostgreSQL readiness")
    last_error = "no local socket connection was attempted"
    while True:
        return_code = process.poll()
        if return_code is not None:
            fail(
                "private PostgreSQL exited before readiness "
                f"(status {return_code}); see {log_path}"
            )

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(
                f"private PostgreSQL did not become ready within {SERVER_STARTUP_TIMEOUT_SECONDS:.1f}s; "
                f"last local connection error: {last_error}; see {log_path}"
            )

        try:
            return Session(
                socket_path,
                user,
                "O",
                trace,
                startup_timeout=min(remaining, SERVER_CONNECT_ATTEMPT_TIMEOUT_SECONDS),
            )
        except OSError as error:
            last_error = f"{type(error).__name__}: {error}"
        except PostgresStartupError as error:
            if error.sqlstate != "57P03":
                raise
            last_error = str(error)
        except HarnessError as error:
            message = str(error)
            transient = (
                "deadline expired" in message
                or "closed the local socket before a complete protocol message" in message
                or "PostgreSQL socket read failed" in message
            )
            if not transient:
                raise
            last_error = message

        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(SERVER_STARTUP_RETRY_SECONDS, remaining))


def stop_owned_postgres(
    process: subprocess.Popen[bytes],
    data_dir: Path,
    trace: Trace,
) -> None:
    """Signal, reap, and verify the exact foreground PostgreSQL process."""
    deadline = _deadline(SERVER_CLEANUP_TIMEOUT_SECONDS, "private PostgreSQL cleanup")
    cleanup_diagnostics: list[str] = []

    def signal_process(number: int, label: str) -> None:
        if process.poll() is not None:
            return
        try:
            process.send_signal(number)
            trace.record(
                "server_stop_requested",
                details={"signal": label, "process_pid": process.pid},
            )
        except ProcessLookupError:
            if process.poll() is None:
                cleanup_diagnostics.append(f"could not send {label} to process {process.pid}: process disappeared")
        except BaseException as error:
            cleanup_diagnostics.append(
                f"could not send {label} to process {process.pid}: {type(error).__name__}: {error}"
            )

    def wait_for_exit(seconds: float) -> bool:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return process.poll() is not None
        try:
            process.wait(timeout=min(seconds, remaining))
            return True
        except subprocess.TimeoutExpired:
            return False
        except BaseException as error:
            cleanup_diagnostics.append(f"could not reap process {process.pid}: {type(error).__name__}: {error}")
            return process.poll() is not None

    if process.poll() is None:
        signal_process(signal.SIGINT, "SIGINT")
        wait_for_exit(5.0)
    if process.poll() is None:
        signal_process(signal.SIGQUIT, "SIGQUIT")
        wait_for_exit(5.0)
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
            trace.record("server_stop_requested", details={"signal": "SIGKILL", "process_pid": process.pid})
        except ProcessLookupError:
            pass
        except BaseException as error:
            cleanup_diagnostics.append(
                f"could not send SIGKILL to owned process group {process.pid}: "
                f"{type(error).__name__}: {error}"
            )
            try:
                process.kill()
            except ProcessLookupError:
                pass
            except BaseException as kill_error:
                cleanup_diagnostics.append(
                    f"could not kill owned process {process.pid}: "
                    f"{type(kill_error).__name__}: {kill_error}"
                )
        wait_for_exit(5.0)

    return_code = process.poll()
    if return_code is None:
        cleanup_diagnostics.append(f"owned PostgreSQL process {process.pid} is still running")

    pid_file = data_dir / "postmaster.pid"
    pid_file_deadline = min(deadline, time.monotonic() + SERVER_STOP_VERIFY_SECONDS)
    while return_code is not None and pid_file.exists() and time.monotonic() < pid_file_deadline:
        time.sleep(min(SERVER_STARTUP_RETRY_SECONDS, max(0.0, pid_file_deadline - time.monotonic())))
    pid_file_exists = pid_file.exists()
    if pid_file_exists:
        cleanup_diagnostics.append("postmaster.pid remains after the owned process exited")

    if not cleanup_diagnostics:
        trace.record(
            "server_stopped_verified",
            details={
                "process_pid": process.pid,
                "process_returncode": return_code,
                "postmaster_pid_file_absent": not pid_file_exists,
            },
        )
        return

    tail = "; ".join(cleanup_diagnostics[-5:])
    fail(f"could not verify private PostgreSQL shutdown: {tail}")


def validate_pg_bin(pg_bin: Path, environment: dict[str, str]) -> dict[str, Path]:
    names = ("postgres", "initdb", "pg_ctl", "pg_config")
    paths = {name: pg_bin / name for name in names}
    for name, path in paths.items():
        if not path.is_file() or not os.access(path, os.X_OK):
            fail(f"required PostgreSQL executable is missing or not executable: {path}")
        output = run_tool([str(path), "--version"], environment, timeout=10)
        try:
            oracle.require_version_output(name, output)
        except oracle.OracleError as error:
            raise HarnessError(str(error)) from error
    return paths


def clean_environment() -> dict[str, str]:
    return oracle.clean_environment()


def run_live(pg_bin: Path, evidence_dir: Path) -> dict[str, Any]:
    environment = clean_environment()
    tools = validate_pg_bin(pg_bin, environment)
    user = pwd.getpwuid(os.getuid()).pw_name
    data_dir = evidence_dir / "data"
    socket_dir = evidence_dir / "socket"
    socket_dir.mkdir(mode=0o700)
    init_command = [
        str(tools["initdb"]),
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
    run_tool(init_command, environment, timeout=60)
    options = [
        "-c",
        "listen_addresses=",
        "-c",
        f"unix_socket_directories={socket_dir}",
        "-c",
        "unix_socket_permissions=0700",
        "-c",
        f"port={PORT}",
        "-c",
        "timezone=UTC",
        "-c",
        "datestyle=ISO,MDY",
        "-c",
        "lc_messages=C",
        "-c",
        "max_connections=5",
        "-c",
        "fsync=on",
        "-c",
        "synchronous_commit=on",
    ]
    log_path = evidence_dir / "postgres.log"
    server_launch_attempted = False
    server_process: subprocess.Popen[bytes] | None = None
    server_log_handle: BinaryIO | None = None
    trace = Trace(evidence_dir / "trace.jsonl")
    observer: Session | None = None
    session_a: Session | None = None
    session_b: Session | None = None
    report: dict[str, Any] | None = None
    try:
        server_launch_attempted = True
        server_process, server_log_handle = start_postgres(
            tools["postgres"], data_dir, options, log_path, environment
        )
        trace.record("server_process_spawned", details={"process_pid": server_process.pid})
        socket_path = socket_dir / f".s.PGSQL.{PORT}"
        observer = wait_for_postgres_ready(socket_path, user, trace, server_process, log_path)
        trace.record("server_ready", pid=observer.backend_pid, details={"process_pid": server_process.pid})
        session_a = Session(socket_path, user, "A", trace)
        session_b = Session(socket_path, user, "B", trace)
        for session in (observer, session_a, session_b):
            session.identify()
        check_session_identities(observer, session_a, session_b)
        server_version = observer.query("SHOW server_version")
        require_show(server_version, "server version", [[EXPECTED_VERSION]], "server_version")
        version_num = observer.query("SHOW server_version_num")
        require_show(version_num, "server version number", [[EXPECTED_SERVER_VERSION_NUM]], "server_version_num")
        require_command(observer.query(f"CREATE SCHEMA {SCHEMA}"), "create isolated schema", "CREATE SCHEMA", "I")
        require_command(
            observer.query(f"CREATE TABLE {TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)"),
            "create isolated table",
            "CREATE TABLE",
            "I",
        )
        require_command(
            observer.query(f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 200)"),
            "seed isolated rows",
            "INSERT 0 2",
            "I",
        )
        verify_rows(observer, [["1", "10"], ["2", "200"]], "initial rows")

        run_disjoint_row_control(observer, session_a, session_b)
        run_read_committed_recheck(observer, session_a, session_b, release="commit")
        run_read_committed_recheck(observer, session_a, session_b, release="rollback")
        run_non_dirty_reads(observer, session_a, session_b)
        run_repeatable_read_conflict(observer, session_a, session_b)
        report = {
            "postgres_version": EXPECTED_VERSION,
            "server_version_num": EXPECTED_SERVER_VERSION_NUM,
            "sessions": {
                "observer_pid": observer.backend_pid,
                "holder_pid": session_a.backend_pid,
                "waiter_pid": session_b.backend_pid,
            },
            "schedule_count": 5,
            "read_uncommitted_and_read_committed_no_dirty_reads": True,
            "actual_blocked_update_proof": "pg_blocking_pids exact set, active query text, Lock wait event",
            "repeatable_read_conflict_sqlstate": "40001",
            "tcp_listener": False,
            "trace": str(evidence_dir / "trace.jsonl"),
        }
    finally:
        original_error = sys.exc_info()[1]
        cleanup_errors: list[str] = []
        for holder in (session_a, session_b):
            if (
                holder is not None
                and holder.ready_status in {"T", "E"}
                and not holder.closed
                and holder.active_worker is None
            ):
                try:
                    result = holder.query("ROLLBACK", timeout=5.0)
                    if result.get("error") is None and result.get("command") == "ROLLBACK":
                        trace.record("cleanup_rollback", session=holder.name, pid=holder.backend_pid)
                except BaseException as error:
                    message = f"{holder.name} rollback cleanup failed: {type(error).__name__}: {error}"
                    cleanup_errors.append(message)
                    try:
                        trace.record("cleanup_error", session=holder.name, pid=holder.backend_pid, error=message)
                    except BaseException as trace_error:
                        cleanup_errors.append(f"could not record rollback cleanup failure: {trace_error}")
        active_workers = [
            session.active_worker
            for session in (session_b, session_a, observer)
            if session is not None and session.active_worker is not None
        ]
        for session in (session_b, session_a, observer):
            if session is not None:
                try:
                    session.close()
                except BaseException as error:
                    cleanup_errors.append(
                        f"{session.name} socket close failed: {type(error).__name__}: {error}"
                    )
        if server_process is not None:
            try:
                stop_owned_postgres(server_process, data_dir, trace)
            except BaseException as error:
                cleanup_errors.append(f"private cluster shutdown failed: {type(error).__name__}: {error}")
        if server_log_handle is not None:
            try:
                server_log_handle.close()
            except BaseException as error:
                cleanup_errors.append(f"PostgreSQL log close failed: {type(error).__name__}: {error}")
        for worker in active_workers:
            worker.thread.join(2.0)
            if worker.thread.is_alive():
                cleanup_errors.append(f"{worker.session.name} background query did not exit after cluster shutdown")
        try:
            trace.record(
                "cleanup_complete",
                details={
                    "server_launch_attempted": server_launch_attempted,
                    "server_process_pid": server_process.pid if server_process is not None else None,
                    "server_process_returncode": server_process.poll() if server_process is not None else None,
                    "cleanup_errors": len(cleanup_errors),
                },
            )
        except BaseException as error:
            cleanup_errors.append(f"could not record cleanup completion: {type(error).__name__}: {error}")
        try:
            trace.close()
        except BaseException as error:
            cleanup_errors.append(f"trace close failed: {type(error).__name__}: {error}")
        if cleanup_errors:
            message = "private PostgreSQL cleanup failed: " + "; ".join(cleanup_errors)
            if original_error is not None:
                message += f"; original operation error: {type(original_error).__name__}: {original_error}"
            raise HarnessError(message)

    if report is None:
        fail("private PostgreSQL run completed without a report")
    write_json(evidence_dir / "summary.json", report)
    return report


def write_failure(evidence_dir: Path, error: BaseException) -> None:
    write_json(
        evidence_dir / "failure.json",
        {"error_type": type(error).__name__, "error": str(error)},
    )


def make_evidence_dir(requested: str | None) -> Path:
    if requested is None:
        path = Path(tempfile.mkdtemp(prefix="bloodpg-multisession-"))
    else:
        path = Path(requested).expanduser().resolve()
        path.mkdir(mode=0o700, parents=True, exist_ok=False)
    path.chmod(0o700)
    return path


def offline_check() -> int:
    cases = unittest.defaultTestLoader.discover(str(Path(__file__).parent), pattern="test_check.py")
    result = unittest.TextTestRunner(verbosity=2).run(cases)
    if not result.wasSuccessful():
        return 1
    print(f"multi-session offline checks passed: tests={result.testsRun}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--offline", action="store_true", help="run protocol and predicate mutation controls")
    modes.add_argument("--live", action="store_true", help="run the PostgreSQL 18.6 private Unix-socket schedules")
    parser.add_argument("--evidence-dir", help="new private directory to retain successful and failed evidence")
    args = parser.parse_args()
    if args.offline:
        return offline_check()

    configured_bin = os.environ.get("PG_BIN")
    if not configured_bin:
        print("multi-session check failed: --live requires PG_BIN", file=sys.stderr)
        return 1
    pg_bin = Path(configured_bin).expanduser().resolve()
    if not pg_bin.is_dir():
        print(f"multi-session check failed: PG_BIN is not a directory: {pg_bin}", file=sys.stderr)
        return 1
    try:
        evidence_dir = make_evidence_dir(args.evidence_dir)
    except OSError as error:
        print(f"multi-session check failed: cannot create evidence directory: {error}", file=sys.stderr)
        return 1
    manifest = {
        "format_version": 1,
        "oracle": "PostgreSQL 18.6",
        "source_license": "PostgreSQL License",
        "pg_bin": str(pg_bin),
        "private_socket_only": True,
        "tcp_listener": False,
        "captured_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "scope": "reference semantics only; no BloodPG behavior claim",
        "startup_backend_key_data": "discarded and never written to evidence",
    }
    write_json(evidence_dir / "manifest.json", manifest)
    try:
        report = run_live(pg_bin, evidence_dir)
    except BaseException as error:
        write_failure(evidence_dir, error)
        print(f"multi-session check failed: {error}", file=sys.stderr)
        print(f"private evidence: {evidence_dir}", file=sys.stderr)
        return 1
    print(
        "multi-session PostgreSQL oracle checks passed: "
        f"version={report['postgres_version']} schedules={report['schedule_count']} "
        f"holder_pid={report['sessions']['holder_pid']} waiter_pid={report['sessions']['waiter_pid']} "
        f"RR_SQLSTATE={report['repeatable_read_conflict_sqlstate']}"
    )
    print(f"private evidence: {evidence_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
