#!/usr/bin/env python3
"""Exercise the Linux socket probe through PostgreSQL 18.6 libpq PQexec."""

from __future__ import annotations

import argparse
import ctypes
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from dataclasses import dataclass
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
ORACLE = ROOT / "tests" / "oracle"
if str(ORACLE) not in sys.path:
    sys.path.insert(0, str(ORACLE))

import libpq_live as pq


PG_VERSION = "18.6"
PG_PORT = 5432
TRANSACTION_IDLE = 0
TRANSACTION_INTRANS = 2
TRANSACTION_INERROR = 3
PGRES_COMMAND_OK = 1
PGRES_TUPLES_OK = 2
PGRES_FATAL_ERROR = 7
LISTENER_TIMEOUT = 10
CLIENT_TIMEOUT = 14
PROBE_TIMEOUT = 16
MAX_EXEC_TIMEOUT = 20


class LinuxLibpqCheckError(RuntimeError):
    """A bounded Linux libpq check failed."""


@dataclass(frozen=True)
class ChildOutcome:
    name: str
    state: str
    returncode: int | None = None
    stdout: str | bytes = ""
    stderr: str | bytes = ""
    detail: str | None = None


def fail(message: str) -> None:
    raise LinuxLibpqCheckError(message)


def require_equal(context: str, expected: Any, actual: Any) -> None:
    if expected != actual:
        fail(f"{context}: expected {expected!r}, got {actual!r}")


def validate_probe(argument: str) -> Path:
    path = Path(argument).expanduser()
    if not path.is_absolute():
        fail(f"probe path must be absolute: {path}")
    try:
        executable = path.resolve(strict=True)
    except OSError as error:
        fail(f"probe is unavailable: {path}: {error}")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        fail(f"probe is not an executable regular file: {executable}")
    return executable


def _tool_output(command: list[str], context: str) -> str:
    try:
        result = subprocess.run(
            command,
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError) as error:
        fail(f"{context} failed: {error}")
    return result.stdout.strip()


def validate_libpq(pg_bin_argument: str | None) -> Path:
    if not pg_bin_argument:
        fail("set PG_BIN to the PostgreSQL 18.6 bin directory")
    pg_bin = Path(pg_bin_argument).expanduser()
    if not pg_bin.is_absolute():
        fail(f"PG_BIN must be absolute: {pg_bin}")
    try:
        pg_bin = pg_bin.resolve(strict=True)
    except OSError as error:
        fail(f"PG_BIN is unavailable: {pg_bin}: {error}")
    if not pg_bin.is_dir():
        fail(f"PG_BIN is not a directory: {pg_bin}")

    pg_config = pg_bin / "pg_config"
    if not pg_config.is_file() or not os.access(pg_config, os.X_OK):
        fail(f"pg_config is not executable: {pg_config}")
    version = _tool_output([str(pg_config), "--version"], "pg_config --version")
    if version != f"PostgreSQL {PG_VERSION}":
        fail(f"pg_config reports {version!r}; required PostgreSQL {PG_VERSION}")
    lib_dir_text = _tool_output([str(pg_config), "--libdir"], "pg_config --libdir")
    lib_dir = Path(lib_dir_text)
    if not lib_dir.is_absolute():
        fail(f"pg_config returned a non-absolute library directory: {lib_dir}")
    try:
        library = pq.pinned_library_path(pg_bin.parent, lib_dir)
        api = pq._bind(ctypes.CDLL(str(library)))
        pq.require_libpq_version(int(api.PQlibVersion()))
    except (OSError, AttributeError, pq.LibpqCheckError) as error:
        fail(f"could not load the pinned PostgreSQL 18.6 libpq: {error}")
    return library


def _install_notice_receiver(api: Any, connection: int) -> tuple[list[dict[str, str]], list[str], Any]:
    notices: list[dict[str, str]] = []
    callback_errors: list[str] = []
    callback_type = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)

    def receive_notice(_argument: int, result: int) -> None:
        try:
            notices.append(pq._error_fields(api, result))
        except Exception as error:  # ctypes callbacks cannot raise through C.
            callback_errors.append(str(error))

    callback = callback_type(receive_notice)
    api.PQsetNoticeReceiver.argtypes = [ctypes.c_void_p, callback_type, ctypes.c_void_p]
    api.PQsetNoticeReceiver.restype = ctypes.c_void_p
    api.PQsetNoticeReceiver(connection, callback, None)
    return notices, callback_errors, callback


def _transaction_status(api: Any, connection: int) -> int:
    return int(api.PQtransactionStatus(connection))


def _require_no_notices(notices: list[dict[str, str]], callback_errors: list[str], context: str) -> None:
    require_equal(f"{context} notice callback errors", [], callback_errors)
    require_equal(f"{context} notices", [], notices)


def _exec(api: Any, connection: int, sql: str, context: str) -> int:
    result = api.PQexec(connection, sql.encode("utf-8"))
    if not result:
        message = api.PQerrorMessage(connection)
        text = message.decode("utf-8", errors="replace") if message else "no libpq error message"
        fail(f"PQexec returned no result for {context}: {text.strip()}")
    return result


def _command(
    api: Any,
    connection: int,
    sql: str,
    expected_command: str,
    expected_transaction_status: int,
    notices: list[dict[str, str]],
    callback_errors: list[str],
) -> None:
    result = _exec(api, connection, sql, f"command {sql!r}")
    try:
        actual = {
            "result_status": int(api.PQresultStatus(result)),
            "command": pq._decode(api.PQcmdStatus(result), f"{sql} command tag"),
            "transaction_status": _transaction_status(api, connection),
        }
        expected = {
            "result_status": PGRES_COMMAND_OK,
            "command": expected_command,
            "transaction_status": expected_transaction_status,
        }
        require_equal(f"command {sql!r}", expected, actual)
        _require_no_notices(notices, callback_errors, f"command {sql!r}")
    finally:
        api.PQclear(result)


def _select(
    api: Any,
    connection: int,
    sql: str,
    expected_rows: list[list[str | None]],
    expected_transaction_status: int,
    notices: list[dict[str, str]],
    callback_errors: list[str],
) -> None:
    notices.clear()
    callback_errors.clear()
    result = _exec(api, connection, sql, f"SELECT {sql!r}")
    try:
        capture, status = pq._capture_result(api, result, notices)
        actual = {
            "result_status": int(status),
            "command": capture["command"],
            "descriptor": capture["descriptor"],
            "rows": capture["rows"],
            "transaction_status": _transaction_status(api, connection),
        }
        expected = {
            "result_status": PGRES_TUPLES_OK,
            "command": f"SELECT {len(expected_rows)}",
            "descriptor": [
                {
                    "name": "id",
                    "table_oid": 16384,
                    "attribute_number": 1,
                    "type_oid": 23,
                    "type_size": 4,
                    "type_modifier": -1,
                    "format_code": 0,
                },
                {
                    "name": "value",
                    "table_oid": 16384,
                    "attribute_number": 2,
                    "type_oid": 23,
                    "type_size": 4,
                    "type_modifier": -1,
                    "format_code": 0,
                },
            ],
            "rows": expected_rows,
            "transaction_status": expected_transaction_status,
        }
        require_equal(f"SELECT {sql!r}", expected, actual)
        _require_no_notices(notices, callback_errors, f"SELECT {sql!r}")
    finally:
        api.PQclear(result)


def _error(
    api: Any,
    connection: int,
    sql: str,
    expected_sqlstate: str,
    expected_message: str,
    expected_position: str | None,
    expected_transaction_status: int,
    notices: list[dict[str, str]],
    callback_errors: list[str],
) -> None:
    notices.clear()
    callback_errors.clear()
    result = _exec(api, connection, sql, f"error query {sql!r}")
    try:
        capture, status = pq._capture_result(api, result, notices)
        error = capture["error"] or {}
        actual = {
            "result_status": int(status),
            "error_fields": {
                "sqlstate": error.get("sqlstate"),
                "message": error.get("message"),
                "position": error.get("position"),
            },
            "transaction_status": _transaction_status(api, connection),
        }
        expected = {
            "result_status": PGRES_FATAL_ERROR,
            "error_fields": {
                "sqlstate": expected_sqlstate,
                "message": expected_message,
                "position": expected_position,
            },
            "transaction_status": expected_transaction_status,
        }
        require_equal(f"error query {sql!r}", expected, actual)
        _require_no_notices(notices, callback_errors, f"error query {sql!r}")
    finally:
        api.PQclear(result)


def run_client(library: Path, socket_dir: Path, mode: str) -> None:
    if mode not in {"fresh", "reopen"}:
        fail(f"unsupported client mode: {mode}")
    try:
        api = pq._bind(ctypes.CDLL(str(library)))
    except (OSError, AttributeError) as error:
        fail(f"could not load pinned libpq {library}: {error}")
    pq.require_libpq_version(int(api.PQlibVersion()))

    pg_environment = {key: value for key, value in os.environ.items() if key.startswith("PG")}
    try:
        for key in pg_environment:
            del os.environ[key]
        connection = pq._connect(api, socket_dir, PG_PORT, "synthetic-user", socket_dir / "disabled.pgpass")
    finally:
        os.environ.update(pg_environment)

    notices, callback_errors, notice_callback = _install_notice_receiver(api, connection)
    try:
        pq.require_server_version(int(api.PQserverVersion(connection)))
        server_version = pq._decode(api.PQparameterStatus(connection, b"server_version"), "server_version")
        require_equal("server_version parameter", PG_VERSION, server_version)
        pq.require_protocol_version(int(api.PQprotocolVersion(connection)), int(api.PQfullProtocolVersion(connection)))
        require_equal("startup transaction status", TRANSACTION_IDLE, _transaction_status(api, connection))
        _require_no_notices(notices, callback_errors, "startup")

        if mode == "fresh":
            _command(api, connection, "CREATE TABLE items (id int4, value int4)", "CREATE TABLE", TRANSACTION_IDLE, notices, callback_errors)
            _command(api, connection, "INSERT INTO items (id, value) VALUES (7, 70)", "INSERT 0 1", TRANSACTION_IDLE, notices, callback_errors)
            _command(api, connection, "BEGIN", "BEGIN", TRANSACTION_INTRANS, notices, callback_errors)
            _command(api, connection, "UPDATE items SET value = 99 WHERE id = 7", "UPDATE 1", TRANSACTION_INTRANS, notices, callback_errors)
            _error(
                api,
                connection,
                "SELECT * FROM absent_items",
                "42P01",
                'relation "absent_items" does not exist',
                "15",
                TRANSACTION_INERROR,
                notices,
                callback_errors,
            )
            _error(
                api,
                connection,
                "SELECT * FROM items",
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
                None,
                TRANSACTION_INERROR,
                notices,
                callback_errors,
            )
            _command(api, connection, "ROLLBACK", "ROLLBACK", TRANSACTION_IDLE, notices, callback_errors)
            _select(api, connection, "SELECT * FROM items", [["7", "70"]], TRANSACTION_IDLE, notices, callback_errors)

            _command(api, connection, "BEGIN", "BEGIN", TRANSACTION_INTRANS, notices, callback_errors)
            _command(api, connection, "UPDATE items SET value = 99 WHERE id = 7", "UPDATE 1", TRANSACTION_INTRANS, notices, callback_errors)
            _command(api, connection, "COMMIT", "COMMIT", TRANSACTION_IDLE, notices, callback_errors)
        else:
            _select(api, connection, "SELECT * FROM items", [["7", "99"]], TRANSACTION_IDLE, notices, callback_errors)
    finally:
        # Keep the C callback alive until PQfinish releases the connection.
        api.PQfinish(connection)
        del notice_callback


def _serve_once(listener: socket.socket, probe: Path, mode: str, data_root: Path) -> ChildOutcome:
    listener.settimeout(LISTENER_TIMEOUT)
    try:
        connection, _ = listener.accept()
    except socket.timeout as error:
        return ChildOutcome(
            "Blood probe",
            "accept-timeout",
            detail=f"no client connection within {LISTENER_TIMEOUT}s: {error}",
        )
    except OSError as error:
        return ChildOutcome("Blood probe", "accept-error", detail=f"{type(error).__name__}: {error}")
    with connection:
        try:
            result = subprocess.run(
                [str(probe), mode, str(data_root)],
                stdin=connection,
                capture_output=True,
                timeout=PROBE_TIMEOUT,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            return ChildOutcome(
                "Blood probe",
                "timeout",
                stdout=error.stdout or b"",
                stderr=error.stderr or b"",
                detail=f"exceeded {PROBE_TIMEOUT}s in {mode}; subprocess.run killed and reaped it",
            )
        except (OSError, subprocess.SubprocessError) as error:
            return ChildOutcome(
                "Blood probe",
                "launch-error",
                detail=f"{type(error).__name__}: {error}",
            )
    return ChildOutcome(
        "Blood probe",
        "exited",
        returncode=result.returncode,
        stdout=result.stdout,
        stderr=result.stderr,
    )


def _output_text(output: str | bytes) -> str:
    if isinstance(output, bytes):
        return output.decode("utf-8", errors="replace").strip()
    return output.strip()


def _output_empty(output: str | bytes) -> bool:
    return output in ("", b"")


def _format_outcome(outcome: ChildOutcome) -> str:
    return (
        f"{outcome.name}: state={outcome.state}, returncode={outcome.returncode}, "
        f"stdout={outcome.stdout!r}, stderr={outcome.stderr!r}, detail={outcome.detail!r}"
    )


def _record_client_outcome(client_runner: Any, command: list[str], mode: str) -> ChildOutcome:
    try:
        result = client_runner(
            command,
            capture_output=True,
            text=True,
            timeout=CLIENT_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        return ChildOutcome(
            "libpq client",
            "timeout",
            stdout=error.stdout or "",
            stderr=error.stderr or "",
            detail=f"exceeded {error.timeout}s; subprocess.run killed and reaped it",
        )
    except (OSError, subprocess.SubprocessError) as error:
        return ChildOutcome("libpq client", "launch-error", detail=f"{type(error).__name__}: {error}")
    except Exception as error:
        return ChildOutcome("libpq client", "runner-error", detail=f"{type(error).__name__}: {error}")
    return ChildOutcome(
        "libpq client",
        "exited",
        returncode=result.returncode,
        stdout=result.stdout or "",
        stderr=result.stderr or "",
        detail=f"expected success marker: libpq simple Query passed: {mode}",
    )


def _record_server_outcome(server: Any) -> ChildOutcome:
    try:
        return server.result(timeout=MAX_EXEC_TIMEOUT)
    except FutureTimeoutError:
        return ChildOutcome(
            "Blood probe",
            "supervisor-timeout",
            detail=f"server worker exceeded {MAX_EXEC_TIMEOUT}s",
        )
    except Exception as error:
        return ChildOutcome("Blood probe", "worker-error", detail=f"{type(error).__name__}: {error}")


def run_one_shot(
    probe: Path,
    library: Path,
    data_root: Path,
    mode: str,
    socket_dir: Path,
    *,
    client_runner: Any | None = None,
    server_runner: Any | None = None,
) -> None:
    client_runner = subprocess.run if client_runner is None else client_runner
    server_runner = _serve_once if server_runner is None else server_runner
    socket_path = socket_dir / f".s.PGSQL.{PG_PORT}"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(socket_path))
        listener.listen(1)
        with ThreadPoolExecutor(max_workers=1) as executor:
            server = executor.submit(server_runner, listener, probe, mode, data_root)
            command = [sys.executable, str(Path(__file__).resolve()), "--client", mode, str(library), str(socket_dir)]
            client_outcome = _record_client_outcome(client_runner, command, mode)
            server_outcome = _record_server_outcome(server)

    client_ok = (
        client_outcome.state == "exited"
        and client_outcome.returncode == 0
        and _output_text(client_outcome.stdout) == f"libpq simple Query passed: {mode}"
        and _output_empty(client_outcome.stderr)
    )
    server_ok = (
        server_outcome.state == "exited"
        and server_outcome.returncode == 0
        and _output_empty(server_outcome.stdout)
        and _output_empty(server_outcome.stderr)
    )
    if not client_ok or not server_ok:
        fail(
            f"one-shot {mode} child outcomes: "
            f"{_format_outcome(client_outcome)}; {_format_outcome(server_outcome)}"
        )


def run_live(probe: Path, library: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-libpq-") as temporary:
        private_root = Path(temporary).resolve(strict=True)
        private_root.chmod(0o700)
        data_root = private_root / "data"
        data_root.mkdir(mode=0o700)
        for mode in ("fresh", "reopen"):
            socket_dir = private_root / f"socket-{mode}"
            socket_dir.mkdir(mode=0o700)
            run_one_shot(probe, library, data_root, mode, socket_dir)
    print("pinned libpq 18.6 simple Query passed: rollback, failed transaction, COMMIT, PQfinish and separate reopen read")


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] == "--client":
        if len(args) != 4:
            print("usage: check.py --client MODE ABSOLUTE_LIBPQ SOCKET_DIR", file=sys.stderr)
            return 2
        try:
            run_client(Path(args[2]).resolve(strict=True), Path(args[3]).resolve(strict=True), args[1])
            print(f"libpq simple Query passed: {args[1]}")
            return 0
        except Exception as error:
            print(f"linux libpq client failed: {error}", file=sys.stderr)
            return 1

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("probe", help="absolute path to unmodified int4_probe.linux_socket.main")
    parsed = parser.parse_args(args)
    try:
        if not sys.platform.startswith("linux"):
            fail("tests/linux_libpq/check.py requires Linux")
        probe = validate_probe(parsed.probe)
        library = validate_libpq(os.environ.get("PG_BIN"))
        run_live(probe, library)
        return 0
    except Exception as error:
        print(f"linux libpq check failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
