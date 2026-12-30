"""Pinned libpq replay for the bounded PostgreSQL 18.6 oracle session."""

from __future__ import annotations

import ctypes
import json
import os
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import Mock, call, patch


EXPECTED_LIBPQ_VERSION = 180006
EXPECTED_SERVER_VERSION = 180006
EXPECTED_PROTOCOL_MAJOR = 3
EXPECTED_PROTOCOL_FULL = 30000
CONNECTION_OK = 0
TRANSACTION_IDLE = 0
PGRES_COMMAND_OK = 1
PGRES_TUPLES_OK = 2
PGRES_FATAL_ERROR = 7
TEXT_RESULT_FORMAT = 0
NOTICE_SQL = b"DO $bloodpg_notice$ BEGIN RAISE NOTICE 'bloodpg oracle notice'; END; $bloodpg_notice$;"
EXPECTED_NOTICE_FIELDS = {
    "severity": "NOTICE",
    "sqlstate": "00000",
    "message": "bloodpg oracle notice",
}

ERROR_FIELD_NAMES = {
    "S": "severity",
    "V": "severity_nonlocalized",
    "C": "sqlstate",
    "M": "message",
    "D": "detail",
    "H": "hint",
    "P": "position",
    "p": "internal_position",
    "q": "internal_query",
    "W": "where",
    "s": "schema_name",
    "t": "table_name",
    "c": "column_name",
    "d": "data_type_name",
    "n": "constraint_name",
    "F": "file",
    "L": "line",
    "R": "routine",
}


class LibpqCheckError(Exception):
    """An actionable failure in the pinned libpq replay."""


def fail(message: str) -> None:
    raise LibpqCheckError(message)


def require_libpq_version(actual: int, expected: int = EXPECTED_LIBPQ_VERSION) -> None:
    if actual != expected:
        fail(f"libpq version guard rejected {actual}; required PostgreSQL {expected}")


def require_server_version(actual: int, expected: int = EXPECTED_SERVER_VERSION) -> None:
    if actual != expected:
        fail(f"libpq connection reports server version {actual}; required PostgreSQL {expected}")


def require_protocol_version(major: int, full: int) -> None:
    if major != EXPECTED_PROTOCOL_MAJOR or full != EXPECTED_PROTOCOL_FULL:
        fail(
            "libpq connection did not negotiate the forced PostgreSQL protocol 3.0: "
            f"major={major}, full={full}"
        )


def require_idle_transaction(status: int, context: str) -> None:
    if status != TRANSACTION_IDLE:
        fail(f"libpq connection was not idle after {context}: transaction status {status}")


def pinned_library_path(pg_prefix: Path, lib_dir: Path) -> Path:
    prefix = pg_prefix.resolve()
    directory = lib_dir.resolve()
    if not directory.is_relative_to(prefix):
        fail(f"pg_config library directory escapes the PG_BIN prefix: {directory}")

    if sys.platform == "darwin":
        candidates = ("libpq.dylib", "libpq.5.dylib")
    elif os.name == "nt":
        candidates = ("libpq.dll",)
    else:
        candidates = ("libpq.so", "libpq.so.5")

    for candidate in candidates:
        path = directory / candidate
        try:
            resolved = path.resolve(strict=True)
        except OSError:
            continue
        if resolved.is_file() and resolved.is_relative_to(prefix):
            return resolved
    fail(f"could not find the pinned libpq shared library under {directory}")


def _decode(value: bytes | None, context: str) -> str:
    if value is None:
        fail(f"libpq returned a null string for {context}")
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as error:
        fail(f"libpq returned non-UTF-8 text for {context}: {error}")


def _bind(api: ctypes.CDLL) -> Any:
    pointer = ctypes.c_void_p
    c_char_p = ctypes.c_char_p
    api.PQlibVersion.argtypes = []
    api.PQlibVersion.restype = ctypes.c_int
    api.PQconnectdbParams.argtypes = [ctypes.POINTER(c_char_p), ctypes.POINTER(c_char_p), ctypes.c_int]
    api.PQconnectdbParams.restype = pointer
    api.PQfinish.argtypes = [pointer]
    api.PQfinish.restype = None
    api.PQstatus.argtypes = [pointer]
    api.PQstatus.restype = ctypes.c_int
    api.PQtransactionStatus.argtypes = [pointer]
    api.PQtransactionStatus.restype = ctypes.c_int
    api.PQprotocolVersion.argtypes = [pointer]
    api.PQprotocolVersion.restype = ctypes.c_int
    api.PQfullProtocolVersion.argtypes = [pointer]
    api.PQfullProtocolVersion.restype = ctypes.c_int
    api.PQserverVersion.argtypes = [pointer]
    api.PQserverVersion.restype = ctypes.c_int
    api.PQparameterStatus.argtypes = [pointer, c_char_p]
    api.PQparameterStatus.restype = c_char_p
    api.PQerrorMessage.argtypes = [pointer]
    api.PQerrorMessage.restype = c_char_p
    api.PQexec.argtypes = [pointer, c_char_p]
    api.PQexec.restype = pointer
    api.PQexecParams.argtypes = [
        pointer,
        c_char_p,
        ctypes.c_int,
        ctypes.POINTER(ctypes.c_uint32),
        ctypes.POINTER(c_char_p),
        ctypes.POINTER(ctypes.c_int),
        ctypes.POINTER(ctypes.c_int),
        ctypes.c_int,
    ]
    api.PQexecParams.restype = pointer
    api.PQclear.argtypes = [pointer]
    api.PQclear.restype = None
    api.PQresultStatus.argtypes = [pointer]
    api.PQresultStatus.restype = ctypes.c_int
    api.PQntuples.argtypes = [pointer]
    api.PQntuples.restype = ctypes.c_int
    api.PQnfields.argtypes = [pointer]
    api.PQnfields.restype = ctypes.c_int
    api.PQfname.argtypes = [pointer, ctypes.c_int]
    api.PQfname.restype = c_char_p
    api.PQftable.argtypes = [pointer, ctypes.c_int]
    api.PQftable.restype = ctypes.c_uint32
    api.PQftablecol.argtypes = [pointer, ctypes.c_int]
    api.PQftablecol.restype = ctypes.c_int
    api.PQftype.argtypes = [pointer, ctypes.c_int]
    api.PQftype.restype = ctypes.c_uint32
    api.PQfsize.argtypes = [pointer, ctypes.c_int]
    api.PQfsize.restype = ctypes.c_int
    api.PQfmod.argtypes = [pointer, ctypes.c_int]
    api.PQfmod.restype = ctypes.c_int
    api.PQfformat.argtypes = [pointer, ctypes.c_int]
    api.PQfformat.restype = ctypes.c_int
    api.PQcmdStatus.argtypes = [pointer]
    api.PQcmdStatus.restype = c_char_p
    api.PQgetvalue.argtypes = [pointer, ctypes.c_int, ctypes.c_int]
    api.PQgetvalue.restype = pointer
    api.PQgetlength.argtypes = [pointer, ctypes.c_int, ctypes.c_int]
    api.PQgetlength.restype = ctypes.c_int
    api.PQgetisnull.argtypes = [pointer, ctypes.c_int, ctypes.c_int]
    api.PQgetisnull.restype = ctypes.c_int
    api.PQresultErrorField.argtypes = [pointer, ctypes.c_int]
    api.PQresultErrorField.restype = c_char_p
    return api


def _error_fields(api: Any, result: int) -> dict[str, str]:
    fields: dict[str, str] = {}
    for code, name in ERROR_FIELD_NAMES.items():
        value = api.PQresultErrorField(result, ord(code))
        if value is not None:
            fields[name] = _decode(value, f"ErrorResponse field {name}")
    return fields


def _capture_result(api: Any, result: int, notices: list[dict[str, str]]) -> tuple[dict[str, Any], int]:
    status = api.PQresultStatus(result)
    capture: dict[str, Any] = {
        "command": None,
        "descriptor": [],
        "rows": [],
        "error": None,
        "notices": notices,
    }
    if status == PGRES_TUPLES_OK:
        capture["command"] = _decode(api.PQcmdStatus(result), "command tag")
        for field_number in range(api.PQnfields(result)):
            capture["descriptor"].append(
                {
                    "name": _decode(api.PQfname(result, field_number), "field name"),
                    "table_oid": int(api.PQftable(result, field_number)),
                    "attribute_number": int(api.PQftablecol(result, field_number)),
                    "type_oid": int(api.PQftype(result, field_number)),
                    "type_size": int(api.PQfsize(result, field_number)),
                    "type_modifier": int(api.PQfmod(result, field_number)),
                    "format_code": int(api.PQfformat(result, field_number)),
                }
            )
        for row_number in range(api.PQntuples(result)):
            row: list[str | None] = []
            for field_number in range(api.PQnfields(result)):
                if api.PQgetisnull(result, row_number, field_number):
                    row.append(None)
                    continue
                length = api.PQgetlength(result, row_number, field_number)
                value = ctypes.string_at(api.PQgetvalue(result, row_number, field_number), length)
                row.append(_decode(value, f"row {row_number} field {field_number}"))
            capture["rows"].append(row)
    elif status == PGRES_FATAL_ERROR:
        capture["error"] = _error_fields(api, result)
    else:
        fail(f"libpq returned unexpected PGresult status {status}")
    return capture, status


def assert_driver_result_matches(expected: dict[str, Any], actual: dict[str, Any], case_id: str) -> None:
    expected_capture = {
        "command": expected["command"],
        "descriptor": expected["descriptor"],
        "rows": expected["rows"],
        "error": expected["error"],
        "notices": expected["notices"],
        "ready_status": expected["protocol"]["ready_status"],
    }
    if expected_capture != actual:
        fail(
            f"libpq result for fixture {case_id} differs from the PostgreSQL 18.6 fixture:\n"
            f"expected: {json.dumps(expected_capture, ensure_ascii=False, sort_keys=True)}\n"
            f"actual: {json.dumps(actual, ensure_ascii=False, sort_keys=True)}"
        )


def replay_params_cases(
    api: Any,
    connection: int,
    cases: list[dict[str, Any]],
    notices: list[dict[str, str]],
    callback_errors: list[str],
) -> dict[str, Any]:
    """Replay fixture-shaped cases on an already-open libpq connection.

    Each case uses PQexecParams with zero parameters and an explicit text
    result format. The caller owns the connection and notice receiver.
    """
    for case in cases:
        case_id = case["id"]
        notices.clear()
        callback_errors.clear()
        result = api.PQexecParams(
            connection,
            case["sql"].encode("utf-8"),
            0,
            None,
            None,
            None,
            None,
            TEXT_RESULT_FORMAT,
        )
        if not result:
            message = api.PQerrorMessage(connection)
            text = message.decode("utf-8", errors="replace") if message else "no libpq error message"
            fail(f"PQexecParams returned no result for fixture {case_id}: {text.strip()}")
        try:
            capture, result_status = _capture_result(api, result, notices)
        finally:
            api.PQclear(result)

        expected = case["expected"]
        expected_result_status = PGRES_FATAL_ERROR if case["kind"] == "negative" else PGRES_TUPLES_OK
        if result_status != expected_result_status:
            fail(
                f"libpq PQexecParams result status mismatch for fixture {case_id}: "
                f"expected {expected_result_status}, got {result_status}"
            )
        if callback_errors:
            fail(f"libpq notice callback failed for fixture {case_id}: {callback_errors!r}")

        require_idle_transaction(int(api.PQtransactionStatus(connection)), f"PQexecParams fixture {case_id}")
        capture["ready_status"] = "I"
        driver_expected = {
            "command": expected["command"],
            "descriptor": expected["descriptor"],
            "rows": expected["rows"],
            "error": expected["error"],
            "notices": [],
            "protocol": expected["protocol"],
        }
        assert_driver_result_matches(driver_expected, capture, case_id)

    return {
        "cases": len(cases),
        "connection_count": 1,
        "idle_after_each_case": True,
        "explicit_result_format": "text",
    }


def _connect_params(socket_dir: Path, port: int, user: str, passfile: Path) -> list[tuple[str, str]]:
    return [
        ("service", ""),
        ("host", str(socket_dir)),
        ("hostaddr", ""),
        ("port", str(port)),
        ("dbname", "postgres"),
        ("user", user),
        ("password", ""),
        ("passfile", str(passfile)),
        ("application_name", "bloodpg-oracle-libpq"),
        ("client_encoding", "UTF8"),
        ("options", "-c TimeZone=UTC -c DateStyle=ISO,MDY"),
        ("sslmode", "disable"),
        ("gssencmode", "disable"),
        ("connect_timeout", "10"),
        ("min_protocol_version", "3.0"),
        ("max_protocol_version", "3.0"),
    ]


def _connect(api: Any, socket_dir: Path, port: int, user: str, passfile: Path) -> int:
    values = _connect_params(socket_dir, port, user, passfile)
    keyword_array = (ctypes.c_char_p * (len(values) + 1))()
    value_array = (ctypes.c_char_p * (len(values) + 1))()
    for index, (keyword, value) in enumerate(values):
        keyword_array[index] = keyword.encode("ascii")
        value_array[index] = value.encode("utf-8")
    connection = api.PQconnectdbParams(keyword_array, value_array, 0)
    if not connection:
        fail("pinned libpq could not allocate a PostgreSQL connection")
    if api.PQstatus(connection) != CONNECTION_OK:
        message = api.PQerrorMessage(connection)
        text = message.decode("utf-8", errors="replace") if message else "no libpq error message"
        api.PQfinish(connection)
        fail(f"pinned libpq could not connect to the private Unix socket: {text.strip()}")
    return connection


def _check_notice_probe(api: Any, connection: int, state: dict[str, Any]) -> None:
    state["notices"] = []
    state["callback_errors"] = []
    result = api.PQexec(connection, NOTICE_SQL)
    if not result:
        message = api.PQerrorMessage(connection)
        text = message.decode("utf-8", errors="replace") if message else "no libpq error message"
        fail(f"PQexec returned no result for the NOTICE probe: {text.strip()}")
    try:
        result_status = api.PQresultStatus(result)
        command = _decode(api.PQcmdStatus(result), "NOTICE probe command tag")
    finally:
        api.PQclear(result)

    if result_status != PGRES_COMMAND_OK or command != "DO":
        fail(f"libpq NOTICE probe returned status={result_status}, command={command!r}; expected command tag DO")
    if state["callback_errors"]:
        fail(f"libpq NOTICE callback failed: {state['callback_errors']!r}")
    if len(state["notices"]) != 1:
        fail(f"libpq NOTICE probe expected exactly one callback, got {state['notices']!r}")
    notice = state["notices"][0]
    for field, expected in EXPECTED_NOTICE_FIELDS.items():
        if notice.get(field) != expected:
            fail(f"libpq NOTICE probe field {field} mismatch: expected {expected!r}, got {notice.get(field)!r}")
    require_idle_transaction(int(api.PQtransactionStatus(connection)), "NOTICE probe")


def run_live_driver_check(
    fixtures: dict[str, Any],
    library_path: Path,
    socket_dir: Path,
    port: int,
    user: str,
    passfile: Path,
    extended_cases: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    try:
        api = _bind(ctypes.CDLL(str(library_path)))
    except (OSError, AttributeError) as error:
        fail(f"could not load the PostgreSQL 18.6 libpq at {library_path}: {error}")

    libpq_version = int(api.PQlibVersion())
    require_libpq_version(libpq_version)

    # libpq can consult PG* environment variables before using connection defaults.
    # The explicit connection parameters below select only this private Unix socket.
    pg_environment = {key: value for key, value in os.environ.items() if key.startswith("PG")}
    try:
        for key in pg_environment:
            del os.environ[key]
        connection = _connect(api, socket_dir, port, user, passfile)
    finally:
        os.environ.update(pg_environment)

    state: dict[str, Any] = {"notices": [], "callback_errors": []}
    notice_callback_type = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)

    def receive_notice(_argument: int, result: int) -> None:
        try:
            state["notices"].append(_error_fields(api, result))
        except Exception as error:  # ctypes callbacks cannot propagate exceptions across C.
            state["callback_errors"].append(str(error))

    notice_callback = notice_callback_type(receive_notice)
    api.PQsetNoticeReceiver.argtypes = [ctypes.c_void_p, notice_callback_type, ctypes.c_void_p]
    api.PQsetNoticeReceiver.restype = ctypes.c_void_p
    api.PQsetNoticeReceiver(connection, notice_callback, None)

    try:
        require_server_version(int(api.PQserverVersion(connection)))
        server_version = api.PQparameterStatus(connection, b"server_version")
        if _decode(server_version, "server_version") != "18.6":
            fail(f"libpq server_version parameter is not PostgreSQL 18.6: {server_version!r}")
        protocol_major = int(api.PQprotocolVersion(connection))
        protocol_full = int(api.PQfullProtocolVersion(connection))
        require_protocol_version(protocol_major, protocol_full)
        require_idle_transaction(int(api.PQtransactionStatus(connection)), "connection startup")
        _check_notice_probe(api, connection, state)

        case_by_id = {case["id"]: case for case in fixtures["cases"]}
        case_ids = fixtures["bounded_simple_query_session"]["case_ids"]
        for case_id in case_ids:
            case = case_by_id[case_id]
            state["notices"] = []
            state["callback_errors"] = []
            result = api.PQexec(connection, case["sql"].encode("utf-8"))
            if not result:
                message = api.PQerrorMessage(connection)
                text = message.decode("utf-8", errors="replace") if message else "no libpq error message"
                fail(f"PQexec returned no result for fixture {case_id}: {text.strip()}")
            try:
                capture, result_status = _capture_result(api, result, state["notices"])
            finally:
                api.PQclear(result)

            expected_result_status = PGRES_FATAL_ERROR if case["kind"] == "negative" else PGRES_TUPLES_OK
            if result_status != expected_result_status:
                fail(
                    f"libpq result status mismatch for fixture {case_id}: "
                    f"expected {expected_result_status}, got {result_status}"
                )
            if state["callback_errors"]:
                fail(f"libpq notice callback failed for fixture {case_id}: {state['callback_errors']!r}")

            require_idle_transaction(int(api.PQtransactionStatus(connection)), f"fixture {case_id}")
            capture["ready_status"] = "I"
            assert_driver_result_matches(case["expected"], capture, case_id)

        extended_report = replay_params_cases(
            api,
            connection,
            extended_cases or [],
            state["notices"],
            state["callback_errors"],
        )

        return {
            "libpq_version": libpq_version,
            "server_version": EXPECTED_SERVER_VERSION,
            "protocol": "3.0",
            "cases": len(case_ids),
            "extended_cases": extended_report["cases"],
            "connection_count": 1,
            "idle_after_each_case": True,
            "notice_probe": True,
        }
    finally:
        # Keep the Python callback alive until libpq releases the connection.
        api.PQfinish(connection)


class LibpqRegressionTests(unittest.TestCase):
    fixtures: dict[str, Any] = {}
    extended_fixtures: dict[str, Any] = {}

    def case(self, identifier: str) -> dict[str, Any]:
        return next(case for case in self.fixtures["cases"] if case["id"] == identifier)

    def test_libpq_version_guard_rejects_mismatched_driver(self) -> None:
        with self.assertRaises(LibpqCheckError):
            require_libpq_version(180007)

    def test_server_version_guard_rejects_mismatched_server(self) -> None:
        with self.assertRaises(LibpqCheckError):
            require_server_version(180005)

    def test_protocol_guard_rejects_protocol_32(self) -> None:
        with self.assertRaises(LibpqCheckError):
            require_protocol_version(3, 30002)

    def test_transaction_guard_rejects_non_idle_status(self) -> None:
        with self.assertRaises(LibpqCheckError):
            require_idle_transaction(3, "negative fixture")

    def test_driver_comparison_rejects_typed_value_drift(self) -> None:
        expected = self.case("int4-minimum")["expected"]
        actual = {
            "command": expected["command"],
            "descriptor": expected["descriptor"],
            "rows": [["2147483648"]],
            "error": expected["error"],
            "notices": expected["notices"],
            "ready_status": "I",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "int4-minimum")

    def test_driver_comparison_rejects_type_metadata_drift(self) -> None:
        expected = self.case("int4-minimum")["expected"]
        descriptor = [dict(expected["descriptor"][0], type_oid=25)]
        actual = {
            "command": expected["command"],
            "descriptor": descriptor,
            "rows": expected["rows"],
            "error": expected["error"],
            "notices": expected["notices"],
            "ready_status": "I",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "int4-minimum")

    def test_driver_comparison_rejects_command_tag_drift(self) -> None:
        expected = self.case("int4-minimum")["expected"]
        actual = {
            "command": "SELECT 2",
            "descriptor": expected["descriptor"],
            "rows": expected["rows"],
            "error": expected["error"],
            "notices": expected["notices"],
            "ready_status": "I",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "int4-minimum")

    def test_driver_comparison_rejects_error_field_drift(self) -> None:
        expected = self.case("incomplete-unary-sign-at-eof")["expected"]
        actual = {
            "command": expected["command"],
            "descriptor": expected["descriptor"],
            "rows": expected["rows"],
            "error": {**expected["error"], "sqlstate": "42602"},
            "notices": expected["notices"],
            "ready_status": "I",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "incomplete-unary-sign-at-eof")

    def test_driver_comparison_rejects_notice_drift(self) -> None:
        expected = self.case("int4-zero")["expected"]
        actual = {
            "command": expected["command"],
            "descriptor": expected["descriptor"],
            "rows": expected["rows"],
            "error": expected["error"],
            "notices": [{"severity": "NOTICE", "sqlstate": "00000", "message": "unexpected notice"}],
            "ready_status": "I",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "int4-zero")

    def test_driver_comparison_rejects_non_idle_ready_status(self) -> None:
        expected = self.case("successful-query-after-eof-error")["expected"]
        actual = {
            "command": expected["command"],
            "descriptor": expected["descriptor"],
            "rows": expected["rows"],
            "error": expected["error"],
            "notices": expected["notices"],
            "ready_status": "E",
        }
        with self.assertRaises(LibpqCheckError):
            assert_driver_result_matches(expected, actual, "successful-query-after-eof-error")

    def test_params_replay_uses_open_connection_zero_parameters_and_text_results(self) -> None:
        cases = self.extended_fixtures["cases"]
        api = Mock()
        api.PQexecParams.side_effect = [1, 2, 3]
        api.PQtransactionStatus.return_value = TRANSACTION_IDLE
        connection = 0x18600

        def capture(_api: Any, result: int, notices: list[dict[str, str]]) -> tuple[dict[str, Any], int]:
            expected = cases[result - 1]["expected"]
            return (
                {
                    "command": expected["command"],
                    "descriptor": expected["descriptor"],
                    "rows": expected["rows"],
                    "error": expected["error"],
                    "notices": list(notices),
                },
                PGRES_FATAL_ERROR if cases[result - 1]["kind"] == "negative" else PGRES_TUPLES_OK,
            )

        notices = [{"severity": "NOTICE", "message": "previous simple query"}]
        callback_errors: list[str] = []
        with patch("libpq_live._capture_result", side_effect=capture):
            report = replay_params_cases(api, connection, cases, notices, callback_errors)

        self.assertEqual(report, {
            "cases": 3,
            "connection_count": 1,
            "idle_after_each_case": True,
            "explicit_result_format": "text",
        })
        self.assertEqual(
            api.PQexecParams.call_args_list,
            [
                call(connection, case["sql"].encode("utf-8"), 0, None, None, None, None, TEXT_RESULT_FORMAT)
                for case in cases
            ],
        )
        self.assertEqual(api.PQtransactionStatus.call_args_list, [call(connection)] * 3)
        self.assertEqual(api.PQclear.call_args_list, [call(1), call(2), call(3)])
        self.assertEqual(notices, [])
        self.assertEqual(callback_errors, [])
