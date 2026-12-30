from __future__ import annotations

import ctypes
from pathlib import Path
import subprocess
import tempfile
import unittest
from typing import Any
from unittest.mock import patch

import check


ROW_DESCRIPTOR = [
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
]
MISSING_RELATION_FIELDS = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "42P01",
    "message": 'relation "absent_items" does not exist',
    "position": "15",
}
FAILED_TRANSACTION_FIELDS = {
    "severity": "ERROR",
    "severity_nonlocalized": "ERROR",
    "sqlstate": "25P02",
    "message": "current transaction is aborted, commands ignored until end of transaction block",
}


class FakeLibpq:
    """Small fake PGresult surface for the same validators used by PQexec."""

    def __init__(
        self,
        *,
        result_status: int,
        command: str = "",
        transaction_status: int = check.TRANSACTION_IDLE,
        descriptor: list[dict[str, Any]] | None = None,
        rows: list[list[str | None]] | None = None,
        error_fields: dict[str, str] | None = None,
    ) -> None:
        self.result_status = result_status
        self.command = command
        self.transaction_status = transaction_status
        self.descriptor = descriptor or []
        self.rows = rows or []
        self.error_fields = error_fields or {}
        self.buffers: list[Any] = []
        self.clear_count = 0

    def PQexec(self, _connection: int, _sql: bytes) -> int:
        return 1

    def PQresultStatus(self, _result: int) -> int:
        return self.result_status

    def PQcmdStatus(self, _result: int) -> bytes:
        return self.command.encode("utf-8")

    def PQtransactionStatus(self, _connection: int) -> int:
        return self.transaction_status

    def PQclear(self, _result: int) -> None:
        self.clear_count += 1

    def PQnfields(self, _result: int) -> int:
        return len(self.descriptor)

    def PQntuples(self, _result: int) -> int:
        return len(self.rows)

    def PQfname(self, _result: int, field: int) -> bytes:
        return self.descriptor[field]["name"].encode("utf-8")

    def PQftable(self, _result: int, field: int) -> int:
        return self.descriptor[field]["table_oid"]

    def PQftablecol(self, _result: int, field: int) -> int:
        return self.descriptor[field]["attribute_number"]

    def PQftype(self, _result: int, field: int) -> int:
        return self.descriptor[field]["type_oid"]

    def PQfsize(self, _result: int, field: int) -> int:
        return self.descriptor[field]["type_size"]

    def PQfmod(self, _result: int, field: int) -> int:
        return self.descriptor[field]["type_modifier"]

    def PQfformat(self, _result: int, field: int) -> int:
        return self.descriptor[field]["format_code"]

    def PQgetisnull(self, _result: int, row: int, field: int) -> int:
        return int(self.rows[row][field] is None)

    def PQgetlength(self, _result: int, row: int, field: int) -> int:
        value = self.rows[row][field]
        assert value is not None
        return len(value.encode("utf-8"))

    def PQgetvalue(self, _result: int, row: int, field: int) -> int:
        value = self.rows[row][field]
        assert value is not None
        buffer = ctypes.create_string_buffer(value.encode("utf-8"))
        self.buffers.append(buffer)
        return ctypes.addressof(buffer)

    def PQresultErrorField(self, _result: int, code: int) -> bytes | None:
        field_names = {
            ord("S"): "severity",
            ord("V"): "severity_nonlocalized",
            ord("C"): "sqlstate",
            ord("M"): "message",
            ord("P"): "position",
        }
        field_name = field_names.get(code)
        value = None if field_name is None else self.error_fields.get(field_name)
        return None if value is None else value.encode("utf-8")

    def PQerrorMessage(self, _connection: int) -> bytes:
        return b"fake connection error"


class LinuxLibpqOfflineTests(unittest.TestCase):
    failure_types = (check.LinuxLibpqCheckError, check.pq.LibpqCheckError)

    def run_command(self, api: FakeLibpq) -> None:
        check._command(
            api,
            7,
            "COMMIT",
            "COMMIT",
            check.TRANSACTION_IDLE,
            [],
            [],
        )

    def run_select(self, api: FakeLibpq) -> None:
        check._select(
            api,
            7,
            "SELECT * FROM items",
            [["7", "70"]],
            check.TRANSACTION_IDLE,
            [],
            [],
        )

    def run_missing_relation(self, api: FakeLibpq) -> None:
        check._error(
            api,
            7,
            "SELECT * FROM absent_items",
            "42P01",
            'relation "absent_items" does not exist',
            "15",
            check.TRANSACTION_INERROR,
            [],
            [],
        )

    def run_failed_transaction(self, api: FakeLibpq) -> None:
        check._error(
            api,
            7,
            "SELECT * FROM items",
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
            None,
            check.TRANSACTION_INERROR,
            [],
            [],
        )

    def test_command_validator_accepts_valid_result(self) -> None:
        api = FakeLibpq(result_status=check.PGRES_COMMAND_OK, command="COMMIT")
        self.run_command(api)
        self.assertEqual(api.clear_count, 1)

    def test_command_validator_rejects_each_changed_field(self) -> None:
        variants = (
            FakeLibpq(result_status=check.PGRES_TUPLES_OK, command="COMMIT"),
            FakeLibpq(result_status=check.PGRES_COMMAND_OK, command="ROLLBACK"),
            FakeLibpq(
                result_status=check.PGRES_COMMAND_OK,
                command="COMMIT",
                transaction_status=check.TRANSACTION_INTRANS,
            ),
        )
        for api in variants:
            with self.subTest(api=api.__dict__), self.assertRaises(self.failure_types):
                self.run_command(api)

    def test_select_validator_accepts_metadata_and_values(self) -> None:
        api = FakeLibpq(
            result_status=check.PGRES_TUPLES_OK,
            command="SELECT 1",
            descriptor=ROW_DESCRIPTOR,
            rows=[["7", "70"]],
        )
        self.run_select(api)
        self.assertEqual(api.clear_count, 1)

    def test_select_validator_rejects_each_changed_field(self) -> None:
        wrong_descriptor = [dict(field) for field in ROW_DESCRIPTOR]
        wrong_descriptor[1]["type_oid"] = 25
        variants = (
            FakeLibpq(result_status=check.PGRES_COMMAND_OK, command="SELECT 1", descriptor=ROW_DESCRIPTOR, rows=[["7", "70"]]),
            FakeLibpq(result_status=check.PGRES_TUPLES_OK, command="SELECT 2", descriptor=ROW_DESCRIPTOR, rows=[["7", "70"]]),
            FakeLibpq(result_status=check.PGRES_TUPLES_OK, command="SELECT 1", descriptor=wrong_descriptor, rows=[["7", "70"]]),
            FakeLibpq(result_status=check.PGRES_TUPLES_OK, command="SELECT 1", descriptor=ROW_DESCRIPTOR, rows=[["7", "71"]]),
            FakeLibpq(
                result_status=check.PGRES_TUPLES_OK,
                command="SELECT 1",
                transaction_status=check.TRANSACTION_INTRANS,
                descriptor=ROW_DESCRIPTOR,
                rows=[["7", "70"]],
            ),
        )
        for api in variants:
            with self.subTest(api=api.__dict__), self.assertRaises(self.failure_types):
                self.run_select(api)

    def test_missing_relation_validator_accepts_exact_diagnostics(self) -> None:
        api = FakeLibpq(
            result_status=check.PGRES_FATAL_ERROR,
            transaction_status=check.TRANSACTION_INERROR,
            error_fields=MISSING_RELATION_FIELDS,
        )
        self.run_missing_relation(api)
        self.assertEqual(api.clear_count, 1)

    def test_missing_relation_validator_rejects_each_changed_field(self) -> None:
        variants = (
            FakeLibpq(
                result_status=check.PGRES_TUPLES_OK,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields=MISSING_RELATION_FIELDS,
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**MISSING_RELATION_FIELDS, "sqlstate": "42601"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**MISSING_RELATION_FIELDS, "message": "wrong relation"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**MISSING_RELATION_FIELDS, "position": "14"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_IDLE,
                error_fields=MISSING_RELATION_FIELDS,
            ),
        )
        for api in variants:
            with self.subTest(api=api.__dict__), self.assertRaises(self.failure_types):
                self.run_missing_relation(api)

    def test_failed_transaction_validator_checks_25p02_message_and_no_position(self) -> None:
        api = FakeLibpq(
            result_status=check.PGRES_FATAL_ERROR,
            transaction_status=check.TRANSACTION_INERROR,
            error_fields=FAILED_TRANSACTION_FIELDS,
        )
        self.run_failed_transaction(api)
        self.assertEqual(api.clear_count, 1)

    def test_failed_transaction_validator_rejects_each_changed_field(self) -> None:
        variants = (
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**FAILED_TRANSACTION_FIELDS, "sqlstate": "25P01"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**FAILED_TRANSACTION_FIELDS, "message": "wrong transaction"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_INERROR,
                error_fields={**FAILED_TRANSACTION_FIELDS, "position": "15"},
            ),
            FakeLibpq(
                result_status=check.PGRES_FATAL_ERROR,
                transaction_status=check.TRANSACTION_IDLE,
                error_fields=FAILED_TRANSACTION_FIELDS,
            ),
        )
        for api in variants:
            with self.subTest(api=api.__dict__), self.assertRaises(self.failure_types):
                self.run_failed_transaction(api)

    def test_supervisor_reports_client_and_probe_failure_together(self) -> None:
        def client_runner(command: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(command, 1, "connection lost", "libpq failure")

        def server_runner(*_args: Any) -> check.ChildOutcome:
            return check.ChildOutcome(
                "Blood probe",
                "exited",
                returncode=1,
                stderr=b"blood failure: false",
            )

        with tempfile.TemporaryDirectory(prefix="bloodpg-linux-libpq-offline-") as temporary:
            with self.assertRaises(check.LinuxLibpqCheckError) as raised:
                check.run_one_shot(
                    Path("/usr/bin/false"),
                    Path("/unused/libpq.so"),
                    Path(temporary) / "data",
                    "fresh",
                    Path(temporary),
                    client_runner=client_runner,
                    server_runner=server_runner,
                )
        self.assertIn("libpq client: state=exited, returncode=1", str(raised.exception))
        self.assertIn("Blood probe: state=exited, returncode=1", str(raised.exception))
        self.assertIn("blood failure: false", str(raised.exception))

    def test_supervisor_accepts_both_successful_child_outcomes(self) -> None:
        def client_runner(command: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(command, 0, "libpq simple Query passed: fresh\n", "")

        def server_runner(*_args: Any) -> check.ChildOutcome:
            return check.ChildOutcome("Blood probe", "exited", returncode=0)

        with tempfile.TemporaryDirectory(prefix="bloodpg-linux-libpq-offline-") as temporary:
            check.run_one_shot(
                Path("/usr/bin/false"),
                Path("/unused/libpq.so"),
                Path(temporary) / "data",
                "fresh",
                Path(temporary),
                client_runner=client_runner,
                server_runner=server_runner,
            )

    def test_supervisor_reports_both_timeout_outcomes(self) -> None:
        def client_runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            raise subprocess.TimeoutExpired(
                command,
                kwargs["timeout"],
                output=b"partial client output",
                stderr=b"client timed out",
            )

        def server_runner(*_args: Any) -> check.ChildOutcome:
            return check.ChildOutcome(
                "Blood probe",
                "timeout",
                stdout=b"partial probe output",
                stderr=b"probe timed out",
                detail="subprocess.run killed and reaped it",
            )

        with tempfile.TemporaryDirectory(prefix="bloodpg-linux-libpq-offline-") as temporary:
            with self.assertRaises(check.LinuxLibpqCheckError) as raised:
                check.run_one_shot(
                    Path("/usr/bin/false"),
                    Path("/unused/libpq.so"),
                    Path(temporary) / "data",
                    "fresh",
                    Path(temporary),
                    client_runner=client_runner,
                    server_runner=server_runner,
                )
        message = str(raised.exception)
        self.assertIn("libpq client: state=timeout", message)
        self.assertIn("Blood probe: state=timeout", message)
        self.assertIn("partial client output", message)
        self.assertIn("partial probe output", message)

    def test_serve_once_preserves_probe_timeout_output(self) -> None:
        class FakeConnection:
            def __enter__(self) -> FakeConnection:
                return self

            def __exit__(self, *_args: Any) -> None:
                return None

        class FakeListener:
            timeout: float | None = None

            def settimeout(self, timeout: float) -> None:
                self.timeout = timeout

            def accept(self) -> tuple[FakeConnection, None]:
                return FakeConnection(), None

        timeout = subprocess.TimeoutExpired(
            ["probe"],
            check.PROBE_TIMEOUT,
            output=b"partial probe output",
            stderr=b"probe timed out",
        )
        with patch("check.subprocess.run", side_effect=timeout):
            outcome = check._serve_once(FakeListener(), Path("/usr/bin/false"), "fresh", Path("/tmp/data"))
        self.assertEqual(outcome.state, "timeout")
        self.assertEqual(outcome.stdout, b"partial probe output")
        self.assertEqual(outcome.stderr, b"probe timed out")
        self.assertIn("killed and reaped", outcome.detail or "")


if __name__ == "__main__":
    unittest.main()
