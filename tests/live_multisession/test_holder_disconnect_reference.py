"""Offline mutation controls and optional live PostgreSQL holder-disconnect checks."""

from __future__ import annotations

from copy import deepcopy
import json
import os
from pathlib import Path
import struct
import tempfile
import unittest
from typing import Any

import holder_disconnect_reference as holder_reference
import reference_trace


PG_BIN_TEXT = os.environ.get("PG_BIN")
PIDS = {"O": 98, "A": 99, "B": 100}
PROCESS_PID = 4000
TABLE = holder_reference.TABLE
VERIFY_SQL = holder_reference.VERIFY_SQL
BEGIN_SQL = holder_reference.BEGIN_SQL
RESET_SQL = holder_reference.RESET_SQL
HOLDER_UPDATE_SQL = holder_reference.HOLDER_UPDATE_SQL
WAITER_UPDATE_SQL = holder_reference.WAITER_UPDATE_SQL


def _frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _cstring(value: str) -> bytes:
    return value.encode("utf-8") + b"\0"


def _capture(messages: list[tuple[bytes, bytes]]) -> dict[str, object]:
    oracle = reference_trace._load_reference_harness().oracle
    raw = [_frame(kind, payload).hex() for kind, payload in messages]
    return oracle.parse_simple_query_response(oracle.decode_backend_frames(raw))


def _command_capture(tag: str, status: str = "I") -> dict[str, object]:
    return _capture([(b"C", _cstring(tag)), (b"Z", status.encode("ascii"))])


def _select_capture(
    rows: list[list[str]],
    names: list[str],
    status: str = "I",
    command_tag: str | None = None,
) -> dict[str, object]:
    descriptor = bytearray(struct.pack("!H", len(names)))
    for name in names:
        type_oid, type_size = (23, 4) if name in {"id", "value", "pg_backend_pid"} else (25, -1)
        descriptor.extend(_cstring(name))
        descriptor.extend(struct.pack("!IhIhih", 0, 0, type_oid, type_size, -1, 0))

    messages: list[tuple[bytes, bytes]] = [(b"T", bytes(descriptor))]
    for row in rows:
        payload = bytearray(struct.pack("!H", len(row)))
        for value in row:
            encoded = value.encode("utf-8")
            payload.extend(struct.pack("!i", len(encoded)))
            payload.extend(encoded)
        messages.append((b"D", bytes(payload)))
    messages.extend(
        [
            (b"C", _cstring(command_tag or f"SELECT {len(rows)}")),
            (b"Z", status.encode("ascii")),
        ]
    )
    return _capture(messages)


def _show_capture(value: str, name: str) -> dict[str, object]:
    capture = _select_capture([[value]], [name], command_tag="SHOW")
    return capture


def _renumber(events: list[dict[str, object]]) -> list[dict[str, object]]:
    changed = deepcopy(events)
    for sequence, event in enumerate(changed, 1):
        event["sequence"] = sequence
        event["monotonic_ns"] = sequence * 1_000
    return changed


def _write_trace(path: Path, events: list[dict[str, object]]) -> Path:
    normalized = _renumber(events)
    path.write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in normalized),
        encoding="utf-8",
    )
    return path


def _activity_results(events: list[dict[str, object]]) -> list[dict[str, object]]:
    return [
        event
        for event in events
        if event.get("event") == "query_result"
        and event.get("session") == "O"
        and isinstance(event.get("sql"), str)
        and "pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = " in event["sql"]
    ]


def _replace_activity_row(
    events: list[dict[str, object]],
    poll_index: int,
    row: list[str],
) -> None:
    result = _activity_results(events)[poll_index]
    result["response"] = _select_capture(
        [row],
        ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
    )


def _synthetic_trace(
    *,
    method: str = "terminate",
    pids: dict[str, int] | None = None,
    wait_retries: tuple[tuple[str, ...], tuple[str, ...]] = ((), ()),
    absence_retries: int = 0,
    waiter_response_placement: str = "after_absent",
) -> list[dict[str, object]]:
    active_pids = PIDS if pids is None else pids
    events: list[dict[str, object]] = []

    def record(event: str, **fields: object) -> dict[str, object]:
        sequence = len(events) + 1
        item = {"sequence": sequence, "monotonic_ns": sequence * 1_000, "event": event, **fields}
        events.append(item)
        return item

    def query_send(session: str, sql: str, pid: int | None = None) -> None:
        record("query_sent", session=session, sql=sql, **({} if pid is None else {"pid": pid}))

    def query_result(session: str, sql: str, capture: dict[str, object], pid: int | None = None) -> dict[str, object]:
        return record(
            "query_result",
            session=session,
            sql=sql,
            response=capture,
            **({} if pid is None else {"pid": pid}),
        )

    record("server_process_spawned", details={"process_pid": PROCESS_PID})
    record("server_ready", pid=active_pids["O"], details={"process_pid": PROCESS_PID})
    for session in ("O", "A", "B"):
        sql = "SELECT pg_backend_pid()"
        query_send(session, sql)
        query_result(session, sql, _select_capture([[str(active_pids[session])]], ["pg_backend_pid"]))
        record("backend_identity", session=session, pid=active_pids[session])

    identity_sql = (
        "SELECT pid::text, application_name FROM pg_stat_activity WHERE pid IN "
        f"({active_pids['O']}, {active_pids['A']}, {active_pids['B']}) ORDER BY pid"
    )
    identity_rows = [
        [str(pid), f"bloodpg-m4-{session}"]
        for session, pid in sorted(active_pids.items(), key=lambda item: str(item[1]))
    ]
    setup_queries = (
        (identity_sql, _select_capture(identity_rows, ["pid", "application_name"])),
        ("SHOW server_version", _show_capture("18.6", "server_version")),
        ("SHOW server_version_num", _show_capture("180006", "server_version_num")),
        ("CREATE SCHEMA bloodpg_multisession", _command_capture("CREATE SCHEMA")),
        (f"CREATE TABLE {TABLE} (id int4 PRIMARY KEY, value int4 NOT NULL)", _command_capture("CREATE TABLE")),
        (f"INSERT INTO {TABLE} (id, value) VALUES (1, 10), (2, 200)", _command_capture("INSERT 0 2")),
        (VERIFY_SQL, _select_capture([["1", "10"], ["2", "200"]], ["id", "value"])),
    )
    for sql, capture in setup_queries:
        query_send("O", sql, active_pids["O"])
        query_result("O", sql, capture, active_pids["O"])
    for sql in RESET_SQL:
        query_send("O", sql, active_pids["O"])
        query_result("O", sql, _command_capture("UPDATE 1"), active_pids["O"])

    query_send("A", BEGIN_SQL, active_pids["A"])
    query_result("A", BEGIN_SQL, _command_capture("BEGIN", "T"), active_pids["A"])
    query_send("A", HOLDER_UPDATE_SQL, active_pids["A"])
    query_result("A", HOLDER_UPDATE_SQL, _command_capture("UPDATE 1", "T"), active_pids["A"])
    query_send("B", BEGIN_SQL, active_pids["B"])
    query_result("B", BEGIN_SQL, _command_capture("BEGIN", "T"), active_pids["B"])
    query_send("B", WAITER_UPDATE_SQL, active_pids["B"])

    activity_sql = (
        "SELECT pid::text, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''), "
        f"query, pg_blocking_pids(pid)::text FROM pg_stat_activity WHERE pid = {active_pids['B']}"
    )
    previous_b_query = BEGIN_SQL
    for sample_name, preliminary_kinds in zip(
        holder_reference.WAIT_SAMPLE_NAMES,
        wait_retries,
        strict=True,
    ):
        last_capture: dict[str, object] | None = None
        for retry_kind in (*preliminary_kinds, "locked"):
            if retry_kind == "locked":
                row = [
                    str(active_pids["B"]),
                    "active",
                    "Lock",
                    "transactionid",
                    WAITER_UPDATE_SQL,
                    f"{{{active_pids['A']}}}",
                ]
            elif retry_kind == "queue-visible":
                row = [
                    str(active_pids["B"]),
                    "active",
                    "",
                    "",
                    WAITER_UPDATE_SQL,
                    f"{{{active_pids['A']}}}",
                ]
            elif retry_kind == "active":
                row = [str(active_pids["B"]), "active", "", "", WAITER_UPDATE_SQL, "{}"]
            elif retry_kind == "idle":
                row = [
                    str(active_pids["B"]),
                    "idle in transaction",
                    "Client",
                    "ClientRead",
                    previous_b_query,
                    "{}",
                ]
            else:
                raise ValueError(f"unknown wait retry kind {retry_kind!r}")
            query_send("O", activity_sql, active_pids["O"])
            last_capture = _select_capture(
                [row],
                ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
            )
            query_result("O", activity_sql, last_capture, active_pids["O"])
        assert last_capture is not None
        record(
            "blocker_verified",
            session="O",
            pid=active_pids["O"],
            sql=activity_sql,
            response=last_capture,
            details={
                "sample_name": sample_name,
                "holder_pid": active_pids["A"],
                "waiter_pid": active_pids["B"],
                "blockers": [active_pids["A"]],
                "wait_event": "transactionid",
                "query": WAITER_UPDATE_SQL,
            },
        )

    intent_details = {
        "method": method,
        "last_ready_status": "T",
        "terminate_frame_expected": method == "terminate",
        "timeout_seconds": 2.0,
    }
    record(
        "holder_disconnect_intent",
        session="A",
        pid=active_pids["A"],
        details=intent_details,
    )
    record(
        "holder_disconnect_complete",
        session="A",
        pid=active_pids["A"],
        details={
            "method": method,
            "last_ready_status": "T",
            "local_socket_closed": True,
            "terminate_frame_sent": method == "terminate",
            "terminate_frame_hex": "5800000004" if method == "terminate" else None,
        },
    )

    holder_sql = f"SELECT pid::text FROM pg_stat_activity WHERE pid = {active_pids['A']}"
    for _ in range(absence_retries):
        query_send("O", holder_sql, active_pids["O"])
        query_result(
            "O",
            holder_sql,
            _select_capture([[str(active_pids["A"])]], ["pid"]),
            active_pids["O"],
        )
    query_send("O", holder_sql, active_pids["O"])
    empty_pid_capture = _select_capture([], ["pid"])
    query_result("O", holder_sql, empty_pid_capture, active_pids["O"])
    record(
        "holder_backend_absent",
        session="O",
        pid=active_pids["O"],
        sql=holder_sql,
        response=empty_pid_capture,
        details={"disconnected_holder_pid": active_pids["A"]},
    )

    waiter_result = {
        "event": "query_result",
        "session": "B",
        "pid": active_pids["B"],
        "sql": WAITER_UPDATE_SQL,
        "response": _command_capture("UPDATE 1", "T"),
    }
    query_send("O", VERIFY_SQL, active_pids["O"])
    baseline_capture = _select_capture([["1", "10"], ["2", "200"]], ["id", "value"])
    query_result("O", VERIFY_SQL, baseline_capture, active_pids["O"])
    record(
        "holder_disconnect_precommit_baseline_verified",
        session="O",
        pid=active_pids["O"],
        sql=VERIFY_SQL,
        response=baseline_capture,
        details={
            "rows": [["1", "10"], ["2", "200"]],
            "holder_uncommitted_effect_absent": True,
            "waiter_update_uncommitted": True,
        },
    )
    query_send("B", "COMMIT", active_pids["B"])
    query_result("B", "COMMIT", _command_capture("COMMIT", "I"), active_pids["B"])
    query_send("O", VERIFY_SQL, active_pids["O"])
    final_capture = _select_capture([["1", "20"], ["2", "200"]], ["id", "value"])
    final_result = query_result("O", VERIFY_SQL, final_capture, active_pids["O"])
    record(
        "holder_disconnect_final_rows_verified",
        session="O",
        pid=active_pids["O"],
        sql=VERIFY_SQL,
        response=final_capture,
        details={"rows": [["1", "20"], ["2", "200"]]},
    )

    if waiter_response_placement == "before_intent":
        target = next(event for event in events if event["event"] == "holder_disconnect_intent")
    elif waiter_response_placement == "before_complete":
        target = next(event for event in events if event["event"] == "holder_disconnect_complete")
    elif waiter_response_placement == "after_complete":
        target = next(
            event
            for event in events
            if event["event"] == "query_sent" and event.get("sql") == holder_sql
        )
    elif waiter_response_placement == "between_pid_send_result":
        pid_send = next(
            event
            for event in events
            if event["event"] == "query_sent" and event.get("sql") == holder_sql
        )
        target = next(
            event
            for event in events[events.index(pid_send) + 1 :]
            if event["event"] == "query_result" and event.get("sql") == holder_sql
        )
    elif waiter_response_placement == "after_absent":
        verify_sends = [
            event
            for event in events
            if event["event"] == "query_sent" and event.get("session") == "O" and event.get("sql") == VERIFY_SQL
        ]
        target = verify_sends[1]
    else:
        raise ValueError(f"unknown waiter response placement {waiter_response_placement!r}")
    events.insert(events.index(target), waiter_result)

    record("server_stop_requested", details={"signal": "SIGINT", "process_pid": PROCESS_PID})
    record(
        "server_stopped_verified",
        details={
            "process_pid": PROCESS_PID,
            "process_returncode": 0,
            "postmaster_pid_file_absent": True,
        },
    )
    record(
        "cleanup_complete",
        details={
            "server_launch_attempted": True,
            "server_process_pid": PROCESS_PID,
            "server_process_returncode": 0,
            "cleanup_errors": 0,
        },
    )
    return _renumber(events)


class HolderDisconnectReferenceTests(unittest.TestCase):
    def extract(self, events: list[dict[str, object]], method: str = "terminate") -> holder_reference.HolderDisconnectReference:
        with tempfile.TemporaryDirectory() as temporary:
            trace_path = _write_trace(Path(temporary) / "trace.jsonl", events)
            return holder_reference.extract_holder_disconnect_reference(trace_path, method)  # type: ignore[arg-type]

    def test_extracts_exact_reference_evidence_and_mixed_width_identity_order(self) -> None:
        result = self.extract(_synthetic_trace())
        report = result.as_dict()
        self.assertEqual(result.server_version, "18.6")
        self.assertEqual(result.server_version_num, "180006")
        self.assertEqual(result.backend_pids, PIDS)
        self.assertEqual(len(result.query_pairs), 22)
        self.assertEqual([sample.name for sample in result.wait_samples], list(holder_reference.WAIT_SAMPLE_NAMES))
        identity = next(pair for pair in result.query_pairs if "application_name" in pair.sql)
        self.assertEqual(identity.capture["rows"], [["100", "bloodpg-m4-B"], ["98", "bloodpg-m4-O"], ["99", "bloodpg-m4-A"]])
        self.assertEqual(result.precommit_baseline.capture["rows"], [["1", "10"], ["2", "200"]])
        self.assertEqual(result.final_rows.capture["rows"], [["1", "20"], ["2", "200"]])
        self.assertEqual(report["query_pair_count"], 22)
        json.dumps(report)

    def test_rejects_numeric_order_for_mixed_width_identity_crosscheck(self) -> None:
        events = _synthetic_trace()
        identity_result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and isinstance(event.get("sql"), str)
            and "application_name" in event["sql"]
        )
        capture = identity_result["response"]
        capture["rows"] = [
            [str(pid), f"bloodpg-m4-{session}"]
            for session, pid in sorted(PIDS.items(), key=lambda item: item[1])
        ]
        capture["raw_backend_frames"] = _select_capture(
            capture["rows"], ["pid", "application_name"]
        )["raw_backend_frames"]
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "observer identity query"):
            self.extract(events)

    def test_accepts_all_post_intent_waiter_completion_races(self) -> None:
        for placement in ("before_complete", "after_complete", "between_pid_send_result", "after_absent"):
            with self.subTest(placement=placement):
                result = self.extract(_synthetic_trace(waiter_response_placement=placement))
                self.assertEqual(result.waiter_update.capture["command"], "UPDATE 1")

    def test_preserves_every_activity_and_disappearance_retry(self) -> None:
        trace = _synthetic_trace(
            wait_retries=(("idle", "active"), ("active",)),
            absence_retries=2,
            waiter_response_placement="between_pid_send_result",
        )
        result = self.extract(trace)
        self.assertEqual([len(sample.polls) for sample in result.wait_samples], [3, 2])
        self.assertEqual(len(result.backend_absence_polls), 3)
        self.assertEqual(
            [poll.capture["rows"] for poll in result.backend_absence_polls],
            [[['99']], [['99']], []],
        )
        self.assertEqual(len(result.query_pairs), 27)

    def test_accepts_queue_visible_preliminary_poll_before_two_lock_proofs(self) -> None:
        result = self.extract(_synthetic_trace(wait_retries=(("queue-visible",), ())))

        self.assertEqual([len(sample.polls) for sample in result.wait_samples], [2, 1])
        preliminary = result.wait_samples[0].polls[0].capture["rows"][0]
        self.assertEqual(
            preliminary,
            [str(PIDS["B"]), "active", "", "", WAITER_UPDATE_SQL, f"{{{PIDS['A']}}}"],
        )
        self.assertTrue(result.wait_samples[0].polls[0].capture["raw_backend_frames"])
        for sample in result.wait_samples:
            confirmed = sample.polls[-1].capture["rows"][0]
            self.assertEqual(confirmed[2:4], ["Lock", "transactionid"])
            self.assertEqual(confirmed[5], f"{{{PIDS['A']}}}")

    def test_rejects_misidentified_queue_visible_preliminary_polls(self) -> None:
        valid_row = [
            str(PIDS["B"]),
            "active",
            "",
            "",
            WAITER_UPDATE_SQL,
            f"{{{PIDS['A']}}}",
        ]
        invalid_rows = {
            "wrong blocker": [*valid_row[:5], f"{{{PIDS['O']}}}"],
            "extra blocker": [*valid_row[:5], f"{{{PIDS['A']},{PIDS['O']}}}"],
            "wrong waiter": [str(PIDS["O"]), *valid_row[1:]],
            "wrong query": [*valid_row[:4], BEGIN_SQL, valid_row[5]],
        }
        for label, row in invalid_rows.items():
            with self.subTest(label=label):
                events = _synthetic_trace(wait_retries=(("queue-visible",), ()))
                _replace_activity_row(events, 0, row)
                with self.assertRaises(holder_reference.HolderDisconnectReferenceError):
                    self.extract(events)

    def test_rejects_queue_visible_poll_as_the_final_lock_proof(self) -> None:
        events = _synthetic_trace(wait_retries=(("queue-visible",), ()))
        _replace_activity_row(
            events,
            1,
            [
                str(PIDS["B"]),
                "active",
                "",
                "",
                WAITER_UPDATE_SQL,
                f"{{{PIDS['A']}}}",
            ],
        )
        with self.assertRaisesRegex(
            holder_reference.HolderDisconnectReferenceError,
            "final poll did not prove the PostgreSQL lock wait",
        ):
            self.extract(events)

    def test_requires_transactionid_for_each_named_lock_proof(self) -> None:
        events = _synthetic_trace(wait_retries=(("queue-visible",), ()))
        capture = _select_capture(
            [[str(PIDS["B"]), "active", "Lock", "tuple", WAITER_UPDATE_SQL, f"{{{PIDS['A']}}}"]],
            ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
        )
        _activity_results(events)[1]["response"] = capture
        proof = next(
            event
            for event in events
            if event.get("event") == "blocker_verified"
            and event.get("details", {}).get("sample_name") == holder_reference.WAIT_SAMPLE_NAMES[0]
        )
        proof["response"] = deepcopy(capture)
        proof["details"]["wait_event"] = "tuple"

        with self.assertRaisesRegex(
            holder_reference.HolderDisconnectReferenceError,
            "lock wait event must be transactionid",
        ):
            self.extract(events)

    def test_rejects_waiter_response_before_disconnect_intent(self) -> None:
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "before holder disconnect intent"):
            self.extract(_synthetic_trace(waiter_response_placement="before_intent"))

    def test_rejects_method_mismatch_and_bad_terminate_frame(self) -> None:
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "intent fields"):
            self.extract(_synthetic_trace(method="socket-close"), method="terminate")
        events = _synthetic_trace()
        complete = next(event for event in events if event.get("event") == "holder_disconnect_complete")
        complete["details"]["terminate_frame_hex"] = "5800000005"
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "completion fields"):
            self.extract(events)

    def test_rejects_missing_or_misordered_named_wait_proofs(self) -> None:
        missing = [event for event in _synthetic_trace() if event.get("event") != "blocker_verified"]
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "two blocker_verified"):
            self.extract(missing)

        reordered = _synthetic_trace()
        blocker_events = [event for event in reordered if event.get("event") == "blocker_verified"]
        blocker_events[0]["details"]["sample_name"], blocker_events[1]["details"]["sample_name"] = (
            blocker_events[1]["details"]["sample_name"],
            blocker_events[0]["details"]["sample_name"],
        )
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "missing or out of order"):
            self.extract(reordered)

    def test_rejects_corrupted_retry_and_duplicate_event_envelopes(self) -> None:
        retry_events = _synthetic_trace(wait_retries=(("active",), ()))
        retry_result = next(
            event
            for event in retry_events
            if event.get("event") == "query_result"
            and event.get("session") == "O"
            and isinstance(event.get("sql"), str)
            and "pg_blocking_pids" in event["sql"]
            and isinstance(event.get("response", {}).get("rows"), list)
            and len(event["response"]["rows"]) == 1
            and event["response"]["rows"][0][0] == str(PIDS["B"])
            and event["response"]["rows"][0][2] == ""
        )
        retry_result["response"]["raw_backend_frames"] = []
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "raw backend frames"):
            self.extract(retry_events)

        events = _synthetic_trace()
        blocker = next(event for event in events if event.get("event") == "blocker_verified")
        blocker["response"] = _select_capture(
            [["100", "active", "Lock", "transactionid", WAITER_UPDATE_SQL, "{99}"]],
            ["pid", "state", "coalesce", "coalesce", "query", "pg_blocking_pids"],
            command_tag="SELECT 0",
        )
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "differs from its paired"):
            self.extract(events)

    def test_rejects_duplicate_or_out_of_order_setup_identity(self) -> None:
        duplicate = _synthetic_trace()
        identity_event = next(event for event in duplicate if event.get("event") == "backend_identity")
        duplicate.insert(duplicate.index(identity_event) + 1, deepcopy(identity_event))
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "duplicate backend identity"):
            self.extract(duplicate)

        reordered = _synthetic_trace()
        a_identity = next(
            event
            for event in reordered
            if event.get("event") == "backend_identity" and event.get("session") == "A"
        )
        b_identity = next(
            event
            for event in reordered
            if event.get("event") == "backend_identity" and event.get("session") == "B"
        )
        reordered.remove(a_identity)
        reordered.insert(reordered.index(b_identity) + 1, a_identity)
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "backend_identity records"):
            self.extract(reordered)

    def test_rejects_commit_before_baseline_and_wrong_final_rows(self) -> None:
        early_commit = _synthetic_trace()
        commit_send = next(
            event
            for event in early_commit
            if event.get("event") == "query_sent" and event.get("session") == "B" and event.get("sql") == "COMMIT"
        )
        commit_result = next(
            event
            for event in early_commit
            if event.get("event") == "query_result" and event.get("session") == "B" and event.get("sql") == "COMMIT"
        )
        baseline_send = [
            event
            for event in early_commit
            if event.get("event") == "query_sent" and event.get("session") == "O" and event.get("sql") == VERIFY_SQL
        ][1]
        early_commit.remove(commit_send)
        early_commit.remove(commit_result)
        insertion = early_commit.index(baseline_send)
        early_commit[insertion:insertion] = [commit_send, commit_result]
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "out of order"):
            self.extract(early_commit)

        wrong_final = _synthetic_trace()
        final = next(
            event
            for event in wrong_final
            if event.get("event") == "query_result" and event.get("session") == "O" and event.get("sql") == VERIFY_SQL
            and event.get("response", {}).get("rows") == [["1", "20"], ["2", "200"]]
        )
        final["response"] = _select_capture([["1", "11"], ["2", "200"]], ["id", "value"])
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "final rows do not contain"):
            self.extract(wrong_final)

    def test_rejects_nonempty_final_absence_poll_and_unbounded_cleanup(self) -> None:
        events = _synthetic_trace()
        pid_query_result = next(
            event
            for event in events
            if event.get("event") == "query_result"
            and event.get("session") == "O"
            and isinstance(event.get("sql"), str)
            and event["sql"].startswith("SELECT pid::text FROM pg_stat_activity")
            and event.get("response", {}).get("rows") == []
        )
        pid_query_result["response"] = _select_capture([[str(PIDS["A"])]], ["pid"])
        absent = next(event for event in events if event.get("event") == "holder_backend_absent")
        absent["response"] = pid_query_result["response"]
        with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "never observed backend absence"):
            self.extract(events)

        slow = _synthetic_trace()
        stop = next(event for event in slow if event.get("event") == "server_stop_requested")
        stopped = next(event for event in slow if event.get("event") == "server_stopped_verified")
        cleanup = next(event for event in slow if event.get("event") == "cleanup_complete")
        stop_time = stop["monotonic_ns"]
        stopped["monotonic_ns"] = stop_time + 25_000_000_001
        cleanup["monotonic_ns"] = stop_time + 25_000_001_001
        with tempfile.TemporaryDirectory() as temporary:
            trace_path = Path(temporary) / "unbounded-cleanup.jsonl"
            trace_path.write_text(
                "".join(json.dumps(event, sort_keys=True) + "\n" for event in slow),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(holder_reference.HolderDisconnectReferenceError, "shutdown.*elapsed time"):
                holder_reference.extract_holder_disconnect_reference(trace_path, "terminate")


@unittest.skipUnless(PG_BIN_TEXT, "set PG_BIN to run private PostgreSQL holder-disconnect references")
class LiveHolderDisconnectReferenceTests(unittest.TestCase):
    def test_extracts_both_private_postgresql_disconnect_methods(self) -> None:
        assert PG_BIN_TEXT is not None
        pg_bin = Path(PG_BIN_TEXT).expanduser().resolve()
        harness = reference_trace._load_reference_harness()
        for method in ("terminate", "socket-close"):
            with self.subTest(method=method):
                evidence_dir = Path(tempfile.mkdtemp(prefix=f"bloodpg-ms-disconnect-extract-{method}-"))
                evidence_dir.chmod(0o700)
                harness.write_json(
                    evidence_dir / "manifest.json",
                    {
                        "format_version": 1,
                        "oracle": "PostgreSQL 18.6",
                        "source_license": "PostgreSQL License",
                        "scope": "private PostgreSQL holder-disconnect reference only; no BloodPG behavior claim",
                        "disconnect_method": method,
                        "startup_backend_key_data": "discarded by Session",
                    },
                )
                try:
                    harness.run_live(
                        pg_bin,
                        evidence_dir,
                        schedule_set="holder-disconnect",
                        holder_disconnect=method,
                    )
                    result = holder_reference.extract_holder_disconnect_reference(
                        evidence_dir / "trace.jsonl",
                        method,  # type: ignore[arg-type]
                    )
                except BaseException as error:
                    harness.write_failure(evidence_dir, error)
                    print(f"private holder-disconnect extractor evidence: {evidence_dir}", flush=True)
                    raise
                self.assertEqual(result.expected_method, method)
                self.assertEqual(result.server_version_num, "180006")
                print(
                    f"private holder-disconnect extraction method={method} "
                    f"holder_pid={result.backend_pids['A']} waiter_pid={result.backend_pids['B']} "
                    f"queries={len(result.query_pairs)} trace={evidence_dir / 'trace.jsonl'}",
                    flush=True,
                )


if __name__ == "__main__":
    unittest.main()
