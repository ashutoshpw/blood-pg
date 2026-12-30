#!/usr/bin/env python3
"""Compare committed Linux DELETE histories with private PostgreSQL 18.6."""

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
import re
import subprocess
import sys
from types import ModuleType
from typing import Any
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
ORACLE_CHECK_PATH = ROOT / "tests" / "linux_history_oracle" / "check.py"
SEEDS = (3, 13, 29)
TABLE_NAME = "history"


class CheckError(RuntimeError):
    """An actionable failure in this owner-slice check."""


@dataclass(frozen=True)
class Statement:
    label: str
    sql: str
    action: str
    row: tuple[int, int] | None = None
    target_id: int | None = None


@dataclass(frozen=True)
class Session:
    name: str
    mode: str
    statements: tuple[Statement, ...]
    dirty_data: bool = False
    read_only_reopen: bool = False


@dataclass(frozen=True)
class ExpectedReply:
    command: str
    ready_status: str
    rows: Counter[tuple[int, int]] | None = None


@dataclass(frozen=True)
class CheckedObservation:
    command: str
    ready_status: str
    row_count: int | None
    row_multiset: tuple[tuple[int, int, int], ...]


@dataclass(frozen=True)
class ReopenBaseline:
    control: bytes
    wal: bytes
    data: bytes


def fail(message: str) -> None:
    raise CheckError(message)


def _load_module(name: str, path: Path) -> ModuleType:
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    if spec is None:
        fail(f"cannot load merged Linux history oracle helper at {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    loader.exec_module(module)
    return module


oracle = _load_module("bloodpg_linux_delete_history_oracle", ORACLE_CHECK_PATH)
history = oracle.history
process_ledger_linux = oracle.process_ledger_linux


class ExpectedLedger:
    """Independent multiset model of acknowledged int4 DML and transactions."""

    def __init__(self) -> None:
        self.committed: Counter[tuple[int, int]] = Counter()
        self.transaction_rows: Counter[tuple[int, int]] | None = None
        self.rollback_rows: Counter[tuple[int, int]] | None = None

    @property
    def in_transaction(self) -> bool:
        return self.transaction_rows is not None

    def _visible(self) -> Counter[tuple[int, int]]:
        return self.transaction_rows if self.transaction_rows is not None else self.committed

    def apply(self, statement: Statement) -> ExpectedReply:
        action = statement.action
        status = "T" if self.in_transaction else "I"

        if action == "create":
            return ExpectedReply("CREATE TABLE", status)

        if action == "begin":
            if self.in_transaction:
                fail(f"expected model received nested BEGIN at {statement.label}")
            self.rollback_rows = self.committed.copy()
            self.transaction_rows = self.committed.copy()
            return ExpectedReply("BEGIN", "T")

        if action == "insert":
            if statement.row is None:
                fail(f"expected model lacks insert row at {statement.label}")
            self._visible()[statement.row] += 1
            if not self.in_transaction:
                self.committed = self._visible().copy()
            return ExpectedReply("INSERT 0 1", "T" if self.in_transaction else "I")

        if action == "delete":
            if statement.target_id is None:
                fail(f"expected model lacks delete predicate at {statement.label}")
            rows = self._visible()
            deleted = sum(count for (row_id, _amount), count in rows.items() if row_id == statement.target_id)
            for row in tuple(rows):
                if row[0] == statement.target_id:
                    del rows[row]
            if not self.in_transaction:
                self.committed = rows.copy()
            return ExpectedReply(f"DELETE {deleted}", "T" if self.in_transaction else "I")

        if action == "select":
            rows = self._visible().copy()
            return ExpectedReply(f"SELECT {sum(rows.values())}", status, rows)

        if action == "commit":
            if self.transaction_rows is None:
                fail(f"expected model received COMMIT outside a transaction at {statement.label}")
            self.committed = self.transaction_rows.copy()
            self.transaction_rows = None
            self.rollback_rows = None
            return ExpectedReply("COMMIT", "I")

        if action == "rollback":
            if self.transaction_rows is None or self.rollback_rows is None:
                fail(f"expected model received ROLLBACK outside a transaction at {statement.label}")
            self.committed = self.rollback_rows.copy()
            self.transaction_rows = None
            self.rollback_rows = None
            return ExpectedReply("ROLLBACK", "I")

        fail(f"unknown expected-model action {action!r} at {statement.label}")

    def play(self, session: Session) -> dict[str, ExpectedReply]:
        expected = {statement.label: self.apply(statement) for statement in session.statements}
        if self.in_transaction:
            fail(f"scenario left a transaction open after session {session.name}")
        return expected


def _statement(
    label: str,
    action: str,
    sql: str,
    *,
    row: tuple[int, int] | None = None,
    target_id: int | None = None,
) -> Statement:
    return Statement(label, sql, action, row=row, target_id=target_id)


def build_scenario(seed: int) -> tuple[Session, ...]:
    base = seed * 1_000 + 100
    duplicate_id = base + 7
    duplicate_a = (duplicate_id, base + 70)
    duplicate_b = (duplicate_id, base + 71)
    survivor = (base + 8, base + 80)
    absent_id = base + 99
    table_select = f"SELECT id, amount FROM {TABLE_NAME}"

    return (
        Session(
            "seed-duplicate-rows",
            "fresh",
            (
                _statement("create-table", "create", f"CREATE TABLE {TABLE_NAME} (id int4, amount int4)"),
                _statement("insert-duplicate-first", "insert", f"INSERT INTO {TABLE_NAME} (id, amount) VALUES ({duplicate_a[0]}, {duplicate_a[1]})", row=duplicate_a),
                _statement("insert-duplicate-identical", "insert", f"INSERT INTO {TABLE_NAME} (id, amount) VALUES ({duplicate_a[0]}, {duplicate_a[1]})", row=duplicate_a),
                _statement("insert-duplicate-distinct", "insert", f"INSERT INTO {TABLE_NAME} (id, amount) VALUES ({duplicate_b[0]}, {duplicate_b[1]})", row=duplicate_b),
                _statement("insert-survivor", "insert", f"INSERT INTO {TABLE_NAME} (id, amount) VALUES ({survivor[0]}, {survivor[1]})", row=survivor),
                _statement("seed-select", "select", table_select),
            ),
        ),
        Session("baseline-clean-reopen", "reopen", (_statement("baseline-select", "select", table_select),), read_only_reopen=True),
        Session(
            "committed-duplicate-delete",
            "reopen",
            (
                _statement("duplicate-delete-begin", "begin", "BEGIN"),
                _statement("delete-all-matching-duplicates", "delete", f"DELETE FROM {TABLE_NAME} WHERE id = {duplicate_id}", target_id=duplicate_id),
                _statement("duplicate-delete-commit", "commit", "COMMIT"),
                _statement("delete-no-matches", "delete", f"DELETE FROM {TABLE_NAME} WHERE id = {absent_id}", target_id=absent_id),
                _statement("after-duplicate-delete-select", "select", table_select),
            ),
        ),
        Session("duplicate-delete-clean-reopen", "reopen", (_statement("duplicate-delete-clean-select", "select", table_select),), read_only_reopen=True),
        Session("duplicate-delete-dirty-reopen", "reopen", (_statement("duplicate-delete-dirty-select", "select", table_select),), dirty_data=True, read_only_reopen=True),
        Session(
            "rolled-back-delete",
            "reopen",
            (
                _statement("rollback-begin", "begin", "BEGIN"),
                _statement("rollback-delete", "delete", f"DELETE FROM {TABLE_NAME} WHERE id = {survivor[0]}", target_id=survivor[0]),
                _statement("rollback-staged-empty-select", "select", table_select),
                _statement("delete-rollback", "rollback", "ROLLBACK"),
                _statement("rollback-restored-select", "select", table_select),
            ),
        ),
        Session("rollback-clean-reopen", "reopen", (_statement("rollback-clean-select", "select", table_select),), read_only_reopen=True),
        Session("rollback-dirty-reopen", "reopen", (_statement("rollback-dirty-select", "select", table_select),), dirty_data=True, read_only_reopen=True),
        Session(
            "committed-delete-to-empty",
            "reopen",
            (
                _statement("empty-delete-begin", "begin", "BEGIN"),
                _statement("delete-last-row", "delete", f"DELETE FROM {TABLE_NAME} WHERE id = {survivor[0]}", target_id=survivor[0]),
                _statement("empty-delete-commit", "commit", "COMMIT"),
                _statement("after-delete-empty-select", "select", table_select),
            ),
        ),
        Session("empty-clean-reopen", "reopen", (_statement("empty-clean-select", "select", table_select),), read_only_reopen=True),
        Session("empty-dirty-reopen", "reopen", (_statement("empty-dirty-select", "select", table_select),), dirty_data=True, read_only_reopen=True),
        Session(
            "reinsert-after-empty",
            "reopen",
            (
                _statement("reinsert-deleted-row", "insert", f"INSERT INTO {TABLE_NAME} (id, amount) VALUES ({survivor[0]}, {survivor[1]})", row=survivor),
                _statement("after-reinsert-select", "select", table_select),
            ),
        ),
        Session("reinsert-clean-reopen", "reopen", (_statement("reinsert-clean-select", "select", table_select),), read_only_reopen=True),
        Session("reinsert-dirty-reopen", "reopen", (_statement("reinsert-dirty-select", "select", table_select),), dirty_data=True, read_only_reopen=True),
    )


def _counter_from_capture(rows: list[list[str | None]], context: str) -> Counter[tuple[int, int]]:
    result: Counter[tuple[int, int]] = Counter()
    for row in rows:
        if len(row) != 2 or row[0] is None or row[1] is None:
            fail(f"{context}: expected two non-NULL int4 values, got {row!r}")
        try:
            result[(int(row[0]), int(row[1]))] += 1
        except ValueError as error:
            fail(f"{context}: expected integer row values, got {row!r}: {error}")
    return result


def validate_expected_reply(raw: bytes, expected: ExpectedReply, context: str) -> CheckedObservation:
    capture, _frames = oracle._capture(raw, context)
    if capture["error"] is not None:
        fail(f"{context}: expected success but got ErrorResponse {capture['error']!r}")
    if capture["command"] != expected.command:
        fail(f"{context}: independent command count expected {expected.command!r}, got {capture['command']!r}")
    actual_status = capture["protocol"]["ready_status"]
    if actual_status != expected.ready_status:
        fail(f"{context}: independent ReadyForQuery status expected {expected.ready_status!r}, got {actual_status!r}")
    if expected.rows is None:
        if capture["rows"]:
            fail(f"{context}: non-SELECT command returned rows {capture['rows']!r}")
        return CheckedObservation(capture["command"], actual_status, None, ())
    actual_rows = _counter_from_capture(capture["rows"], context)
    if actual_rows != expected.rows:
        fail(f"{context}: independent row multiset expected {expected.rows!r}, got {actual_rows!r}")
    return CheckedObservation(
        capture["command"],
        actual_status,
        sum(actual_rows.values()),
        tuple((row_id, amount, count) for (row_id, amount), count in sorted(actual_rows.items())),
    )


def require_exact_repair_image(expected: bytes, actual: bytes, context: str) -> None:
    if expected == actual:
        return
    common_length = min(len(expected), len(actual))
    mismatch_offset = next(
        (index for index in range(common_length) if expected[index] != actual[index]),
        common_length,
    )
    if mismatch_offset < common_length:
        detail = (
            f"byte {mismatch_offset} expected 0x{expected[mismatch_offset]:02x}, "
            f"got 0x{actual[mismatch_offset]:02x}"
        )
    else:
        detail = f"length expected {len(expected)}, got {len(actual)}"
    fail(f"{context}: repaired data differs from the clean baseline at {detail}")


def _delete_count(observation: CheckedObservation, context: str) -> int:
    match = re.fullmatch(r"DELETE (\d+)", observation.command)
    if match is None:
        fail(f"{context}: checked observation has non-DELETE tag {observation.command!r}")
    return int(match.group(1))


def _select_row_count(observation: CheckedObservation, context: str) -> int:
    if observation.row_count is None:
        fail(f"{context}: checked observation is not a SELECT")
    return observation.row_count


def summarize_checked_observations(observations: dict[str, CheckedObservation]) -> dict[str, Any]:
    duplicate_delete = observations["delete-all-matching-duplicates"]
    zero_match_delete = observations["delete-no-matches"]
    rollback_rows = observations["rollback-restored-select"]
    empty_rows = observations["after-delete-empty-select"]
    reinserted_rows = observations["after-reinsert-select"]
    return {
        "duplicate_delete_command": duplicate_delete.command,
        "duplicate_delete_rows": _delete_count(duplicate_delete, "duplicate delete summary"),
        "zero_match_delete_command": zero_match_delete.command,
        "zero_match_delete_rows": _delete_count(zero_match_delete, "zero-match delete summary"),
        "rollback_visible_rows": _select_row_count(rollback_rows, "rollback summary"),
        "empty_state_rows": _select_row_count(empty_rows, "empty-state summary"),
        "reinserted_rows": _select_row_count(reinserted_rows, "reinsert summary"),
    }


def _mark_comparison_failure(evidence_dir: Path, seed: int, name: str, error: BaseException) -> None:
    evidence_path = evidence_dir / f"seed-{seed}-{name}.json"
    try:
        artifact = json.loads(evidence_path.read_text(encoding="utf-8"))
        artifact["probe"]["validation_error"] = f"differential/model comparison failed: {error}"
        with evidence_path.open("w", encoding="utf-8") as output:
            json.dump(artifact, output, ensure_ascii=False, indent=2, sort_keys=True)
            output.write("\n")
        evidence_path.chmod(0o600)
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as preserve_error:
        raise CheckError(
            f"comparison failed ({error}); could not annotate the preserved raw session at "
            f"{evidence_path}: {preserve_error}"
        ) from preserve_error


def _assert_session(
    *,
    seed: int,
    session: Session,
    statements: tuple[Statement, ...],
    expected: dict[str, ExpectedReply],
    postgres_responses: tuple[bytes, ...],
    probe_responses: tuple[bytes, ...],
    oid_state: dict[str, int | None],
    evidence_dir: Path,
) -> dict[str, CheckedObservation]:
    checked: dict[str, CheckedObservation] = {}
    try:
        oracle._compare_session(
            seed=seed,
            name=session.name,
            statements=statements,
            postgres_responses=postgres_responses,
            probe_responses=probe_responses,
            oid_state=oid_state,
        )
        for statement, postgres_raw, probe_raw in zip(
            statements, postgres_responses, probe_responses, strict=True
        ):
            wanted = expected[statement.label]
            context = f"seed {seed} {session.name} ({statement.label}: {statement.sql})"
            postgres_observation = validate_expected_reply(
                postgres_raw, wanted, f"{context} PostgreSQL"
            )
            probe_observation = validate_expected_reply(probe_raw, wanted, f"{context} Linux probe")
            if postgres_observation != probe_observation:
                fail(
                    f"{context}: checked PostgreSQL/probe observations differ: "
                    f"{postgres_observation!r} vs {probe_observation!r}"
                )
            checked[statement.label] = probe_observation
    except (oracle.DifferentialMismatch, CheckError) as error:
        _mark_comparison_failure(evidence_dir, seed, session.name, error)
        fail(
            f"seed {seed} {session.name}: {error}; complete raw session evidence preserved at "
            f"{evidence_dir / f'seed-{seed}-{session.name}.json'}"
        )
    return checked


def _check_reopen_files(
    *,
    root: Path,
    session: Session,
    before: Any | None,
    dirty_image: bytes | None,
    baseline: ReopenBaseline | None,
) -> ReopenBaseline | None:
    if not session.read_only_reopen:
        return None
    after = process_ledger_linux.read_layout(root)
    if before is None:
        fail(f"{session.name}: missing pre-reopen filesystem snapshot")
    if before.control != after.control or before.wal != after.wal:
        fail(f"{session.name}: read-only reopen changed committed control or WAL bytes")
    if session.dirty_data:
        if baseline is None:
            fail(f"{session.name}: no clean data image is available for this certified WAL state")
        if before.control != baseline.control or before.wal != baseline.wal:
            fail(f"{session.name}: dirty repair does not share the clean reopen's control/WAL state")
        if dirty_image is None or before.data != dirty_image:
            fail(f"{session.name}: known dirty data was not installed before reopen")
        if dirty_image == baseline.data:
            fail(f"{session.name}: dirty data image matches the clean repaired data baseline")
        require_exact_repair_image(baseline.data, after.data, session.name)
        return baseline
    # A clean reopen may replay newly committed WAL into the derived data file.
    # The clean boundary means this controller did not overwrite that file;
    # the SQL response above is the authority for the recovered state.
    return ReopenBaseline(control=after.control, wal=after.wal, data=after.data)


def _replay_seed(
    executable: Path,
    socket_path: Path,
    user: str,
    private_root: Path,
    evidence_dir: Path,
    seed: int,
) -> dict[str, Any]:
    database = f"blood_delete_seed_{seed}"
    oracle.create_database(socket_path, user, database)
    root = private_root / f"probe-delete-seed-{seed}"
    try:
        process_ledger_linux._create_empty_root(root)
        root = root.resolve(strict=True)
    except process_ledger_linux.CheckError as error:
        fail(f"seed {seed}: cannot create private probe root: {error}")

    sessions = build_scenario(seed)
    ledger = ExpectedLedger()
    oid_state: dict[str, int | None] = {"PostgreSQL": None, "Linux probe": None}
    checked_observations: dict[str, CheckedObservation] = {}
    session_names: list[str] = []
    dirty_reopens = 0
    reopen_baseline: ReopenBaseline | None = None

    for session in sessions:
        expected = ledger.play(session)
        before = process_ledger_linux.read_layout(root) if session.read_only_reopen else None
        dirty_image: bytes | None = None
        if session.dirty_data:
            if before is None:
                fail(f"seed {seed} {session.name}: dirty repair session lacks a file snapshot")
            dirty_image = process_ledger_linux.seed_dirty_data(root)
            dirty_snapshot = process_ledger_linux.read_layout(root)
            if dirty_snapshot.control != before.control or dirty_snapshot.wal != before.wal:
                fail(f"seed {seed} {session.name}: dirty seeding changed control or WAL bytes")
            if dirty_snapshot.data != dirty_image:
                fail(f"seed {seed} {session.name}: known dirty data did not persist before reopen")
            before = dirty_snapshot
            dirty_reopens += 1

        queries = oracle._statement_queries(session)
        postgres_responses = oracle.replay_pg_session(socket_path, user, database, queries)
        probe_responses = oracle.split_probe_session_and_preserve(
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
        observations = _assert_session(
            seed=seed,
            session=session,
            statements=session.statements,
            expected=expected,
            postgres_responses=postgres_responses,
            probe_responses=probe_responses,
            oid_state=oid_state,
            evidence_dir=evidence_dir,
        )
        checked_observations.update(observations)
        try:
            reopen_baseline = _check_reopen_files(
                root=root,
                session=session,
                before=before,
                dirty_image=dirty_image,
                baseline=reopen_baseline,
            )
        except CheckError as error:
            _mark_comparison_failure(evidence_dir, seed, session.name, error)
            fail(
                f"seed {seed} {session.name}: {error}; complete raw session evidence preserved at "
                f"{evidence_dir / f'seed-{seed}-{session.name}.json'}"
            )
        session_names.append(session.name)

    expected_session_names = [session.name for session in sessions]
    expected_observation_labels = [
        statement.label for session in sessions for statement in session.statements
    ]
    if session_names != expected_session_names:
        fail(f"seed {seed}: observed session order differs from scenario: {session_names!r}")
    if list(checked_observations) != expected_observation_labels:
        fail(
            f"seed {seed}: checked observation labels differ from scenario: "
            f"{list(checked_observations)!r}"
        )
    summary = summarize_checked_observations(checked_observations)
    return {
        "seed": seed,
        "database": database,
        "probe_root": str(root),
        "session_count": len(session_names),
        "session_names": session_names,
        "query_count": len(checked_observations),
        "dirty_reopen_count": dirty_reopens,
        **summary,
        "relation_oid_postgres": oid_state["PostgreSQL"],
        "relation_oid_linux_probe": oid_state["Linux probe"],
    }


def run_live(executable: Path, pg_bin: Path, evidence_dir: Path) -> dict[str, Any]:
    controls = oracle.run_negative_controls()
    callback_reports: list[dict[str, Any]] = []

    def replay_and_record(
        candidate: Path,
        socket_path: Path,
        user: str,
        private_root: Path,
        evidence: Path,
        seed: int,
    ) -> dict[str, Any]:
        report = _replay_seed(candidate, socket_path, user, private_root, evidence, seed)
        callback_reports.append(report)
        return report

    # Keep PostgreSQL 18.6 cluster setup, startup, socket policy, and teardown in
    # the merged oracle controller. Replace only its fixed history callback.
    with patch.object(oracle, "_replay_seed", replay_and_record):
        live_report = oracle.run_live(executable, pg_bin, evidence_dir, controls)
    _assert_callback_coverage(callback_reports, live_report)
    return live_report


def _assert_callback_coverage(
    callback_reports: list[dict[str, Any]], live_report: dict[str, Any]
) -> None:
    scenario = build_scenario(SEEDS[0])
    expected_names = [session.name for session in scenario]
    expected_queries = sum(len(session.statements) for session in scenario)
    expected_dirty_reopens = sum(session.dirty_data for session in scenario)
    observed_seeds = [report.get("seed") for report in callback_reports]
    if observed_seeds != list(SEEDS):
        fail(f"live replay callback seeds differ from {SEEDS!r}: {observed_seeds!r}")
    if live_report.get("seeds") != callback_reports:
        fail("live controller report does not contain every recorded replay callback result")
    for report in callback_reports:
        if report.get("session_names") != expected_names:
            fail(
                f"seed {report.get('seed')}: live replay callback did not run the intended sessions: "
                f"{report.get('session_names')!r}"
            )
        if report.get("session_count") != len(expected_names):
            fail(f"seed {report.get('seed')}: callback session count is incomplete")
        if report.get("query_count") != expected_queries:
            fail(f"seed {report.get('seed')}: callback query count is incomplete")
        if report.get("dirty_reopen_count") != expected_dirty_reopens:
            fail(f"seed {report.get('seed')}: callback dirty-reopen count is incomplete")


def _git_head() -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True, timeout=10
        ).strip()
    except (OSError, subprocess.SubprocessError) as error:
        fail(f"could not record source commit: {error}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("probe", help="absolute path to the unmodified int4_probe.linux.main executable")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        if not sys.platform.startswith("linux"):
            fail("tests/linux_delete/check.py requires Linux")
        executable = oracle.validate_probe(args.probe)
        pg_bin = oracle.validate_pg_bin(os.environ.get("PG_BIN"))
        evidence_parent = os.environ.get("BLOOD_LINUX_DELETE_EVIDENCE_DIR")
        if evidence_parent is None:
            evidence_parent = str(ROOT / "tests" / "linux_delete" / "evidence")
        with patch.dict(os.environ, {"BLOOD_HISTORY_ORACLE_EVIDENCE_DIR": evidence_parent}):
            evidence_dir = oracle.create_evidence_directory()
            report = run_live(executable, pg_bin, evidence_dir)
        report["source_commit"] = _git_head()
        report["evidence_directory"] = str(evidence_dir)
        report["probe_sha256"] = hashlib.sha256(executable.read_bytes()).hexdigest()
        report["controller"] = str(Path(__file__).resolve())
        report["session_transcripts"] = sum(seed["session_count"] for seed in report["seeds"])
        report["query_replies"] = sum(seed["query_count"] for seed in report["seeds"])
        oracle.write_private_json(evidence_dir / "summary.json", report)
        for seed in report["seeds"]:
            print(
                f"seed {seed['seed']}: sessions={seed['session_count']} queries={seed['query_count']} "
                f"dirty-reopens={seed['dirty_reopen_count']} "
                f"relation_oid_pg={seed['relation_oid_postgres']} "
                f"relation_oid_probe={seed['relation_oid_linux_probe']}"
            )
        print(
            f"Linux DELETE oracle passed: sessions={report['session_transcripts']} "
            f"queries={report['query_replies']} evidence={evidence_dir} "
            f"python={platform.python_version()}"
        )
        return 0
    except (CheckError, oracle.DifferentialMismatch, process_ledger_linux.CheckError) as error:
        print(f"linux DELETE differential failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
