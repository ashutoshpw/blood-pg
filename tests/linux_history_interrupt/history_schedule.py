"""Compose the merged seeded history schedules into one fresh SQL session."""

from __future__ import annotations

from dataclasses import replace
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys
from types import ModuleType
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
HISTORY_CHECK_PATH = REPO_ROOT / "tests/linux_history/check.py"
HISTORY_MODULE_NAME = "_bloodpg_linux_history_check_for_interrupt"


class ScheduleError(RuntimeError):
    """The merged history schedules no longer satisfy this bounded fixture."""


def load_history_check() -> ModuleType:
    loaded = sys.modules.get(HISTORY_MODULE_NAME)
    if loaded is not None:
        return loaded
    spec = spec_from_file_location(HISTORY_MODULE_NAME, HISTORY_CHECK_PATH)
    if spec is None or spec.loader is None:
        raise ScheduleError(f"cannot load merged Linux history controller at {HISTORY_CHECK_PATH}")
    module = module_from_spec(spec)
    sys.modules[HISTORY_MODULE_NAME] = module
    spec.loader.exec_module(module)
    return module


HISTORY = load_history_check()
SEEDS = tuple(HISTORY.SEEDS)
MAX_QUERY_STREAM_BYTES = HISTORY.MAX_QUERY_STREAM_BYTES


def combined_statements() -> tuple[Any, ...]:
    """Keep every seed's SQL operations and idle SELECTs in one fresh process."""
    statements: list[Any] = []
    table_created = False
    for seed in SEEDS:
        history = HISTORY.build_history(seed)
        for session in history.sessions:
            for statement in session.statements:
                if statement.action == "create":
                    if table_created:
                        continue
                    table_created = True
                statements.append(
                    replace(
                        statement,
                        label=f"seed-{seed}/{session.name}/{statement.label}",
                    )
                )
    if not table_created:
        raise ScheduleError("combined history did not create its table")
    if SEEDS != (3, 13, 29):
        raise ScheduleError(f"recorded seed order changed: {SEEDS!r}")
    idle_selects = sum(statement.action == "select-idle" for statement in statements)
    if idle_selects != 6:
        raise ScheduleError(f"expected all six merged idle SELECTs, found {idle_selects}")
    if sum(statement.action == "create" for statement in statements) != 1:
        raise ScheduleError("combined fresh session must contain exactly one CREATE")
    return tuple(statements)


def publication_query_indices(statements: tuple[Any, ...]) -> tuple[int, ...]:
    """Return 1-based CREATE and successful COMMIT response positions."""
    result: list[int] = []
    in_transaction = False
    failed = False
    for index, statement in enumerate(statements, start=1):
        action = statement.action
        if action == "create":
            if in_transaction:
                raise ScheduleError(f"CREATE at query {index} unexpectedly occurs inside a transaction")
            result.append(index)
        elif action == "begin":
            if in_transaction:
                raise ScheduleError(f"nested transaction in combined schedule at query {index}")
            in_transaction = True
            failed = False
        elif action == "missing":
            if not in_transaction:
                raise ScheduleError(f"missing-relation control is outside a transaction at query {index}")
            failed = True
        elif action == "commit":
            if not in_transaction:
                raise ScheduleError(f"COMMIT is outside a transaction at query {index}")
            if not failed:
                result.append(index)
            in_transaction = False
            failed = False
        elif action == "rollback":
            if not in_transaction:
                raise ScheduleError(f"ROLLBACK is outside a transaction at query {index}")
            in_transaction = False
            failed = False
    if in_transaction:
        raise ScheduleError("combined schedule leaves a transaction open")
    return tuple(result)


def queries(statements: tuple[Any, ...]) -> tuple[str, ...]:
    return tuple(statement.sql for statement in statements)


def query_stream_bytes(statements: tuple[Any, ...]) -> int:
    stream = HISTORY.process_ledger_linux.query_stream(queries(statements))
    if len(stream) > MAX_QUERY_STREAM_BYTES:
        raise ScheduleError(
            f"combined Q/X input is {len(stream)} bytes, above the {MAX_QUERY_STREAM_BYTES}-byte cap"
        )
    return len(stream)


def target_publication_query(statements: tuple[Any, ...]) -> int:
    publications = publication_query_indices(statements)
    if len(publications) < 4:
        raise ScheduleError(f"combined schedule has only {len(publications)} publications")
    index = publications[3]
    statement = statements[index - 1]
    if statement.action != "commit":
        raise ScheduleError(f"fourth publication is not a COMMIT at query {index}")
    return index


def final_commit_query(statements: tuple[Any, ...]) -> int:
    if not statements or statements[-1].action != "commit":
        raise ScheduleError("combined schedule must end with its final COMMIT")
    return len(statements)


def manifest(statements: tuple[Any, ...]) -> dict[str, object]:
    return {
        "format": "bloodpg-linux-history-interrupt-schedule-v1",
        "seeds": list(SEEDS),
        "session_mode": "one fresh process with all seed sessions concatenated",
        "idle_select_count": sum(statement.action == "select-idle" for statement in statements),
        "query_stream_bytes": query_stream_bytes(statements),
        "fourth_publication_query": target_publication_query(statements),
        "final_commit_query": final_commit_query(statements),
        "queries": [
            {
                "index": index,
                "label": statement.label,
                "action": statement.action,
                "sql": statement.sql,
                "row_id": statement.row_id,
                "amount": statement.amount,
            }
            for index, statement in enumerate(statements, start=1)
        ],
    }
