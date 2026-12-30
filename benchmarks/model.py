"""Offline contracts for the BloodPG M1 benchmark baseline."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator


class ValidationError(ValueError):
    """An invalid benchmark contract or evidence sample."""


@dataclass(frozen=True)
class SyntheticShape:
    seed: int = 42
    apps: int = 16
    attributes_per_app: int = 20
    entities_per_app: int = 1000
    triples_per_entity: int = 10
    transactions_per_app: int = 1

    def __post_init__(self) -> None:
        for field_name, value in vars(self).items():
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValidationError(f"synthetic shape {field_name} must be a positive integer")


def load_manifest(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValidationError(f"cannot read manifest {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValidationError("manifest root must be a JSON object")
    return value


def validate_manifest(manifest: dict[str, Any]) -> None:
    if manifest.get("schema_version") != 1:
        raise ValidationError("manifest schema_version must be 1")

    authority = manifest.get("authority")
    if not isinstance(authority, dict):
        raise ValidationError("manifest authority must be an object")
    if authority.get("postgresql") != "18.6":
        raise ValidationError("manifest must pin PostgreSQL 18.6")
    if authority.get("pgbench_version_output") != "pgbench (PostgreSQL) 18.6":
        raise ValidationError("manifest must pin the exact pgbench 18.6 version output")
    if authority.get("source") != "https://ftp.postgresql.org/pub/source/v18.6/":
        raise ValidationError("manifest must cite the PostgreSQL 18.6 source release")
    if authority.get("comparators") != [
        {"name": "BloodPG", "revision": "record exact source SHA for each trial"},
        {"name": "PostgreSQL", "revision": "18.6"},
        {"name": "pgrust", "revision": "df8a9bb44e98dc01f54e383affe3980aaaef0d49", "license": "AGPL-3.0"},
    ]:
        raise ValidationError("manifest comparators must retain the pinned engines and pgrust revision")

    primary = manifest.get("primary")
    if not isinstance(primary, dict):
        raise ValidationError("manifest primary must be an object")
    expected_primary = {
        "databases": 16,
        "clients_per_database": 8,
        "threads_per_database": 2,
        "total_clients": 128,
        "scale_per_database": 1,
        "warmup_seconds": 60,
        "duration_seconds": 300,
        "builtin": "tpcb-like",
        "protocol": "prepared",
        "random_seed_base": 42,
    }
    for key, expected in expected_primary.items():
        if primary.get(key) != expected:
            raise ValidationError(f"primary.{key} must be {expected!r}")
    if primary["databases"] * primary["clients_per_database"] != primary["total_clients"]:
        raise ValidationError("primary total_clients does not match the per-database client count")
    launch_policy = primary.get("launch_policy")
    if not isinstance(launch_policy, str) or "concurrently" not in launch_policy:
        raise ValidationError("primary launch_policy must start all databases concurrently")
    engine_order = primary.get("engine_order")
    if not isinstance(engine_order, str) or "ten paired trials" not in engine_order:
        raise ValidationError("primary engine_order must retain the ten-pair minimum")
    expected_host = {
        "vcpus": 4,
        "memory_gib": 8,
        "storage": "local SSD",
        "server_and_client": "server on the dedicated host; fixed client CPU set or identical external load host",
    }
    if primary.get("host_profile") != expected_host:
        raise ValidationError("primary host_profile must match the predeclared dedicated host")
    if primary.get("log_prefix_rule") != "{trial_dir}/{engine}/db-{database_index:02d}/pgbench":
        raise ValidationError("primary log_prefix_rule must identify each paired database log")
    if primary.get("decision_gates") != {
        "pss_ratio_max": 0.5,
        "tps_ratio_min": 1.3,
        "p99_ratio_max": 0.7,
        "same_performance_gate_against_both_comparators": True,
        "minimum_paired_trials": 10,
        "paired_bootstrap_confidence_percent": 95,
        "interval_crossing_gate": "inconclusive",
        "allowed_acknowledged_durable_losses": 0,
    }:
        raise ValidationError("primary decision_gates must match the predeclared comparison criteria")
    if primary.get("controls") != {
        "fsync": True,
        "synchronous_commit": True,
        "torn_page_protection": True,
        "same_isolation": True,
        "same_checkpoint_budget": True,
        "same_memory_budget": True,
    }:
        raise ValidationError("primary controls must preserve durability and matched engine settings")
    if primary.get("outcome_requirements") != {
        "timed_pgbench": {
            "same_transaction_count_required": False,
            "same_final_state_required": False,
            "each_engine_reconciles_its_own_acknowledged_commits": True,
            "reconcile_against": ["independent ledger", "balances/history", "invariants"],
            "equivalent_semantics_and_durability": True,
            "unexpected_errors": 0,
            "timeouts": 0,
        },
        "fixed_trace_replay": {
            "deterministic": True,
            "fixed_count": True,
            "controlled_ordering": True,
            "require_exact_canonical_cross_engine_state": True,
        },
    }:
        raise ValidationError("primary outcome_requirements must separate timed reconciliation from fixed-trace parity")
    expected_metadata = [
        "git SHA",
        "compiler and flags",
        "linked libraries",
        "kernel",
        "CPU topology and governor",
        "filesystem and mount options",
        "device cache",
        "cgroup limits",
        "connection limits",
        "engine settings",
    ]
    if primary.get("required_run_metadata") != expected_metadata:
        raise ValidationError("primary.required_run_metadata is incomplete")
    if primary.get("initialize_argv") != ["pgbench", "-i", "-s", "1", "{database}"]:
        raise ValidationError("primary initialize_argv must preserve pgbench -i -s 1")
    expected_run_argv = [
        "pgbench", "-b", "tpcb-like", "-M", "prepared", "-c", "8", "-j", "2",
        "-T", "300", "-l", "--random-seed", "{seed}", "--log-prefix", "{log_prefix}",
        "{database}",
    ]
    if primary.get("run_argv") != expected_run_argv:
        raise ValidationError("primary.run_argv must match the declared pgbench 18.6 command")
    if primary.get("random_seed_rule") != (
        "base + zero-based database index; keep the same per-database seed across paired engines"
    ):
        raise ValidationError("primary.random_seed_rule must define reproducible paired seeds")
    expected_observations = [
        "successful transactions per second",
        "individual transaction latency logs",
        "pooled p50, p95 and p99 transaction latency",
        "failures and retries",
        "process-tree PSS, RSS and private bytes",
        "cgroup memory.current and memory.peak",
        "CPU, I/O, WAL, sync and checkpoint stalls",
        "all samples and paired bootstrap 95 percent intervals",
    ]
    if primary.get("required_observations") != expected_observations:
        raise ValidationError("primary.required_observations must retain the complete evidence list")

    synthetic = manifest.get("synthetic_input")
    if not isinstance(synthetic, dict):
        raise ValidationError("manifest synthetic_input must be an object")
    shape = shape_from_manifest(synthetic)
    if shape != SyntheticShape():
        raise ValidationError("synthetic input dimensions must match docs/benchmarks.md")
    if synthetic.get("tables") != ["apps", "transactions", "attrs", "idents", "triples"]:
        raise ValidationError("synthetic input must include all five declared tables")
    expected_predicate = ["app_id", "entity_id", "attr_id", "value_md5", "deleted"]
    if synthetic.get("deletion_predicate") != expected_predicate:
        raise ValidationError("synthetic input deletion predicate is incomplete")
    expected_indexes = {
        ("apps", ("app_id",), True),
        ("transactions", ("app_id", "tx_id"), True),
        ("attrs", ("app_id", "attr_id"), True),
        ("idents", ("app_id", "ident"), True),
        ("triples", ("app_id", "entity_id", "attr_id", "value_md5"), True),
        ("triples", ("app_id", "entity_id", "attr_id", "deleted"), False),
    }
    indexes = synthetic.get("index_contracts")
    if not isinstance(indexes, list):
        raise ValidationError("synthetic_input.index_contracts must be an array")
    actual_indexes = set()
    for entry in indexes:
        if not isinstance(entry, dict):
            raise ValidationError("each synthetic index contract must be an object")
        columns = entry.get("columns")
        unique = entry.get("unique", False)
        if (
            not isinstance(entry.get("table"), str)
            or not isinstance(columns, list)
            or not all(isinstance(column, str) for column in columns)
            or not isinstance(unique, bool)
        ):
            raise ValidationError("synthetic index contract fields have invalid types")
        actual_indexes.add((entry["table"], tuple(columns), unique))
    if actual_indexes != expected_indexes:
        raise ValidationError("synthetic input indexes do not match the declared app-scoped contract")

    mix = manifest.get("workload_mix")
    if not isinstance(mix, dict):
        raise ValidationError("manifest workload_mix must be an object")
    mix_keys = (
        "ordered_live_triple_pages_percent",
        "attribute_and_ident_reads_percent",
        "snapshot_transactions_percent",
        "intentional_rollbacks_percent",
    )
    values = [mix.get(key) for key in mix_keys]
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values):
        raise ValidationError("workload mix percentages must be nonnegative integers")
    if values != [70, 10, 15, 5]:
        raise ValidationError("workload mix must match the predeclared 70/10/15/5 percentages")
    if mix.get("page_size") != 500 or mix.get("query_mode") != "parameterized extended queries":
        raise ValidationError("workload pagination or query mode differs from docs/benchmarks.md")
    if mix.get("ordering") != ["app_id", "entity_id", "attr_id", "value_md5"]:
        raise ValidationError("workload ordering must preserve stable app-scoped pages")
    if mix.get("operations") != [
        "ensure app",
        "insert transaction returning id",
        "retract one value",
        "upsert five values from attribute flags with conflict handling",
        "verify each engine against its own ledger, balances/history, and invariants; compare exact canonical state only in a separate deterministic fixed-trace replay",
    ]:
        raise ValidationError("workload operations must preserve transaction and per-engine reconciliation contracts")
    if mix.get("full_app_reload") != "measure separately":
        raise ValidationError("full app reloads must remain a separate measurement")

    workload_input = manifest.get("workload_input")
    if not isinstance(workload_input, dict):
        raise ValidationError("manifest workload_input must be an object")
    if workload_input.get("seed") != 42 or workload_input.get("events_per_window") != 100:
        raise ValidationError("workload_input must define the 100-event window with seed 42")
    workload_summary = summarize_workload_events(shape, workload_input["events_per_window"])
    if workload_input.get("events_by_kind") != workload_summary["events_by_kind"]:
        raise ValidationError("workload_input event counts do not match its deterministic schedule")
    if workload_input.get("sha256") != workload_summary["sha256"]:
        raise ValidationError("workload_input SHA-256 does not match the deterministic schedule")

    summary = synthetic_summary(shape)
    if synthetic.get("rows") != summary["rows"]:
        raise ValidationError("synthetic input row counts do not match generated rows")
    if synthetic.get("sha256") != summary["sha256"]:
        raise ValidationError("synthetic input SHA-256 does not match the deterministic generator")


def shape_from_manifest(synthetic: dict[str, Any]) -> SyntheticShape:
    try:
        return SyntheticShape(
            seed=synthetic["seed"],
            apps=synthetic["apps_per_database"],
            attributes_per_app=synthetic["attributes_per_app"],
            entities_per_app=synthetic["entities_per_app"],
            triples_per_entity=synthetic["triples_per_entity"],
            transactions_per_app=synthetic["transactions_per_app"],
        )
    except (KeyError, TypeError) as exc:
        raise ValidationError(f"synthetic input shape is incomplete: {exc}") from exc


def deterministic_uuid(seed: int, kind: str, *parts: object) -> str:
    """Create stable UUIDv5 values in this synthetic namespace."""
    name = "/".join(("bloodpg-m1", str(seed), kind, *(str(part) for part in parts)))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, name))


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _synthetic_triple_value(seed: int, app_index: int, entity_index: int, slot: int) -> dict[str, Any]:
    return {
        "kind": "bloodpg-synthetic",
        "seed": seed,
        "app": app_index,
        "entity": entity_index,
        "slot": slot,
    }


def _value_md5(value: Any) -> str:
    return hashlib.md5(_canonical_json(value).encode("utf-8"), usedforsecurity=False).hexdigest()


def iter_synthetic_rows(shape: SyntheticShape = SyntheticShape()) -> Iterator[dict[str, Any]]:
    """Yield the complete fixture in stable table/key order without storing it."""
    for app_index in range(shape.apps):
        app_id = deterministic_uuid(shape.seed, "app", app_index)
        yield {"table": "apps", "app_id": app_id, "seed": shape.seed}

        for transaction_index in range(shape.transactions_per_app):
            tx_id = deterministic_uuid(shape.seed, "transaction", app_index, transaction_index)
            yield {
                "table": "transactions",
                "app_id": app_id,
                "tx_id": tx_id,
                "tx": transaction_index,
            }

        attr_ids: list[str] = []
        for attr_index in range(shape.attributes_per_app):
            attr_id = deterministic_uuid(shape.seed, "attribute", app_index, attr_index)
            ident = f"synthetic/{shape.seed}/app-{app_index:02d}/attr-{attr_index:02d}"
            attr_ids.append(attr_id)
            yield {
                "table": "attrs",
                "app_id": app_id,
                "attr_id": attr_id,
                "label": f"synthetic attribute {attr_index:02d}",
            }
            yield {
                "table": "idents",
                "app_id": app_id,
                "ident": ident,
                "entity_id": attr_id,
            }

        for entity_index in range(shape.entities_per_app):
            entity_id = deterministic_uuid(shape.seed, "entity", app_index, entity_index)
            for slot in range(shape.triples_per_entity):
                attr_id = attr_ids[slot % len(attr_ids)]
                value = _synthetic_triple_value(shape.seed, app_index, entity_index, slot)
                yield {
                    "table": "triples",
                    "app_id": app_id,
                    "entity_id": entity_id,
                    "attr_id": attr_id,
                    "value": value,
                    "value_md5": _value_md5(value),
                    "deleted": False,
                }


def synthetic_summary(shape: SyntheticShape = SyntheticShape()) -> dict[str, Any]:
    counts = {table: 0 for table in ("apps", "transactions", "attrs", "idents", "triples")}
    digest = hashlib.sha256()
    for row in iter_synthetic_rows(shape):
        counts[row["table"]] += 1
        digest.update(_canonical_json(row).encode("utf-8"))
        digest.update(b"\n")
    return {"rows": counts, "sha256": digest.hexdigest()}


def iter_workload_events(
    shape: SyntheticShape = SyntheticShape(),
    event_count: int = 100,
) -> Iterator[dict[str, Any]]:
    """Yield a deterministic exact-ratio operation schedule for contract tests."""
    if isinstance(event_count, bool) or not isinstance(event_count, int) or event_count <= 0 or event_count % 100:
        raise ValidationError("event_count must be a positive multiple of 100")
    if shape.attributes_per_app < 5:
        raise ValidationError("workload transactions require at least five attributes per app")
    ratios = (
        ("ordered_live_triple_page", 70),
        ("attribute_and_ident_read", 10),
        ("snapshot_transaction", 15),
        ("intentional_rollback", 5),
    )
    ranked: list[tuple[bytes, str, int]] = []
    for kind, percent in ratios:
        for ordinal in range(event_count * percent // 100):
            key = f"bloodpg-m1-event-v1/{shape.seed}/{kind}/{ordinal}".encode("utf-8")
            ranked.append((hashlib.sha256(key).digest(), kind, ordinal))
    ranked.sort(key=lambda item: (item[0], item[1], item[2]))
    page_count = max(1, (shape.entities_per_app * shape.triples_per_entity + 499) // 500)
    for event_index, (rank, kind, ordinal) in enumerate(ranked):
        app_index = int.from_bytes(rank[0:4], "big") % shape.apps
        entity_index = int.from_bytes(rank[4:8], "big") % shape.entities_per_app
        attr_index = int.from_bytes(rank[8:12], "big") % shape.attributes_per_app
        event: dict[str, Any] = {
            "event_index": event_index,
            "seed": shape.seed,
            "kind": kind,
            "app_id": deterministic_uuid(shape.seed, "app", app_index),
            "ordinal": ordinal,
        }
        if kind == "ordered_live_triple_page":
            event.update(
                {
                    "offset": (int.from_bytes(rank[12:16], "big") % page_count) * 500,
                    "limit": 500,
                    "ordered_by": ["app_id", "entity_id", "attr_id", "value_md5"],
                    "attribute_exists": True,
                }
            )
        elif kind == "attribute_and_ident_read":
            event.update(
                {
                    "attr_id": deterministic_uuid(shape.seed, "attribute", app_index, attr_index),
                    "read_kind": "attribute_and_ident",
                }
            )
        else:
            tx_id = deterministic_uuid(shape.seed, "workload-transaction", event_index)
            entity_id = deterministic_uuid(shape.seed, "entity", app_index, entity_index)
            retract_slot = ordinal % shape.triples_per_entity
            retract_attr_index = retract_slot % shape.attributes_per_app
            retract_attr_id = deterministic_uuid(shape.seed, "attribute", app_index, retract_attr_index)
            retract_value_md5 = _value_md5(_synthetic_triple_value(shape.seed, app_index, entity_index, retract_slot))
            selected_attrs = [(attr_index + offset) % shape.attributes_per_app for offset in range(5)]
            attribute_flags = [index in selected_attrs for index in range(shape.attributes_per_app)]
            upsert_values = []
            for value_index, selected_attr in enumerate(selected_attrs):
                value = {
                    "kind": "bloodpg-workload-value",
                    "seed": shape.seed,
                    "event": event_index,
                    "slot": value_index,
                }
                upsert_values.append(
                    {
                        "attr_id": deterministic_uuid(shape.seed, "attribute", app_index, selected_attr),
                        "value": value,
                        "value_md5": _value_md5(value),
                    }
                )
            is_rollback = kind == "intentional_rollback"
            event.update(
                {
                    "tx_id": tx_id,
                    "entity_id": entity_id,
                    "isolation": "snapshot",
                    "final_action": "rollback" if is_rollback else "commit",
                    "operations": [
                        {"op": "ensure_app", "app_id": event["app_id"]},
                        {"op": "insert_transaction_returning_id", "tx_id": tx_id},
                        {
                            "op": "retract_one_value",
                            "predicate": {
                                "app_id": event["app_id"],
                                "entity_id": entity_id,
                                "attr_id": retract_attr_id,
                                "value_md5": retract_value_md5,
                                "deleted": False,
                            },
                        },
                        {
                            "op": "upsert_five_values_from_attribute_flags",
                            "attribute_flags": attribute_flags,
                            "values": upsert_values,
                            "conflict_columns": ["app_id", "entity_id", "attr_id", "value_md5"],
                        },
                        {"op": "rollback" if is_rollback else "commit"},
                    ],
                }
            )

        yield event


def summarize_workload_events(
    shape: SyntheticShape = SyntheticShape(),
    event_count: int = 100,
) -> dict[str, Any]:
    counts: dict[str, int] = {}
    digest = hashlib.sha256()
    for event in iter_workload_events(shape, event_count):
        counts[event["kind"]] = counts.get(event["kind"], 0) + 1
        digest.update(_canonical_json(event).encode("utf-8"))
        digest.update(b"\n")
    return {"events_by_kind": counts, "sha256": digest.hexdigest()}


def render_pgbench_commands(
    manifest: dict[str, Any],
    engine: str,
    trial_dir: str,
    database_names: Iterable[str],
    pgbench_binary: Path,
) -> list[dict[str, Any]]:
    """Materialize argv using an absolute binary after checking only its version."""
    validate_manifest(manifest)
    if not isinstance(engine, str) or not engine or not isinstance(trial_dir, str) or not trial_dir:
        raise ValidationError("engine and trial_dir must be nonempty")
    if not isinstance(pgbench_binary, Path) or not pgbench_binary.is_absolute():
        raise ValidationError("pgbench_binary must be an absolute pathlib.Path")
    names = list(database_names)
    primary = manifest["primary"]
    if len(names) != primary["databases"] or any(not isinstance(name, str) or not name for name in names):
        raise ValidationError(f"exactly {primary['databases']} nonempty database names are required")
    if len(set(names)) != len(names):
        raise ValidationError("database names must be unique")
    verify_pgbench(pgbench_binary)
    commands = []
    for index, database in enumerate(names):
        seed = primary["random_seed_base"] + index
        log_prefix = primary["log_prefix_rule"].format(
            trial_dir=trial_dir,
            engine=engine,
            database_index=index,
        )
        replacements = {"database": database, "seed": str(seed), "log_prefix": log_prefix}
        commands.append(
            {
                "database_index": index,
                "database": database,
                "seed": seed,
                "initialize_argv": [
                    str(pgbench_binary) if part == "pgbench" else part.format(**replacements)
                    for part in primary["initialize_argv"]
                ],
                "run_argv": [
                    str(pgbench_binary) if part == "pgbench" else part.format(**replacements)
                    for part in primary["run_argv"]
                ],
            }
        )
    return commands


def validate_process_sample(sample: dict[str, Any]) -> None:
    if not isinstance(sample, dict):
        raise ValidationError("process sample must be a JSON object")
    if sample.get("complete") is not True:
        raise ValidationError("process sample is incomplete and must be rejected")
    root_pid = sample.get("root_pid")
    root_starttime = sample.get("root_starttime_ticks")
    processes = sample.get("processes")
    if isinstance(root_pid, bool) or not isinstance(root_pid, int) or root_pid <= 0:
        raise ValidationError("process sample root_pid must be a positive integer")
    if isinstance(root_starttime, bool) or not isinstance(root_starttime, int) or root_starttime < 0:
        raise ValidationError("process sample root_starttime_ticks must be a nonnegative integer")
    if not isinstance(processes, list) or not processes:
        raise ValidationError("process sample must contain at least the root process")

    seen: dict[int, int] = {}
    totals = {"pss_kib": 0, "rss_kib": 0, "private_kib": 0}
    for process in processes:
        if not isinstance(process, dict):
            raise ValidationError("each process sample entry must be an object")
        pid = process.get("pid")
        starttime = process.get("starttime_ticks")
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0 or pid in seen:
            raise ValidationError("process sample PIDs must be positive and unique")
        if isinstance(starttime, bool) or not isinstance(starttime, int) or starttime < 0:
            raise ValidationError("process sample starttime_ticks must be a nonnegative integer")
        seen[pid] = starttime
        for key in totals:
            value = process.get(key)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValidationError(f"process sample {key} must be a nonnegative integer")
            totals[key] += value
        if process["pss_kib"] > process["rss_kib"]:
            raise ValidationError("per-process PSS cannot exceed RSS")
        if process["private_kib"] > process["rss_kib"]:
            raise ValidationError("per-process private bytes cannot exceed RSS")
    if root_pid not in seen:
        raise ValidationError("process sample does not include its requested root PID")
    if seen[root_pid] != root_starttime:
        raise ValidationError("process sample root PID and starttime do not identify the same process")
    for key, expected in totals.items():
        actual = sample.get(key)
        if isinstance(actual, bool) or not isinstance(actual, int) or actual != expected:
            raise ValidationError(f"process sample {key} total does not match process entries")


def parse_smaps_rollup(text: str) -> dict[str, int]:
    fields: dict[str, int] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[0].endswith(":") and parts[1].isdigit() and parts[2] == "kB":
            key = parts[0][:-1]
            if key in {"Pss", "Rss", "Private_Clean", "Private_Dirty", "Private_Hugetlb"}:
                if key in fields:
                    raise ValidationError(f"smaps_rollup repeats {key}")
                fields[key] = int(parts[1])
    for required in ("Pss", "Rss", "Private_Clean", "Private_Dirty"):
        if required not in fields:
            raise ValidationError(f"smaps_rollup is missing {required}")
    result = {
        "pss_kib": fields["Pss"],
        "rss_kib": fields["Rss"],
        "private_kib": fields["Private_Clean"] + fields["Private_Dirty"] + fields.get("Private_Hugetlb", 0),
    }
    if result["pss_kib"] < 0 or result["rss_kib"] < 0 or result["private_kib"] < 0:
        raise ValidationError("smaps_rollup metrics cannot be negative")
    if result["pss_kib"] > result["rss_kib"] or result["private_kib"] > result["rss_kib"]:
        raise ValidationError("smaps_rollup memory values are internally inconsistent")
    return result


def verify_pgbench(path: Path) -> str:
    """Check only pgbench's version banner; this never connects to a server."""
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValidationError(f"pgbench executable is not executable: {path}")
    try:
        result = subprocess.run(
            [str(path), "--version"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValidationError(f"cannot query pgbench version at {path}: {exc}") from exc
    output = result.stdout.strip()
    if result.returncode != 0:
        raise ValidationError(f"pgbench --version failed with exit status {result.returncode}: {result.stderr.strip()}")
    if output != "pgbench (PostgreSQL) 18.6":
        raise ValidationError(f"pgbench must report PostgreSQL 18.6, got {output!r}")
    return output
