#!/usr/bin/env python3
"""Validate the offline benchmark manifest, generated fixture and sample logs."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from model import (
    ValidationError,
    load_manifest,
    validate_manifest,
    validate_process_sample,
    verify_pgbench,
)


def validate_sample_file(path: Path) -> int:
    count = 0
    requested_samples: int | None = None
    root_identity: tuple[int, int] | None = None
    process_identities: dict[int, int] = {}
    last_started_at = 0
    last_captured_at = 0
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError) as exc:
        raise ValidationError(f"cannot read sample log {path}: {exc}") from exc
    if not lines:
        raise ValidationError("sample log must contain at least one complete sample")
    for line_number, line in enumerate(lines, start=1):
        if not line.strip():
            raise ValidationError(f"sample log line {line_number} is blank")
        try:
            sample: Any = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"sample log line {line_number} is invalid JSON: {exc}") from exc
        if not isinstance(sample, dict):
            raise ValidationError(f"sample log line {line_number} must be a JSON object")
        sample_index = sample.get("sample_index")
        if isinstance(sample_index, bool) or not isinstance(sample_index, int) or sample_index != count:
            raise ValidationError(f"sample log line {line_number} has a missing or out-of-order sample_index")
        requested = sample.get("requested_samples")
        if isinstance(requested, bool) or not isinstance(requested, int) or requested <= 0:
            raise ValidationError(f"sample log line {line_number} has an invalid requested_samples count")
        if requested_samples is None:
            requested_samples = requested
        elif requested != requested_samples:
            raise ValidationError(f"sample log line {line_number} changed requested_samples")
        try:
            validate_process_sample(sample)
        except ValidationError as exc:
            raise ValidationError(f"sample log line {line_number}: {exc}") from exc

        started_at = sample.get("sample_started_at_monotonic_ns")
        captured_at = sample.get("captured_at_monotonic_ns")
        captured_unix = sample.get("captured_at_unix_ns")
        for field_name, value in (
            ("sample_started_at_monotonic_ns", started_at),
            ("captured_at_monotonic_ns", captured_at),
            ("captured_at_unix_ns", captured_unix),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValidationError(f"sample log line {line_number} has invalid {field_name}")
        if captured_at < started_at:
            raise ValidationError(f"sample log line {line_number} was captured before it started")
        if started_at <= last_started_at or captured_at <= last_captured_at:
            raise ValidationError("sample monotonic timestamps must strictly increase")
        if started_at <= last_captured_at:
            raise ValidationError("each sample must start after the previous sample was captured")
        last_started_at = started_at
        last_captured_at = captured_at

        candidate_root_identity = (sample["root_pid"], sample["root_starttime_ticks"])
        if root_identity is None:
            root_identity = candidate_root_identity
        elif candidate_root_identity != root_identity:
            raise ValidationError("sample log changed root (PID, starttime) identity")
        for process in sample["processes"]:
            pid = process["pid"]
            starttime = process["starttime_ticks"]
            previous_starttime = process_identities.get(pid)
            if previous_starttime is not None and previous_starttime != starttime:
                raise ValidationError(f"sample log changed starttime for reused PID {pid}")
            process_identities[pid] = starttime
        count += 1
    if requested_samples != count:
        raise ValidationError(f"sample log is truncated: expected {requested_samples} samples, found {count}")
    return count


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path(__file__).with_name("manifest.json"))
    parser.add_argument("--pgbench", type=Path, help="optional local binary; only --version is run")
    parser.add_argument("--samples", type=Path, help="optional process sampler JSONL to validate")
    args = parser.parse_args(argv)

    try:
        validate_manifest(load_manifest(args.manifest))
        sample_count = validate_sample_file(args.samples) if args.samples else None
        version = verify_pgbench(args.pgbench) if args.pgbench else None
    except ValidationError as exc:
        print(f"benchmark validation failed: {exc}", file=sys.stderr)
        return 1

    details = ["manifest and deterministic synthetic input valid"]
    if version:
        details.append(f"pgbench version verified: {version}")
    if sample_count is not None:
        details.append(f"complete process samples validated: {sample_count}")
    details.append("no database connection or performance run performed")
    print("; ".join(details))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
