#!/usr/bin/env python3
"""Sample PSS, RSS and private bytes for one server process tree on Linux."""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path
from typing import TextIO

from model import ValidationError, parse_smaps_rollup, validate_process_sample


def discover_process_tree(root_pid: int, proc_root: Path = Path("/proc")) -> set[int]:
    if isinstance(root_pid, bool) or not isinstance(root_pid, int) or root_pid <= 0:
        raise ValidationError("root PID must be a positive integer")
    discovered: set[int] = set()
    pending = [root_pid]
    while pending:
        pid = pending.pop()
        if pid in discovered:
            continue
        task_dir = proc_root / str(pid) / "task"
        try:
            tasks = sorted(entry for entry in task_dir.iterdir() if entry.name.isdigit())
        except OSError as exc:
            raise ValidationError(f"cannot enumerate process {pid} tasks: {exc}") from exc
        if not tasks:
            raise ValidationError(f"process {pid} has no readable task entries")
        children: set[int] = set()
        for task in tasks:
            try:
                raw_children = (task / "children").read_text(encoding="ascii")
            except (OSError, UnicodeError) as exc:
                raise ValidationError(f"cannot read children for process {pid}, task {task.name}: {exc}") from exc
            for value in raw_children.split():
                if not value.isdecimal() or int(value) <= 0:
                    raise ValidationError(f"invalid child PID {value!r} in process {pid}")
                children.add(int(value))
        discovered.add(pid)
        pending.extend(sorted(children - discovered, reverse=True))
    return discovered


def read_process_start_time(pid: int, proc_root: Path = Path("/proc")) -> int:
    """Return Linux stat field 22 to distinguish a reused PID from one process."""
    try:
        stat = (proc_root / str(pid) / "stat").read_text(encoding="ascii")
    except (OSError, UnicodeError) as exc:
        raise ValidationError(f"cannot read stat for process {pid}: {exc}") from exc
    separator = stat.rfind(")")
    if separator < 0:
        raise ValidationError(f"process {pid} has malformed stat data")
    fields = stat[separator + 1 :].split()
    if len(fields) <= 19:
        raise ValidationError(f"process {pid} stat data is missing starttime")
    try:
        start_time = int(fields[19])
    except ValueError as exc:
        raise ValidationError(f"process {pid} has invalid stat starttime") from exc
    if start_time < 0:
        raise ValidationError(f"process {pid} has negative stat starttime")
    return start_time


def collect_process_sample(
    root_pid: int,
    sample_index: int,
    proc_root: Path = Path("/proc"),
) -> dict[str, object]:
    """Take a sample only if the process tree stayed stable while it was read."""
    if isinstance(sample_index, bool) or not isinstance(sample_index, int) or sample_index < 0:
        raise ValidationError("sample index must be a nonnegative integer")
    sample_started_at_monotonic_ns = time.monotonic_ns()
    before = discover_process_tree(root_pid, proc_root)
    before_identities = {pid: read_process_start_time(pid, proc_root) for pid in before}
    processes = []
    for pid in sorted(before):
        try:
            raw = (proc_root / str(pid) / "smaps_rollup").read_text(encoding="ascii")
        except (OSError, UnicodeError) as exc:
            raise ValidationError(f"cannot read smaps_rollup for process {pid}: {exc}") from exc
        processes.append({"pid": pid, "starttime_ticks": before_identities[pid], **parse_smaps_rollup(raw)})
    after = discover_process_tree(root_pid, proc_root)
    after_identities = {pid: read_process_start_time(pid, proc_root) for pid in after}
    if before != after or before_identities != after_identities:
        raise ValidationError("process tree changed during sampling; sample is incomplete")

    sample: dict[str, object] = {
        "sample_index": sample_index,
        "sample_started_at_monotonic_ns": sample_started_at_monotonic_ns,
        "captured_at_unix_ns": time.time_ns(),
        "captured_at_monotonic_ns": time.monotonic_ns(),
        "root_pid": root_pid,
        "root_starttime_ticks": before_identities[root_pid],
        "complete": True,
        "processes": processes,
    }
    for key in ("pss_kib", "rss_kib", "private_kib"):
        sample[key] = sum(process[key] for process in processes)
    validate_process_sample(sample)
    return sample


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def _positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be finite and positive")
    return parsed


def _open_output(path: str) -> tuple[TextIO, bool]:
    if path == "-":
        return sys.stdout, False
    try:
        return Path(path).open("x", encoding="utf-8"), True
    except OSError as exc:
        raise ValidationError(f"cannot create output file {path!r}: {exc}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", required=True, type=_positive_int, help="server root PID (clients are excluded)")
    parser.add_argument("--interval", type=_positive_float, default=1.0, help="seconds between samples (default: 1)")
    parser.add_argument("--samples", type=_positive_int, default=1, help="number of samples (default: 1)")
    parser.add_argument("--output", default="-", help="new JSONL output path, or - for stdout")
    args = parser.parse_args(argv)

    try:
        output, close_output = _open_output(args.output)
    except ValidationError as exc:
        print(f"sampler: {exc}", file=sys.stderr)
        return 2

    root_identity: tuple[int, int] | None = None
    process_identities: dict[int, int] = {}
    schedule_started_at = time.monotonic()
    try:
        for sample_index in range(args.samples):
            deadline = schedule_started_at + sample_index * args.interval
            time.sleep(max(0.0, deadline - time.monotonic()))
            try:
                sample = collect_process_sample(args.pid, sample_index)
                candidate_root_identity = (sample["root_pid"], sample["root_starttime_ticks"])
                if root_identity is not None and candidate_root_identity != root_identity:
                    raise ValidationError("root process identity changed during the sample collection")
                for process in sample["processes"]:
                    previous_starttime = process_identities.get(process["pid"])
                    if previous_starttime is not None and previous_starttime != process["starttime_ticks"]:
                        raise ValidationError(f"process identity changed for reused PID {process['pid']}")
            except ValidationError as exc:
                rejection = {
                    "sample_index": sample_index,
                    "requested_samples": args.samples,
                    "root_pid": args.pid,
                    "complete": False,
                    "error": str(exc),
                }
                output.write(json.dumps(rejection, sort_keys=True) + "\n")
                output.flush()
                print(f"sampler: rejected incomplete sample {sample_index}: {exc}", file=sys.stderr)
                return 2
            if root_identity is None:
                root_identity = candidate_root_identity
            process_identities.update(
                {process["pid"]: process["starttime_ticks"] for process in sample["processes"]}
            )
            sample["requested_samples"] = args.samples
            output.write(json.dumps(sample, sort_keys=True, separators=(",", ":")) + "\n")
            output.flush()
    except BrokenPipeError:
        return 2
    finally:
        if close_output:
            output.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
