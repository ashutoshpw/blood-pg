#!/usr/bin/env python3
"""Compare the file-backed candidate with a reference trace, then verify clean reopens."""

import argparse
from pathlib import Path
import sys

from multisession_linux_check import certified_end, verify_reopens

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "live_multisession"))
from process_wrapper import run_candidate_process


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("trace", type=Path)
    parser.add_argument(
        "--deadlock", action="store_true", help="use a separate PostgreSQL --deadlock trace"
    )
    args = parser.parse_args()
    server = args.server.resolve(strict=True)
    if args.deadlock:
        from deadlock_comparison import compare_deadlock
        from deadlock_process import run_deadlock_process

        outcome = run_deadlock_process(server, args.trace, compare_deadlock=compare_deadlock)
    else:
        outcome = run_candidate_process(server, args.trace)
    evidence = outcome.evidence_dir
    print(f"candidate process evidence: {evidence}", flush=True)
    if not outcome.passed:
        print(f"candidate comparison failed: {outcome.error}", file=sys.stderr)
        return 1

    if args.deadlock:
        # The deadlock wrapper includes both locked reopens in its verdict.
        print("matched deadlock passed with two stable reopens")
        return 0

    end = certified_end((evidence / "server.stdout").read_bytes(), "CERTIFIED")
    verify_reopens(server, evidence / "candidate-root", end, "candidate", [])
    print(f"matched schedules passed: certified_end={end} two independent reopens stable")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
