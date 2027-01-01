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
    args = parser.parse_args()
    server = args.server.resolve(strict=True)
    outcome = run_candidate_process(server, args.trace)
    evidence = outcome.evidence_dir
    print(f"candidate process evidence: {evidence}", flush=True)
    if not outcome.passed:
        print(f"candidate comparison failed: {outcome.error}", file=sys.stderr)
        return 1

    end = certified_end((evidence / "server.stdout").read_bytes(), "CERTIFIED")
    verify_reopens(server, evidence / "candidate-root", end, "candidate", [])
    print(f"matched schedules passed: certified_end={end} two independent reopens stable")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
