"""Compare the Blood parser and text encoders with the pinned simple Query fixtures."""

import json
from pathlib import Path
import subprocess
import sys


def main(probe: Path) -> None:
    fixtures = json.loads((Path(__file__).parent.parent / "oracle/fixtures.json").read_text(encoding="utf-8"))
    by_id = {case["id"]: case for case in fixtures["cases"]}
    successes = errors = 0
    for identifier in fixtures["bounded_simple_query_session"]["case_ids"]:
        case = by_id[identifier]
        expected = case["expected"]
        if case["kind"] == "positive":
            target = bytes.fromhex("".join(expected["raw_backend_frames"]))
            successes += 1
        else:
            if expected["error"]["sqlstate"] != "42601":
                raise ValueError(f"{identifier}: only incomplete unary signs are supported")
            target = f"syntax {expected['error']['position']}".encode("ascii")
            errors += 1
        result = subprocess.run(
            [probe], input=case["sql"].encode("utf-8"), stdout=subprocess.PIPE, check=True, timeout=10
        )
        if result.stdout != target:
            raise SystemExit(f"{identifier}: expected {target.hex()}, got {result.stdout.hex()}")
    print(f"int4 probe passed: {successes} exact responses, {errors} syntax positions")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(strict=True))
