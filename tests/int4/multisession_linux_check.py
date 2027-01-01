#!/usr/bin/env python3
"""Run the finite two-peer publisher and verify two clean real-file reopens."""

from __future__ import annotations

import argparse
import os
import platform
import re
import subprocess
import sys
import tempfile
from pathlib import Path


SCENARIOS: dict[str, tuple[tuple[int, int], tuple[int, int]]] = {
    "healthy": ((1, 12), (2, 201)),
    "disconnected": ((1, 13), (2, 200)),
    "cleanup-quarantine": ((1, 14), (2, 200)),
    "readonly-wal": ((1, 10), (2, 200)),
}
END_PATTERN = re.compile(rb"^MSL_(?:CERTIFIED|RECOVERED)_END=([0-9]+)$", re.MULTILINE)
FILE_NAMES = ("lock", "control", "wal", "data")
TIMEOUT_SECONDS = 15


def run_probe(executable: Path, arguments: list[str]) -> bytes:
    result = subprocess.run(
        [str(executable), *arguments],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"probe {arguments[0]} {arguments[1]} exited {result.returncode}\n"
            f"stdout: {result.stdout.decode(errors='replace')}\n"
            f"stderr: {result.stderr.decode(errors='replace')}"
        )
    return result.stdout


def certified_end(output: bytes, kind: str) -> int:
    matches = END_PATTERN.findall(output)
    if len(matches) != 1:
        raise RuntimeError(f"expected one MSL_{kind}_END line, got {output!r}")
    return int(matches[0])


def image_set(database: Path) -> tuple[bytes, ...]:
    return tuple((database / name).read_bytes() for name in FILE_NAMES)


def run_case(executable: Path, parent: Path, scenario: str) -> None:
    root = parent / scenario
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)

    fresh_output = run_probe(executable, ["fresh", scenario, str(root)])
    expected_end = certified_end(fresh_output, "CERTIFIED")
    database = root / "database"

    first_images: tuple[bytes, ...] | None = None
    for reopen_number in (1, 2):
        output = run_probe(
            executable,
            ["reopen", scenario, str(root), str(expected_end)],
        )
        reopened_end = certified_end(output, "RECOVERED")
        if reopened_end != expected_end:
            raise RuntimeError(
                f"{scenario}: reopen {reopen_number} certified end "
                f"{reopened_end}, expected {expected_end}"
            )

        images = image_set(database)
        if first_images is None:
            first_images = images
        elif images != first_images:
            changed = [
                name
                for name, first, second in zip(FILE_NAMES, first_images, images)
                if first != second
            ]
            raise RuntimeError(
                f"{scenario}: file images changed after the first repaired "
                f"reopen: {', '.join(changed)}"
            )

    print(
        f"{scenario}: rows={SCENARIOS[scenario]} certified_end={expected_end} "
        "two independent reopens stable"
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("probe", type=Path)
    args = parser.parse_args()
    executable = args.probe.resolve()

    if platform.system() != "Linux":
        parser.error("this publisher probe requires Linux")
    if not executable.is_file() or not os.access(executable, os.X_OK):
        parser.error(f"probe is not an executable file: {executable}")

    try:
        with tempfile.TemporaryDirectory(prefix="bloodpg-multisession-linux-") as temp:
            parent = Path(temp)
            for scenario in SCENARIOS:
                run_case(executable, parent, scenario)
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f"multisession Linux publisher failed: {error}", file=sys.stderr)
        return 1

    print("multisession Linux publisher passed all four real-file cases")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
