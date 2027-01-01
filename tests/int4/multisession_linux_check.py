#!/usr/bin/env python3
"""Run the finite two-peer publisher and verify two clean real-file reopens."""

from __future__ import annotations

import argparse
import hashlib
import os
import platform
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
FILE_NAMES = ("lock", "control", "wal", "data")
# Matches storage.linux_files.MAX_WAL_BYTES for the certified end boundary.
MAX_CERTIFIED_END = 1_048_576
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
    if kind not in {"CERTIFIED", "RECOVERED"}:
        raise RuntimeError(f"unknown end marker kind: {kind!r}")

    prefix = f"MSL_{kind}_END=".encode("ascii")
    if not output.endswith(b"\n") or output.count(b"\n") != 1:
        raise RuntimeError(f"expected exactly one MSL_{kind}_END line, got {output!r}")

    line = output[:-1]
    if not line.startswith(prefix):
        raise RuntimeError(f"expected exactly one MSL_{kind}_END line, got {output!r}")
    digits = line[len(prefix) :]
    if not digits or any(byte < ord("0") or byte > ord("9") for byte in digits):
        raise RuntimeError(f"invalid MSL_{kind}_END value: {digits!r}")
    if len(digits) > 1 and digits.startswith(b"0"):
        raise RuntimeError(f"noncanonical MSL_{kind}_END value: {digits!r}")
    if len(digits) > len(str(MAX_CERTIFIED_END)):
        raise RuntimeError(f"MSL_{kind}_END exceeds the WAL capacity: {digits!r}")

    end = int(digits)
    if not 0 < end <= MAX_CERTIFIED_END:
        raise RuntimeError(
            f"MSL_{kind}_END must be in 1..{MAX_CERTIFIED_END}, got {end}"
        )
    return end


def check_end_parser_contract() -> None:
    if certified_end(b"MSL_CERTIFIED_END=20808\n", "CERTIFIED") != 20_808:
        raise RuntimeError("certified end parser rejected its exact marker")
    if certified_end(b"MSL_RECOVERED_END=20808\n", "RECOVERED") != 20_808:
        raise RuntimeError("recovered end parser rejected its exact marker")

    invalid_outputs = (
        ("swapped marker", b"MSL_RECOVERED_END=20808\n", "CERTIFIED"),
        ("missing marker", b"", "CERTIFIED"),
        ("missing newline", b"MSL_CERTIFIED_END=20808", "CERTIFIED"),
        ("leading diagnostic", b"COMMIT\nMSL_CERTIFIED_END=20808\n", "CERTIFIED"),
        ("trailing diagnostic", b"MSL_CERTIFIED_END=20808\nCOMMIT\n", "CERTIFIED"),
        (
            "duplicate marker",
            b"MSL_CERTIFIED_END=20808\nMSL_CERTIFIED_END=20808\n",
            "CERTIFIED",
        ),
        ("zero end", b"MSL_CERTIFIED_END=0\n", "CERTIFIED"),
        ("negative end", b"MSL_CERTIFIED_END=-1\n", "CERTIFIED"),
        ("nondecimal end", b"MSL_CERTIFIED_END=twenty\n", "CERTIFIED"),
        ("leading zero", b"MSL_CERTIFIED_END=020808\n", "CERTIFIED"),
        (
            "end beyond WAL capacity",
            b"MSL_CERTIFIED_END=1048577\n",
            "CERTIFIED",
        ),
        (
            "u64 overflow",
            b"MSL_CERTIFIED_END=18446744073709551616\n",
            "CERTIFIED",
        ),
    )
    for label, output, kind in invalid_outputs:
        try:
            certified_end(output, kind)
        except RuntimeError:
            continue
        raise RuntimeError(f"end parser accepted {label}: {output!r}")


def image_set(database: Path) -> tuple[bytes, ...]:
    return tuple((database / name).read_bytes() for name in FILE_NAMES)


class ReopenVerificationError(RuntimeError):
    """A locked reopen failed, with observations retained up to the failure."""

    def __init__(self, message: str, attempts: list[dict[str, object]]) -> None:
        self.attempts = tuple(dict(attempt) for attempt in attempts)
        super().__init__(message)


def verify_reopens(
    executable: Path,
    root: Path,
    expected_end: int,
    label: str,
    arguments: list[str],
    *,
    reopen_command: str = "reopen",
) -> dict[str, object]:
    if not reopen_command or "\0" in reopen_command:
        raise ValueError("reopen command must be a nonempty argument")
    database = root / "database"

    first_images: tuple[bytes, ...] | None = None
    attempts: list[dict[str, object]] = []
    for reopen_number in (1, 2):
        attempt: dict[str, object] = {"number": reopen_number}
        attempts.append(attempt)
        try:
            output = run_probe(
                executable,
                [reopen_command, *arguments, str(root), str(expected_end)],
            )
            reopened_end = certified_end(output, "RECOVERED")
            attempt["recovered_end"] = reopened_end
            if reopened_end != expected_end:
                raise RuntimeError(
                    f"certified end {reopened_end}, expected {expected_end}"
                )

            images = image_set(database)
            attempt["image_sha256"] = {
                name: hashlib.sha256(image).hexdigest()
                for name, image in zip(FILE_NAMES, images)
            }
            if first_images is None:
                first_images = images
            elif images != first_images:
                changed = [
                    name
                    for name, first, second in zip(FILE_NAMES, first_images, images)
                    if first != second
                ]
                raise RuntimeError(
                    "file images changed after the first repaired reopen: "
                    f"{', '.join(changed)}"
                )
        except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
            raise ReopenVerificationError(
                f"{label}: reopen {reopen_number} failed: {error}", attempts
            ) from error

    return {
        "command": reopen_command,
        "expected_end": expected_end,
        "attempts": attempts,
        "file_names": list(FILE_NAMES),
        "stable_images": True,
    }


def run_case(executable: Path, parent: Path, scenario: str) -> None:
    root = parent / scenario
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)

    fresh_output = run_probe(executable, ["fresh", scenario, str(root)])
    expected_end = certified_end(fresh_output, "CERTIFIED")
    verify_reopens(executable, root, expected_end, scenario, [scenario])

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
        check_end_parser_contract()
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
