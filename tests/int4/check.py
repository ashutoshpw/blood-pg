"""Replay a finite post-startup stream against PostgreSQL 18.6 captures."""

import json
from pathlib import Path
import struct
import subprocess
import sys


def frame(tag: bytes, body: bytes) -> bytes:
    return tag + struct.pack("!I", len(body) + 4) + body


def reference(raw: str) -> bytes:
    packet = bytes.fromhex(raw)
    if packet[:1] != b"E":
        return packet
    # Only PostgreSQL's C source file, line and routine are implementation-specific.
    fields = packet[5:-1].split(b"\0")
    if (packet != frame(b"E", packet[5:]) or packet[-1:] != b"\0"
            or len(fields) != 9 or fields[-1] or
            b"".join(field[:1] for field in fields) != b"SVCMPFLR"):
        raise ValueError("unexpected PostgreSQL error layout")
    return frame(b"E", b"\0".join(fields[:5]) + b"\0\0")


def replay_vectors(fixtures: dict) -> tuple[bytes, bytes]:
    by_id = {case["id"]: case for case in fixtures["cases"]}
    stream = bytearray()
    expected = bytearray()
    for identifier in fixtures["bounded_simple_query_session"]["case_ids"]:
        case = by_id[identifier]
        stream.extend(frame(b"Q", case["sql"].encode() + b"\0"))
        for raw in case["expected"]["raw_backend_frames"]:
            expected.extend(reference(raw))
    return bytes(stream), bytes(expected)


def main(probe: Path) -> None:
    fixtures = json.loads((Path(__file__).parent.parent / "oracle/fixtures.json").read_text(encoding="utf-8"))
    stream, expected = replay_vectors(fixtures)
    end = frame(b"X", b"")
    result = subprocess.run([probe], input=stream + end, stdout=subprocess.PIPE, check=True, timeout=10)
    if result.stdout != expected:
        raise SystemExit(f"session: expected {expected.hex()}, got {result.stdout.hex()}")

    replay = b"int4_probe.ReplayError"
    session = b"bloodpg.session.SessionError"
    failures = {
        "empty EOF": (b"", replay),
        "truncated": (end[:-1], replay),
        "unsupported": (frame(b"Q", b"SELECT true\0") + end, session),
        "bad UTF-8": (frame(b"Q", b"SELECT \xff\0") + end, b"std.Malformed"),
        "missing NUL": (frame(b"Q", b"SELECT 1") + end, session),
        "after Terminate": (end + stream, replay),
        "oversized": (end + bytes(4096), b"std.sys.IoError"),
    }
    for label, (data, error) in failures.items():
        result = subprocess.run([probe], input=data, capture_output=True, timeout=10)
        if result.returncode != 1 or result.stdout or result.stderr.strip() != b"blood failure: " + error:
            raise SystemExit(f"{label}: expected explicit failure without output, got {result.returncode} {result.stderr!r} {result.stdout!r}")
    print(f"int4 session passed: {len(stream)} input bytes, {len(expected)} response bytes, "
          f"{len(failures)} rejected streams")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(strict=True))
