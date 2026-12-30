"""Run the bounded Blood transaction candidate against the merged oracle comparator."""

from __future__ import annotations

import json
from pathlib import Path
import struct
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests" / "oracle" / "transaction_query_fixtures.json"
MAX_OUTPUT_BYTES = 1 << 20


def frontend_frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def query_stream(fixtures: dict[str, object]) -> bytes:
    cases = fixtures["cases"]
    data = bytearray()
    for case in cases:
        query = case["sql"].encode("utf-8") + b"\0"
        data.extend(frontend_frame(b"Q", query))
    data.extend(frontend_frame(b"X", b""))
    return bytes(data)


def split_at_ready(output: bytes, expected_count: int) -> list[bytes]:
    if len(output) > MAX_OUTPUT_BYTES:
        raise ValueError(f"candidate output exceeds {MAX_OUTPUT_BYTES} bytes")
    streams: list[bytes] = []
    current = bytearray()
    offset = 0
    while offset < len(output):
        if len(output) - offset < 5:
            raise ValueError(f"truncated backend frame header at output byte {offset}")
        kind = output[offset:offset + 1]
        length = struct.unpack_from("!I", output, offset + 1)[0]
        if length < 4 or length > MAX_OUTPUT_BYTES:
            raise ValueError(f"invalid backend frame length {length} at output byte {offset}")
        end = offset + length + 1
        if end > len(output):
            raise ValueError(
                f"truncated backend frame at output byte {offset}: declares {length} bytes, "
                f"only {len(output) - offset - 1} remain"
            )
        frame = output[offset:end]
        current.extend(frame)
        offset = end
        if kind == b"Z":
            if len(frame) != 6 or frame[5:6] not in (b"I", b"T", b"E"):
                raise ValueError(f"invalid ReadyForQuery frame ending at output byte {end}")
            streams.append(bytes(current))
            current.clear()
            if len(streams) > expected_count:
                raise ValueError(f"candidate emitted more than {expected_count} query responses")
    if current:
        raise ValueError("candidate output ended before ReadyForQuery")
    if len(streams) != expected_count:
        raise ValueError(f"expected {expected_count} framed query responses, got {len(streams)}")
    return streams


def main(executable: Path) -> None:
    fixtures = json.loads(FIXTURE.read_text(encoding="utf-8"))
    cases = fixtures.get("cases")
    if not isinstance(cases, list) or len(cases) != 20:
        raise ValueError("transaction fixture must contain exactly 20 ordered cases")
    stream = query_stream(fixtures)
    result = subprocess.run(
        [str(executable.resolve(strict=True))],
        input=stream,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
        timeout=10,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"candidate exited {result.returncode}: {result.stderr.decode('utf-8', errors='replace').strip()}"
        )
    response_streams = split_at_ready(result.stdout, len(cases))

    transaction_directory = str(Path(__file__).resolve().parent)
    sys.path.insert(0, transaction_directory)
    try:
        from comparator import compare_candidate_responses
    finally:
        sys.path.remove(transaction_directory)

    report = compare_candidate_responses(response_streams)
    print(
        f"Blood transaction candidate matched {report.case_count} actual response streams "
        f"from {len(stream)} input bytes; mapped relation OID {report.relation_oid}"
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(f"usage: {sys.argv[0]} /path/to/blood-transaction-candidate")
    main(Path(sys.argv[1]))
