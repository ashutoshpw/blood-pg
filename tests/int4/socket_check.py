"""One private socket per Blood process, with bounded synthetic clients only."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile

from check import frame, reference, replay_vectors

ORACLE = Path(__file__).resolve().parents[1] / "oracle"
sys.path.insert(0, str(ORACLE))
import libpq_live as pq


def startup(user: bytes = b"synthetic-user") -> bytes:
    body = (b"user\0" + user + b"\0database\0postgres\0client_encoding\0UTF8\0"
            b"options\0-c TimeZone=UTC -c DateStyle=ISO,MDY\0\0")
    return frame(b"", struct.pack("!I", 196608) + body)


SSL = struct.pack("!II", 8, 80877103)
END = frame(b"X", b"")
READY = frame(b"Z", b"I")


def expect_bytes(client: socket.socket, expected: bytes, index: int) -> None:
    received = bytearray()
    while len(received) < len(expected):
        part = client.recv(len(expected) - len(received))
        if not part:
            break
        received.extend(part)
    if received != expected:
        raise AssertionError(f"exchange {index}: expected {expected.hex()}, got {received.hex()}")


def exchange(
    probe: Path, chunks: list[bytes], failure: bytes = b"", *,
    send_eof: bool = False, replies: list[bytes] | None = None,
) -> bytes:
    client, server = socket.socketpair()
    with client, server, subprocess.Popen([probe], stdin=server, stderr=subprocess.PIPE) as child:
        server.close()
        client.settimeout(5)
        try:
            for index, chunk in enumerate(chunks):
                client.sendall(chunk)
                if replies is not None:
                    expect_bytes(client, replies[index], index)
                elif index == 0 and chunk == SSL and client.recv(1) != b"N":
                    raise AssertionError("expected SSL refusal")
            if send_eof:
                client.shutdown(socket.SHUT_WR)
            output = bytearray()
            while data := client.recv(4096):
                output.extend(data)
                if len(output) > 65536:
                    raise AssertionError("excess response data")
            _, stderr = child.communicate(timeout=5)
        finally:
            if child.poll() is None:
                child.kill()
        if failure:
            if child.returncode != 1 or stderr.strip() != b"blood failure: " + failure or output:
                raise AssertionError((child.returncode, stderr, output))
        elif child.returncode or stderr:
            raise AssertionError((child.returncode, stderr))
        return bytes(output)


def extended_check(probe: Path, welcome: bytes, simple: bytes, expected: bytes) -> None:
    fixtures = json.loads((ORACLE / "extended_query_fixtures.json").read_text(encoding="utf-8"))
    requests = [startup()]
    replies = [welcome]
    for case in fixtures["cases"]:
        requests.append(bytes.fromhex("".join(case["frontend_raw_frames"])))
        replies.append(b"".join(reference(raw) for raw in case["expected"]["raw_backend_frames"]))
    # Wait for each Sync reply before the next cycle, then switch to simple queries.
    if exchange(probe, requests + [simple, END], replies=replies + [expected, b""]):
        raise AssertionError("extra bytes after the last simple query")
    # Send the reverse transition and all three extended cycles in one write.
    pipeline = startup() + simple + b"".join(requests[1:]) + END
    if exchange(probe, [pipeline]) != welcome + expected + b"".join(replies[1:]):
        raise AssertionError("pipelined simple and extended responses differ")

    parse, bind, _, _, _ = map(bytes.fromhex, fixtures["cases"][0]["frontend_raw_frames"])
    parse_ok = bytes.fromhex(fixtures["cases"][0]["expected"]["raw_backend_frames"][0])
    exchange(probe, [startup(), bind], b"int4_probe.socket.TransportError", replies=[welcome, b""])
    exchange(probe, [startup(), parse, frame(b"Q", b"SELECT 42\0")],
             b"int4_probe.socket.TransportError", replies=[welcome, parse_ok, b""])
    print("extended socket replay passed: success, syntax failure, Sync recovery and protocol switches")


def raw_check(probe: Path, fixtures: dict) -> None:
    stream, expected = replay_vectors(fixtures)
    welcome = frame(b"R", bytes(4))
    for name, value in (("server_version", "18.6"), ("server_encoding", "UTF8"),
                        ("client_encoding", "UTF8"), ("DateStyle", "ISO, MDY"), ("TimeZone", "UTC")):
        welcome += frame(b"S", f"{name}\0{value}\0".encode())
    welcome += READY
    extended_check(probe, welcome, stream, expected)
    for chunks in ([startup() + stream + END], [SSL, startup()[:4], startup()[4:], stream, END]):
        if exchange(probe, chunks) != welcome + expected:
            raise AssertionError("startup or query response differs from expected bytes")
    # Exact cumulative budget, including startup and Terminate.
    padding = 4096 - len(startup()) - len(stream) - len(END)
    first_end = 1 + int.from_bytes(stream[1:5], "big")
    padded = frame(b"Q", b" " * padding + stream[5:first_end])
    tail = stream[first_end:]
    if exchange(probe, [startup() + padded + tail + END]) != welcome + expected:
        raise AssertionError("4096-byte stream failed")
    exchange(probe, [SSL, SSL], b"bloodpg.session.TestStartupError")
    exchange(probe, [startup(b"wrong")], b"bloodpg.session.TestStartupError")
    exchange(probe, [startup()[:6]], b"int4_probe.socket.TransportError", send_eof=True)
    # Supply the full startup header and require rejection before client EOF.
    exchange(probe, [struct.pack("!II", 4097, 196608)], b"int4_probe.socket.TransportError")
    print("socket replay passed: direct and SSL refusal, nine queries each, four rejected streams")


def serve_once(listener: socket.socket, probe: Path) -> None:
    connection, _ = listener.accept()
    with connection:
        subprocess.run([probe], stdin=connection, check=True, timeout=10)


@contextmanager
def private_peer(probe: Path):
    """Run one Blood peer and require its successful exit after the client disconnects."""
    with tempfile.TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as listener:
        root = Path(tmp).resolve()
        listener.bind(str(root / ".s.PGSQL.5432"))
        listener.listen(1)
        listener.settimeout(10)
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(serve_once, listener, probe)
            try:
                yield root
            finally:
                worker.result()


def blood_driver_check(probe: Path, client: Path) -> None:
    with private_peer(probe) as root:
        result = subprocess.run(
            [client, "--synthetic-peer", root / ".s.PGSQL.5432"],
            capture_output=True, timeout=10, check=True,
        )
        if b"synthetic peer passed" not in result.stdout or result.stderr:
            raise AssertionError((result.stdout, result.stderr))
    print("Blood client to Blood passed: synthetic startup, SELECT 42, idle, Terminate and EOF")


def peer_expected(expected: dict) -> dict:
    """Exclude only PostgreSQL scanner implementation fields on the Blood leg."""
    if not expected["error"]:
        return expected
    error = expected["error"].copy()
    for field in ("file", "line", "routine"):
        del error[field]
    return {**expected, "error": error}


def driver_check(probe: Path, fixtures: dict, pg_bin: Path) -> None:
    libdir = subprocess.check_output([pg_bin / "pg_config", "--libdir"], text=True).strip()
    library = pq.pinned_library_path(pg_bin.parent, Path(libdir))
    api = pq._bind(ctypes.CDLL(str(library)))
    pq.require_libpq_version(api.PQlibVersion())
    # This script runs in a dedicated process. Keep ambient service settings out.
    for key in list(os.environ):
        if key.startswith("PG"):
            del os.environ[key]
    notices = []
    receiver = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)

    @receiver
    def unexpected_notice(_argument, _result):
        notices.append("unexpected libpq notice")

    api.PQsetNoticeReceiver.argtypes = [ctypes.c_void_p, receiver, ctypes.c_void_p]
    api.PQsetNoticeReceiver.restype = ctypes.c_void_p
    with private_peer(probe) as root:
        connection = pq._connect(api, root, 5432, "synthetic-user", root / "disabled.pgpass")
        try:
            api.PQsetNoticeReceiver(connection, unexpected_notice, None)
            pq.require_protocol_version(api.PQprotocolVersion(connection), api.PQfullProtocolVersion(connection))
            pq.require_server_version(api.PQserverVersion(connection))
            pq.require_idle_transaction(api.PQtransactionStatus(connection), "startup")
            cases = {case["id"]: case for case in fixtures["cases"]}
            for key in fixtures["bounded_simple_query_session"]["case_ids"]:
                case = cases[key]
                result = api.PQexec(connection, case["sql"].encode())
                if not result:
                    raise AssertionError(f"{key}: no libpq result")
                try:
                    actual, status = pq._capture_result(api, result, notices)
                finally:
                    api.PQclear(result)
                expected = peer_expected(case["expected"])
                if status != (pq.PGRES_FATAL_ERROR if expected["error"] else pq.PGRES_TUPLES_OK):
                    raise AssertionError(f"{key}: wrong result status {status}")
                pq.require_idle_transaction(api.PQtransactionStatus(connection), key)
                actual["ready_status"] = "I"
                pq.assert_driver_result_matches(expected, actual, key)

            extended = json.loads((ORACLE / "extended_query_fixtures.json").read_text(encoding="utf-8"))
            params = [{**case, "expected": peer_expected(case["expected"])} for case in extended["cases"]]
            report = pq.replay_params_cases(api, connection, params, notices, [])
            if report["cases"] != 3:
                raise AssertionError(f"expected three extended queries, got {report!r}")
        finally:
            api.PQfinish(connection)
    print("libpq 18.6 to Blood passed: protocol 3.0, nine simple queries, three PQexecParams cases, one private socket")


if __name__ == "__main__":
    executable = Path(sys.argv[1]).resolve(strict=True)
    data = json.loads((ORACLE / "fixtures.json").read_text(encoding="utf-8"))
    raw_check(executable, data)
    blood_driver_check(executable, Path(sys.argv[2]).resolve(strict=True))
    if os.environ.get("PG_BIN"):
        driver_check(executable, data, Path(os.environ["PG_BIN"]).resolve(strict=True))
