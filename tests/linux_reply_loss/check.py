"""Bounded private relay test for COMMIT replies lost after backend delivery."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
DATABASE_DIR = "database"
CONTROL_BYTES = 65_536
DATA_BYTES = 65_536
MAX_WAL_BYTES = 1_048_576
MAX_RESPONSE_BYTES = 64 * 1024
SOCKET_TIMEOUT_SECONDS = 3.0
CHILD_TIMEOUT_SECONDS = 5.0
FILE_MODE = 0o600
DIR_MODE = 0o700


def _load_socket_helpers() -> Any:
    path = REPO_ROOT / "tests" / "int4" / "linux_socket_check.py"
    spec = importlib.util.spec_from_file_location("bloodpg_reply_loss_socket_helpers", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load merged socket helpers at {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


socket_helpers = _load_socket_helpers()
BackendFrame = socket_helpers.BackendFrame


class Delivery(str, Enum):
    FULL = "full"
    ZERO = "zero"
    COMMAND_ONLY = "command_only"


class ClientTerminalState(str, Enum):
    ACKNOWLEDGED = "acknowledged"
    NO_BYTES_EOF = "no_bytes_eof_ambiguous"
    INCOMPLETE_EOF = "incomplete_eof_ambiguous"
    INCOMPLETE_OPEN = "incomplete_open"
    INVALID_EOF = "invalid_eof_ambiguous"
    PENDING = "pending"


@dataclass(frozen=True)
class ClientLedger:
    """Independent classification derived only from bytes read by the client."""

    state: ClientTerminalState
    acknowledged: bool
    ambiguous: bool
    eof: bool
    raw: bytes


@dataclass(frozen=True)
class FileSnapshot:
    control: bytes
    wal: bytes
    data: bytes


class RecordingPeer:
    """Record exactly the bytes consumed by the existing merged frame reader."""

    def __init__(self, peer: socket.socket, captured: bytearray):
        self._peer = peer
        self._captured = captured

    def recv(self, length: int) -> bytes:
        data = self._peer.recv(length)
        self._captured.extend(data)
        return data


def _backend_frame_bytes(frame: BackendFrame) -> bytes:
    tag, body = frame
    return tag + struct.pack("!I", len(body) + 4) + body


def _parse_complete_frames(raw: bytes) -> list[BackendFrame]:
    frames: list[BackendFrame] = []
    offset = 0
    while offset < len(raw):
        if len(raw) - offset < 5:
            raise ValueError(f"truncated backend frame header at byte {offset}")
        length = struct.unpack_from("!I", raw, offset + 1)[0]
        if length < 4 or length > MAX_RESPONSE_BYTES:
            raise ValueError(f"invalid backend frame length {length} at byte {offset}")
        end = offset + length + 1
        if end > len(raw):
            raise ValueError(
                f"truncated backend frame at byte {offset}: declares {length}, "
                f"has {len(raw) - offset - 1} bytes"
            )
        frames.append((raw[offset : offset + 1], raw[offset + 5 : end]))
        offset = end
    return frames


def observe_backend_commit(raw: bytes) -> None:
    """Validate the relay's independent observation of a complete backend reply."""
    expected = socket_helpers.command_response(b"COMMIT", b"I")
    try:
        actual = _parse_complete_frames(raw)
    except ValueError as error:
        raise AssertionError(f"relay did not observe a complete backend COMMIT reply: {error}") from error
    if actual != expected:
        raise AssertionError(
            "relay did not observe the exact complete backend COMMIT reply: "
            f"expected {socket_helpers.show_frames(expected)}, got {socket_helpers.show_frames(actual)}"
        )


def select_delivery(raw: bytes, delivery: Delivery) -> bytes:
    """Choose client-visible bytes only after validating the complete backend reply."""
    observe_backend_commit(raw)
    if delivery is Delivery.FULL:
        return raw
    if delivery is Delivery.ZERO:
        return b""
    if delivery is Delivery.COMMAND_ONLY:
        return _backend_frame_bytes(socket_helpers.command_response(b"COMMIT", b"I")[0])
    raise ValueError(f"unsupported delivery mode {delivery!r}")


def client_commit_ledger(raw: bytes, *, eof: bool) -> ClientLedger:
    """Classify the terminal response using only bytes observed by the client."""
    if type(raw) is not bytes or type(eof) is not bool:
        raise TypeError("client ledger requires raw bytes and a boolean EOF observation")
    expected = b"".join(
        _backend_frame_bytes(frame)
        for frame in socket_helpers.command_response(b"COMMIT", b"I")
    )
    if raw == expected:
        return ClientLedger(ClientTerminalState.ACKNOWLEDGED, True, False, eof, raw)
    if not raw and eof:
        return ClientLedger(ClientTerminalState.NO_BYTES_EOF, False, True, eof, raw)
    if raw and expected.startswith(raw):
        state = ClientTerminalState.INCOMPLETE_EOF if eof else ClientTerminalState.INCOMPLETE_OPEN
        return ClientLedger(state, False, True, eof, raw)
    if not raw:
        return ClientLedger(ClientTerminalState.PENDING, False, True, eof, raw)
    return ClientLedger(ClientTerminalState.INVALID_EOF, False, True, eof, raw)


def _write_private(path: Path, content: bytes) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, FILE_MODE)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(content)
    os.chmod(path, FILE_MODE)


def _record_bytes(evidence: dict[str, bytes], label: str, raw: bytes) -> None:
    safe = "".join(char if char.isalnum() or char in "-_" else "_" for char in label)
    evidence[f"{safe}.bin"] = raw


def read_client_to_eof(peer: socket.socket, evidence: dict[str, bytes], label: str) -> bytes:
    raw = bytearray()
    try:
        while True:
            chunk = peer.recv(4096)
            if not chunk:
                return bytes(raw)
            raw.extend(chunk)
            if len(raw) > MAX_RESPONSE_BYTES:
                raise AssertionError(f"client response exceeded {MAX_RESPONSE_BYTES} bytes")
    finally:
        _record_bytes(evidence, label, bytes(raw))


def read_recorded_response(
    peer: socket.socket, evidence: dict[str, bytes], label: str
) -> tuple[bytes, list[BackendFrame]]:
    captured = bytearray()
    try:
        frames = socket_helpers.read_until_ready(RecordingPeer(peer, captured))
        return bytes(captured), frames
    finally:
        _record_bytes(evidence, label, bytes(captured))


def _validate_private_file(path: Path, *, exact: int | None, maximum: int) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise AssertionError(f"database file is not a regular file: {path}")
    if info.st_uid != os.geteuid():
        raise AssertionError(f"database file owner differs from controller uid: {path}")
    if stat.S_IMODE(info.st_mode) != FILE_MODE or info.st_nlink != 1:
        raise AssertionError(f"database file mode/link count is unsafe: {path}")
    if info.st_size > maximum or (exact is not None and info.st_size != exact):
        raise AssertionError(
            f"database file size is outside its bound: {path} has {info.st_size} bytes"
        )
    raw = path.read_bytes()
    if exact is not None and len(raw) != exact:
        raise AssertionError(f"database file read size differs from stat: {path}")
    return raw


def read_snapshot(root: Path) -> FileSnapshot:
    root_info = root.lstat()
    if not stat.S_ISDIR(root_info.st_mode) or stat.S_IMODE(root_info.st_mode) != DIR_MODE:
        raise AssertionError(f"database root is not a private {DIR_MODE:04o} directory: {root}")
    database = root / DATABASE_DIR
    database_info = database.lstat()
    if not stat.S_ISDIR(database_info.st_mode) or stat.S_IMODE(database_info.st_mode) != DIR_MODE:
        raise AssertionError(f"database directory is not private: {database}")
    if {entry.name for entry in root.iterdir()} != {DATABASE_DIR}:
        raise AssertionError("private root has unexpected entries")
    if {entry.name for entry in database.iterdir()} != {"lock", "control", "wal", "data"}:
        raise AssertionError("private database has unexpected entries")
    _validate_private_file(database / "lock", exact=0, maximum=0)
    control = _validate_private_file(database / "control", exact=CONTROL_BYTES, maximum=CONTROL_BYTES)
    wal = _validate_private_file(database / "wal", exact=None, maximum=MAX_WAL_BYTES)
    data = _validate_private_file(database / "data", exact=DATA_BYTES, maximum=DATA_BYTES)
    if not wal or not control.startswith(b"BPGCTL01"):
        raise AssertionError("private control or WAL image is empty or has an invalid control header")
    return FileSnapshot(control=control, wal=wal, data=data)


def _write_dirty_data(root: Path) -> bytes:
    dirty = bytes((index % 251) + 1 for index in range(DATA_BYTES))
    path = root / DATABASE_DIR / "data"
    with path.open("r+b") as handle:
        view = memoryview(dirty)
        while view:
            written = handle.write(view)
            if written is None or written <= 0:
                raise AssertionError("dirty data write made no progress")
            view = view[written:]
        handle.flush()
    if path.read_bytes() != dirty:
        raise AssertionError("private dirty data did not read back byte-for-byte")
    return dirty


class Relay:
    """Deterministic two-socketpair relay with separate client and backend streams."""

    def __init__(self, probe: Path, mode: str, root: Path, label: str, harness: "Harness"):
        self.probe = probe
        self.mode = mode
        self.root = root
        self.label = label
        self.harness = harness
        self.client, self.front_relay = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.backend_relay, probe_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        # Keep the inherited child endpoint blocking. Python timeouts put its
        # descriptor into nonblocking mode, which Blood's blocking recv rejects.
        for peer in (self.client, self.front_relay, self.backend_relay):
            peer.settimeout(SOCKET_TIMEOUT_SECONDS)
        try:
            self.child = subprocess.Popen(
                [str(probe), mode, str(root)],
                stdin=probe_peer,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        finally:
            probe_peer.close()
        self.closed = False
        self.returncode: int | None = None
        self.stdout: bytes | None = None
        self.stderr: bytes | None = None
        self.child_collected = False
        self.harness.events.append(
            {"event": "child_started", "label": label, "mode": mode, "pid": self.child.pid}
        )

    def _send_client_packet(self, raw: bytes, label: str) -> None:
        _record_bytes(self.harness.evidence, f"{self.label}-{label}-client-request", raw)
        self.client.sendall(raw)
        forwarded = socket_helpers.read_exact(self.front_relay, len(raw))
        if forwarded != raw:
            raise AssertionError(f"relay changed client request bytes for {label}")
        _record_bytes(self.harness.evidence, f"{self.label}-{label}-relay-request", forwarded)
        self.backend_relay.sendall(forwarded)

    def _read_backend(self, label: str) -> tuple[bytes, list[BackendFrame]]:
        return read_recorded_response(
            self.backend_relay, self.harness.evidence, f"{self.label}-{label}-backend-observed"
        )

    def _read_client(self, label: str) -> tuple[bytes, list[BackendFrame]]:
        return read_recorded_response(
            self.client, self.harness.evidence, f"{self.label}-{label}-client-observed"
        )

    def startup(self) -> None:
        packet = socket_helpers.startup()
        self._send_client_packet(packet, "startup")
        backend_raw, backend_frames = self._read_backend("startup")
        self.front_relay.sendall(backend_raw)
        client_raw, client_frames = self._read_client("startup")
        expected = socket_helpers.startup_response()
        socket_helpers.expect_frames(f"{self.label} backend startup", backend_frames, expected)
        socket_helpers.expect_frames(f"{self.label} client startup", client_frames, expected)
        if client_raw != backend_raw:
            raise AssertionError("relay changed startup response bytes")

    def query(self, sql: str, expected: list[BackendFrame]) -> bytes:
        packet = socket_helpers.frontend_query(sql)
        self._send_client_packet(packet, f"sql-{sql}")
        backend_raw, backend_frames = self._read_backend(f"sql-{sql}")
        socket_helpers.expect_frames(f"{self.label} backend {sql}", backend_frames, expected)
        self.front_relay.sendall(backend_raw)
        client_raw, client_frames = self._read_client(f"sql-{sql}")
        socket_helpers.expect_frames(f"{self.label} client {sql}", client_frames, expected)
        if client_raw != backend_raw:
            raise AssertionError(f"relay changed complete {sql} response bytes")
        if self.child.poll() is not None:
            raise AssertionError(f"probe exited before client shutdown after {sql}")
        return client_raw

    def terminal_commit(self, delivery: Delivery) -> ClientLedger:
        self._send_client_packet(socket_helpers.frontend_query("COMMIT"), "terminal-commit")
        backend_raw, backend_frames = self._read_backend("terminal-commit")
        socket_helpers.expect_frames(
            f"{self.label} backend terminal COMMIT",
            backend_frames,
            socket_helpers.command_response(b"COMMIT", b"I"),
        )
        observe_backend_commit(backend_raw)
        self.harness.events.append(
            {
                "event": "relay_complete_backend_commit_observed",
                "label": self.label,
                "raw_bytes": len(backend_raw),
                "complete_command_and_ready": True,
                "delivery": delivery.value,
            }
        )

        delivered = select_delivery(backend_raw, delivery)
        _record_bytes(self.harness.evidence, f"{self.label}-relay-delivered-commit", delivered)
        if delivered:
            self.front_relay.sendall(delivered)
        if delivery is Delivery.FULL:
            client_raw, client_frames = self._read_client("terminal-commit")
            socket_helpers.expect_frames(
                f"{self.label} client terminal COMMIT",
                client_frames,
                socket_helpers.command_response(b"COMMIT", b"I"),
            )
            if client_raw != delivered:
                raise AssertionError("full relay delivery differed from client-observed COMMIT bytes")
            eof = False
        else:
            self.front_relay.shutdown(socket.SHUT_WR)
            client_raw = read_client_to_eof(
                self.client,
                self.harness.evidence,
                f"{self.label}-client-terminal-through-eof",
            )
            eof = True

        ledger = client_commit_ledger(client_raw, eof=eof)
        self.harness.events.append(
            {
                "event": "client_only_terminal_ledger",
                "label": self.label,
                "state": ledger.state.value,
                "acknowledged": ledger.acknowledged,
                "ambiguous": ledger.ambiguous,
                "eof": ledger.eof,
                "client_bytes": len(ledger.raw),
            }
        )
        _record_bytes(self.harness.evidence, f"{self.label}-client-ledger-input", ledger.raw)

        if delivery is Delivery.FULL:
            self._send_client_packet(socket_helpers.TERMINATE, "client-terminate")
        else:
            _record_bytes(
                self.harness.evidence,
                f"{self.label}-relay-cleanup-terminate-not-client-input",
                socket_helpers.TERMINATE,
            )
            self.backend_relay.sendall(socket_helpers.TERMINATE)
        self.backend_relay.close()
        self._collect_child()
        return ledger

    def finish_clean(self) -> None:
        self._send_client_packet(socket_helpers.TERMINATE, "client-terminate")
        self.backend_relay.close()
        self._collect_child()

    def _collect_child(self) -> None:
        try:
            stdout, stderr = self.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as error:
            if error.output is not None:
                self.stdout = bytes(error.output)
            if error.stderr is not None:
                self.stderr = bytes(error.stderr)
            self.harness.events.append(
                {"event": "child_timeout", "label": self.label, "timeout_seconds": CHILD_TIMEOUT_SECONDS}
            )
            raise AssertionError(f"{self.label}: probe did not exit within {CHILD_TIMEOUT_SECONDS}s")
        self.stdout = stdout
        self.stderr = stderr
        self.returncode = self.child.returncode
        self.child_collected = True
        _record_bytes(self.harness.evidence, f"{self.label}-child-stdout", stdout)
        _record_bytes(self.harness.evidence, f"{self.label}-child-stderr", stderr)
        self.harness.events.append(
            {
                "event": "child_reaped",
                "label": self.label,
                "returncode": self.returncode,
                "stdout_bytes": len(stdout),
                "stderr_bytes": len(stderr),
            }
        )
        if self.returncode != 0 or stdout or stderr:
            raise AssertionError(
                f"{self.label}: probe exit was {self.returncode}, stdout={stdout!r}, stderr={stderr!r}"
            )

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        for peer in (self.client, self.front_relay, self.backend_relay):
            try:
                peer.close()
            except OSError as error:
                self.harness.events.append(
                    {"event": "socket_cleanup_error", "label": self.label, "error": str(error)}
                )
        if self.child.poll() is None:
            try:
                self.child.kill()
            except OSError as error:
                self.harness.events.append(
                    {"event": "child_cleanup_kill_error", "label": self.label, "error": str(error)}
                )
        if not self.child_collected:
            try:
                stdout, stderr = self.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
                self.stdout = stdout
                self.stderr = stderr
                self.returncode = self.child.returncode
                self.child_collected = True
                _record_bytes(self.harness.evidence, f"{self.label}-cleanup-child-stdout", stdout)
                _record_bytes(self.harness.evidence, f"{self.label}-cleanup-child-stderr", stderr)
                self.harness.events.append(
                    {
                        "event": "cleanup_child_reaped",
                        "label": self.label,
                        "returncode": self.returncode,
                        "stdout_bytes": len(stdout),
                        "stderr_bytes": len(stderr),
                    }
                )
            except subprocess.TimeoutExpired:
                self.harness.events.append({"event": "child_unreaped_after_kill", "label": self.label})


class Harness:
    def __init__(self, workspace: Path):
        self.workspace = workspace
        self.evidence: dict[str, bytes] = {}
        self.events: list[dict[str, Any]] = []
        self.relays: list[Relay] = []

    def relay(self, probe: Path, mode: str, root: Path, label: str) -> Relay:
        relay = Relay(probe, mode, root, label, self)
        self.relays.append(relay)
        return relay

    def save_failure(self, error: BaseException) -> None:
        evidence_dir = self.workspace / "failure-evidence"
        try:
            evidence_dir.mkdir(mode=DIR_MODE)
            os.chmod(evidence_dir, DIR_MODE)
            for name, raw in sorted(self.evidence.items()):
                _write_private(evidence_dir / name, raw)
            manifest = {
                "error_type": type(error).__name__,
                "error": str(error),
                "events": self.events,
                "scope": "synthetic private socketpair test; no environment values recorded",
            }
            _write_private(
                evidence_dir / "manifest.json",
                (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8"),
            )
            print(f"failure workspace retained: {self.workspace}", file=sys.stderr)
            print(f"raw failure evidence: {evidence_dir}", file=sys.stderr)
        except BaseException as artifact_error:
            print(
                f"failure workspace retained at {self.workspace}; evidence save failed: {artifact_error}",
                file=sys.stderr,
            )


def _assert_same_certified_files(label: str, actual: FileSnapshot, expected: FileSnapshot) -> None:
    if actual.control != expected.control:
        raise AssertionError(f"{label}: control bytes changed after the target COMMIT")
    if actual.wal != expected.wal:
        raise AssertionError(f"{label}: WAL bytes changed after the target COMMIT")


def _run_reopen(
    harness: Harness, probe: Path, root: Path, label: str, expected_value: bytes
) -> FileSnapshot:
    relay = harness.relay(probe, "reopen", root, label)
    try:
        relay.startup()
        relay.query(
            "SELECT * FROM items",
            socket_helpers.select_response(b"7", expected_value, b"I"),
        )
        relay.finish_clean()
        snapshot = read_snapshot(root)
        for name, raw in (
            ("control", snapshot.control),
            ("wal", snapshot.wal),
            ("data", snapshot.data),
        ):
            _record_bytes(harness.evidence, f"{label}-file-{name}", raw)
        return snapshot
    finally:
        relay.close()


def _run_scenario(
    harness: Harness, probe: Path, workspace: Path, delivery: Delivery
) -> ClientLedger:
    label = delivery.value
    root = workspace / f"database-root-{label}"
    root.mkdir(mode=DIR_MODE)
    os.chmod(root, DIR_MODE)
    relay = harness.relay(probe, "fresh", root, f"fresh-{label}")
    try:
        relay.startup()
        relay.query(
            "CREATE TABLE items (id int4, value int4)",
            socket_helpers.command_response(b"CREATE TABLE", b"I"),
        )
        relay.query(
            "INSERT INTO items (id, value) VALUES (7, 60)",
            socket_helpers.command_response(b"INSERT 0 1", b"I"),
        )
        relay.query("BEGIN", socket_helpers.command_response(b"BEGIN", b"T"))
        relay.query(
            "UPDATE items SET value = 70 WHERE id = 7",
            socket_helpers.command_response(b"UPDATE 1", b"T"),
        )
        baseline_commit_raw = relay.query(
            "COMMIT", socket_helpers.command_response(b"COMMIT", b"I")
        )
        baseline_ledger = client_commit_ledger(baseline_commit_raw, eof=False)
        if not baseline_ledger.acknowledged or baseline_ledger.ambiguous:
            raise AssertionError("previous baseline COMMIT was not independently acknowledged by client bytes")
        relay.query(
            "SELECT * FROM items",
            socket_helpers.select_response(b"7", b"70", b"I"),
        )
        baseline_files = read_snapshot(root)
        _record_bytes(harness.evidence, f"{label}-baseline-control", baseline_files.control)
        _record_bytes(harness.evidence, f"{label}-baseline-wal", baseline_files.wal)
        _record_bytes(harness.evidence, f"{label}-baseline-data", baseline_files.data)

        relay.query("BEGIN", socket_helpers.command_response(b"BEGIN", b"T"))
        relay.query(
            "UPDATE items SET value = 99 WHERE id = 7",
            socket_helpers.command_response(b"UPDATE 1", b"T"),
        )
        staged_files = read_snapshot(root)
        _assert_same_certified_files("staged uncommitted UPDATE", staged_files, baseline_files)
        if staged_files.data != baseline_files.data:
            raise AssertionError("staged UPDATE changed derived data before COMMIT")

        ledger = relay.terminal_commit(delivery)
        expected_state = (
            ClientTerminalState.ACKNOWLEDGED
            if delivery is Delivery.FULL
            else ClientTerminalState.NO_BYTES_EOF
            if delivery is Delivery.ZERO
            else ClientTerminalState.INCOMPLETE_EOF
        )
        if ledger.state is not expected_state:
            raise AssertionError(
                f"{label}: client-only ledger state {ledger.state.value}, expected {expected_state.value}"
            )
        if ledger.acknowledged != (delivery is Delivery.FULL):
            raise AssertionError(f"{label}: client-only acknowledgment bit disagrees with delivered bytes")

        committed_files = read_snapshot(root)
        if committed_files.control == baseline_files.control or committed_files.wal == baseline_files.wal:
            raise AssertionError("target COMMIT did not publish new control and WAL bytes")
        _record_bytes(harness.evidence, f"{label}-target-control", committed_files.control)
        _record_bytes(harness.evidence, f"{label}-target-wal", committed_files.wal)
        _record_bytes(harness.evidence, f"{label}-target-data", committed_files.data)
    finally:
        relay.close()

    dirty = _write_dirty_data(root)
    _record_bytes(harness.evidence, f"{label}-dirty-derived-data", dirty)
    dirty_files = read_snapshot(root)
    _assert_same_certified_files(f"{label} dirty-data setup", dirty_files, committed_files)
    if dirty_files.data != dirty:
        raise AssertionError("dirty derived data was not installed exactly")

    first = _run_reopen(harness, probe, root, f"reopen-one-{label}", b"99")
    _assert_same_certified_files(f"{label} first SQL reopen", first, committed_files)
    if first.data == dirty:
        raise AssertionError(f"{label}: first SQL reopen did not repair the dirty data image")
    second = _run_reopen(harness, probe, root, f"reopen-two-{label}", b"99")
    _assert_same_certified_files(f"{label} second SQL reopen", second, committed_files)
    if first.data != second.data:
        raise AssertionError(f"{label}: repaired data bytes changed between separate SQL reopens")

    harness.events.append(
        {
            "event": "scenario_verified",
            "delivery": label,
            "baseline_acknowledged_value": 70,
            "target_client_state": ledger.state.value,
            "target_client_acknowledged": ledger.acknowledged,
            "reopened_value": 99,
            "separate_reopens": 2,
            "repaired_data_bytes_stable": True,
        }
    )
    return ledger


def main(probe: Path) -> None:
    if not sys.platform.startswith("linux"):
        raise SystemExit("Linux reply-loss check requires Linux")
    probe = probe.resolve(strict=True)
    if not probe.is_file() or not os.access(probe, os.X_OK):
        raise SystemExit(f"probe must be an executable regular file: {probe}")

    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-reply-loss-"))
    os.chmod(workspace, DIR_MODE)
    harness = Harness(workspace)
    results: list[tuple[Delivery, ClientTerminalState]] = []
    try:
        for delivery in (Delivery.FULL, Delivery.ZERO, Delivery.COMMAND_ONLY):
            ledger = _run_scenario(harness, probe, workspace, delivery)
            results.append((delivery, ledger.state))
    except BaseException as error:
        for relay in harness.relays:
            relay.close()
        harness.save_failure(error)
        raise
    else:
        shutil.rmtree(workspace)
    print(
        "Linux deliberate COMMIT reply loss passed: complete relay observation, full-delivery control, "
        "zero-byte and CommandComplete-only EOF, client-only acknowledgment ledger, and two stable "
        "SQL reopens returning 99 after local data repair"
    )
    for delivery, state in results:
        print(f"  {delivery.value}: client ledger={state.value}; two reopens=99; repaired bytes stable")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 tests/linux_reply_loss/check.py ABSOLUTE_PROBE")
    main(Path(sys.argv[1]))
