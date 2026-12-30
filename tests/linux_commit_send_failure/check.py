#!/usr/bin/env python3
"""Verify a real Linux backend send failure after a published COMMIT."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
MAX_RESPONSE_BYTES = 64 * 1024
SOCKET_TIMEOUT_SECONDS = 3.0
CHILD_TIMEOUT_SECONDS = 5.0
MAX_CHILD_OUTPUT_BYTES = 1_048_576
MAX_TRACE_BYTES = 4 * 1_048_576
DIR_MODE = 0o700
FILE_MODE = 0o600
SEND_SYSCALLS = frozenset(("sendto", "sendmsg", "write", "writev"))
TRACE_SYSCALLS = (
    "sendto,sendmsg,write,writev,pwrite64,pwritev,pwritev2,"
    "fsync,fdatasync,openat,openat2,close"
)
TRACE_LINE = re.compile(
    r"^\s*(?:(?:\[pid\s+\d+\]|\d+)\s+)?([A-Za-z0-9_]+)\((.*)\)\s+=\s+(.*)$"
)
HEX_RUN = re.compile(r"(?:\\x[0-9a-fA-F]{2})+")
ERRNO_PATTERN = re.compile(r"\bE[A-Z0-9]+\b")


class CheckError(RuntimeError):
    """A failed assertion in the focused Linux check."""


class CheckBlocked(RuntimeError):
    """The host did not produce the requested backend send-failure behavior."""


class SendOutcome(str, Enum):
    SUCCESS = "SUCCESS"
    EPIPE = "EPIPE"
    SIGPIPE = "SIGPIPE"


def fail(message: str) -> None:
    raise CheckError(message)


def _load_reply_loss_helpers() -> Any:
    path = REPO_ROOT / "tests" / "linux_reply_loss" / "check.py"
    name = "bloodpg_commit_send_failure_reply_loss_helpers"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        fail(f"cannot load merged reply-loss helpers at {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    write_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = write_bytecode
    return module


reply_loss = _load_reply_loss_helpers()
socket_helpers = reply_loss.socket_helpers
BackendFrame = socket_helpers.BackendFrame


@dataclass(frozen=True)
class TraceEvent:
    line_index: int
    syscall: str
    args: str
    result: str
    errno: str | None
    payloads: tuple[bytes, ...]


@dataclass(frozen=True)
class ClientLedgerEntry:
    label: str
    raw: bytes | None
    acknowledged: bool
    read_shutdown_before_request: bool


@dataclass(frozen=True)
class ClientLedger:
    entries: tuple[ClientLedgerEntry, ...]

    @property
    def acknowledgments(self) -> int:
        return sum(entry.acknowledged for entry in self.entries)

    def record(
        self,
        label: str,
        raw: bytes | None,
        *,
        read_shutdown_before_request: bool,
    ) -> ClientLedger:
        expected = b"".join(
            reply_loss._backend_frame_bytes(frame)
            for frame in socket_helpers.command_response(b"COMMIT", b"I")
        )
        acknowledged = (
            raw is not None
            and not read_shutdown_before_request
            and raw == expected
        )
        return ClientLedger(
            self.entries
            + (
                ClientLedgerEntry(
                    label=label,
                    raw=raw,
                    acknowledged=acknowledged,
                    read_shutdown_before_request=read_shutdown_before_request,
                ),
            )
        )

    def as_json(self) -> dict[str, object]:
        return {
            "entries": [
                {
                    "label": entry.label,
                    "raw_hex": None if entry.raw is None else entry.raw.hex(),
                    "acknowledged": entry.acknowledged,
                    "read_shutdown_before_request": entry.read_shutdown_before_request,
                }
                for entry in self.entries
            ],
            "acknowledgments": self.acknowledgments,
        }


def expected_commit_bytes() -> bytes:
    return b"".join(
        reply_loss._backend_frame_bytes(frame)
        for frame in socket_helpers.command_response(b"COMMIT", b"I")
    )


def parse_trace(trace: str) -> tuple[TraceEvent, ...]:
    if type(trace) is not str:
        fail("strace input must be text")
    events: list[TraceEvent] = []
    for line_index, line in enumerate(trace.splitlines()):
        match = TRACE_LINE.match(line)
        if match is None:
            continue
        syscall, args, result = match.groups()
        errno_match = ERRNO_PATTERN.search(result)
        payloads: list[bytes] = []
        for literal in HEX_RUN.findall(args):
            try:
                payloads.append(bytes.fromhex(literal.replace("\\x", "")))
            except ValueError as error:
                fail(f"could not decode strace hex buffer on line {line_index + 1}: {error}")
        events.append(
            TraceEvent(
                line_index=line_index,
                syscall=syscall,
                args=args,
                result=result,
                errno=None if errno_match is None else errno_match.group(0),
                payloads=tuple(payloads),
            )
        )
    return tuple(events)


def _successful_send(event: TraceEvent, expected: bytes) -> bool:
    if event.errno is not None or expected not in event.payloads:
        return False
    result = re.match(r"^\s*(\d+)\b", event.result)
    return result is not None and int(result.group(1)) == len(expected)


def _matching_commit_sends(trace: str) -> tuple[TraceEvent, ...]:
    expected = expected_commit_bytes()
    return tuple(
        event
        for event in parse_trace(trace)
        if event.syscall in SEND_SYSCALLS and expected in event.payloads
    )


def _matching_response_sends(trace: str, expected: bytes) -> tuple[TraceEvent, ...]:
    return tuple(
        event
        for event in parse_trace(trace)
        if event.syscall in SEND_SYSCALLS and expected in event.payloads
    )


def _require_target_publication_barriers(
    trace: str,
    matches: tuple[TraceEvent, ...],
    *,
    context: str,
) -> None:
    events = parse_trace(trace)
    first, target = matches
    update_reply = b"".join(
        reply_loss._backend_frame_bytes(frame)
        for frame in socket_helpers.command_response(b"UPDATE 1", b"T")
    )
    updates = _matching_response_sends(trace, update_reply)
    if len(updates) != 2 or not all(_successful_send(event, update_reply) for event in updates):
        raise CheckError(
            f"{context}: expected two successful UPDATE 1 replies before target COMMIT, "
            f"saw {len(updates)}"
        )
    if not first.line_index < updates[-1].line_index < target.line_index:
        raise CheckError(f"{context}: target COMMIT is not after the staged UPDATE reply")
    before_target = (
        event
        for event in events
        if updates[-1].line_index < event.line_index < target.line_index
    )
    successful_barriers = [
        event
        for event in before_target
        if event.syscall in {"fsync", "fdatasync"}
        and event.result.strip().startswith("0")
    ]
    wal_barriers = [
        event
        for event in successful_barriers
        if any(b"/database/wal" in payload for payload in event.payloads)
    ]
    control_barriers = [
        event
        for event in successful_barriers
        if any(b"/database/control" in payload for payload in event.payloads)
    ]
    if not wal_barriers or len(control_barriers) < 2:
        raise CheckError(
            f"{context}: expected target publication barriers after staged UPDATE: "
            f"WAL={len(wal_barriers)}, control={len(control_barriers)}"
        )


def verify_clean_send_trace(trace: str) -> SendOutcome:
    expected = expected_commit_bytes()
    matches = _matching_commit_sends(trace)
    if len(matches) != 2:
        raise CheckError(
            "clean control expected exactly two complete COMMIT response sends "
            f"(baseline and target), saw {len(matches)}"
        )
    if not all(_successful_send(event, expected) for event in matches):
        raise CheckError("clean control did not successfully send both exact COMMIT responses")
    _require_target_publication_barriers(trace, matches, context="clean control")
    if "SIGPIPE" in trace:
        raise CheckError("clean control trace contains SIGPIPE")
    return SendOutcome.SUCCESS


def verify_failed_send_trace(
    trace: str,
    *,
    returncode: int,
    stdout: bytes,
) -> SendOutcome:
    expected = expected_commit_bytes()
    matches = _matching_commit_sends(trace)
    if len(matches) != 2:
        raise CheckError(
            "failed-send case expected a successful baseline COMMIT send and one target "
            f"COMMIT send, saw {len(matches)} exact sends"
        )
    if not _successful_send(matches[0], expected):
        raise CheckError("the acknowledged baseline COMMIT was not a successful backend send")
    _require_target_publication_barriers(trace, matches, context="failed-send case")
    if stdout:
        raise CheckError(f"probe wrote unexpected stdout after target COMMIT failure: {stdout!r}")

    target = matches[1]
    if target.errno == "EPIPE":
        if "SIGPIPE" in trace:
            raise CheckError("EPIPE trace also contains SIGPIPE; preserve the unmasked signal result")
        if returncode == 0:
            raise CheckError("probe reported success after the traced target send returned EPIPE")
        return SendOutcome.EPIPE

    if "SIGPIPE" in trace:
        if returncode == 0:
            raise CheckError("probe reported success after the traced target send raised SIGPIPE")
        return SendOutcome.SIGPIPE

    if target.errno is None and _successful_send(target, expected):
        raise CheckBlocked(
            "client SHUT_RD did not make the target backend COMMIT send fail; "
            "the exact send succeeded"
        )
    raise CheckBlocked(
        "target backend COMMIT send had unsupported or unrecognized outcome: "
        f"result={target.result!r}, errno={target.errno!r}"
    )


def expect_client_ledger(
    ledger: ClientLedger,
    *,
    target_acknowledged: bool,
    expected_acknowledgments: int,
    context: str,
) -> None:
    if len(ledger.entries) != 2:
        raise CheckError(f"{context}: expected baseline and target ledger entries")
    if not ledger.entries[0].acknowledged:
        raise CheckError(f"{context}: baseline COMMIT was not exactly acknowledged")
    if ledger.entries[1].acknowledged != target_acknowledged:
        raise CheckError(f"{context}: target COMMIT acknowledgment classification was wrong")
    if ledger.acknowledgments != expected_acknowledgments:
        raise CheckError(
            f"{context}: ledger has {ledger.acknowledgments} acknowledgments, "
            f"expected {expected_acknowledgments}"
        )


def _check_private_directory(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        raise CheckError(f"not an owned private directory: {path}")
    if stat.S_IMODE(info.st_mode) != DIR_MODE:
        raise CheckError(f"directory {path} is not mode {DIR_MODE:04o}")


def _record_bytes(harness: Any, label: str, raw: bytes) -> None:
    reply_loss._record_bytes(harness.evidence, label, raw)


def _record_snapshot(harness: Any, label: str, snapshot: Any) -> None:
    for name in ("control", "wal", "data"):
        _record_bytes(harness, f"{label}-file-{name}", getattr(snapshot, name))


def _read_trace_file(path: Path) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        raise CheckError(f"strace output is not an owned regular file: {path}")
    if stat.S_IMODE(info.st_mode) != FILE_MODE:
        raise CheckError(f"strace output is not private mode {FILE_MODE:04o}: {path}")
    if info.st_size > MAX_TRACE_BYTES:
        raise CheckError(
            f"strace output exceeds {MAX_TRACE_BYTES} bytes: {info.st_size}"
        )
    raw = path.read_bytes()
    if len(raw) != info.st_size:
        raise CheckError(f"strace output size changed while read: {path}")
    return raw


def _require_wal_extension(label: str, actual: bytes, previous: bytes) -> None:
    if len(actual) <= len(previous) or not actual.startswith(previous):
        raise CheckError(
            f"{label}: WAL did not extend its previous prefix "
            f"(previous={len(previous)}, actual={len(actual)})"
        )


def _terminate_process_group(process: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=CHILD_TIMEOUT_SECONDS)


class ProbeProcess:
    """Run the existing probe on one private socketpair, optionally under strace."""

    def __init__(
        self,
        probe: Path,
        mode: str,
        root: Path,
        label: str,
        harness: Any,
        *,
        trace_path: Path | None,
    ):
        self.label = label
        self.harness = harness
        self.trace_path = trace_path
        self.client, probe_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.client.settimeout(SOCKET_TIMEOUT_SECONDS)
        probe_command = [str(probe), mode, str(root)]
        if trace_path is None:
            command = probe_command
        else:
            strace = shutil.which("strace")
            if strace is None:
                probe_peer.close()
                self.client.close()
                raise CheckBlocked("installed local strace was not found on PATH")
            command = [
                strace,
                "-qq",
                "-yy",
                "-xx",
                "-s",
                str(MAX_RESPONSE_BYTES),
                "-e",
                f"trace={TRACE_SYSCALLS}",
                "-o",
                str(trace_path),
                *probe_command,
            ]
        try:
            self.child = subprocess.Popen(
                command,
                stdin=probe_peer,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
                umask=0o077,
            )
        except OSError:
            probe_peer.close()
            self.client.close()
            raise
        finally:
            probe_peer.close()
        self.collected = False
        self.returncode: int | None = None
        self.stdout: bytes | None = None
        self.stderr: bytes | None = None
        harness.events.append(
            {
                "event": "probe_started",
                "label": label,
                "mode": mode,
                "pid": self.child.pid,
                "traced_child_only": trace_path is not None,
            }
        )

    def _read_response(self, label: str) -> tuple[bytes, list[BackendFrame]]:
        captured = bytearray()
        try:
            frames = socket_helpers.read_until_ready(
                reply_loss.RecordingPeer(self.client, captured)
            )
            return bytes(captured), frames
        finally:
            _record_bytes(self.harness, f"{self.label}-{label}-backend-to-client", bytes(captured))

    def startup(self) -> bytes:
        request = socket_helpers.startup()
        _record_bytes(self.harness, f"{self.label}-startup-request", request)
        self.client.sendall(request)
        raw, frames = self._read_response("startup")
        socket_helpers.expect_frames(
            f"{self.label} startup", frames, socket_helpers.startup_response()
        )
        socket_helpers.expect_no_trailing_response(self.client, f"{self.label} startup")
        if self.child.poll() is not None:
            raise CheckError(f"{self.label}: probe exited after startup")
        return raw

    def query(self, sql: str, expected: list[BackendFrame]) -> bytes:
        request = socket_helpers.frontend_query(sql)
        request_label = f"{self.label}-query-{len(self.harness.events):04d}"
        _record_bytes(self.harness, f"{request_label}-request", request)
        self.client.sendall(request)
        raw, frames = self._read_response(request_label)
        socket_helpers.expect_frames(f"{self.label} Query {sql!r}", frames, expected)
        socket_helpers.expect_no_trailing_response(self.client, f"{self.label} Query {sql!r}")
        if self.child.poll() is not None:
            raise CheckError(f"{self.label}: probe exited after Query {sql!r}")
        return raw

    def terminate_cleanly(self) -> None:
        self.client.sendall(socket_helpers.TERMINATE)
        self.client.shutdown(socket.SHUT_WR)
        self._collect(CHILD_TIMEOUT_SECONDS)
        if self.returncode != 0 or self.stdout or self.stderr:
            raise CheckError(
                f"{self.label}: clean probe exit was {self.returncode}, "
                f"stdout={self.stdout!r}, stderr={self.stderr!r}"
            )
        if self.client.recv(1) != b"":
            raise CheckError(f"{self.label}: probe sent bytes after Terminate")

    def commit_with_read_shutdown(self) -> tuple[int, bytes, bytes, str]:
        self.client.shutdown(socket.SHUT_RD)
        request = socket_helpers.frontend_query("COMMIT")
        _record_bytes(self.harness, f"{self.label}-target-commit-request", request)
        self.harness.events.append(
            {
                "event": "client_read_shutdown_before_complete_commit",
                "label": self.label,
                "read_shutdown": True,
                "complete_request_bytes": len(request),
                "client_ack_bytes_observed": None,
            }
        )
        self.client.sendall(request)

        try:
            self._collect(CHILD_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            # If SHUT_RD did not make the server send fail, a queued Terminate
            # lets the otherwise healthy probe exit so the unsupported result
            # can be recorded without an unbounded process.
            _record_bytes(self.harness, f"{self.label}-cleanup-terminate", socket_helpers.TERMINATE)
            self.client.sendall(socket_helpers.TERMINATE)
            self._collect(CHILD_TIMEOUT_SECONDS)

        trace = ""
        if self.trace_path is not None and self.trace_path.exists():
            trace_bytes = _read_trace_file(self.trace_path)
            _record_bytes(self.harness, f"{self.label}-strace", trace_bytes)
            trace = trace_bytes.decode("utf-8", errors="replace")
        elif self.trace_path is not None:
            raise CheckError(f"{self.label}: strace did not create its trace file")

        if self.returncode is None:
            raise CheckError(f"{self.label}: child outcome was not collected")
        return self.returncode, self.stdout or b"", self.stderr or b"", trace

    def _collect(self, timeout: float) -> None:
        try:
            stdout, stderr = self.child.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.harness.events.append(
                {"event": "probe_timeout", "label": self.label, "timeout_seconds": timeout}
            )
            raise
        if len(stdout or b"") > MAX_CHILD_OUTPUT_BYTES or len(stderr or b"") > MAX_CHILD_OUTPUT_BYTES:
            raise CheckError(f"{self.label}: child output exceeded its capture limit")
        self.returncode = self.child.returncode
        self.stdout = stdout or b""
        self.stderr = stderr or b""
        self.collected = True
        _record_bytes(self.harness, f"{self.label}-child-stdout", self.stdout)
        _record_bytes(self.harness, f"{self.label}-child-stderr", self.stderr)
        self.harness.events.append(
            {
                "event": "probe_reaped",
                "label": self.label,
                "returncode": self.returncode,
                "stdout_bytes": len(self.stdout),
                "stderr_bytes": len(self.stderr),
            }
        )

    def close(self) -> None:
        try:
            self.client.close()
        except OSError as error:
            self.harness.events.append(
                {"event": "socket_cleanup_error", "label": self.label, "error": str(error)}
            )
        if not self.collected and self.child.poll() is None:
            try:
                _terminate_process_group(self.child)
            except (OSError, subprocess.TimeoutExpired) as error:
                self.harness.events.append(
                    {"event": "child_cleanup_error", "label": self.label, "error": str(error)}
                )
        if not self.collected:
            try:
                stdout, stderr = self.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
                self.returncode = self.child.returncode
                self.stdout = stdout or b""
                self.stderr = stderr or b""
                self.collected = True
                _record_bytes(self.harness, f"{self.label}-cleanup-child-stdout", self.stdout)
                _record_bytes(self.harness, f"{self.label}-cleanup-child-stderr", self.stderr)
            except subprocess.TimeoutExpired:
                self.harness.events.append({"event": "child_unreaped_after_kill", "label": self.label})


def _new_root(workspace: Path, label: str) -> Path:
    root = workspace / f"database-root-{label}"
    root.mkdir(mode=DIR_MODE)
    root.chmod(DIR_MODE)
    _check_private_directory(root)
    return root


def _query_baseline_and_stage(
    session: ProbeProcess,
    root: Path,
    harness: Any,
    label: str,
) -> tuple[Any, ClientLedger]:
    session.startup()
    session.query(
        "CREATE TABLE items (id int4, value int4)",
        socket_helpers.command_response(b"CREATE TABLE", b"I"),
    )
    session.query(
        "INSERT INTO items (id, value) VALUES (7, 60)",
        socket_helpers.command_response(b"INSERT 0 1", b"I"),
    )
    session.query("BEGIN", socket_helpers.command_response(b"BEGIN", b"T"))
    session.query(
        "UPDATE items SET value = 70 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
    )
    baseline_raw = session.query(
        "COMMIT", socket_helpers.command_response(b"COMMIT", b"I")
    )
    ledger = ClientLedger(()).record(
        "baseline-commit", baseline_raw, read_shutdown_before_request=False
    )
    if not ledger.entries[-1].acknowledged:
        raise CheckError(f"{label}: baseline COMMIT was not exactly acknowledged")
    session.query(
        "SELECT * FROM items",
        socket_helpers.select_response(b"7", b"70", b"I"),
    )
    baseline = reply_loss.read_snapshot(root)
    _record_snapshot(harness, f"{label}-baseline", baseline)

    session.query("BEGIN", socket_helpers.command_response(b"BEGIN", b"T"))
    session.query(
        "UPDATE items SET value = 99 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
    )
    staged = reply_loss.read_snapshot(root)
    reply_loss._assert_same_certified_files(f"{label} staged UPDATE", staged, baseline)
    if staged.data != baseline.data:
        raise CheckError(f"{label}: staged UPDATE changed data before target COMMIT")
    _record_snapshot(harness, f"{label}-staged", staged)
    return baseline, ledger


def _reopen_and_check(
    harness: Any,
    probe: Path,
    root: Path,
    label: str,
    committed: Any,
) -> Any:
    first = reply_loss._run_reopen(harness, probe, root, f"{label}-clean-reopen", b"99")
    reply_loss._assert_same_certified_files(f"{label} clean reopen", first, committed)
    reference = first.data
    for index in (1, 2):
        dirty = reply_loss._write_dirty_data(root)
        if dirty == reference:
            raise CheckError(f"{label}: dirty data control unexpectedly matched the reference")
        _record_bytes(harness, f"{label}-dirty-data-{index}", dirty)
        repaired = reply_loss._run_reopen(
            harness,
            probe,
            root,
            f"{label}-dirty-reopen-{index}",
            b"99",
        )
        reply_loss._assert_same_certified_files(
            f"{label} dirty reopen {index}", repaired, committed
        )
        reply_loss.require_repaired_data_matches_reference(
            f"{label} dirty reopen {index}", repaired.data, reference
        )
        reference = repaired.data
    return reference


def _run_control_case(
    probe: Path,
    workspace: Path,
    harness: Any,
) -> SendOutcome:
    label = "clean-control"
    root = _new_root(workspace, label)
    trace_path = workspace / f"{label}.strace"
    session = ProbeProcess(probe, "fresh", root, label, harness, trace_path=trace_path)
    try:
        baseline, baseline_ledger = _query_baseline_and_stage(session, root, harness, label)
        target_raw = session.query(
            "COMMIT", socket_helpers.command_response(b"COMMIT", b"I")
        )
        ledger = baseline_ledger.record(
            "target-commit", target_raw, read_shutdown_before_request=False
        )
        expect_client_ledger(
            ledger,
            target_acknowledged=True,
            expected_acknowledgments=2,
            context=label,
        )
        _record_bytes(
            harness,
            f"{label}-ack-ledger-json",
            json.dumps(ledger.as_json(), sort_keys=True).encode("utf-8"),
        )
        session.terminate_cleanly()
        trace_bytes = _read_trace_file(trace_path)
        _record_bytes(harness, f"{label}-strace", trace_bytes)
        trace = trace_bytes.decode("utf-8", errors="replace")
        verify_clean_send_trace(trace)
        committed = reply_loss.read_snapshot(root)
        if committed.control == baseline.control:
            raise CheckError(f"{label}: target COMMIT did not change control")
        _require_wal_extension(f"{label} target COMMIT", committed.wal, baseline.wal)
        _record_snapshot(harness, f"{label}-committed", committed)
        harness.events.append(
            {
                "event": "clean_commit_send_verified",
                "label": label,
                "exact_backend_commit_sends": 2,
                "target_client_acknowledged": True,
                "returncode": session.returncode,
            }
        )
    finally:
        session.close()

    _reopen_and_check(harness, probe, root, label, committed)
    return SendOutcome.SUCCESS


def _run_failed_send_case(
    probe: Path,
    workspace: Path,
    harness: Any,
) -> tuple[Any, SendOutcome]:
    label = "read-shutdown"
    root = _new_root(workspace, label)
    trace_path = workspace / f"{label}.strace"
    session = ProbeProcess(probe, "fresh", root, label, harness, trace_path=trace_path)
    try:
        baseline, baseline_ledger = _query_baseline_and_stage(session, root, harness, label)
        returncode, stdout, stderr, trace = session.commit_with_read_shutdown()
        ledger = baseline_ledger.record(
            "target-commit",
            None,
            read_shutdown_before_request=True,
        )
        expect_client_ledger(
            ledger,
            target_acknowledged=False,
            expected_acknowledgments=1,
            context=label,
        )
        _record_bytes(
            harness,
            f"{label}-ack-ledger-json",
            json.dumps(ledger.as_json(), sort_keys=True).encode("utf-8"),
        )
        outcome = verify_failed_send_trace(trace, returncode=returncode, stdout=stdout)
        if outcome is SendOutcome.SIGPIPE:
            harness.events.append(
                {
                    "event": "server_send_blocker",
                    "label": label,
                    "outcome": "SIGPIPE",
                    "stderr_hex": stderr.hex(),
                }
            )
        committed = reply_loss.read_snapshot(root)
        if committed.control == baseline.control:
            raise CheckError(f"{label}: failed COMMIT send preceded publication")
        _require_wal_extension(f"{label} published COMMIT", committed.wal, baseline.wal)
        _record_snapshot(harness, f"{label}-committed", committed)
        harness.events.append(
            {
                "event": "failed_commit_send_verified",
                "label": label,
                "server_send_outcome": outcome.value,
                "target_client_acknowledged": False,
                "client_read_shutdown_before_request": True,
                "returncode": returncode,
                "stderr_hex": stderr.hex(),
            }
        )
    finally:
        session.close()

    _reopen_and_check(harness, probe, root, label, committed)
    return committed, outcome


def negative_controls() -> int:
    commit = expected_commit_bytes()
    update = b"".join(
        reply_loss._backend_frame_bytes(frame)
        for frame in socket_helpers.command_response(b"UPDATE 1", b"T")
    )

    def send(payload: bytes, result: str) -> str:
        encoded_payload = "".join(f"\\x{byte:02x}" for byte in payload)
        return (
            f' sendto(0<UNIX-STREAM:[1]>, "{encoded_payload}", {len(payload)}, '
            f"MSG_NOSIGNAL, NULL, 0) = {result}\n"
        )

    def sync(path: bytes) -> str:
        escaped = "".join(f"\\x{byte:02x}" for byte in path)
        return f" fsync(4<{escaped}>) = 0\n"

    baseline_update = send(update, str(len(update)))
    first = baseline_update + send(commit, str(len(commit)))
    second_update = send(update, str(len(update)))
    barriers = (
        sync(b"/tmp/root/database/wal")
        + sync(b"/tmp/root/database/control")
        + sync(b"/tmp/root/database/control")
    )
    target_success = send(commit, str(len(commit)))
    epipe = send(commit, "-1 EPIPE (Broken pipe)")
    success = first + second_update + barriers + target_success
    valid_failed = first + second_update + barriers + epipe
    verify_clean_send_trace(success)
    if verify_failed_send_trace(valid_failed, returncode=1, stdout=b"") is not SendOutcome.EPIPE:
        raise CheckError("offline EPIPE trace control did not classify as EPIPE")

    controls = 2
    for label, trace, returncode in (
        ("failed target send with false-success exit", valid_failed, 0),
        ("target COMMIT send succeeded after read shutdown", success, 0),
        ("missing target COMMIT send", first + second_update + barriers, 1),
        (
            "EPIPE on a non-COMMIT payload",
            first + second_update + barriers + send(b"X\x00\x00\x00\x04", "-1 EPIPE (Broken pipe)"),
            1,
        ),
    ):
        try:
            verify_failed_send_trace(trace, returncode=returncode, stdout=b"")
        except (CheckError, CheckBlocked):
            controls += 1
            continue
        raise CheckError(f"offline negative control was accepted: {label}")

    try:
        verify_clean_send_trace(valid_failed)
    except CheckError:
        controls += 1
    else:
        raise CheckError("clean control accepted a failed COMMIT send")

    initial = ClientLedger(()).record(
        "baseline-commit", commit, read_shutdown_before_request=False
    )
    target = initial.record("target-commit", None, read_shutdown_before_request=True)
    expect_client_ledger(
        target,
        target_acknowledged=False,
        expected_acknowledgments=1,
        context="offline independent ledger control",
    )
    controls += 1
    return controls


def run_check(probe: Path) -> tuple[int, tuple[SendOutcome, SendOutcome]]:
    if not sys.platform.startswith("linux"):
        raise CheckBlocked("COMMIT send-failure check requires Linux")
    probe = probe.resolve(strict=True)
    if not probe.is_file() or not os.access(probe, os.X_OK):
        raise CheckError(f"probe must be an executable regular file: {probe}")
    if shutil.which("strace") is None:
        raise CheckBlocked("installed local strace was not found on PATH")

    workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-commit-send-failure-"))
    workspace.chmod(DIR_MODE)
    _check_private_directory(workspace)
    harness = reply_loss.Harness(workspace)
    try:
        controls = negative_controls()
        clean_outcome = _run_control_case(probe, workspace, harness)
        _, outcome = _run_failed_send_case(probe, workspace, harness)
        if outcome is SendOutcome.SIGPIPE:
            raise CheckBlocked(
                "server COMMIT send terminated the unmodified probe with SIGPIPE; "
                "the signal was not masked and requires parent review"
            )
        harness.events.append(
            {
                "event": "check_passed",
                "offline_negative_controls": controls,
                "clean_control": "two exact COMMIT sends succeeded",
                "failed_commit_send": outcome.value,
                "reopen_processes": 6,
            }
        )
    except BaseException as error:
        harness.save_failure(error)
        raise
    else:
        shutil.rmtree(workspace)
        return controls, (clean_outcome, outcome)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        raise SystemExit("usage: python3 tests/linux_commit_send_failure/check.py ABSOLUTE_PROBE")
    try:
        controls, outcomes = run_check(Path(args[0]))
    except CheckBlocked as error:
        print(f"BLOCKED: {error}", file=sys.stderr)
        return 2
    print(
        "Linux COMMIT send-failure checks passed: clean control and target COMMIT "
        f"outcomes={outcomes[0].value}/{outcomes[1].value}; "
        f"{controls} offline controls passed; "
        "both committed roots passed one clean and two dirty SQL reopens each"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
