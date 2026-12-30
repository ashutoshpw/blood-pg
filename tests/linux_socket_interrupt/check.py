"""Bounded process-kill regression over the real interactive Linux socket entry."""

from __future__ import annotations

from dataclasses import dataclass
import importlib.util
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[2]
DATABASE_DIR = "database"
CONTROL_NAME = "control"
WAL_NAME = "wal"
DATA_NAME = "data"
CONTROL_BYTES = 65_536
DATA_BYTES = 65_536
MAX_WAL_BYTES = 1_048_576
CHILD_TIMEOUT_SECONDS = 5
DIR_MODE = 0o700
FILE_MODE = 0o600


def _load_socket_helpers() -> Any:
    path = REPO_ROOT / "tests" / "int4" / "linux_socket_check.py"
    spec = importlib.util.spec_from_file_location("bloodpg_linux_socket_check", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load shared socket helpers at {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


socket_helpers = _load_socket_helpers()
BackendFrame = socket_helpers.BackendFrame


def require_exact_frames(
    label: str, actual: list[BackendFrame], expected: list[BackendFrame]
) -> None:
    """Use the merged socket check's exact ordered-frame assertion."""
    socket_helpers.expect_frames(label, actual, expected)


def require_direct_sigkill(returncode: int | None) -> None:
    if returncode != -signal.SIGKILL:
        raise AssertionError(
            f"direct child exit was {returncode!r}; expected {-signal.SIGKILL} (SIGKILL)"
        )


def require_killed_probe(returncode: int | None, stdout: bytes, stderr: bytes, label: str) -> None:
    require_direct_sigkill(returncode)
    if stdout or stderr:
        raise AssertionError(
            f"{label}: SIGKILLed child wrote output: stdout={stdout!r}, stderr={stderr!r}"
        )


def require_data_matches(label: str, actual: bytes, expected: bytes) -> None:
    if actual == expected:
        return
    common = min(len(actual), len(expected))
    mismatch = next(
        (offset for offset in range(common) if actual[offset] != expected[offset]), common
    )
    raise AssertionError(
        f"{label}: data image differs from expected at byte {mismatch} "
        f"(observed {len(actual)} bytes, expected {len(expected)} bytes)"
    )


class RecordingPeer:
    """Record bytes consumed by the shared frame parser without changing it."""

    def __init__(self, peer: socket.socket, captured: bytearray):
        self._peer = peer
        self._captured = captured

    def recv(self, length: int) -> bytes:
        data = self._peer.recv(length)
        self._captured.extend(data)
        return data


@dataclass(frozen=True)
class Layout:
    control: bytes
    wal: bytes
    data: bytes


@dataclass
class ChildSession:
    label: str
    mode: str
    root: Path
    peer: socket.socket
    child: Any
    request_bytes: bytearray
    response_bytes: bytearray
    stdout: bytes | None = None
    stderr: bytes | None = None
    returncode: int | None = None
    kill_signal: int | None = None
    closed: bool = False


class Scenario:
    def __init__(self, probe: Path):
        self.probe = probe
        self.workspace = Path(tempfile.mkdtemp(prefix="bloodpg-linux-socket-interrupt-"))
        os.chmod(self.workspace, DIR_MODE)
        self.root = self.workspace / "database-root"
        self.root.mkdir(mode=DIR_MODE)
        self.sessions: list[ChildSession] = []
        self.events: list[dict[str, Any]] = []
        self.acknowledgments: list[dict[str, Any]] = []
        self.snapshots: dict[str, Layout] = {}
        self.cleanup_failures: list[dict[str, Any]] = []
        self.artifact_failures: list[dict[str, str]] = []
        self.failure_path: Path | None = None

    def event(self, name: str, **fields: Any) -> None:
        self.events.append({"event": name, **fields})

    def record_layout(self, label: str) -> Layout:
        layout = read_layout(self.root)
        self.snapshots[label] = layout
        self.event(
            "file_snapshot",
            label=label,
            control_bytes=len(layout.control),
            wal_bytes=len(layout.wal),
            data_bytes=len(layout.data),
        )
        return layout

    def start(self, label: str, mode: str) -> ChildSession:
        peer, child, monitor_fd = socket_helpers.start_probe(self.probe, mode, self.root)
        os.close(monitor_fd)
        session = ChildSession(
            label=label,
            mode=mode,
            root=self.root,
            peer=peer,
            child=child,
            request_bytes=bytearray(),
            response_bytes=bytearray(),
        )
        self.sessions.append(session)
        self.event("child_started", session=label, mode=mode, pid=child.pid)
        packet = socket_helpers.startup()
        session.request_bytes.extend(packet)
        peer.sendall(packet)
        frames = socket_helpers.read_until_ready(RecordingPeer(peer, session.response_bytes))
        require_exact_frames(f"{label} startup", frames, socket_helpers.startup_response())
        self.require_connected(session, f"{label} startup")
        self.event(
            "startup_complete",
            session=label,
            frames=[frame_json(frame) for frame in frames],
        )
        return session

    def query(
        self,
        session: ChildSession,
        sql: str,
        expected: list[BackendFrame],
        *,
        role: str,
    ) -> list[BackendFrame]:
        packet = socket_helpers.frontend_query(sql)
        session.request_bytes.extend(packet)
        session.peer.sendall(packet)
        frames = socket_helpers.read_until_ready(
            RecordingPeer(session.peer, session.response_bytes)
        )
        require_exact_frames(f"{session.label} {role}: {sql}", frames, expected)
        self.require_connected(session, f"{session.label} after {sql}")
        result = {
            "session": session.label,
            "sql": sql,
            "role": role,
            "frames": [frame_json(frame) for frame in frames],
        }
        self.event("query_reply", **result)
        if sql == "COMMIT":
            self.acknowledgments.append(
                {"session": session.label, "sql": sql, "frames": result["frames"]}
            )
        return frames

    def require_connected(self, session: ChildSession, label: str) -> None:
        if session.child.poll() is not None:
            raise AssertionError(
                f"{label}: direct child exited before the controller closed the socket "
                f"(status {session.child.returncode})"
            )
        readable, _, _ = select.select([session.peer], [], [], 0)
        if not readable:
            return
        try:
            pending = session.peer.recv(64, socket.MSG_PEEK | socket.MSG_DONTWAIT)
        except BlockingIOError:
            return
        if pending == b"":
            raise AssertionError(f"{label}: peer closed before the controller sent X")
        session.response_bytes.extend(pending)
        raise AssertionError(
            f"{label}: unexpected socket bytes after the complete reply: {pending.hex()}"
        )

    def kill_connected_child(self, session: ChildSession, label: str) -> None:
        self.require_connected(session, label)
        if session.child.poll() is not None:
            raise AssertionError(f"{label}: child exited before direct SIGKILL")
        session.kill_signal = signal.SIGKILL
        session.child.send_signal(signal.SIGKILL)
        stdout, stderr = session.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
        session.stdout = stdout
        session.stderr = stderr
        session.returncode = session.child.returncode
        require_killed_probe(session.returncode, stdout, stderr, label)
        trailing = session.peer.recv(1)
        session.response_bytes.extend(trailing)
        if trailing:
            raise AssertionError(f"{label}: killed child's socket returned unexpected bytes")
        session.peer.close()
        session.closed = True
        self.event(
            "direct_child_killed_and_reaped",
            session=session.label,
            pid=session.child.pid,
            signal=signal.SIGKILL,
            returncode=session.returncode,
        )

    def finish_clean(self, session: ChildSession) -> None:
        packet = socket_helpers.TERMINATE
        session.request_bytes.extend(packet)
        session.peer.sendall(packet)
        stdout, stderr = session.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
        session.stdout = stdout
        session.stderr = stderr
        session.returncode = session.child.returncode
        if session.returncode != 0 or stdout or stderr:
            raise AssertionError(
                f"{session.label}: clean X exit had status={session.returncode}, "
                f"stdout={stdout!r}, stderr={stderr!r}"
            )
        trailing = session.peer.recv(1)
        session.response_bytes.extend(trailing)
        if trailing:
            raise AssertionError(f"{session.label}: response bytes followed X")
        session.peer.close()
        session.closed = True
        self.event(
            "clean_terminate",
            session=session.label,
            pid=session.child.pid,
            returncode=session.returncode,
        )

    def close_success(self) -> None:
        self._reap_leftovers()
        if self.cleanup_failures:
            raise AssertionError(f"child cleanup reported failures: {self.cleanup_failures!r}")
        if any(session.child.poll() is None for session in self.sessions):
            raise AssertionError("child cleanup left a process unreaped")
        shutil.rmtree(self.workspace)

    def report_failure(self, error: BaseException) -> None:
        try:
            self.preserve_failure(error)
        except Exception as artifact_error:
            self.artifact_failures.append(
                {
                    "path": str(self.workspace),
                    "type": type(artifact_error).__name__,
                    "message": str(artifact_error),
                }
            )
        print(f"original failure: {type(error).__name__}: {error}", file=sys.stderr)
        print(f"failure workspace preserved at {self.workspace}", file=sys.stderr)
        if self.failure_path is not None and self.failure_path.is_dir():
            print(f"failure artifacts: {self.failure_path}", file=sys.stderr)
        for failure in self.cleanup_failures:
            print(f"cleanup diagnostic: {failure}", file=sys.stderr)
        for failure in self.artifact_failures:
            print(f"artifact diagnostic: {failure}", file=sys.stderr)

    def preserve_failure(self, error: BaseException) -> Path:
        self._reap_leftovers()
        artifacts = self.workspace / "failure-artifacts"
        self.failure_path = artifacts
        self._make_private_directory(artifacts)
        self._make_private_directory(artifacts / "sessions")
        self._make_private_directory(artifacts / "snapshots")

        self._write_artifact(
            artifacts / "failure.txt",
            f"{type(error).__name__}: {error}\n".encode("utf-8", errors="replace"),
        )

        for session in self.sessions:
            directory = artifacts / "sessions" / session.label
            self._make_private_directory(directory)
            self._write_artifact(directory / "request.bin", bytes(session.request_bytes))
            self._write_artifact(directory / "response.bin", bytes(session.response_bytes))
            self._write_artifact(directory / "stdout.bin", session.stdout or b"")
            self._write_artifact(directory / "stderr.bin", session.stderr or b"")
            self._write_json(
                directory / "status.json",
                self._session_metadata(session),
            )

        snapshots = dict(self.snapshots)
        try:
            snapshots["failure-current"] = read_layout(self.root, allow_bad=True)
        except Exception as snapshot_error:
            self._write_artifact(
                artifacts / "snapshot-error.txt",
                f"{type(snapshot_error).__name__}: {snapshot_error}\n".encode(),
            )
        for label, layout in snapshots.items():
            directory = artifacts / "snapshots" / safe_name(label)
            self._make_private_directory(directory)
            for name, content in (
                ("control.bin", layout.control),
                ("wal.bin", layout.wal),
                ("data.bin", layout.data),
            ):
                self._write_artifact(directory / name, content)
            self._write_json(
                directory / "sizes.json",
                {
                    "control_bytes": len(layout.control),
                    "wal_bytes": len(layout.wal),
                    "data_bytes": len(layout.data),
                },
            )

        self._write_json(
            artifacts / "scenario.json",
            {
                "schema": 1,
                "failure": {"type": type(error).__name__, "message": str(error)},
                "workspace": str(self.workspace),
                "probe": str(self.probe),
                "root": str(self.root),
                "python": sys.version,
                "platform": sys.platform,
                "uname": list(os.uname()) if hasattr(os, "uname") else None,
                "events": self.events,
                "acknowledgments": self.acknowledgments,
                "cleanup_failures": self.cleanup_failures,
                "artifact_failures": self.artifact_failures,
                "sessions": [self._session_metadata(session) for session in self.sessions],
            },
        )
        return artifacts

    def _record_cleanup_failure(self, session: ChildSession, stage: str, error: Exception) -> None:
        self.cleanup_failures.append(
            {
                "session": session.label,
                "pid": session.child.pid,
                "stage": stage,
                "type": type(error).__name__,
                "message": str(error),
            }
        )

    def _record_cleanup_state(self, session: ChildSession, stage: str, message: str) -> None:
        self.cleanup_failures.append(
            {
                "session": session.label,
                "pid": session.child.pid,
                "stage": stage,
                "type": "CleanupStateError",
                "message": message,
            }
        )

    def _record_artifact_failure(self, path: Path, error: Exception) -> None:
        self.artifact_failures.append(
            {"path": str(path), "type": type(error).__name__, "message": str(error)}
        )

    def _make_private_directory(self, path: Path) -> None:
        try:
            path.mkdir(mode=DIR_MODE, parents=True, exist_ok=True)
            os.chmod(path, DIR_MODE)
        except OSError as error:
            self._record_artifact_failure(path, error)

    def _write_artifact(self, path: Path, content: bytes) -> None:
        try:
            write_private(path, content)
        except OSError as error:
            self._record_artifact_failure(path, error)

    def _write_json(self, path: Path, value: Any) -> None:
        try:
            content = json.dumps(value, indent=2).encode("utf-8")
        except (TypeError, ValueError, UnicodeError) as error:
            self._record_artifact_failure(path, error)
            return
        self._write_artifact(path, content)

    def _session_metadata(self, session: ChildSession) -> dict[str, Any]:
        return {
            "label": session.label,
            "mode": session.mode,
            "pid": session.child.pid,
            "argv": [str(self.probe), session.mode, str(self.root)],
            "returncode": session.child.returncode,
            "kill_signal_requested": session.kill_signal,
            "reaped": session.child.returncode is not None,
            "request_bytes": len(session.request_bytes),
            "response_bytes": len(session.response_bytes),
        }

    def _reap_leftovers(self) -> None:
        for session in self.sessions:
            if session.child.poll() is None:
                try:
                    session.child.send_signal(signal.SIGKILL)
                    session.kill_signal = signal.SIGKILL
                except OSError as error:
                    if session.child.poll() is None:
                        self._record_cleanup_failure(session, "send_sigkill", error)
                        self._fallback_kill(session)
            collected = self._collect_child(session, "initial_wait")
            if not collected:
                self._fallback_kill(session)
                collected = self._collect_child(session, "fallback_wait")
            session.returncode = session.child.poll()
            if not collected or session.returncode is None:
                self._record_cleanup_state(
                    session,
                    "unreaped_child",
                    "child still has no exit status after cleanup attempts",
                )
            if not session.closed:
                try:
                    session.peer.close()
                except OSError as error:
                    self._record_cleanup_failure(session, "close_peer", error)
                session.closed = True

    def _fallback_kill(self, session: ChildSession) -> None:
        try:
            session.kill_signal = signal.SIGKILL
            session.child.kill()
        except OSError as error:
            if session.child.poll() is None:
                self._record_cleanup_failure(session, "fallback_kill", error)

    def _collect_child(self, session: ChildSession, stage: str) -> bool:
        if (
            session.stdout is not None
            and session.stderr is not None
            and session.child.poll() is not None
        ):
            return True
        try:
            stdout, stderr = session.child.communicate(timeout=CHILD_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as error:
            self._record_cleanup_failure(session, f"{stage}_timeout", error)
            if error.output is not None:
                session.stdout = bytes(error.output)
            if error.stderr is not None:
                session.stderr = bytes(error.stderr)
            return False
        except OSError as error:
            self._record_cleanup_failure(session, f"{stage}_communicate", error)
            return False
        session.stdout = stdout
        session.stderr = stderr
        return session.child.poll() is not None


def frame_json(frame: BackendFrame) -> dict[str, str]:
    return {"tag_hex": frame[0].hex(), "body_hex": frame[1].hex()}


def safe_name(label: str) -> str:
    return "".join(
        character if character.isalnum() or character in "-_" else "_" for character in label
    )


def write_private(path: Path, content: bytes) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, FILE_MODE)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(content)
    os.chmod(path, FILE_MODE)


def read_bounded_file(
    path: Path, maximum: int, *, exact: int | None = None, allow_bad: bool = False
) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise AssertionError(f"not a regular database file: {path}")
    if info.st_size > maximum:
        if allow_bad:
            with path.open("rb") as handle:
                return handle.read(4096)
        raise AssertionError(f"database file exceeded bound {maximum}: {path} is {info.st_size}")
    if exact is not None and info.st_size != exact:
        if allow_bad:
            with path.open("rb") as handle:
                return handle.read(4096)
        raise AssertionError(f"database file has size {info.st_size}, expected {exact}: {path}")
    return path.read_bytes()


def read_layout(root: Path, *, allow_bad: bool = False) -> Layout:
    database = root / DATABASE_DIR
    return Layout(
        control=read_bounded_file(
            database / CONTROL_NAME, CONTROL_BYTES, exact=CONTROL_BYTES, allow_bad=allow_bad
        ),
        wal=read_bounded_file(database / WAL_NAME, MAX_WAL_BYTES, allow_bad=allow_bad),
        data=read_bounded_file(
            database / DATA_NAME, DATA_BYTES, exact=DATA_BYTES, allow_bad=allow_bad
        ),
    )


def require_same_certified_files(label: str, actual: Layout, committed: Layout) -> None:
    if actual.control != committed.control:
        raise AssertionError(f"{label}: control bytes changed after the acknowledged commit")
    if actual.wal != committed.wal:
        raise AssertionError(f"{label}: WAL bytes changed after the acknowledged commit")


def seed_dirty_data(root: Path) -> bytes:
    path = root / DATABASE_DIR / DATA_NAME
    dirty = bytes((index % 251) + 1 for index in range(DATA_BYTES))
    with path.open("r+b") as handle:
        view = memoryview(dirty)
        while view:
            count = handle.write(view)
            if count is None or count <= 0:
                raise AssertionError(f"dirty derived-data write made no progress at {path}")
            view = view[count:]
        handle.flush()
    if path.read_bytes() != dirty:
        raise AssertionError("known dirty derived data did not read back exactly")
    return dirty


def run_clean_reopen(scenario: Scenario, label: str, committed: Layout) -> Layout:
    session = scenario.start(label, "reopen")
    try:
        scenario.query(
            session,
            "SELECT * FROM items",
            socket_helpers.select_response(b"7", b"99", b"I"),
            role="committed-state-verification",
        )
        scenario.finish_clean(session)
        layout = scenario.record_layout(f"after-{label}")
        require_same_certified_files(f"after {label}", layout, committed)
        return layout
    finally:
        if not session.closed:
            try:
                session.peer.close()
            except OSError:
                pass
            session.closed = True


def run_scenario(scenario: Scenario) -> None:
    fresh = scenario.start("fresh-commit", "fresh")
    scenario.query(
        fresh,
        "CREATE TABLE items (id int4, value int4)",
        socket_helpers.command_response(b"CREATE TABLE", b"I"),
        role="setup",
    )
    scenario.query(
        fresh,
        "INSERT INTO items (id, value) VALUES (7, 70)",
        socket_helpers.command_response(b"INSERT 0 1", b"I"),
        role="setup",
    )
    scenario.query(
        fresh,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="transaction-start",
    )
    scenario.query(
        fresh,
        "UPDATE items SET value = 99 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="staged-update",
    )
    commit_frames = scenario.query(
        fresh,
        "COMMIT",
        socket_helpers.command_response(b"COMMIT", b"I"),
        role="acknowledged-commit",
    )
    if commit_frames != socket_helpers.command_response(b"COMMIT", b"I"):
        raise AssertionError("COMMIT was not acknowledged by its exact complete reply")
    committed = scenario.record_layout("after-complete-commit-reply")
    if len(scenario.acknowledgments) != 1:
        raise AssertionError("acknowledgment ledger did not record exactly one COMMIT")
    scenario.kill_connected_child(fresh, "after complete COMMIT+ReadyForQuery(I), before X")
    after_commit_kill = scenario.record_layout("after-commit-child-kill")
    require_same_certified_files("after acknowledged child kill", after_commit_kill, committed)

    staged = scenario.start("reopen-stage-55", "reopen")
    scenario.query(
        staged,
        "SELECT * FROM items",
        socket_helpers.select_response(b"7", b"99", b"I"),
        role="first-post-commit-restart-read",
    )
    first_read = scenario.record_layout("after-first-post-commit-read")
    require_same_certified_files("after first post-commit read", first_read, committed)
    scenario.query(
        staged,
        "BEGIN",
        socket_helpers.command_response(b"BEGIN", b"T"),
        role="new-transaction",
    )
    staged_update = scenario.query(
        staged,
        "UPDATE items SET value = 55 WHERE id = 7",
        socket_helpers.command_response(b"UPDATE 1", b"T"),
        role="uncommitted-staged-update",
    )
    if staged_update[-1] != (b"Z", b"T"):
        raise AssertionError("uncommitted UPDATE did not leave ReadyForQuery(T)")
    after_stage = scenario.record_layout("after-update-55-ready-t")
    require_same_certified_files("after uncommitted UPDATE 55", after_stage, committed)
    if after_stage.data != first_read.data:
        raise AssertionError("uncommitted UPDATE 55 changed derived data bytes")
    scenario.event(
        "staged_state_not_acknowledged",
        sql="UPDATE items SET value = 55 WHERE id = 7",
        ready_status="T",
        commit_acknowledgment_added=False,
    )
    scenario.kill_connected_child(staged, "after UPDATE 55+ReadyForQuery(T), without COMMIT or X")
    after_stage_kill = scenario.record_layout("after-uncommitted-child-kill")
    require_same_certified_files("after uncommitted child kill", after_stage_kill, committed)
    require_data_matches(
        "after uncommitted child kill", after_stage_kill.data, first_read.data
    )

    dirty = seed_dirty_data(scenario.root)
    dirty_layout = scenario.record_layout("dirty-data-before-recovery")
    require_same_certified_files("after dirty-data setup", dirty_layout, committed)
    if dirty_layout.data != dirty:
        raise AssertionError("dirty-data setup did not read back its complete pattern")
    scenario.event("dirty_data_seeded", bytes=len(dirty), control_and_wal_unchanged=True)

    recovered_first = run_clean_reopen(scenario, "dirty-repair-reopen-1", committed)
    if recovered_first.data == dirty or not any(recovered_first.data):
        raise AssertionError("first post-interruption SQL reopen did not repair dirty data")
    require_data_matches("first dirty-data repair", recovered_first.data, first_read.data)
    recovered_second = run_clean_reopen(scenario, "dirty-repair-reopen-2", committed)
    require_data_matches("second dirty-data repair", recovered_second.data, first_read.data)
    if len(scenario.acknowledgments) != 1:
        raise AssertionError("uncommitted UPDATE was incorrectly counted as an acknowledgment")
    scenario.event(
        "recovery_verified",
        read_count_after_uncommitted_kill=2,
        expected_row=[7, 99],
        first_reopen_repaired_dirty_data=recovered_first.data != dirty,
        both_reopens_match_first_read=True,
    )


def main(probe: Path) -> None:
    if not sys.platform.startswith("linux"):
        raise SystemExit("Linux socket interruption check requires Linux")
    probe = probe.resolve(strict=True)
    if not probe.is_file() or not os.access(probe, os.X_OK):
        raise SystemExit(f"probe must be an executable regular file: {probe}")
    scenario = Scenario(probe)
    try:
        root_info = scenario.root.stat()
        if stat.S_IMODE(root_info.st_mode) != DIR_MODE:
            raise AssertionError(f"private DB root has mode {stat.S_IMODE(root_info.st_mode):04o}")
        run_scenario(scenario)
        scenario.close_success()
    except BaseException as error:
        scenario.report_failure(error)
        raise
    print(
        "Linux interactive socket interruption passed: exact COMMIT+ReadyForQuery(I) "
        "survived direct SIGKILL; staged UPDATE+ReadyForQuery(T) did not change certified "
        "WAL/control; two SQL reopens returned 99 after dirty-data repair"
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 tests/linux_socket_interrupt/check.py ABSOLUTE_PROBE")
    main(Path(sys.argv[1]))
