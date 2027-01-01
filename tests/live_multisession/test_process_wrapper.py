"""Offline process and evidence controls for ``process_wrapper``.

The scripted child uses the real candidate controller over inherited Unix
sockets, but it answers from the synthetic PostgreSQL trace and event builder.
Passing these tests proves wrapper mechanics and evidence serialization only.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import signal
import stat
import sys
import tempfile
import time
import unittest

import process_wrapper
import test_reference_trace


HERE = Path(__file__).resolve().parent


class ProcessWrapperTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="bloodpg-wrapper-test-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.trace = self.base / "reference-trace.jsonl"
        test_reference_trace._write_trace(self.trace, test_reference_trace._synthetic_trace())

    def _script(self, body: str, name: str = "server") -> Path:
        path = self.base / name
        path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
        path.chmod(0o700)
        return path

    def _descendant_launch_code(
        self,
        pid_file: Path,
        *,
        ignores_term: bool = False,
    ) -> str:
        child_program = "import time\nwhile True: time.sleep(1)\n"
        if ignores_term:
            child_program = (
                "import signal, time\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                "while True: time.sleep(1)\n"
            )
        return f"""\
import subprocess
child = subprocess.Popen([sys.executable, "-c", {child_program!r}])
Path({str(pid_file)!r}).write_text(str(child.pid), encoding="ascii")
"""

    def _scripted_owner(
        self,
        exit_code: int = 0,
        name: str = "scripted-owner",
        descendant_pid_file: Path | None = None,
        descendant_ignores_term: bool = False,
    ) -> Path:
        after_owner_close = (
            self._descendant_launch_code(
                descendant_pid_file,
                ignores_term=descendant_ignores_term,
            )
            if descendant_pid_file is not None
            else ""
        )
        body = f"""
import socket
import sys
from pathlib import Path

sys.path.insert(0, {str(HERE)!r})
import reference_trace
from test_candidate import FakeCandidateOwner

trace_path = Path({str(self.trace)!r})
fd_a, fd_b, fd_event = (int(value) for value in sys.argv[1:4])
root = Path(sys.argv[4])
if not root.is_dir() or any(root.iterdir()):
    raise SystemExit("candidate root was not empty at process start")
if len({{fd_a, fd_b, fd_event}}) != 3:
    raise SystemExit("inherited socket descriptors were not distinct")

passed_fds = iter((fd_a, fd_b, fd_event))
real_socketpair = socket.socketpair
def inherited_socketpair(*args, **kwargs):
    unused_client, unused_server = real_socketpair(*args, **kwargs)
    unused_server.close()
    return unused_client, socket.socket(fileno=next(passed_fds))

reference = reference_trace.extract_reference_trace(trace_path)
socket.socketpair = inherited_socketpair
try:
    owner = FakeCandidateOwner(reference)
finally:
    socket.socketpair = real_socketpair

for thread in owner.threads:
    thread.join(10.0)
if any(thread.is_alive() for thread in owner.threads):
    owner.close()
    raise SystemExit("scripted owner thread did not finish")
if owner.errors:
    owner.close()
    raise SystemExit(f"scripted owner errors: {{owner.errors!r}}")
owner.close()
{after_owner_close}
raise SystemExit({exit_code})
"""
        return self._script(body, name)

    def _startup_then_event_eof_server(
        self,
        descendant_pid_file: Path | None = None,
        *,
        descendant_ignores_term: bool = False,
        hold_after_eof: bool = False,
    ) -> Path:
        before_event_eof = (
            self._descendant_launch_code(
                descendant_pid_file,
                ignores_term=descendant_ignores_term,
            )
            if descendant_pid_file is not None
            else ""
        )
        after_event_eof = "while True: time.sleep(1)" if hold_after_eof else ""
        body = f"""
import socket
import struct
import sys
import time
from pathlib import Path

sys.path.insert(0, {str(HERE)!r})
import candidate

def read_exact(sock, count):
    result = bytearray()
    while len(result) < count:
        part = sock.recv(count - len(result))
        if not part:
            raise EOFError("startup closed early")
        result.extend(part)
    return bytes(result)

fd_a, fd_b, fd_event = (int(value) for value in sys.argv[1:4])
a, b, events = (socket.socket(fileno=fd) for fd in (fd_a, fd_b, fd_event))
for peer in (a, b):
    prefix = read_exact(peer, 4)
    (length,) = struct.unpack("!I", prefix)
    read_exact(peer, length - 4)
    payload = b"".join(kind + struct.pack("!I", len(body) + 4) + body
                       for kind, body in candidate._SOCKET_HELPERS.startup_response())
    peer.sendall(payload)
{before_event_eof}
events.close()
a.close()
b.close()
{after_event_eof}
"""
        return self._script(body, "event-eof-server")

    def _hanging_server(self) -> Path:
        body = f"""
import signal
import time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
while True:
    time.sleep(1)
"""
        return self._script(body, "hanging-server")

    def _read_report(self, evidence_dir: Path) -> dict[str, object]:
        with (evidence_dir / "run.json").open(encoding="utf-8") as handle:
            return json.load(handle)

    def _pid_is_running(self, pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        process_stat = Path(f"/proc/{pid}/stat")
        try:
            value = process_stat.read_text(encoding="ascii")
        except FileNotFoundError:
            return False
        except OSError:
            return True
        state = value.rpartition(")")[2].strip().split(maxsplit=1)
        return not state or state[0] != "Z"

    def _wait_until_not_running(self, pid: int, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout
        while self._pid_is_running(pid):
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.01)
        return True

    def _clean_test_descendant(self, pid_file: Path) -> None:
        if not pid_file.exists():
            return
        pid = int(pid_file.read_text(encoding="ascii"))
        if self._pid_is_running(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self._wait_until_not_running(pid)

    def _assert_group_absent_or_cleanup_uncertain(self, report: dict[str, object]) -> None:
        process = report["process"]
        group_id = process["pid"]
        try:
            os.killpg(group_id, 0)
        except ProcessLookupError:
            return
        cleanup_errors = process["cleanup_errors"]
        self.assertTrue(
            any(
                "unreaped zombies may remain" in error
                or "could not inspect candidate process group" in error
                for error in cleanup_errors
            ),
            cleanup_errors,
        )

    def test_scripted_child_runs_real_driver_and_serializes_full_evidence(self) -> None:
        server = self._scripted_owner()
        evidence = self.base / "success-evidence"

        outcome = process_wrapper.run_candidate_process(server, self.trace, evidence)

        self.assertTrue(outcome.passed, outcome.error)
        report = self._read_report(evidence)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["process"]["return_code"], 0)
        self.assertEqual(report["process"]["argv"][0], str(server.resolve()))
        self.assertEqual(report["process"]["argv"][4], str((evidence / "candidate-root").resolve()))
        self.assertEqual(
            report["reference"]["trace_sha256"],
            hashlib.sha256(self.trace.read_bytes()).hexdigest(),
        )

        result = report["candidate"]
        self.assertEqual(result["comparison"]["schedule_count"], 5)
        self.assertEqual(result["comparison"]["operation_count"], 47)
        self.assertEqual(result["query_count"], 59)
        self.assertEqual(len(result["resets"]), 12)
        self.assertEqual(len(result["workload"]), 47)
        self.assertEqual(len(result["events"]), 82)
        self.assertEqual(result["sent_bytes"]["events"], 2)
        self.assertEqual(
            sum(record["kind"] == "release_grant_sent" for record in result["timeline"]),
            2,
        )
        self.assertEqual(result["timeline"], report["partial_timeline"])
        self.assertEqual(stat.S_IMODE(evidence.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE((evidence / "candidate-root").stat().st_mode), 0o700)
        for name in ("run.json", "reference.json", "server.stdout", "server.stderr"):
            self.assertEqual(stat.S_IMODE((evidence / name).stat().st_mode), 0o600)

    def test_exited_successful_leader_with_surviving_descendant_fails_and_cleans_group(self) -> None:
        pid_file = self.base / "successful-descendant.pid"
        server = self._scripted_owner(descendant_pid_file=pid_file)
        evidence = self.base / "surviving-descendant-evidence"

        try:
            outcome = process_wrapper.run_candidate_process(
                server,
                self.trace,
                evidence,
                terminate_grace=0.1,
                kill_grace=0.5,
            )

            descendant_pid = int(pid_file.read_text(encoding="ascii"))
            self.assertFalse(outcome.passed, "a surviving same-group descendant must invalidate success")
            report = self._read_report(evidence)
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["process"]["return_code"], 0)
            self.assertEqual(report["candidate"]["comparison"]["operation_count"], 47)
            self.assertTrue(
                any("process group" in error for error in report["process"]["cleanup_errors"]),
                report["process"]["cleanup_errors"],
            )
            self.assertTrue(self._wait_until_not_running(descendant_pid))
            self._assert_group_absent_or_cleanup_uncertain(report)
        finally:
            self._clean_test_descendant(pid_file)

    def test_invalid_trace_fails_before_child_launch_and_keeps_failure_report(self) -> None:
        bad_trace = self.base / "invalid-trace.jsonl"
        bad_trace.write_text("{not valid json\n", encoding="utf-8")
        marker = self.base / "child-started"
        server = self._script(f"from pathlib import Path\nPath({str(marker)!r}).touch()")
        evidence = self.base / "invalid-evidence"

        outcome = process_wrapper.run_candidate_process(server, bad_trace, evidence)

        self.assertFalse(outcome.passed)
        self.assertIsNone(outcome.process_id)
        self.assertFalse(marker.exists())
        report = self._read_report(evidence)
        self.assertEqual(report["status"], "failed")
        self.assertIsNone(report["candidate"])
        self.assertEqual(report["partial_timeline"], [])
        self.assertIn("trace", report["error"]["message"].lower())
        self.assertFalse((evidence / "candidate-root").exists())

    def test_candidate_error_preserves_partial_timeline_and_never_passes(self) -> None:
        server = self._startup_then_event_eof_server()
        evidence = self.base / "partial-evidence"

        outcome = process_wrapper.run_candidate_process(server, self.trace, evidence)

        self.assertFalse(outcome.passed)
        report = self._read_report(evidence)
        self.assertEqual(report["status"], "failed")
        self.assertIsNone(report["candidate"])
        self.assertGreater(len(report["partial_timeline"]), 0)
        self.assertTrue(any(item["kind"].startswith("startup") for item in report["partial_timeline"]))

    def test_nonzero_child_exit_overrides_a_successful_driver_run(self) -> None:
        server = self._scripted_owner(exit_code=23, name="nonzero-scripted-owner")
        evidence = self.base / "nonzero-evidence"

        outcome = process_wrapper.run_candidate_process(server, self.trace, evidence)

        self.assertFalse(outcome.passed)
        report = self._read_report(evidence)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["return_code"], 23)
        self.assertEqual(report["candidate"]["comparison"]["operation_count"], 47)
        self.assertIn("status 23", report["error"]["message"])

    def test_hung_child_is_killed_and_reaped_after_driver_deadline(self) -> None:
        server = self._hanging_server()
        evidence = self.base / "hung-evidence"

        outcome = process_wrapper.run_candidate_process(
            server,
            self.trace,
            evidence,
            candidate_options={
                "startup_timeout": 0.1,
                "query_timeout": 0.1,
                "run_timeout": 0.5,
                "shutdown_timeout": 0.1,
            },
            terminate_grace=0.05,
            kill_grace=1.0,
        )

        self.assertFalse(outcome.passed)
        self.assertIsNotNone(outcome.process_id)
        self.assertEqual(outcome.return_code, -signal.SIGKILL)
        report = self._read_report(evidence)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["process"]["return_code"], -signal.SIGKILL)
        self.assertGreater(len(report["partial_timeline"]), 0)
        self.assertEqual(report["process"]["cleanup_errors"], [])

    def test_failure_cleanup_kills_term_resistant_descendant_after_leader_exits(self) -> None:
        pid_file = self.base / "term-resistant-descendant.pid"
        server = self._startup_then_event_eof_server(
            descendant_pid_file=pid_file,
            descendant_ignores_term=True,
            hold_after_eof=True,
        )
        evidence = self.base / "term-resistant-evidence"

        try:
            outcome = process_wrapper.run_candidate_process(
                server,
                self.trace,
                evidence,
                candidate_options={
                    "startup_timeout": 1.0,
                    "query_timeout": 0.2,
                    "run_timeout": 1.0,
                    "shutdown_timeout": 0.1,
                },
                terminate_grace=0.1,
                kill_grace=0.5,
            )

            descendant_pid = int(pid_file.read_text(encoding="ascii"))
            report = self._read_report(evidence)
            self.assertFalse(outcome.passed)
            self.assertEqual(report["status"], "failed")
            self.assertIsNone(report["candidate"])
            self.assertEqual(report["process"]["return_code"], -signal.SIGTERM)
            self.assertTrue(self._wait_until_not_running(descendant_pid))
            self.assertFalse(self._pid_is_running(descendant_pid))
            self._assert_group_absent_or_cleanup_uncertain(report)
        finally:
            self._clean_test_descendant(pid_file)

    def test_existing_evidence_directory_is_not_overwritten(self) -> None:
        evidence = self.base / "existing-evidence"
        evidence.mkdir()
        marker = evidence / "keep.txt"
        marker.write_text("retained", encoding="utf-8")

        with self.assertRaises(FileExistsError):
            process_wrapper.run_candidate_process(self._script("pass"), self.trace, evidence)

        self.assertEqual(marker.read_text(encoding="utf-8"), "retained")
        self.assertFalse((evidence / "run.json").exists())


if __name__ == "__main__":
    unittest.main()
