#!/usr/bin/env python3
"""Exercise repair interruption inside the fixed two-peer startup gate."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import time


REPO_ROOT = Path(__file__).resolve().parents[2]
LINUX_TEST_DIR = REPO_ROOT / "tests" / "linux_multisession_interrupt"
for _directory in (LINUX_TEST_DIR,):
    if str(_directory) not in sys.path:
        sys.path.insert(0, str(_directory))

import check  # noqa: E402
import check_linux  # noqa: E402
import linux_socket_check as socket_wire  # noqa: E402
import multisession_startup_candidate_check as startup_check  # noqa: E402
import repair_build  # noqa: E402
import repair_check  # noqa: E402


STARTUP_REPAIR_BOUNDARIES: tuple[check.Boundary, ...] = (
    check.Boundary.MARKER_SYNCED_REPLY_LOST,
    check.Boundary.COMMIT_ACKNOWLEDGED,
)
STARTUP_REPAIR_STOP_MARKER = (
    b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n"
)
STARTUP_REPAIR_STOP_TIMEOUT_SECONDS = 10.0
STARTUP_REPAIR_KILL_TIMEOUT_SECONDS = 60.0
STARTUP_REPAIR_ROWS = ((1, 10), (2, 201))
STARTUP_REPAIR_END = 12_472


class StartupRepairCheckError(check.CheckError):
    """The startup repair process, lock, or recovery evidence violated its contract."""


def fail(message: str) -> None:
    raise StartupRepairCheckError(message)


def _snapshot_same(left: check_linux.FileSnapshot, right: check_linux.FileSnapshot) -> bool:
    return left.control == right.control and left.wal == right.wal and left.data == right.data


def _wait_for_repair_marker(
    process: subprocess.Popen[bytes],
    pipes: check._PipeCollector,
    label: str,
    timeout: float,
) -> bytes:
    deadline = time.monotonic() + timeout
    while True:
        pipes.drain(0)
        stdout = bytes(pipes.stdout)
        stderr = bytes(pipes.stderr)
        if stdout:
            fail(f"{label}: startup repair wrote stdout before the stop: {stdout!r}")
        if not STARTUP_REPAIR_STOP_MARKER.startswith(stderr):
            fail(f"{label}: startup repair stderr diverged from its exact marker: {stderr!r}")
        if stderr == STARTUP_REPAIR_STOP_MARKER:
            repair_build.parse_repair_stop(stderr)
            return stderr
        if process.poll() is not None:
            fail(f"{label}: startup repair child exited before its exact marker")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: startup repair marker did not arrive before the deadline")
        pipes.drain(min(remaining, 0.01))


def _assert_event_quiet(
    peer: socket.socket,
    event_capture: bytearray,
    label: str,
) -> None:
    readable, _, _ = select.select([peer], [], [], 0)
    if not readable:
        return
    try:
        pending = peer.recv(startup_check.MAX_EVENT_BYTES + 1)
    except BlockingIOError:
        return
    except OSError as error:
        fail(f"{label}: could not inspect stopped sideband: {error}")
    if not pending:
        fail(f"{label}: sideband closed while the startup child was stopped")
    event_capture.extend(pending)
    fail(f"{label}: unexpected sideband bytes after P/p: {pending.hex()}")


def _assert_no_peer_bytes_captured(
    peers: tuple[tuple[str, socket.socket], tuple[str, socket.socket]],
    received: dict[str, bytearray],
    label: str,
) -> None:
    for peer_name, peer in peers:
        readable, _, _ = select.select([peer], [], [], 0)
        if not readable:
            continue
        try:
            pending = peer.recv(check.MAX_PEER_CAPTURE_BYTES + 1)
        except BlockingIOError:
            continue
        except ConnectionResetError as error:
            fail(f"{label}: {peer_name} peer reset before admission completed: {error}")
        except OSError as error:
            fail(f"{label}: could not inspect {peer_name} peer: {error}")
        if not pending:
            fail(f"{label}: {peer_name} peer closed before admission completed")
        received[peer_name].extend(pending)
        fail(f"{label}: {peer_name} received bytes before R: {pending.hex()}")


def _capture_available(
    peer: socket.socket,
    target: bytearray,
    limit: int,
    label: str,
) -> tuple[str, ...]:
    errors: list[str] = []
    while True:
        readable, _, _ = select.select([peer], [], [], 0)
        if not readable:
            return tuple(errors)
        try:
            data = peer.recv(min(4096, limit - len(target) + 1))
        except BlockingIOError:
            return tuple(errors)
        except OSError as error:
            errors.append(f"{label}: {type(error).__name__}: {error}")
            return tuple(errors)
        if not data:
            return tuple(errors)
        target.extend(data)
        if len(target) > limit:
            errors.append(f"{label}: capture exceeded {limit} bytes")
            return tuple(errors)


def _assert_peer_eof_without_bytes(
    peer: socket.socket,
    received: bytearray,
    label: str,
    timeout: float = startup_check.OUTPUT_TIMEOUT_SECONDS,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"{label}: peer did not reach EOF after the startup child was killed")
        readable, _, _ = select.select([peer], [], [], remaining)
        if not readable:
            fail(f"{label}: peer did not reach EOF after the startup child was killed")
        try:
            data = peer.recv(check.MAX_PEER_CAPTURE_BYTES + 1)
        except BlockingIOError:
            continue
        except ConnectionResetError:
            return
        except OSError as error:
            fail(f"{label}: could not drain peer after child kill: {error}")
        if not data:
            return
        received.extend(data)
        fail(f"{label}: peer received bytes before R: {data.hex()}")


def _assert_partial_repair_image(
    reference: check_linux.FileSnapshot,
    dirty: bytes,
    observed: check_linux.FileSnapshot,
    written: int,
    label: str,
) -> None:
    if observed.control != reference.control or observed.wal != reference.wal:
        fail(f"{label}: interrupted startup repair changed control or WAL bytes")
    repair_build.verify_partial_image(reference.data, dirty, observed.data, written)


def validate_clean_reopens(
    reference: check_linux.FileSnapshot,
    partial: check_linux.FileSnapshot,
    observations: Sequence[tuple[check.CommandCapture, check_linux.FileSnapshot]],
) -> tuple[int, ...]:
    """Validate two distinct real reopen captures and their complete images."""

    if len(observations) != 2:
        fail(f"startup repair requires exactly two clean reopen observations, got {len(observations)}")
    recovered_ends: list[int] = []
    snapshots: list[check_linux.FileSnapshot] = []
    for pass_number, (capture, snapshot) in enumerate(observations, start=1):
        if type(capture) is not check.CommandCapture:
            fail(f"startup repair reopen {pass_number} has no command capture")
        if capture.returncode != 0:
            fail(f"startup repair reopen {pass_number} exited {capture.returncode}")
        if capture.stderr:
            fail(f"startup repair reopen {pass_number} wrote stderr: {capture.stderr!r}")
        recovered_end = check.parse_recovered_end(capture.stdout)
        if recovered_end != STARTUP_REPAIR_END:
            fail(
                f"startup repair reopen {pass_number} recovered end {recovered_end}, "
                f"expected {STARTUP_REPAIR_END}"
            )
        rows = check.rows_for_verified_end(recovered_end, check.INTERRUPT_WAL_ENDS)
        if rows != STARTUP_REPAIR_ROWS:
            fail(f"startup repair reopen {pass_number} recovered unexpected rows: {rows!r}")
        if type(snapshot) is not check_linux.FileSnapshot or snapshot != reference:
            fail(f"startup repair reopen {pass_number} differs from the clean reference image")
        recovered_ends.append(recovered_end)
        snapshots.append(snapshot)

    check.validate_post_interrupt_images(partial, snapshots[0], snapshots[1])
    check.validate_independent_reference_reopens(reference, snapshots[0], snapshots[1])
    return tuple(recovered_ends)


def _record_reopen(
    trace: check.ControllerTrace,
    label: str,
    capture: check.CommandCapture,
) -> None:
    trace.post_kill_captures.append((label, capture))


def _publication_capture_snapshot(
    trace: check.ControllerTrace,
) -> tuple[dict[str, bytes], dict[str, bytes], bytes, bytes, bytes]:
    return (
        {peer: bytes(trace.peer_sent[peer]) for peer in startup_check.PEER_IDS},
        {peer: bytes(trace.peer_received[peer]) for peer in startup_check.PEER_IDS},
        bytes(trace.event_bytes),
        bytes(trace.child_stdout),
        bytes(trace.child_stderr),
    )


def _assert_publication_capture_unchanged(
    trace: check.ControllerTrace,
    expected: tuple[dict[str, bytes], dict[str, bytes], bytes, bytes, bytes],
    label: str,
) -> None:
    startup_check._assert_publication_capture_unchanged(
        trace,
        (expected[0], expected[1]),
        label,
    )
    actual = _publication_capture_snapshot(trace)
    if actual[2:] != expected[2:]:
        fail(f"{label}: startup repair changed publication event or child output captures")


def _run_two_clean_reopens(
    reopen_probe: Path,
    root: Path,
    reference: check_linux.FileSnapshot,
    partial: check_linux.FileSnapshot,
    trace: check.ControllerTrace,
    label: str,
) -> tuple[int, ...]:
    observations: list[tuple[check.CommandCapture, check_linux.FileSnapshot]] = []
    for pass_number in (1, 2):
        command = (str(reopen_probe), "reopen-interrupt", str(root))
        capture = check._run_bounded_command(
            command,
            root,
            check.REOPEN_TIMEOUT_SECONDS,
            trace,
        )
        _record_reopen(trace, f"{label}-clean-reopen-{pass_number}", capture)
        snapshot = check.check_linux.read_layout(root)
        trace.snapshots[f"{label}-clean-reopen-{pass_number}"] = snapshot
        observations.append((capture, snapshot))
    return validate_clean_reopens(reference, partial, observations)


def _record_run(
    trace: check.ControllerTrace,
    label: str,
    command: tuple[str, ...],
    stdout: bytes,
    stderr: bytes,
    returncode: int | None,
    metadata: dict[str, object],
) -> None:
    trace.post_kill_captures.append(
        (f"{label}-child", check.CommandCapture(command, stdout, stderr, returncode))
    )
    runs = trace.post_kill_metadata.setdefault("startup_repair_runs", {})
    if not isinstance(runs, dict):
        fail("startup repair evidence map was replaced by a non-dictionary")
    runs[label] = metadata


def run_stopped_startup_repair(
    startup_repair_probe: Path,
    reopen_probe: Path,
    reference_root: Path,
    boundary: check.Boundary,
    trace: check.ControllerTrace,
    *,
    startup_a: bytes | None = None,
    startup_b: bytes | None = None,
    marker_timeout: float = STARTUP_REPAIR_STOP_TIMEOUT_SECONDS,
    stop_timeout: float = STARTUP_REPAIR_STOP_TIMEOUT_SECONDS,
    kill_timeout: float = STARTUP_REPAIR_KILL_TIMEOUT_SECONDS,
) -> tuple[int, ...]:
    """Stop startup recovery after its first real 1,021-byte data write."""

    if boundary not in STARTUP_REPAIR_BOUNDARIES:
        fail("startup repair supports only after_marker_sync and post_reply")
    if trace.private_root is None:
        fail("startup repair handoff has no private publication run root")
    startup_executable = check._validate_binary_path(startup_repair_probe)
    reopen_executable = check._validate_binary_path(reopen_probe)
    label = f"startup-repair-{check.EVENT_FOR_BOUNDARY[boundary]}"
    root = trace.private_root / f"{label}-root"
    reference = check.check_linux.read_layout(reference_root)
    repair_check.copy_reference_root(reference_root, root)
    copied = check.check_linux.read_layout(root)
    if copied != reference:
        fail(f"{label}: private startup repair root differs from its clean reference")

    dirty = repair_build.dirty_complement(reference.data)
    repair_check.write_dirty_data(root, dirty)
    dirty_snapshot = check.check_linux.read_layout(root)
    trace.snapshots[f"{label}-dirty-seeded"] = dirty_snapshot
    if dirty_snapshot.control != reference.control or dirty_snapshot.wal != reference.wal:
        fail(f"{label}: complement seeding changed control or WAL bytes")
    if dirty_snapshot.data != dirty:
        fail(f"{label}: complement seeding did not read back the full dirty image")

    peer_sent = startup_check._new_peer_capture()
    peer_received = startup_check._new_peer_capture()
    event_capture = bytearray()
    process: subprocess.Popen[bytes] | None = None
    pipes: check._PipeCollector | None = None
    peers: tuple[socket.socket, ...] = ()
    command: tuple[str, ...] = ()
    process_reaped = False
    returncode: int | None = None
    killed = False
    wait_observation: check.WaitObservation | None = None
    cleanup_errors: list[str] = []
    kill_attempts = 0
    pipe_drain_status = "not-started"
    primary_error: BaseException | None = None
    written = 0
    metadata: dict[str, object] = {
        "kind": "stopped-startup-repair",
        "boundary": boundary.value,
        "root": str(root),
        "reference_root": str(reference_root),
        "reference_data_bytes": len(reference.data),
        "dirty_data_bytes": len(dirty),
    }

    startup_inputs = {
        "A": socket_wire.startup() if startup_a is None else startup_a,
        "B": socket_wire.startup() if startup_b is None else startup_b,
    }
    try:
        peer_a, peer_b, event_peer, process, pipes, command = startup_check._launch_candidate(
            startup_executable,
            root,
            trace,
            label,
            peer_sent=peer_sent,
            startup_a=startup_inputs["A"],
            startup_b=startup_inputs["B"],
        )
        peers = (peer_a, peer_b, event_peer)
        wait_timeout = max(marker_timeout, stop_timeout)
        startup_check._receive_marker(
            event_peer,
            startup_check.P_MARKER,
            process,
            pipes,
            f"{label} P after both startup packets",
            event_capture,
        )
        p_snapshot = check.check_linux.read_layout(root)
        trace.snapshots[f"{label}-at-P"] = p_snapshot
        if not _snapshot_same(p_snapshot, dirty_snapshot):
            fail(f"{label}: recovery changed files before the p grant")
        for peer in startup_check.PEER_IDS:
            if bytes(peer_sent[peer]) != startup_inputs[peer]:
                fail(f"{label}: {peer} startup packet capture changed before P")
        metadata["both_startup_packets_sent_before_P"] = True
        check.process_supervision.probe_exclusive_lock(
            root / check_linux.DATABASE_NAME / "lock"
        )
        _assert_no_peer_bytes_captured(
            (("A", peer_a), ("B", peer_b)),
            peer_received,
            f"{label} at P",
        )
        startup_check._send_control(event_peer, startup_check.P_GRANT, f"{label} p grant")

        marker = _wait_for_repair_marker(process, pipes, label, wait_timeout)
        written = repair_build.parse_repair_stop(marker)
        wait_observation = check._wait_for_kernel_sigstop(
            process,
            pipes,
            "partial_repair_write after P/p and before R",
            stop_timeout,
        )
        pipes.drain(0)
        if bytes(pipes.stdout):
            fail(f"{label}: stopped startup repair wrote stdout: {bytes(pipes.stdout)!r}")
        if bytes(pipes.stderr) != marker:
            fail(f"{label}: stopped startup repair marker changed after SIGSTOP")
        if bytes(event_capture) != startup_check.P_MARKER:
            fail(f"{label}: sideband was not exactly P before repair stop: {bytes(event_capture)!r}")
        _assert_no_peer_bytes_captured(
            (("A", peer_a), ("B", peer_b)),
            peer_received,
            f"{label} at repair stop",
        )
        _assert_event_quiet(event_peer, event_capture, f"{label} at repair stop")

        lock_path = root / check_linux.DATABASE_NAME / "lock"
        check.process_supervision.probe_exclusive_lock(lock_path)
        refusal_capture_count = len(trace.reopen_captures)
        try:
            check._verify_held_lock_rejection(
                reopen_executable,
                root,
                trace,
                snapshot_prefix=f"{label}-lock",
            )
        finally:
            if len(trace.reopen_captures) > refusal_capture_count:
                refusal = trace.reopen_captures[-1]
                _record_reopen(trace, f"{label}-lock-refusal", refusal)
        if len(trace.reopen_captures) != refusal_capture_count + 1:
            fail(f"{label}: held-lock refusal did not record exactly one clean opener")
        if trace.reopen_captures[-1].returncode == 0:
            fail(f"{label}: clean publication opener succeeded while startup held the lock")
        _assert_event_quiet(event_peer, event_capture, f"{label} after refused opener")
        _assert_no_peer_bytes_captured(
            (("A", peer_a), ("B", peer_b)),
            peer_received,
            f"{label} after refused opener",
        )

        returncode, killed = check._kill_and_reap(process, pipes, kill_timeout)
        process_reaped = True
        if not killed or returncode != -signal.SIGKILL:
            fail(f"{label}: stopped direct child was not SIGKILLed and reaped: {returncode}")
        if not pipes.complete:
            fail(f"{label}: child stdout/stderr pipes did not drain to EOF")
        pipe_drain_status = "complete"
        if bytes(pipes.stdout) or bytes(pipes.stderr) != marker:
            fail(f"{label}: child output changed during kill/reap/drain")

        startup_check._finish_event_stream(event_peer, event_capture, label)
        if bytes(event_capture) != startup_check.P_MARKER:
            fail(f"{label}: sideband contains R or extra bytes: {bytes(event_capture)!r}")
        if bytes(peer_received["A"]) or bytes(peer_received["B"]):
            fail(f"{label}: startup or backend bytes reached a peer before R")
        _assert_peer_eof_without_bytes(peer_a, peer_received["A"], f"{label} A after kill")
        _assert_peer_eof_without_bytes(peer_b, peer_received["B"], f"{label} B after kill")

        partial = check.check_linux.read_layout(root)
        trace.snapshots[f"{label}-partial-after-kill"] = partial
        _assert_partial_repair_image(reference, dirty, partial, written, label)
        repair_check._probe_lock_reacquisition(lock_path)
        metadata["lock_reacquired_after_kill"] = True
        metadata["waitid"] = {
            "child_pid": wait_observation.child_pid,
            "si_code": wait_observation.si_code,
            "si_status": wait_observation.si_status,
        }
        metadata["marker_written"] = written
        metadata["sideband_after_kill_hex"] = bytes(event_capture).hex()
        metadata["peer_received_hex"] = {
            peer: bytes(peer_received[peer]).hex() for peer in startup_check.PEER_IDS
        }

        recovered_ends = _run_two_clean_reopens(
            reopen_executable,
            root,
            reference,
            partial,
            trace,
            label,
        )
        metadata["recovered_ends"] = list(recovered_ends)
        metadata["recovered_rows"] = [list(row) for row in STARTUP_REPAIR_ROWS]
        metadata["clean_reopen_count"] = 2
    except startup_check._CandidateLaunchFailure as error:
        command = error.command
        process = error.process
        pipes = error.pipes
        primary_error = error
        metadata["launch_cleanup"] = {
            "wait_returncode": error.cleanup.wait_returncode,
            "reaped": error.cleanup.reaped,
            "pipe_drain_status": error.cleanup.pipe_drain_status,
            "kill_attempts": error.cleanup.kill_attempts,
            "errors": list(error.cleanup.errors),
        }
        if error.cleanup.reaped:
            process_reaped = True
            returncode = error.cleanup.wait_returncode
            pipe_drain_status = error.cleanup.pipe_drain_status
    except BaseException as error:
        primary_error = error
    finally:
        if process is not None and pipes is not None and not process_reaped:
            cleanup = startup_check._cleanup_candidate_process(
                process,
                pipes,
                timeout=min(kill_timeout, 2.0),
            )
            returncode = cleanup.wait_returncode
            process_reaped = cleanup.reaped
            kill_attempts += cleanup.kill_attempts
            pipe_drain_status = cleanup.pipe_drain_status
            cleanup_errors.extend(cleanup.errors)
            killed = killed or (
                cleanup.kill_attempts > 0 and cleanup.wait_returncode == -signal.SIGKILL
            )
        if pipes is not None:
            stdout = bytes(pipes.stdout)
            stderr = bytes(pipes.stderr)
        else:
            stdout = b""
            stderr = b""
        capture_errors: list[str] = []
        if peers:
            for name, peer in (("A", peers[0]), ("B", peers[1])):
                capture_errors.extend(
                    _capture_available(
                        peer,
                        peer_received[name],
                        check.MAX_PEER_CAPTURE_BYTES,
                        f"{label} {name} peer final capture",
                    )
                )
            if len(peers) == 3:
                capture_errors.extend(
                    _capture_available(
                        peers[2],
                        event_capture,
                        startup_check.MAX_EVENT_BYTES,
                        f"{label} sideband final capture",
                    )
                )
        cleanup_errors.extend(capture_errors)
        if primary_error is None and any(peer_received.values()):
            primary_error = StartupRepairCheckError(
                f"{label}: unexpected peer bytes were captured during final drain"
            )
        if primary_error is None and bytes(event_capture) != startup_check.P_MARKER:
            primary_error = StartupRepairCheckError(
                f"{label}: sideband was not exactly P after final drain: {bytes(event_capture)!r}"
            )
        socket_errors = startup_check._close_candidate_sockets(peers)
        cleanup_errors.extend(socket_errors)
        metadata.update(
            {
                "command": list(command),
                "pid": process.pid if process is not None else None,
                "returncode": returncode,
                "killed": killed,
                "reaped": process_reaped,
                "kill_attempts": kill_attempts,
                "pipe_drain_status": pipe_drain_status,
                "cleanup_errors": cleanup_errors,
                "primary_error": (
                    f"{type(primary_error).__name__}: {primary_error}"
                    if primary_error is not None
                    else None
                ),
                "stdout_hex": stdout.hex(),
                "stderr_hex": stderr.hex(),
                "events_hex": bytes(event_capture).hex(),
                "peer_sent_hex": {
                    peer: bytes(peer_sent[peer]).hex() for peer in startup_check.PEER_IDS
                },
                "peer_received_hex": {
                    peer: bytes(peer_received[peer]).hex() for peer in startup_check.PEER_IDS
                },
            }
        )
        if process is not None:
            _record_run(trace, label, command, stdout, stderr, returncode, metadata)
        if pipes is not None:
            pipes.close()
            for handle in (process.stdout, process.stderr) if process is not None else ():
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass

    if primary_error is not None:
        detail = (
            f"{label}: startup repair failed: {type(primary_error).__name__}: {primary_error}; "
            f"returncode={returncode!r}, reaped={process_reaped}, "
            f"pipe_drain_status={pipe_drain_status}, cleanup_errors={cleanup_errors!r}"
        )
        raise StartupRepairCheckError(detail) from primary_error
    if not process_reaped or pipe_drain_status != "complete" or cleanup_errors:
        fail(
            f"{label}: startup repair cleanup incomplete; returncode={returncode!r}, "
            f"reaped={process_reaped}, pipe_drain_status={pipe_drain_status}, "
            f"cleanup_errors={cleanup_errors!r}"
        )
    return recovered_ends


def run_boundary(
    publication_probe: Path,
    recovery_probe: Path,
    startup_repair_probe: Path,
    boundary: check.Boundary,
) -> check.ControllerResult:
    """Compose existing publication and #170 repair controllers for one boundary."""

    if boundary not in STARTUP_REPAIR_BOUNDARIES:
        fail("startup repair runner supports only after_marker_sync and post_reply")
    publication = check._validate_binary_path(publication_probe)
    recovery = check._validate_binary_path(recovery_probe)
    startup_repair = check._validate_binary_path(startup_repair_probe)
    if len({publication, recovery, startup_repair}) != 3:
        fail("publication, recovery-only, and startup-repair probes must be distinct binaries")

    def handoff(
        executable: Path,
        root: Path,
        selected_boundary: check.Boundary,
        trace: check.ControllerTrace,
    ) -> Path:
        if executable != publication:
            fail("publication controller passed a different probe to startup repair")
        if selected_boundary is not boundary:
            fail("publication controller changed the selected startup repair boundary")
        publication_capture = _publication_capture_snapshot(trace)
        try:
            reference_root = repair_check.run_post_kill_repair(
                publication,
                recovery,
                root,
                selected_boundary,
                trace,
            )
            _assert_publication_capture_unchanged(
                trace,
                publication_capture,
                "#170 repair before startup repair",
            )
            run_stopped_startup_repair(
                startup_repair,
                publication,
                reference_root,
                selected_boundary,
                trace,
            )
            return reference_root
        finally:
            _assert_publication_capture_unchanged(
                trace,
                publication_capture,
                "startup repair handoff",
            )

    return check.run_controller(publication, boundary, post_kill_repair=handoff)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("publication_probe", type=Path)
    parser.add_argument("recovery_probe", type=Path)
    parser.add_argument("startup_repair_probe", type=Path)
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    if os.name != "posix" or sys.platform != "linux":
        print("startup repair interruption runner requires Linux", file=sys.stderr)
        return 2
    try:
        probes = tuple(
            check._validate_binary_path(path.expanduser())
            for path in (
                args.publication_probe,
                args.recovery_probe,
                args.startup_repair_probe,
            )
        )
        if len(set(probes)) != 3:
            fail("publication, recovery-only, and startup-repair probes must be distinct binaries")
        results: list[check.ControllerResult] = []
        for boundary in STARTUP_REPAIR_BOUNDARIES:
            result = run_boundary(*probes, boundary)
            results.append(result)
            print(
                f"startup repair {check.EVENT_FOR_BOUNDARY[boundary]} passed; "
                f"rows={result.report.recovered_rows!r} "
                f"certified_end={result.report.certified_wal_end} "
                f"#170_reopens={result.report.reopen_count} "
                f"evidence={result.evidence_dir}",
                flush=True,
            )
        print(f"startup repair passed {len(results)} boundaries", flush=True)
    except (check.CheckError, OSError, subprocess.SubprocessError) as error:
        print(f"startup repair interruption failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
