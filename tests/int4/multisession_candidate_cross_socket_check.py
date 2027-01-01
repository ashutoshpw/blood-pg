#!/usr/bin/env python3
"""Force the two live release grants to reach the owner before Query completion.

Run on Linux after building the normal and release candidates and capturing a
fresh PostgreSQL 18.6 trace::

    PG_BIN=/tmp/bpg-ref/pg/bin python3 tests/pg_multisession/check.py --live \
      --evidence-dir /tmp/bloodpg-reference
    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
      int4_probe.multisession_candidate.main --offline -o /tmp/candidate
    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build --release \
      int4_probe.multisession_candidate.main --offline -o /tmp/candidate-release
    python3 tests/int4/multisession_candidate_cross_socket_check.py \
      /tmp/candidate /tmp/bloodpg-reference/trace.jsonl

Run the same final command with the release build. The existing candidate
driver and process wrapper remain responsible for the complete schedule,
event validation, SQL comparison, process cleanup and evidence capture.

For each fixed wait, the A socket interposer reports the final Query NUL as
accepted by the driver while holding that byte locally. The event socket
interposer sends exactly one R and observes the receive queue on a temporary
duplicate of the server endpoint with Linux FIONREAD. It releases the held
NUL only after the queue is empty. A successful send with an empty queue
beforehand followed by an empty queue proves kernel consumption; it does not
inspect the owner's internal state. No sleep is used to infer consumption.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import platform
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import tempfile
import termios
import time
from typing import Any, Sequence
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
LIVE_DIR = ROOT / "tests" / "live_multisession"
if str(LIVE_DIR) not in sys.path:
    sys.path.insert(0, str(LIVE_DIR))

import candidate  # noqa: E402
import process_wrapper  # noqa: E402

from multisession_linux_check import certified_end, verify_reopens  # noqa: E402


RELEASE_OPERATIONS = tuple(release for _waiter, release in candidate._WAIT_OPERATION_PAIRS)
RELEASE_GRANT = candidate._RELEASE_GRANT
GRANT_DRAIN_SECONDS = 5.0
UNCONSUMED_CONTROL_SECONDS = 0.03


class InterleavingError(RuntimeError):
    """The controlled cross-socket order did not occur exactly as requested."""


def _queued_bytes(descriptor: int) -> int:
    result = bytearray(struct.pack("i", 0))
    fcntl.ioctl(descriptor, termios.FIONREAD, result, True)
    count = struct.unpack("i", result)[0]
    if count < 0:
        raise InterleavingError(f"FIONREAD returned a negative queue size: {count}")
    return count


def _assert_process_and_peers_quiet(
    process: subprocess.Popen[bytes] | None,
    watched: Sequence[tuple[str, socket.socket]],
    operation: str,
) -> None:
    if process is not None:
        status = process.poll()
        if status is not None:
            raise InterleavingError(
                f"candidate exited with status {status} before {operation} completed"
            )
    if watched:
        sockets = [peer for _label, peer in watched]
        readable, _writable, _exceptional = select.select(sockets, [], [], 0)
        if readable:
            labels = [label for label, peer in watched if peer in readable]
            raise InterleavingError(
                f"premature output or EOF on watched A/B/event peer(s) {', '.join(labels)} "
                f"while waiting for {operation}"
            )


def _wait_for_queue_empty(
    descriptor: int,
    *,
    deadline: float,
    process: subprocess.Popen[bytes] | None,
    watched: Sequence[tuple[str, socket.socket]],
    operation: str,
) -> tuple[int, ...]:
    """Observe the one-byte grant leave the server endpoint receive queue."""
    samples: list[int] = []
    while True:
        _assert_process_and_peers_quiet(process, watched, operation)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"absolute deadline expired waiting for {operation} consumption")
        count = _queued_bytes(descriptor)
        samples.append(count)
        if count == 0:
            return tuple(samples)
        if count != 1:
            raise InterleavingError(
                f"expected one queued byte for {operation}, observed {count}"
            )


class _SocketProxy:
    """Transparent socket view that preserves identity for select and dict keys."""

    def __init__(self, underlying: socket.socket) -> None:
        self.underlying = underlying

    def __getattr__(self, name: str) -> Any:
        return getattr(self.underlying, name)


class _ReleaseQuerySocket(_SocketProxy):
    """Hold only the final NUL byte of each release Query."""

    def __init__(self, underlying: socket.socket) -> None:
        super().__init__(underlying)
        self.armed_operation: str | None = None
        self.held_operation: str | None = None
        self.held_byte: bytes | None = None
        self.armed_operations: list[str] = []
        self.delivered_operations: list[str] = []

    def arm(self, operation: str) -> None:
        expected_index = len(self.armed_operations)
        if expected_index >= len(RELEASE_OPERATIONS) or operation != RELEASE_OPERATIONS[expected_index]:
            raise InterleavingError(
                f"release interposer armed out of order for {operation!r}"
            )
        if self.armed_operation is not None or self.held_byte is not None:
            raise InterleavingError("release interposer already has a held Query byte")
        self.armed_operation = operation
        self.armed_operations.append(operation)

    def send(self, data: bytes, flags: int = 0) -> int:
        operation = self.armed_operation
        if operation is None:
            return self.underlying.send(data, flags)
        if not data or data[-1:] != b"\0":
            return self.underlying.send(data, flags)

        prefix = data[:-1]
        if prefix:
            count = self.underlying.send(prefix, flags)
            if count == 0:
                raise BrokenPipeError("A socket closed while sending a release Query prefix")
            if count < len(prefix):
                return count

        self.held_operation = operation
        self.held_byte = b"\0"
        self.armed_operation = None
        return len(data)

    def deliver_held(
        self,
        operation: str,
        *,
        deadline: float,
        process: subprocess.Popen[bytes] | None,
        watched: Sequence[tuple[str, socket.socket]],
    ) -> None:
        if self.held_operation != operation or self.held_byte != b"\0":
            raise InterleavingError(
                f"{operation}: no matching final Query NUL is held on A"
            )
        while True:
            _assert_process_and_peers_quiet(process, watched, operation)
            if time.monotonic() >= deadline:
                raise TimeoutError(f"absolute deadline expired sending {operation} final Query byte")
            try:
                count = self.underlying.send(self.held_byte)
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"absolute deadline expired sending {operation} final Query byte"
                    )
                readable, writable, _exceptional = select.select(
                    [peer for _label, peer in watched], [self.underlying], [], remaining
                )
                if readable:
                    _assert_process_and_peers_quiet(process, watched, operation)
                if self.underlying not in writable:
                    continue
                continue
            if count != 1:
                raise InterleavingError(
                    f"{operation}: final Query NUL send made {count} bytes of progress"
                )
            self.held_byte = None
            self.held_operation = None
            self.delivered_operations.append(operation)
            return


class _EventGrantSocket(_SocketProxy):
    """Send R, observe server-side queue drain, then release A's held NUL."""

    def __init__(
        self,
        underlying: socket.socket,
        *,
        observer_fd: int,
        release_socket: _ReleaseQuerySocket,
        state: "_RunState",
    ) -> None:
        super().__init__(underlying)
        self.observer_fd = observer_fd
        self.release_socket = release_socket
        self.state = state
        self.deadline: float | None = None
        self.grant_operations: list[str] = []
        self.queue_samples: dict[str, tuple[int, ...]] = {}

    def send(self, data: bytes, flags: int = 0) -> int:
        if data != RELEASE_GRANT:
            return self.underlying.send(data, flags)
        index = len(self.grant_operations)
        if index >= len(RELEASE_OPERATIONS):
            raise InterleavingError("candidate attempted more than two reverse R grants")
        operation = RELEASE_OPERATIONS[index]
        if self.release_socket.held_operation != operation:
            raise InterleavingError(
                f"{operation}: R was requested without its held final Query NUL"
            )
        if self.observer_fd < 0:
            raise InterleavingError("server event endpoint observer closed before both grants")
        before = _queued_bytes(self.observer_fd)
        if before != 0:
            raise InterleavingError(
                f"{operation}: server event receive queue was not empty before R: {before}"
            )
        if self.deadline is None:
            raise InterleavingError(f"{operation}: no candidate-driver deadline was supplied")

        sent = self.underlying.send(data, flags)
        if sent != 1:
            if sent == 0:
                raise BrokenPipeError(f"{operation}: event socket closed while sending R")
            raise InterleavingError(f"{operation}: one-byte R send returned {sent}")
        self.state.physical_order.append(("r_sent", operation))

        process = self.state.process
        samples = _wait_for_queue_empty(
            self.observer_fd,
            deadline=min(self.deadline, time.monotonic() + GRANT_DRAIN_SECONDS),
            process=process,
            watched=self.state.watched,
            operation=f"{operation} R consumption",
        )
        self.queue_samples[operation] = samples
        self.grant_operations.append(operation)
        self.state.physical_order.append(("r_queue_empty", operation))

        # Drop the duplicate as soon as the second R has drained. Keeping it
        # alive would suppress the normal event-stream EOF seen by the driver.
        if len(self.grant_operations) == len(RELEASE_OPERATIONS):
            self.close_observer()

        self.release_socket.deliver_held(
            operation,
            deadline=self.deadline,
            process=process,
            watched=self.state.watched,
        )
        self.state.physical_order.append(("release_query_nul_sent", operation))
        return sent

    def close_observer(self) -> None:
        descriptor = self.observer_fd
        if descriptor < 0:
            return
        self.observer_fd = -1
        os.close(descriptor)

    def close(self) -> None:
        try:
            self.close_observer()
        finally:
            self.underlying.close()


class _RunState:
    def __init__(self) -> None:
        self.process: subprocess.Popen[bytes] | None = None
        self.release_socket: _ReleaseQuerySocket | None = None
        self.event_socket: _EventGrantSocket | None = None
        self.watched: list[tuple[str, socket.socket]] = []
        self.physical_order: list[tuple[str, str]] = []


def _interleaving_driver(state: _RunState) -> type[candidate.CandidateDriver]:
    class InterleavingDriver(candidate.CandidateDriver):
        def __init__(self, session_a: socket.socket, session_b: socket.socket,
                     event_stream: socket.socket, reference: object, **options: object) -> None:
            super().__init__(session_a, session_b, event_stream, reference, **options)
            self._gate_state = state

        def _send_bytes(
            self,
            peer: str,
            data: bytes,
            deadline: float,
            context: str,
            *,
            query: object | None = None,
            release: bool = False,
            startup: bool = False,
        ) -> None:
            if peer == "A" and release:
                operation = getattr(query, "operation", None)
                release_socket = self.sockets["A"]
                if not isinstance(release_socket, _ReleaseQuerySocket) or not isinstance(operation, str):
                    raise InterleavingError("candidate release send did not use the test A interposer")
                release_socket.arm(operation)
            if peer == "events" and data == RELEASE_GRANT:
                event_socket = self.event_stream
                if not isinstance(event_socket, _EventGrantSocket):
                    raise InterleavingError("candidate grant send did not use the test event interposer")
                event_socket.deadline = deadline
            return super()._send_bytes(
                peer,
                data,
                deadline,
                context,
                query=query,
                release=release,
                startup=startup,
            )

    return InterleavingDriver


def _check_unconsumed_grant_control() -> None:
    """Ensure a grant left unread on the server endpoint cannot pass the wait."""
    client, server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    observer_fd = os.dup(server.fileno())
    try:
        if _queued_bytes(observer_fd) != 0:
            raise InterleavingError("negative control started with a nonempty receive queue")
        if client.send(RELEASE_GRANT) != 1:
            raise InterleavingError("negative control failed to send exactly one R")
        deadline = time.monotonic() + UNCONSUMED_CONTROL_SECONDS
        try:
            _wait_for_queue_empty(
                observer_fd,
                deadline=deadline,
                process=None,
                watched=(),
                operation="unconsumed grant negative control",
            )
        except TimeoutError:
            if _queued_bytes(observer_fd) != 1:
                raise InterleavingError(
                    "negative control timed out without retaining the unread R byte"
                )
            return
        raise InterleavingError("unconsumed R grant incorrectly passed the queue-drain check")
    finally:
        os.close(observer_fd)
        client.close()
        server.close()


def _hooked_socketpairs(state: _RunState):
    original_socketpair = socket.socketpair
    count = 0

    def create(*args: object, **kwargs: object):
        nonlocal count
        parent, child = original_socketpair(*args, **kwargs)
        index = count
        count += 1
        if index == 0:
            release_socket = _ReleaseQuerySocket(parent)
            state.release_socket = release_socket
            return release_socket, child
        if index == 1:
            state.watched.append(("B", parent))
            return parent, child
        if index == 2:
            if state.release_socket is None:
                parent.close()
                child.close()
                raise InterleavingError("A socketpair must be created before the event socketpair")
            observer_fd = -1
            try:
                observer_fd = os.dup(child.fileno())
                os.set_inheritable(observer_fd, False)
                event_socket = _EventGrantSocket(
                    parent,
                    observer_fd=observer_fd,
                    release_socket=state.release_socket,
                    state=state,
                )
                state.event_socket = event_socket
                state.watched.extend((
                    ("A", state.release_socket.underlying),
                    ("event", parent),
                ))
                return event_socket, child
            except BaseException:
                if observer_fd >= 0:
                    os.close(observer_fd)
                parent.close()
                child.close()
                raise
        parent.close()
        child.close()
        raise InterleavingError(f"unexpected extra socketpair {index + 1} from process wrapper")

    return create


def _check_driver_boundary(evidence_dir: Path) -> None:
    report = json.loads((evidence_dir / "run.json").read_text(encoding="utf-8"))
    candidate_data = report.get("candidate")
    if not isinstance(candidate_data, dict):
        raise InterleavingError("candidate wrapper evidence is missing driver results")
    timeline = candidate_data.get("timeline")
    if not isinstance(timeline, list):
        raise InterleavingError("candidate wrapper evidence is missing driver chronology")
    for operation in RELEASE_OPERATIONS:
        kinds = [
            item.get("kind")
            for item in timeline
            if isinstance(item, dict) and item.get("operation") == operation
        ]
        expected = ["query_sent", "release_fully_sent", "release_armed", "release_grant_sent"]
        positions = [kinds.index(kind) if kind in kinds else -1 for kind in expected]
        if any(position < 0 for position in positions) or positions != sorted(positions):
            raise InterleavingError(
                f"{operation}: existing driver boundary chronology differs: {kinds!r}"
            )


def run(server: Path, trace: Path) -> None:
    if platform.system() != "Linux":
        raise InterleavingError("the receive-queue observation requires Linux AF_UNIX")
    _check_unconsumed_grant_control()

    state = _RunState()
    create_socketpair = _hooked_socketpairs(state)
    real_popen = subprocess.Popen

    def track_process(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = real_popen(*args, **kwargs)
        state.process = process
        return process

    with tempfile.TemporaryDirectory(prefix="bloodpg-cross-socket-") as temporary:
        evidence_dir = Path(temporary) / "candidate-evidence"
        with (
            mock.patch.object(process_wrapper.socket, "socketpair", side_effect=create_socketpair),
            mock.patch.object(process_wrapper.subprocess, "Popen", side_effect=track_process),
            mock.patch.object(candidate, "CandidateDriver", _interleaving_driver(state)),
        ):
            outcome = process_wrapper.run_candidate_process(server, trace, evidence_dir)

        if not outcome.passed:
            raise InterleavingError(
                f"interleaved candidate failed: {outcome.error}; evidence={outcome.evidence_dir}"
            )
        if state.release_socket is None or state.event_socket is None:
            raise InterleavingError("process wrapper did not create all expected socket interposers")
        if state.release_socket.armed_operations != list(RELEASE_OPERATIONS):
            raise InterleavingError(
                f"A release arm order differs: {state.release_socket.armed_operations!r}"
            )
        if state.release_socket.delivered_operations != list(RELEASE_OPERATIONS):
            raise InterleavingError(
                f"A final-byte order differs: {state.release_socket.delivered_operations!r}"
            )
        if state.event_socket.grant_operations != list(RELEASE_OPERATIONS):
            raise InterleavingError(
                f"reverse R count/order differs: {state.event_socket.grant_operations!r}"
            )
        if state.event_socket.observer_fd != -1:
            raise InterleavingError("server event observer remained open after the second R")
        expected_physical_order = [
            item
            for operation in RELEASE_OPERATIONS
            for item in (
                ("r_sent", operation),
                ("r_queue_empty", operation),
                ("release_query_nul_sent", operation),
            )
        ]
        if state.physical_order != expected_physical_order:
            raise InterleavingError(f"physical cross-socket order differs: {state.physical_order!r}")

        _check_driver_boundary(outcome.evidence_dir)
        certified = certified_end(
            (outcome.evidence_dir / "server.stdout").read_bytes(), "CERTIFIED"
        )
        verify_reopens(server, outcome.evidence_dir / "candidate-root", certified, "candidate", [])
        print("unconsumed R negative control rejected as expected")
        for operation in RELEASE_OPERATIONS:
            print(
                f"{operation}: server receive queue drained before final Query NUL; "
                f"FIONREAD samples={state.event_socket.queue_samples[operation]}"
            )
        print(f"matched schedules passed: certified_end={certified}; two independent reopens stable")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path, help="built int4_probe.multisession_candidate executable")
    parser.add_argument("trace", type=Path, help="fresh validated PostgreSQL 18.6 trace.jsonl")
    arguments = parser.parse_args(argv)
    try:
        run(arguments.server.resolve(strict=True), arguments.trace.resolve(strict=True))
    except (OSError, ValueError, RuntimeError) as error:
        print(f"cross-socket regression failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
