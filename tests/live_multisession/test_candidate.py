"""Offline controls for the five-schedule candidate controller core.

The socketpair peer below emits deterministic synthetic frames from the
validated PostgreSQL reference fixture and the existing event test builder.
It checks controller mechanics only; it is not BloodPG live evidence.
"""

from __future__ import annotations

from dataclasses import replace
import select
import socket
import struct
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Callable

import candidate
import events
import reference_trace
import test_events
import test_reference_trace


def _reference_trace() -> object:
    with tempfile.TemporaryDirectory(prefix="bloodpg-candidate-reference-") as temporary:
        path = Path(temporary) / "trace.jsonl"
        test_reference_trace._write_trace(path, test_reference_trace._synthetic_trace())
        return reference_trace.extract_reference_trace(path)


def _operation_from_identity(peer: events.Peer, ordinal: int) -> str:
    for spec in events.EXPECTED_DISPATCHES:
        if spec.peer == peer and spec.ordinal == ordinal:
            return spec.operation
    raise AssertionError(f"unknown dispatch identity {peer.name}/{ordinal}")


class FakeCandidateOwner:
    """Two SQL peers and one sideband writer for offline controller tests."""

    def __init__(
        self,
        reference: object,
        *,
        response_order: str = "waiter_before_ready",
        premature_waiter: str | None = None,
        bad_startup: bool = False,
        unsolicited_after_query: bool = False,
        await_waiter_observation: bool = False,
        premature_release_dispatch: bool = False,
        event_prefix_mode: str | None = None,
        event_prefix_operation: str | None = None,
        fragment_event_operation: str | None = None,
    ) -> None:
        self.reference = reference
        self.response_order = response_order
        self.premature_waiter = premature_waiter
        self.bad_startup = bad_startup
        self.unsolicited_after_query = unsolicited_after_query
        self.await_waiter_observation = await_waiter_observation
        self.premature_release_dispatch = premature_release_dispatch
        self.event_prefix_mode = event_prefix_mode
        self.event_prefix_operation = event_prefix_operation
        self.fragment_event_operation = fragment_event_operation
        self.premature_release_event_sent = threading.Event()
        self.blocked_event_observed = {
            waiter: threading.Event() for waiter in candidate._WAITER_OPERATIONS
        }
        self.fragment_event_observed = threading.Event()
        self.premature_event_prefix_sent = threading.Event()
        self.a_client, self.a_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, self.b_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.events_client, self.events_server = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        for sock in (self.a_server, self.b_server, self.events_server):
            sock.settimeout(4.0)
        self.sessions = {"A": self.a_server, "B": self.b_server}
        self.client_sockets = (self.a_client, self.b_client, self.events_client)
        self.server_sockets = (self.a_server, self.b_server, self.events_server)
        self.reference_operations = {item.operation: item for item in reference.operations}
        self.reference_resets = {
            (item.reset_index, item.row_id): item for item in reference.resets
        }
        self.by_identity = {(item.peer, item.ordinal): item for item in events.EXPECTED_DISPATCHES}
        self.by_operation = {item.operation: item for item in events.EXPECTED_DISPATCHES}
        self.event_groups = self._event_groups()
        self.condition = threading.Condition()
        self.event_lock = threading.Lock()
        self.next_global_dispatch = 1
        self.query_counts = {"A": 0, "B": 0}
        self.received_operations: list[str] = []
        self.terminate_count = 0
        self.errors: list[BaseException] = []
        self.release_grants: list[str] = []
        self.release_reply_counts = {
            release: 0 for _waiter, release in candidate._WAIT_OPERATION_PAIRS
        }
        self.forward_event_count = 0
        self.waiter_answered = {waiter: threading.Event() for waiter in candidate._WAITER_OPERATIONS}
        self.waiter_observed = {waiter: threading.Event() for waiter in candidate._WAITER_OPERATIONS}
        self.waiter_reply_counts = {waiter: 0 for waiter in candidate._WAITER_OPERATIONS}
        self.prefix_seen = threading.Event()
        self.premature_answer_sent = threading.Event()
        self.event_closed = False
        self.threads = [
            threading.Thread(target=self._serve, args=("A",), daemon=True),
            threading.Thread(target=self._serve, args=("B",), daemon=True),
        ]
        for thread in self.threads:
            thread.start()

    def _event_groups(self) -> dict[str, list[object]]:
        records = test_events.build_trace()
        groups: dict[str, list[object]] = {item.operation: [] for item in events.EXPECTED_DISPATCHES}
        release_for_waiter = {
            waiter: release for waiter, release in candidate._WAIT_OPERATION_PAIRS
        }
        active_release: str | None = None
        for record in records:
            if record.kind in (events.Kind.QUERY_DISPATCH, events.Kind.TXN_BEGIN):
                trigger = _operation_from_identity(record.actor_peer, record.actor_query_ordinal)
            elif record.kind == events.Kind.BLOCKED:
                trigger = _operation_from_identity(record.actor_peer, record.actor_query_ordinal)
            elif record.kind in (events.Kind.TXN_TERMINAL, events.Kind.WAKE_PENDING_RECHECK):
                trigger = _operation_from_identity(record.actor_peer, record.actor_query_ordinal)
                active_release = trigger
            elif record.kind in (events.Kind.RECHECK_RESULT, events.Kind.REPLY_READY):
                waiter = _operation_from_identity(record.actor_peer, record.actor_query_ordinal)
                trigger = release_for_waiter[waiter]
            elif record.kind == events.Kind.RUN_END:
                trigger = events.EXPECTED_DISPATCHES[-1].operation
            else:
                raise AssertionError(f"unexpected synthetic event kind {record.kind}")
            if trigger not in groups:
                raise AssertionError(f"event trigger {trigger!r} is not a Query operation")
            groups[trigger].append(record)
        return groups

    @staticmethod
    def _read_exact(sock: socket.socket, count: int) -> bytes:
        output = bytearray()
        while len(output) < count:
            part = sock.recv(count - len(output))
            if not part:
                raise EOFError(f"fake client closed after {len(output)} of {count} bytes")
            output.extend(part)
        return bytes(output)

    def _read_startup(self, peer: str) -> None:
        sock = self.sessions[peer]
        prefix = self._read_exact(sock, 4)
        (length,) = struct.unpack("!I", prefix)
        if length < 8 or length > candidate.MAX_QUERY_RESPONSE_BYTES:
            raise AssertionError(f"invalid fake startup length {length}")
        packet = prefix + self._read_exact(sock, length - 4)
        if packet != candidate._SOCKET_HELPERS.startup():
            raise AssertionError(f"candidate {peer} startup packet drifted: {packet.hex()}")
        raw = b"".join(
            kind + struct.pack("!I", len(body) + 4) + body
            for kind, body in candidate._SOCKET_HELPERS.startup_response()
        )
        if self.bad_startup:
            raw = raw.replace(b"18.6", b"18.5")
            self.bad_startup = False
        sock.sendall(raw)

    def _read_query(self, peer: str) -> tuple[str, bytes] | None:
        sock = self.sessions[peer]
        kind = self._read_exact(sock, 1)
        length_bytes = self._read_exact(sock, 4)
        (length,) = struct.unpack("!I", length_bytes)
        if length < 4 or length > candidate.MAX_BACKEND_FRAME_BYTES:
            raise AssertionError(f"invalid frontend length {length}")
        payload = self._read_exact(sock, length - 4)
        if kind == b"X":
            if length != 4 or payload:
                raise AssertionError("malformed Terminate packet")
            return None
        if kind != b"Q" or not payload.endswith(b"\0") or b"\0" in payload[:-1]:
            raise AssertionError(f"unexpected frontend packet {kind!r}:{payload!r}")
        sql = payload[:-1].decode("utf-8")
        self.query_counts[peer] += 1
        dispatch = self.by_identity[(events.Peer[peer], self.query_counts[peer])]
        if dispatch.peer.name != peer:
            raise AssertionError(f"physical peer drift for {dispatch.operation}")
        expected_sql = self._expected_sql(dispatch.operation)
        if sql != expected_sql:
            raise AssertionError(f"{dispatch.operation}: SQL differs: {sql!r} != {expected_sql!r}")
        with self.condition:
            deadline = time.monotonic() + 3.0
            while dispatch.global_ordinal != self.next_global_dispatch:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"fake owner received out-of-order {dispatch.operation}")
                self.condition.wait(remaining)
            self.next_global_dispatch += 1
            self.received_operations.append(dispatch.operation)
            self.condition.notify_all()
        return dispatch.operation, sql

    def _capture_bytes(self, operation: str) -> bytes:
        if operation.startswith("reset_"):
            number = int(operation.split("_", 1)[1].split(".", 1)[0])
            row_id = 1 if operation.endswith("row1") else 2
            capture = self.reference_resets[(number, row_id)].capture
        else:
            capture = self.reference_operations[operation].capture
        return b"".join(bytes.fromhex(frame) for frame in capture["raw_backend_frames"])

    def _expected_sql(self, operation: str) -> str:
        if operation.startswith("reset_"):
            number = int(operation.split("_", 1)[1].split(".", 1)[0])
            row_id = 1 if operation.endswith("row1") else 2
            return self.reference_resets[(number, row_id)].sql
        return self.reference_operations[operation].sql

    def _write_events(self, operation: str, *, records: list[object] | None = None) -> None:
        selected = self.event_groups[operation] if records is None else records
        if not selected:
            raise AssertionError(f"no event records for {operation}")
        payload = b"".join(events.encode_event(record) for record in selected)
        has_blocked = any(record.kind == events.Kind.BLOCKED for record in selected)
        if (
            has_blocked
            and operation == self.event_prefix_operation
            and self.event_prefix_mode == "coalesced_blocked"
        ):
            release = next(
                release for waiter, release in candidate._WAIT_OPERATION_PAIRS if waiter == operation
            )
            payload += events.encode_event(self.event_groups[release][0])[:1]
        with self.event_lock:
            if operation == self.fragment_event_operation:
                self.events_server.sendall(payload[:1])
                if not self.fragment_event_observed.wait(3.0):
                    raise TimeoutError(f"controller did not observe fragmented event for {operation}")
                self.events_server.sendall(payload[1:])
                self.fragment_event_operation = None
            else:
                self.events_server.sendall(payload)
            self.forward_event_count += len(selected)
            if (
                has_blocked
                and operation == self.event_prefix_operation
                and self.event_prefix_mode == "late_partial"
            ):
                if not self.blocked_event_observed[operation].wait(3.0):
                    raise TimeoutError(f"controller did not observe BLOCKED for {operation}")
                release = next(
                    release for waiter, release in candidate._WAIT_OPERATION_PAIRS if waiter == operation
                )
                self.events_server.sendall(events.encode_event(self.event_groups[release][0])[:1])
                self.premature_event_prefix_sent.set()
            if any(record.kind == events.Kind.RUN_END for record in selected):
                self.event_closed = True
                self.events_server.close()

    def _waiter_for_release(self, operation: str) -> str:
        return candidate._RELEASE_TO_WAITER[operation]

    def _read_release_grant(self, operation: str) -> None:
        grant = self._read_exact(self.events_server, 1)
        if grant != candidate._RELEASE_GRANT:
            raise AssertionError(f"{operation}: expected one reverse R grant, got {grant!r}")
        self.release_grants.append(operation)

    def _send_waiter_response(self, operation: str) -> None:
        if operation not in self.waiter_reply_counts:
            raise AssertionError(f"{operation}: not a fixed waiter response")
        self.waiter_reply_counts[operation] += 1
        self.b_server.sendall(self._capture_bytes(operation))

    def _send_release_response(self, operation: str, *, max_bytes: int | None = None) -> None:
        if operation not in self.release_reply_counts:
            raise AssertionError(f"{operation}: not a fixed A release response")
        if self.release_reply_counts[operation]:
            raise AssertionError(f"{operation}: duplicate A release response")
        self.release_reply_counts[operation] += 1
        response = self._capture_bytes(operation)
        self.a_server.sendall(response if max_bytes is None else response[:max_bytes])

    def _serve_release(self, operation: str) -> None:
        waiter = self._waiter_for_release(operation)
        group = self.event_groups[operation]
        sent_dispatch_before_grant = False
        if self.premature_release_dispatch:
            self._write_events(operation, records=group[:1])
            self.premature_release_event_sent.set()
            sent_dispatch_before_grant = True
            self.premature_release_dispatch = False
        self._read_release_grant(operation)
        if self.response_order == "waiter_before_ready":
            if not sent_dispatch_before_grant:
                self._write_events(operation, records=group[:1])
            if self.waiter_reply_counts[waiter] == 0:
                self._send_waiter_response(waiter)
            if self.await_waiter_observation and not self.waiter_observed[waiter].wait(2.0):
                raise TimeoutError(f"controller did not capture {waiter} before the event chain")
            self._write_events(operation, records=group[1:])
            if self.release_reply_counts[operation] == 0:
                self._send_release_response(operation)
        else:
            self._write_events(
                operation,
                records=group[1:] if sent_dispatch_before_grant else None,
            )
            if self.release_reply_counts[operation] == 0:
                self._send_release_response(operation)
            if self.waiter_reply_counts[waiter] == 0:
                self._send_waiter_response(waiter)
        self.waiter_answered[waiter].set()

    def _serve(self, peer: str) -> None:
        try:
            self._read_startup(peer)
            while True:
                result = self._read_query(peer)
                if result is None:
                    self.terminate_count += 1
                    break
                operation, _sql = result
                self._serve_query(peer, operation)
            if self.terminate_count == 2:
                for sock in (self.a_server, self.b_server):
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    sock.close()
        except (OSError, EOFError, TimeoutError, AssertionError, KeyError) as error:
            with self.condition:
                self.errors.append(error)
                self.condition.notify_all()

    def _serve_query(self, peer: str, operation: str) -> None:
        if operation in candidate._WAITER_OPERATIONS:
            self._write_events(operation)
            if self.premature_waiter == "blocked":
                self._send_waiter_response(operation)
                self.premature_answer_sent.set()
            if not self.waiter_answered[operation].wait(3.0):
                raise TimeoutError(f"waiter {operation} was never released")
            return
        if operation in candidate._RELEASE_TO_WAITER:
            self._serve_release(operation)
            return
        self._write_events(operation)
        response = self._capture_bytes(operation)
        if self.unsolicited_after_query and operation == "disjoint.a_begin":
            response += b"Z\0\0\0\5I"
            self.unsolicited_after_query = False
        self.sessions[peer].sendall(response)
        if operation == events.EXPECTED_DISPATCHES[-1].operation:
            # RUN_END has already been sent with the final Query dispatch.
            pass

    def close(self) -> None:
        for answered in self.waiter_answered.values():
            answered.set()
        for sock in self.client_sockets + self.server_sockets:
            try:
                sock.close()
            except OSError:
                pass
        for thread in self.threads:
            thread.join(timeout=1.0)


class _OneByteReleaseDriver(candidate.CandidateDriver):
    def __init__(self, *args: object, owner: FakeCandidateOwner, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner
        self.release_write_calls = 0

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        context = self._pending.get("A")
        if (
            sock is self.sockets["A"]
            and context is not None
            and context.operation in candidate._RELEASE_TO_WAITER
        ):
            self.release_write_calls += 1
            sent = sock.send(data[:1])
            if self.owner.premature_waiter == "release_prefix" and self.release_write_calls == 1:
                waiter = candidate._RELEASE_TO_WAITER[context.operation]
                self.owner.prefix_seen.set()
                self.owner._send_waiter_response(waiter)
                self.owner.premature_answer_sent.set()
            return sent
        return super()._send_once(sock, data)

    def _complete_response(self, completed: candidate._CompletedResponse) -> None:
        super()._complete_response(completed)
        if completed.context.operation in candidate._WAITER_OPERATIONS:
            self.owner.waiter_observed[completed.context.operation].set()


class _FinalReleaseWriteInjectionDriver(candidate.CandidateDriver):
    """Inject one premature waiter response from inside A's final Query write."""

    def __init__(self, *args: object, owner: FakeCandidateOwner, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner
        self.release_packet_lengths: dict[str, int] = {}
        self.release_bytes_written: dict[str, int] = {}
        self.injected_waiters: list[str] = []

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        context = self._pending.get("A")
        if (
            sock is not self.sockets["A"]
            or context is None
            or context.operation not in candidate._RELEASE_TO_WAITER
        ):
            return super()._send_once(sock, data)
        operation = context.operation
        if operation not in self.release_packet_lengths:
            self.release_packet_lengths[operation] = len(data)
            self.release_bytes_written[operation] = 0
        sent = sock.send(data)
        self.release_bytes_written[operation] += sent
        if (
            self.release_bytes_written[operation] == self.release_packet_lengths[operation]
            and operation not in self.injected_waiters
        ):
            waiter = candidate._RELEASE_TO_WAITER[operation]
            self.owner._send_waiter_response(waiter)
            self.injected_waiters.append(operation)
        return sent


class _PreSendReleaseResponseInjectionDriver(candidate.CandidateDriver):
    """Queue an A release response immediately before writing its Query packet."""

    def __init__(
        self,
        *args: object,
        owner: FakeCandidateOwner,
        inject_operation: str,
        partial_response: bool = False,
        **kwargs: object,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner
        self.inject_operation = inject_operation
        self.partial_response = partial_response
        self.injected_operations: list[str] = []

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        context = self._pending.get("A")
        if (
            sock is self.sockets["A"]
            and context is not None
            and context.operation == self.inject_operation
            and not self.injected_operations
        ):
            self.owner._send_release_response(
                context.operation,
                max_bytes=1 if self.partial_response else None,
            )
            self.injected_operations.append(context.operation)
        return super()._send_once(sock, data)


class _EventInputDriver(candidate.CandidateDriver):
    """Acknowledge deterministic event fragments from the socketpair owner."""

    def __init__(self, *args: object, owner: FakeCandidateOwner, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner

    def _read_events(self) -> None:
        first_new_record = len(self.event_records)
        super()._read_events()
        if self._received_bytes["events"] > self._event_frame_bytes_consumed:
            self.owner.fragment_event_observed.set()
        blocked_operations = [
            _operation_from_identity(record.actor_peer, record.actor_query_ordinal)
            for record in self.event_records[first_new_record:]
            if record.kind == events.Kind.BLOCKED
        ]
        for operation in blocked_operations:
            if operation in self.owner.blocked_event_observed:
                self.owner.blocked_event_observed[operation].set()
            if (
                operation == self.owner.event_prefix_operation
                and self.owner.event_prefix_mode == "late_partial"
                and not self.owner.premature_event_prefix_sent.wait(3.0)
            ):
                self._fail(f"fake owner did not send the late partial prefix for {operation}")

    def _complete_response(self, completed: candidate._CompletedResponse) -> None:
        super()._complete_response(completed)
        if completed.context.operation in candidate._WAITER_OPERATIONS:
            self.owner.waiter_observed[completed.context.operation].set()


class _GrantWriteBoundaryInjectionDriver(candidate.CandidateDriver):
    """Inject premature input after poll readiness, before the raw R write."""

    def __init__(
        self,
        *args: object,
        owner: FakeCandidateOwner,
        inject_operation: str,
        inject_source: str,
        **kwargs: object,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner
        self.inject_operation = inject_operation
        self.inject_source = inject_source
        self.target_grant_attempts = 0
        self.injected_operations: list[str] = []

    def _inject_premature_input(self, operation: str) -> None:
        if self.inject_source == "A":
            self.owner._send_release_response(operation)
        elif self.inject_source == "B":
            self.owner._send_waiter_response(candidate._RELEASE_TO_WAITER[operation])
        elif self.inject_source == "event_prefix":
            self.owner.events_server.sendall(
                events.encode_event(self.owner.event_groups[operation][0])[:1]
            )
            self.owner.premature_event_prefix_sent.set()
        else:
            raise AssertionError(f"unknown grant-boundary injection source {self.inject_source!r}")
        self.injected_operations.append(operation)

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        operation = self._pending_release_grant
        if (
            sock is self.event_stream
            and data == candidate._RELEASE_GRANT
            and operation == self.inject_operation
        ):
            self.target_grant_attempts += 1
            if self.target_grant_attempts == 1:
                raise BlockingIOError
            if self.target_grant_attempts == 2:
                self._inject_premature_input(operation)
        return super()._send_once(sock, data)


class _FinalReleaseDispatchInjectionDriver(candidate.CandidateDriver):
    """Hold A's final write return until an early release dispatch is queued."""

    def __init__(self, *args: object, owner: FakeCandidateOwner, **kwargs: object) -> None:
        super().__init__(*args, **kwargs)
        self.owner = owner
        self.packet_length: int | None = None
        self.bytes_written = 0
        self.injected_operations: list[str] = []

    def _send_once(self, sock: socket.socket, data: bytes) -> int:
        context = self._pending.get("A")
        if (
            sock is not self.sockets["A"]
            or context is None
            or context.operation not in candidate._RELEASE_TO_WAITER
        ):
            return super()._send_once(sock, data)
        if self.packet_length is None:
            self.packet_length = len(data)
        sent = sock.send(data)
        self.bytes_written += sent
        if self.bytes_written == self.packet_length and not self.injected_operations:
            if not self.owner.premature_release_event_sent.wait(2.0):
                raise TimeoutError("fake owner did not queue its early release dispatch")
            self.injected_operations.append(context.operation)
        return sent


class CandidateDriverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.reference = _reference_trace()

    def _run_owner(self, owner: FakeCandidateOwner, *, partial_release: bool = False) -> object:
        try:
            if partial_release:
                driver = _OneByteReleaseDriver(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    owner=owner,
                    query_timeout=3.0,
                    run_timeout=20.0,
                    shutdown_timeout=3.0,
                )
                result = driver.run()
                self.assertGreater(driver.release_write_calls, 1)
            else:
                result = candidate.run_candidate(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    query_timeout=3.0,
                    run_timeout=20.0,
                    shutdown_timeout=3.0,
                )
            for thread in owner.threads:
                thread.join(timeout=2.0)
                self.assertFalse(thread.is_alive(), "fake candidate owner thread did not finish")
            self.assertEqual(owner.errors, [])
            return result
        finally:
            owner.close()

    def _run_event_input_owner(self, owner: FakeCandidateOwner) -> tuple[object, _EventInputDriver]:
        driver = _EventInputDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            owner.reference,
            owner=owner,
            query_timeout=3.0,
            run_timeout=20.0,
            shutdown_timeout=3.0,
        )
        try:
            result = driver.run()
            for thread in owner.threads:
                thread.join(timeout=2.0)
                self.assertFalse(thread.is_alive(), "fake candidate owner thread did not finish")
            self.assertEqual(owner.errors, [])
            return result, driver
        finally:
            owner.close()

    def test_complete_59_query_run_validates_82_events_and_compares_47_operations(self) -> None:
        for order in ("waiter_before_ready", "release_first"):
            with self.subTest(order=order):
                owner = FakeCandidateOwner(
                    self.reference,
                    response_order=order,
                    await_waiter_observation=(order == "waiter_before_ready"),
                )
                result = self._run_owner(owner, partial_release=(order == "waiter_before_ready"))
                self.assertEqual(result.comparison.operation_count, 47)
                self.assertEqual(result.comparison.schedule_count, 5)
                self.assertEqual(len(result.workload), 47)
                self.assertEqual(len(result.resets), 12)
                self.assertEqual(len(result.events), 82)
                self.assertEqual(len(owner.received_operations), 59)
                self.assertEqual(owner.terminate_count, 2)
                self.assertEqual(owner.release_grants, [release for _waiter, release in candidate._WAIT_OPERATION_PAIRS])
                self.assertEqual(owner.waiter_reply_counts, {waiter: 1 for waiter in candidate._WAITER_OPERATIONS})
                self.assertEqual(owner.forward_event_count, 82)
                self.assertEqual(result.sent_bytes["events"], 2)
                by_name = {item.operation: item for item in result.workload}
                waiter = by_name["rc_commit_recheck.b_recheck"]
                release = by_name["rc_commit_recheck.a_commit"]
                if order == "waiter_before_ready":
                    self.assertLess(waiter.completion_sequence, release.completion_sequence)
                else:
                    self.assertLess(release.completion_sequence, waiter.completion_sequence)
                release_timeline = [
                    item for item in result.timeline if item.operation == "rc_commit_recheck.a_commit"
                ]
                grant_index = next(
                    index for index, item in enumerate(release_timeline)
                    if item.kind == "release_grant_sent"
                )
                dispatch_index = next(
                    index for index, item in enumerate(release_timeline)
                    if item.kind == "owner_event" and item.details["kind"] == "QUERY_DISPATCH"
                )
                self.assertLess(grant_index, dispatch_index)

    def test_b_bytes_preloaded_before_release_fail_even_when_a_is_writable(self) -> None:
        owner = FakeCandidateOwner(self.reference)
        driver = candidate.CandidateDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            self.reference,
            query_timeout=1.0,
            run_timeout=5.0,
        )
        context = candidate._QueryContext(
            "rc_commit_recheck.b_recheck", "B", "UPDATE items SET value = 20", "workload", role="B", sent=True
        )
        driver._frames["B"].begin(context)
        driver._pending["B"] = context
        owner.b_server.sendall(b"C\0\0\0\x0dUPDATE 0\0Z\0\0\0\x05T")
        write_was_used = False

        def same_batch(readers: list[socket.socket], writers: list[socket.socket], _errors: list[socket.socket], _timeout: float):
            nonlocal write_was_used
            if owner.b_client in readers and owner.a_client in writers:
                return [owner.b_client], [owner.a_client], []
            if writers and owner.a_client in writers:
                write_was_used = True
            return [], writers, []

        driver.select_fn = same_batch
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "early or invalid waiter bytes"):
                driver._poll(time.monotonic() + 1.0, "same readiness batch", writable=owner.a_client)
            self.assertFalse(write_was_used)
        finally:
            driver._restore_sockets()
            owner.close()

    def test_waiter_bytes_after_partial_release_write_are_rejected_before_suffix(self) -> None:
        owner = FakeCandidateOwner(self.reference, premature_waiter="release_prefix")
        driver = _OneByteReleaseDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            owner.reference,
            owner=owner,
            query_timeout=2.0,
            run_timeout=10.0,
            shutdown_timeout=2.0,
        )
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "early or invalid waiter bytes"):
                driver.run()
            self.assertEqual(driver._accepted_waiters, set())
            self.assertEqual(driver.release_write_calls, 1)
            self.assertEqual(driver._sent_bytes["events"], 0)
            self.assertEqual(owner.waiter_reply_counts["rc_commit_recheck.b_recheck"], 1)
            self.assertNotIn("rc_commit_recheck.b_commit", owner.received_operations)
        finally:
            owner.close()

    def test_premature_waiter_response_inside_final_release_write_fails_without_grant_or_duplicate(self) -> None:
        owner = FakeCandidateOwner(self.reference)
        driver = _FinalReleaseWriteInjectionDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            owner.reference,
            owner=owner,
            query_timeout=2.0,
            run_timeout=10.0,
            shutdown_timeout=2.0,
        )
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "early or invalid waiter bytes"):
                driver.run()
            self.assertEqual(driver.injected_waiters, ["rc_commit_recheck.a_commit"])
            self.assertEqual(driver._granted_waiters, set())
            self.assertEqual(driver._sent_bytes["events"], 0)
            self.assertNotIn("release_grant_sent", [item.kind for item in driver.timeline])
            self.assertEqual(owner.waiter_reply_counts["rc_commit_recheck.b_recheck"], 1)
            self.assertNotIn("rc_commit_recheck.b_commit", owner.received_operations)
        finally:
            owner.close()

    def test_a_release_response_before_its_grant_is_rejected_on_each_chain(self) -> None:
        for index, (_waiter, release) in enumerate(candidate._WAIT_OPERATION_PAIRS):
            with self.subTest(release=release):
                owner = FakeCandidateOwner(self.reference)
                driver = _PreSendReleaseResponseInjectionDriver(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    owner=owner,
                    inject_operation=release,
                    partial_response=(index == 1),
                    query_timeout=3.0,
                    run_timeout=20.0,
                    shutdown_timeout=3.0,
                )
                try:
                    with self.assertRaisesRegex(
                        candidate.CandidateError,
                        "early or invalid release response bytes before grant",
                    ):
                        driver.run()
                    self.assertEqual(driver.injected_operations, [release])
                    self.assertEqual(owner.release_reply_counts[release], 1)
                    self.assertEqual(
                        owner.release_grants,
                        [item[1] for item in candidate._WAIT_OPERATION_PAIRS[:index]],
                    )
                    self.assertNotIn(
                        "release_grant_sent",
                        [item.kind for item in driver.timeline if item.operation == release],
                    )
                    self.assertNotIn(
                        candidate._RELEASE_TO_WAITER[release], driver._granted_waiters
                    )
                    release_spec = next(
                        spec for spec in events.EXPECTED_DISPATCHES if spec.operation == release
                    )
                    next_operation = events.EXPECTED_DISPATCHES[release_spec.global_ordinal].operation
                    self.assertNotIn(next_operation, owner.received_operations)
                finally:
                    owner.close()

    def test_grant_write_boundary_rechecks_all_streams_after_poll_on_both_chains(self) -> None:
        expected_errors = {
            "A": "early or invalid release response bytes before grant",
            "B": "early or invalid waiter bytes",
            "event_prefix": "unconsumed bytes",
        }
        for index, (waiter, release) in enumerate(candidate._WAIT_OPERATION_PAIRS):
            for source, expected_error in expected_errors.items():
                with self.subTest(release=release, source=source):
                    owner = FakeCandidateOwner(self.reference)
                    driver = _GrantWriteBoundaryInjectionDriver(
                        owner.a_client,
                        owner.b_client,
                        owner.events_client,
                        owner.reference,
                        owner=owner,
                        inject_operation=release,
                        inject_source=source,
                        query_timeout=3.0,
                        run_timeout=20.0,
                        shutdown_timeout=3.0,
                    )
                    try:
                        with self.assertRaisesRegex(candidate.CandidateError, expected_error):
                            driver.run()
                        self.assertEqual(driver.target_grant_attempts, 2)
                        self.assertEqual(driver.injected_operations, [release])
                        self.assertEqual(
                            owner.release_grants,
                            [item[1] for item in candidate._WAIT_OPERATION_PAIRS[:index]],
                        )
                        self.assertEqual(driver._sent_bytes["events"], index)
                        self.assertNotIn(
                            "release_grant_sent",
                            [item.kind for item in driver.timeline if item.operation == release],
                        )
                        if source == "A":
                            self.assertEqual(owner.release_reply_counts[release], 1)
                        else:
                            self.assertEqual(owner.release_reply_counts[release], 0)
                        if source == "B":
                            self.assertEqual(owner.waiter_reply_counts[waiter], 1)
                        if source == "event_prefix":
                            self.assertTrue(owner.premature_event_prefix_sent.is_set())
                        release_spec = next(
                            spec for spec in events.EXPECTED_DISPATCHES if spec.operation == release
                        )
                        next_operation = events.EXPECTED_DISPATCHES[release_spec.global_ordinal].operation
                        self.assertNotIn(next_operation, owner.received_operations)
                    finally:
                        owner.close()

    def test_partial_event_prefix_coalesced_with_blocked_fails_before_grant(self) -> None:
        for index, (waiter, release) in enumerate(candidate._WAIT_OPERATION_PAIRS):
            with self.subTest(waiter=waiter):
                owner = FakeCandidateOwner(
                    self.reference,
                    event_prefix_mode="coalesced_blocked",
                    event_prefix_operation=waiter,
                )
                driver = _EventInputDriver(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    owner=owner,
                    query_timeout=3.0,
                    run_timeout=20.0,
                    shutdown_timeout=3.0,
                )
                try:
                    with self.assertRaisesRegex(candidate.CandidateError, "unconsumed bytes"):
                        driver.run()
                    self.assertEqual(driver._sent_bytes["events"], index)
                    self.assertEqual(
                        owner.release_grants,
                        [item[1] for item in candidate._WAIT_OPERATION_PAIRS[:index]],
                    )
                    release_spec = next(
                        spec for spec in events.EXPECTED_DISPATCHES if spec.operation == release
                    )
                    next_operation = events.EXPECTED_DISPATCHES[release_spec.global_ordinal].operation
                    self.assertNotIn(next_operation, owner.received_operations)
                finally:
                    owner.close()

    def test_partial_event_prefix_after_blocked_fails_before_grant(self) -> None:
        for index, (waiter, release) in enumerate(candidate._WAIT_OPERATION_PAIRS):
            with self.subTest(waiter=waiter):
                owner = FakeCandidateOwner(
                    self.reference,
                    event_prefix_mode="late_partial",
                    event_prefix_operation=waiter,
                )
                driver = _EventInputDriver(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    owner=owner,
                    query_timeout=3.0,
                    run_timeout=20.0,
                    shutdown_timeout=3.0,
                )
                try:
                    with self.assertRaisesRegex(candidate.CandidateError, "unconsumed bytes"):
                        driver.run()
                    self.assertTrue(owner.premature_event_prefix_sent.is_set())
                    self.assertEqual(driver._sent_bytes["events"], index)
                    self.assertEqual(
                        owner.release_grants,
                        [item[1] for item in candidate._WAIT_OPERATION_PAIRS[:index]],
                    )
                    release_spec = next(
                        spec for spec in events.EXPECTED_DISPATCHES if spec.operation == release
                    )
                    next_operation = events.EXPECTED_DISPATCHES[release_spec.global_ordinal].operation
                    self.assertNotIn(next_operation, owner.received_operations)
                finally:
                    owner.close()

    def test_valid_event_fragmentation_before_blocked_and_after_grant(self) -> None:
        cases = (
            ("disjoint.a_begin", "waiter_before_ready"),
            (candidate._WAIT_OPERATION_PAIRS[0][1], "release_first"),
        )
        for operation, response_order in cases:
            with self.subTest(operation=operation):
                owner = FakeCandidateOwner(
                    self.reference,
                    response_order=response_order,
                    fragment_event_operation=operation,
                )
                result, _driver = self._run_event_input_owner(owner)
                self.assertTrue(owner.fragment_event_observed.is_set())
                self.assertEqual(result.comparison.operation_count, 47)
                self.assertEqual(len(result.events), 82)
                self.assertEqual(owner.forward_event_count, 82)

    def test_release_dispatch_before_reverse_grant_fails(self) -> None:
        owner = FakeCandidateOwner(self.reference, premature_release_dispatch=True)
        driver = _FinalReleaseDispatchInjectionDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            owner.reference,
            owner=owner,
            query_timeout=2.0,
            run_timeout=10.0,
            shutdown_timeout=2.0,
        )
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "before .*reverse release grant"):
                driver.run()
            self.assertEqual(driver.injected_operations, ["rc_commit_recheck.a_commit"])
            self.assertEqual(driver._granted_waiters, set())
            self.assertEqual(driver._sent_bytes["events"], 0)
            self.assertEqual(
                owner.forward_event_count,
                owner.event_groups["rc_commit_recheck.a_commit"][0].sequence,
            )
            self.assertEqual(owner.release_grants, [])
            self.assertNotIn("rc_commit_recheck.b_commit", owner.received_operations)
        finally:
            owner.close()

    def test_waiter_capture_raw_bytes_are_checked_before_b_commit(self) -> None:
        owner = FakeCandidateOwner(self.reference, response_order="waiter_before_ready")
        original_capture_bytes = owner._capture_bytes

        def wrong_waiter(operation: str) -> bytes:
            raw = original_capture_bytes(operation)
            if operation == "rc_commit_recheck.b_recheck":
                return raw.replace(b"UPDATE 0", b"UPDATE 1")
            return raw

        owner._capture_bytes = wrong_waiter  # type: ignore[method-assign]
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "raw backend frames differ"):
                candidate.run_candidate(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    query_timeout=2.0,
                    run_timeout=10.0,
                )
            self.assertNotIn("rc_commit_recheck.b_commit", owner.received_operations)
        finally:
            owner.close()

    def test_reset_response_is_checked_against_reference_raw_frames(self) -> None:
        owner = FakeCandidateOwner(self.reference)
        original_capture_bytes = owner._capture_bytes

        def wrong_reset(operation: str) -> bytes:
            raw = original_capture_bytes(operation)
            if operation == "reset_1.row1":
                return raw.replace(b"UPDATE 1", b"UPDATE 0")
            return raw

        owner._capture_bytes = wrong_reset  # type: ignore[method-assign]
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "raw backend frames differ"):
                candidate.run_candidate(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    query_timeout=2.0,
                    run_timeout=10.0,
                )
            self.assertNotIn("disjoint.a_begin", owner.received_operations)
        finally:
            owner.close()

    def test_exact_synthetic_startup_rejects_mismatched_parameter_status(self) -> None:
        owner = FakeCandidateOwner(self.reference, bad_startup=True)
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "startup frames differ"):
                candidate.run_candidate(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    startup_timeout=1.0,
                    run_timeout=5.0,
                )
        finally:
            owner.close()

    def test_invalid_later_socket_does_not_change_earlier_socket_modes(self) -> None:
        owner = FakeCandidateOwner(self.reference)
        invalid_event_stream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sockets = (owner.a_client, owner.b_client, invalid_event_stream)
        original_timeouts = tuple(sock.gettimeout() for sock in sockets)
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "AF_UNIX SOCK_STREAM"):
                candidate.CandidateDriver(
                    owner.a_client,
                    owner.b_client,
                    invalid_event_stream,
                    self.reference,
                )
            self.assertEqual(tuple(sock.gettimeout() for sock in sockets), original_timeouts)
        finally:
            invalid_event_stream.close()
            owner.close()

    def test_unsolicited_backend_bytes_fail_closed(self) -> None:
        owner = FakeCandidateOwner(self.reference, unsolicited_after_query=True)
        try:
            with self.assertRaisesRegex(
                candidate.CandidateError,
                "bytes followed ReadyForQuery|malformed backend response",
            ):
                candidate.run_candidate(
                    owner.a_client,
                    owner.b_client,
                    owner.events_client,
                    owner.reference,
                    query_timeout=1.0,
                    run_timeout=5.0,
                )
        finally:
            owner.close()

    def test_absolute_startup_deadline_is_not_extended_by_partial_event_activity(self) -> None:
        owner = FakeCandidateOwner(self.reference)
        # Stop the ordinary owner before it can answer Startup, then provide a
        # single incomplete event prefix. Repeated poll activity cannot renew
        # the absolute startup deadline.
        owner.a_server.close()
        owner.b_server.close()
        owner.events_server.sendall(b"\0")

        class Clock:
            now = 100.0

            def monotonic(self) -> float:
                return self.now

        clock = Clock()

        def advancing_select(
            readers: list[socket.socket],
            writers: list[socket.socket],
            _errors: list[socket.socket],
            timeout: float,
        ):
            if owner.events_client in readers:
                ready, _, _ = select.select([owner.events_client], [], [], 0)
                if ready:
                    return ready, [], []
            clock.now += timeout
            return [], [], []

        driver = candidate.CandidateDriver(
            owner.a_client,
            owner.b_client,
            owner.events_client,
            self.reference,
            startup_timeout=0.25,
            run_timeout=2.0,
            clock=clock.monotonic,
            select_fn=advancing_select,
        )
        try:
            with self.assertRaisesRegex(candidate.CandidateError, "deadline expired"):
                driver.run()
        finally:
            driver._restore_sockets()
            owner.close()


if __name__ == "__main__":
    unittest.main()
