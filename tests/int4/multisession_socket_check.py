"""Private two-socket Shared rollback smoke controller.

The probe owns SQL semantics. This controller gates the holder release on the
actual BLOCKED sideband record, then compares the resumed SQL responses and the
final row. Sideband bytes are decoded only by the merged v1 EventDecoder.
"""

from __future__ import annotations

from collections import deque
import importlib.machinery
import importlib.util
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import time
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
EVENTS_DIR = ROOT / "tests" / "live_multisession"
ORACLE_CHECK = ROOT / "tests" / "oracle" / "check"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(EVENTS_DIR))
sys.path.insert(0, str(ORACLE_CHECK.parent))

from events import (  # noqa: E402
    Event,
    EventDecoder,
    EventError,
    Kind,
    Peer,
    ReadyStatus,
    RecheckResult,
    TerminalOutcome,
    encode_event,
)
from multiplex_check import (  # noqa: E402
    TERMINATE,
    query_packet,
    receive_exact,
    startup_packet,
    startup_reply,
)


PROCESS_LIMIT_SECONDS = 8.0
FIXTURE_BOOK_ID = 45_325
FIXTURE_RELATION_OID = 16_400
FIXTURE_ROW_ID = 1
MAX_BACKEND_FRAME_LENGTH = 1_000_000
PREGRANT_OBSERVATION_SECONDS = 0.2
PREGRANT_POLL_SECONDS = 0.05


def load_oracle() -> Any:
    loader = importlib.machinery.SourceFileLoader(
        "bloodpg_multisession_socket_oracle",
        str(ORACLE_CHECK),
    )
    spec = importlib.util.spec_from_loader(loader.name, loader)
    if spec is None:
        raise RuntimeError(f"cannot load local wire oracle {ORACLE_CHECK}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[loader.name] = module
    loader.exec_module(module)
    return module


ORACLE = load_oracle()


class BackendReplies:
    """Incremental backend frame collection for one SQL socket."""

    def __init__(self) -> None:
        self.buffer = bytearray()
        self.messages: list[tuple[bytes, bytes, bytes]] = []
        self.responses: deque[dict[str, Any]] = deque()
        self.eof = False

    @property
    def has_data(self) -> bool:
        return bool(self.buffer or self.messages or self.responses)

    def feed(self, data: bytes) -> None:
        if self.eof:
            raise AssertionError("backend bytes arrived after EOF")
        self.buffer.extend(data)
        while len(self.buffer) >= 5:
            kind = bytes(self.buffer[:1])
            declared = struct.unpack_from("!I", self.buffer, 1)[0]
            if declared < 4 or declared > MAX_BACKEND_FRAME_LENGTH:
                raise AssertionError(f"invalid backend frame length {declared}")
            total = declared + 1
            if len(self.buffer) < total:
                return
            raw = bytes(self.buffer[:total])
            del self.buffer[:total]
            message = (kind, raw[5:], raw)
            self.messages.append(message)
            if kind == b"Z":
                try:
                    result = ORACLE.parse_simple_query_response(self.messages)
                except ORACLE.OracleError as error:
                    raise AssertionError(f"malformed backend response: {error}") from error
                self.responses.append(result)
                self.messages = []

    def mark_eof(self, label: str) -> None:
        if self.buffer or self.messages:
            raise AssertionError(f"{label}: EOF truncated a backend response")
        self.eof = True


def require_command(result: dict[str, Any], tag: str, status: str, label: str) -> None:
    if result.get("error") is not None:
        raise AssertionError(f"{label}: unexpected backend error {result['error']!r}")
    if result.get("command") != tag:
        raise AssertionError(f"{label}: command {result.get('command')!r}, expected {tag!r}")
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != status:
        raise AssertionError(
            f"{label}: ReadyForQuery {protocol.get('ready_status')!r}, expected {status!r}"
        )
    if protocol.get("message_kinds") != ["C", "Z"]:
        raise AssertionError(f"{label}: unexpected backend message order {protocol.get('message_kinds')!r}")


def require_final_select(result: dict[str, Any]) -> None:
    if result.get("error") is not None:
        raise AssertionError(f"final SELECT failed: {result['error']!r}")
    if result.get("command") != "SELECT 1" or result.get("rows") != [["10"]]:
        raise AssertionError(
            f"final SELECT did not observe the original value: "
            f"command={result.get('command')!r}, rows={result.get('rows')!r}"
        )
    protocol = result.get("protocol", {})
    if protocol.get("ready_status") != "I":
        raise AssertionError(f"final SELECT ReadyForQuery was {protocol.get('ready_status')!r}")
    if protocol.get("message_kinds") != ["T", "D", "C", "Z"]:
        raise AssertionError(f"final SELECT message order was {protocol.get('message_kinds')!r}")
    fields = [field.get("name") for field in result.get("descriptor", [])]
    if fields != ["value"]:
        raise AssertionError(f"final SELECT fields were {fields!r}")


def require_equality_select(
    result: dict[str, Any],
    column: str,
    expected_rows: list[list[str]],
    label: str,
) -> None:
    if result.get("error") is not None:
        raise AssertionError(f"{label}: unexpected backend error {result['error']!r}")
    expected_command = f"SELECT {len(expected_rows)}"
    if result.get("command") != expected_command:
        raise AssertionError(
            f"{label}: command {result.get('command')!r}, expected {expected_command!r}"
        )
    if result.get("rows") != expected_rows:
        raise AssertionError(
            f"{label}: rows {result.get('rows')!r}, expected {expected_rows!r}"
        )

    protocol = result.get("protocol", {})
    expected_kinds = ["T", *("D" for _ in expected_rows), "C", "Z"]
    if protocol.get("message_kinds") != expected_kinds:
        raise AssertionError(
            f"{label}: message order {protocol.get('message_kinds')!r}, "
            f"expected {expected_kinds!r}"
        )
    if protocol.get("ready_status") != "I":
        raise AssertionError(
            f"{label}: ReadyForQuery {protocol.get('ready_status')!r}, expected 'I'"
        )

    expected_descriptor = [
        {
            "name": column,
            "table_oid": FIXTURE_RELATION_OID,
            "attribute_number": {"id": 1, "value": 2}[column],
            "type_oid": 23,
            "type_size": 4,
            "type_modifier": -1,
            "format_code": 0,
        }
    ]
    if result.get("descriptor") != expected_descriptor:
        raise AssertionError(
            f"{label}: descriptor {result.get('descriptor')!r}, "
            f"expected {expected_descriptor!r}"
        )


def make_event(
    kind: Kind,
    actor: Peer,
    other: Peer,
    value: int,
    sequence: int,
    actor_ordinal: int,
    other_ordinal: int = 0,
    **fields: int,
) -> Event:
    return Event(
        kind,
        actor,
        other,
        value,
        sequence,
        actor_ordinal,
        other_ordinal,
        **fields,
    )


def dispatch_event(peer: Peer, ordinal: int, ticket: int, sequence: int) -> Event:
    return make_event(
        Kind.QUERY_DISPATCH,
        peer,
        Peer.NONE,
        0,
        sequence,
        ordinal,
        actor_transport_ticket=ticket,
    )


def require_event(actual: Event, expected: Event, label: str) -> None:
    if actual != expected:
        raise AssertionError(f"{label}: event differs\nactual={actual!r}\nexpected={expected!r}")


class RunningProbe:
    def __init__(self, executable: Path, case: str | None = None) -> None:
        if case is not None and case != "equality":
            raise ValueError(f"unsupported fixed socket probe case {case!r}")
        self.a_client, a_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.b_client, b_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.event_client, event_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        children = (a_child, b_child, event_child)
        for child in children:
            child.setblocking(False)
        inherited = tuple(child.fileno() for child in children)
        command = [str(executable), *(str(fd) for fd in inherited)]
        if case is not None:
            command.append(case)
        try:
            self.process = subprocess.Popen(
                command,
                pass_fds=inherited,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        finally:
            for child in children:
                child.close()

        self.clients = {Peer.A: self.a_client, Peer.B: self.b_client}
        self.readers = {Peer.A: BackendReplies(), Peer.B: BackendReplies()}
        self.decoder = EventDecoder()
        self.events: deque[Event] = deque()
        self.event_pending_bytes = 0
        self.event_eof = False
        self.blocked_validated = False
        self.release_grants_sent = 0
        self.deadline = time.monotonic() + PROCESS_LIMIT_SECONDS
        for client in (*self.clients.values(), self.event_client):
            client.setblocking(False)

    def _remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("multi-session socket smoke exceeded its absolute deadline")
        return remaining

    def send_all(
        self,
        client: socket.socket,
        payload: bytes,
        label: str,
        *,
        monitor_waiter: bool = False,
    ) -> None:
        sent = 0
        while sent < len(payload):
            remaining = self._remaining()
            if monitor_waiter:
                # Read both SQL peers and the sideband before every release chunk.
                read_watch = [
                    self.clients[Peer.A],
                    self.clients[Peer.B],
                    self.event_client,
                ]
                readable, writable, _ = select.select(read_watch, [client], [], remaining)
                self._drain_readable(readable)
                self._require_pregrant_quiet("before A's release send completed")
                if not readable and client not in writable:
                    raise TimeoutError(f"deadline sending {label}")
            else:
                _, writable, _ = select.select([], [client], [], remaining)
                if not writable:
                    raise TimeoutError(f"deadline sending {label}")
            if client not in writable:
                continue
            try:
                count = client.send(payload[sent:])
            except BlockingIOError:
                continue
            if count <= 0:
                raise AssertionError(f"socket made no progress sending {label}")
            sent += count

    def startup(self) -> None:
        packet = startup_packet()
        expected = startup_reply()
        self.send_all(self.a_client, packet, "A startup")
        self.send_all(self.b_client, packet, "B startup")
        for peer, client in ((Peer.A, self.a_client), (Peer.B, self.b_client)):
            actual = receive_exact(
                client,
                len(expected),
                self.deadline,
                f"{peer.name} startup",
            )
            if actual != expected:
                raise AssertionError(f"{peer.name} startup wire bytes differ")

    def poll_once(self, timeout: float | None = None) -> None:
        remaining = self._remaining()
        wait = remaining if timeout is None else min(max(timeout, 0.0), remaining)
        watched = [
            client
            for peer, client in self.clients.items()
            if not self.readers[peer].eof
        ]
        if not self.event_eof:
            watched.append(self.event_client)
        if not watched:
            return
        readable, _, _ = select.select(watched, [], [], wait)
        self._drain_readable(readable)

    def _drain_readable(self, readable: list[socket.socket]) -> None:
        ready = set(readable)
        # Drain SQL sockets first so a BLOCKED record sharing this poll batch
        # cannot authorize release before any premature waiter bytes are seen.
        for peer in (Peer.A, Peer.B):
            client = self.clients[peer]
            if client not in ready:
                continue
            try:
                chunk = client.recv(4096)
            except BlockingIOError:
                continue
            if not chunk:
                self.readers[peer].mark_eof(peer.name)
            else:
                self.readers[peer].feed(chunk)

        if self.event_client in ready:
            try:
                chunk = self.event_client.recv(4096)
            except BlockingIOError:
                return
            if not chunk:
                try:
                    self.decoder.finish()
                except EventError as error:
                    try:
                        stdout, stderr = self.process.communicate(timeout=1)
                    except subprocess.TimeoutExpired:
                        raise
                    raise AssertionError(
                        f"probe exited {self.process.returncode} before clean event EOF: "
                        f"stdout={stdout!r}, stderr={stderr!r}"
                    ) from error
                self.event_eof = True
            else:
                self.event_pending_bytes += len(chunk)
                decoded = self.decoder.feed(chunk)
                for event in decoded:
                    self.event_pending_bytes -= len(encode_event(event))
                if self.event_pending_bytes < 0:
                    raise AssertionError("event decoder consumed more bytes than the controller received")
                self.events.extend(decoded)

    def _require_waiter_no_data(self, phase: str) -> None:
        reader = self.readers[Peer.B]
        if reader.eof:
            raise AssertionError(f"B reached EOF {phase}")
        if reader.has_data:
            raise AssertionError(f"B produced bytes {phase}")

    def _require_pregrant_quiet(self, phase: str) -> None:
        holder = self.readers[Peer.A]
        if holder.eof:
            raise AssertionError(f"A reached EOF {phase}")
        if holder.has_data:
            raise AssertionError(f"A produced bytes {phase}")
        self._require_waiter_no_data(phase)
        if self.event_eof:
            raise AssertionError(f"sideband reached EOF {phase}")
        if self.event_pending_bytes:
            raise AssertionError(
                f"partial sideband bytes arrived {phase}: {self.event_pending_bytes}"
            )
        if self.events:
            raise AssertionError(f"unexpected sideband records {phase}: {list(self.events)!r}")

    def observe_pregrant_quiet(self, phase: str) -> None:
        observation_deadline = min(
            self.deadline,
            time.monotonic() + PREGRANT_OBSERVATION_SECONDS,
        )
        while True:
            remaining = observation_deadline - time.monotonic()
            if remaining <= 0:
                self._require_pregrant_quiet(phase)
                return
            self.poll_once(timeout=min(remaining, PREGRANT_POLL_SECONDS))
            self._require_pregrant_quiet(phase)

    def release_query(self, sql: str, label: str) -> None:
        if not self.blocked_validated:
            raise AssertionError("holder release requested before validated BLOCKED")
        if self.release_grants_sent:
            raise AssertionError("release grant was already sent for this wait chain")
        self.query(Peer.A, sql, label, monitor_waiter=True)
        self.require_waiter_quiet("before release grant was sent")
        self.observe_pregrant_quiet("during post-query hold before release grant")
        self.send_release_grant()

    def send_release_grant(self) -> None:
        if not self.blocked_validated:
            raise AssertionError("release grant requested before validated BLOCKED")
        if self.release_grants_sent:
            raise AssertionError("release grant was already sent for this wait chain")
        sent = 0
        grant = b"R"
        while sent < len(grant):
            remaining = self._remaining()
            read_watch = [
                self.clients[Peer.A],
                self.clients[Peer.B],
                self.event_client,
            ]
            readable, writable, _ = select.select(read_watch, [self.event_client], [], remaining)
            self._drain_readable(readable)
            self._require_pregrant_quiet("before release grant was sent")
            if not readable and self.event_client not in writable:
                raise TimeoutError("deadline sending release grant")
            if self.event_client not in writable:
                continue
            try:
                count = self.event_client.send(grant[sent:])
            except BlockingIOError:
                continue
            if count <= 0:
                raise AssertionError("event socket made no progress sending release grant")
            sent += count
        self.release_grants_sent += 1

    def require_clean_shutdown(self) -> None:
        if not self.event_eof:
            raise AssertionError("event socket did not reach clean EOF")
        if self.events:
            raise AssertionError(f"unexpected event records after RUN_END: {list(self.events)!r}")
        for peer, reader in self.readers.items():
            if not reader.eof:
                raise AssertionError(f"{peer.name}: SQL socket did not reach clean EOF")
            if reader.has_data:
                raise AssertionError(f"unexpected backend response after {peer.name} Terminate")

    def next_event(self, label: str) -> Event:
        while not self.events:
            if self.event_eof:
                raise AssertionError(f"event EOF before {label}")
            self.poll_once()
        return self.events.popleft()

    def expect_event(self, expected: Event, label: str) -> Event:
        actual = self.next_event(label)
        require_event(actual, expected, label)
        return actual

    def next_response(self, peer: Peer, label: str) -> dict[str, Any]:
        reader = self.readers[peer]
        while not reader.responses:
            if reader.eof:
                raise AssertionError(f"{label}: peer closed before its response")
            self.poll_once()
        return reader.responses.popleft()

    def query(self, peer: Peer, sql: str, label: str, *, monitor_waiter: bool = False) -> None:
        self.send_all(
            self.clients[peer],
            query_packet(sql.encode("utf-8")),
            label,
            monitor_waiter=monitor_waiter,
        )

    def require_waiter_quiet(self, phase: str = "before A's release was sent") -> None:
        self.poll_once(timeout=0.0)
        self._require_pregrant_quiet(phase)

    def close(self) -> None:
        for client in (self.a_client, self.b_client, self.event_client):
            try:
                client.close()
            except OSError:
                pass
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=2)


def run_smoke(executable: Path) -> None:
    probe = RunningProbe(executable)
    try:
        probe.startup()

        probe.query(Peer.A, "BEGIN ISOLATION LEVEL READ COMMITTED", "A BEGIN")
        probe.expect_event(dispatch_event(Peer.A, 1, 1, 1), "A BEGIN dispatch")
        a_begin = probe.next_event("A TXN_BEGIN")
        if (
            a_begin.kind != Kind.TXN_BEGIN
            or a_begin.actor_peer != Peer.A
            or a_begin.other_peer != Peer.NONE
            or a_begin.value != 0
            or a_begin.sequence != 2
            or a_begin.actor_query_ordinal != 1
            or a_begin.other_query_ordinal != 0
            or a_begin.actor_book_id != FIXTURE_BOOK_ID
            or a_begin.actor_xid <= 0
            or a_begin.actor_transport_ticket != 1
        ):
            raise AssertionError(f"A TXN_BEGIN did not match the fixed Shared fixture: {a_begin!r}")
        a_xid = a_begin.actor_xid
        require_command(probe.next_response(Peer.A, "A BEGIN"), "BEGIN", "T", "A BEGIN")

        probe.query(Peer.A, "UPDATE bloodpg_multisession.items SET value = 11 WHERE id = 1", "A UPDATE")
        probe.expect_event(dispatch_event(Peer.A, 2, 2, 3), "A UPDATE dispatch")
        require_command(probe.next_response(Peer.A, "A UPDATE"), "UPDATE 1", "T", "A UPDATE")

        probe.query(Peer.B, "BEGIN ISOLATION LEVEL READ COMMITTED", "B BEGIN")
        probe.expect_event(dispatch_event(Peer.B, 1, 3, 4), "B BEGIN dispatch")
        b_begin = probe.next_event("B TXN_BEGIN")
        if (
            b_begin.kind != Kind.TXN_BEGIN
            or b_begin.actor_peer != Peer.B
            or b_begin.other_peer != Peer.NONE
            or b_begin.value != 0
            or b_begin.sequence != 5
            or b_begin.actor_query_ordinal != 1
            or b_begin.other_query_ordinal != 0
            or b_begin.actor_book_id != FIXTURE_BOOK_ID
            or b_begin.actor_xid <= 0
            or b_begin.actor_xid == a_xid
            or b_begin.actor_transport_ticket != 3
        ):
            raise AssertionError(f"B TXN_BEGIN did not match the fixed Shared fixture: {b_begin!r}")
        b_xid = b_begin.actor_xid
        require_command(probe.next_response(Peer.B, "B BEGIN"), "BEGIN", "T", "B BEGIN")

        probe.query(
            Peer.B,
            "UPDATE bloodpg_multisession.items SET value = 20 WHERE id = 1 AND value = 10",
            "B predicate UPDATE",
        )
        probe.expect_event(dispatch_event(Peer.B, 2, 4, 6), "B predicate UPDATE dispatch")
        blocked = probe.next_event("actual B BLOCKED")
        if blocked.wait_ticket <= 0:
            raise AssertionError(f"BLOCKED had invalid wait ticket {blocked.wait_ticket}")
        expected_blocked = make_event(
            Kind.BLOCKED,
            Peer.B,
            Peer.A,
            0,
            7,
            2,
            2,
            actor_book_id=FIXTURE_BOOK_ID,
            actor_xid=b_xid,
            other_book_id=FIXTURE_BOOK_ID,
            other_xid=a_xid,
            relation_oid=FIXTURE_RELATION_OID,
            stable_row_id=FIXTURE_ROW_ID,
            wait_ticket=blocked.wait_ticket,
            actor_transport_ticket=4,
            other_transport_ticket=2,
        )
        require_event(blocked, expected_blocked, "actual BLOCKED did not identify B waiting on A")
        probe.blocked_validated = True

        # This second zero-time poll is immediately before the release write.
        probe.require_waiter_quiet()
        probe.release_query("ROLLBACK", "A ROLLBACK release")
        probe.expect_event(dispatch_event(Peer.A, 3, 5, 8), "A rollback dispatch")

        terminal = make_event(
            Kind.TXN_TERMINAL,
            Peer.A,
            Peer.B,
            int(TerminalOutcome.ABORTED),
            9,
            3,
            2,
            actor_book_id=FIXTURE_BOOK_ID,
            actor_xid=a_xid,
            other_book_id=FIXTURE_BOOK_ID,
            other_xid=b_xid,
            relation_oid=FIXTURE_RELATION_OID,
            stable_row_id=FIXTURE_ROW_ID,
            wait_ticket=blocked.wait_ticket,
            actor_transport_ticket=5,
            other_transport_ticket=4,
        )
        wake = make_event(
            Kind.WAKE_PENDING_RECHECK,
            Peer.A,
            Peer.B,
            0,
            10,
            3,
            2,
            actor_book_id=FIXTURE_BOOK_ID,
            actor_xid=a_xid,
            other_book_id=FIXTURE_BOOK_ID,
            other_xid=b_xid,
            relation_oid=FIXTURE_RELATION_OID,
            stable_row_id=FIXTURE_ROW_ID,
            wait_ticket=blocked.wait_ticket,
            actor_transport_ticket=5,
            other_transport_ticket=4,
        )
        recheck = make_event(
            Kind.RECHECK_RESULT,
            Peer.B,
            Peer.A,
            int(RecheckResult.ACCEPTED),
            11,
            2,
            3,
            actor_book_id=FIXTURE_BOOK_ID,
            actor_xid=b_xid,
            other_book_id=FIXTURE_BOOK_ID,
            other_xid=a_xid,
            relation_oid=FIXTURE_RELATION_OID,
            stable_row_id=FIXTURE_ROW_ID,
            wait_ticket=blocked.wait_ticket,
            actor_transport_ticket=4,
            other_transport_ticket=5,
        )
        reply_ready = make_event(
            Kind.REPLY_READY,
            Peer.B,
            Peer.A,
            int(ReadyStatus.IN_TRANSACTION),
            12,
            2,
            3,
            actor_book_id=FIXTURE_BOOK_ID,
            actor_xid=b_xid,
            other_book_id=FIXTURE_BOOK_ID,
            other_xid=a_xid,
            relation_oid=FIXTURE_RELATION_OID,
            stable_row_id=FIXTURE_ROW_ID,
            wait_ticket=blocked.wait_ticket,
            actor_transport_ticket=4,
            other_transport_ticket=5,
        )

        # Both sockets and sideband continue to be polled. B's post-release
        # bytes stay queued here until the actual reply-ready record is checked.
        require_command(probe.next_response(Peer.A, "A ROLLBACK"), "ROLLBACK", "I", "A ROLLBACK")
        probe.expect_event(terminal, "aborted terminal")
        probe.expect_event(wake, "pending recheck wake")
        probe.expect_event(recheck, "accepted predicate recheck")
        probe.expect_event(reply_ready, "B UPDATE reply ready")
        require_command(probe.next_response(Peer.B, "B resumed UPDATE"), "UPDATE 1", "T", "B resumed UPDATE")

        probe.query(Peer.B, "ROLLBACK", "B ROLLBACK")
        probe.expect_event(dispatch_event(Peer.B, 3, 6, 13), "B rollback dispatch")
        require_command(probe.next_response(Peer.B, "B ROLLBACK"), "ROLLBACK", "I", "B ROLLBACK")

        probe.query(Peer.A, "SELECT value FROM bloodpg_multisession.items WHERE id = 1", "A final SELECT")
        probe.expect_event(dispatch_event(Peer.A, 4, 7, 14), "A final SELECT dispatch")
        require_final_select(probe.next_response(Peer.A, "A final SELECT"))

        probe.send_all(probe.a_client, TERMINATE, "A Terminate")
        probe.send_all(probe.b_client, TERMINATE, "B Terminate")

        run_end = make_event(
            Kind.RUN_END,
            Peer.NONE,
            Peer.NONE,
            0,
            15,
            0,
            records_before_end=14,
        )
        probe.expect_event(run_end, "RUN_END")
        while not probe.event_eof or not all(reader.eof for reader in probe.readers.values()):
            probe.poll_once()
        probe.require_clean_shutdown()

        remaining = probe._remaining()
        stdout, stderr = probe.process.communicate(timeout=remaining)
        if probe.process.returncode != 0:
            raise AssertionError(
                f"probe exited {probe.process.returncode}: stdout={stdout!r}, stderr={stderr!r}"
            )
        if stderr:
            raise AssertionError(f"unexpected probe stderr: {stderr!r}")
        print("Shared rollback wait smoke passed: 15 sideband records, 7 SQL queries")
    finally:
        probe.close()


def run_equality_case(executable: Path) -> None:
    probe = RunningProbe(executable, case="equality")
    queries = (
        (Peer.A, 1, "SELECT id FROM bloodpg_multisession.items WHERE value = -7", "id", []),
        (Peer.B, 1, "SELECT value FROM bloodpg_multisession.items WHERE value = -7", "value", []),
        (
            Peer.A,
            2,
            "SELECT id FROM bloodpg_multisession.items WHERE value = 42",
            "id",
            [["9"], ["2"], ["7"]],
        ),
        (
            Peer.B,
            2,
            "SELECT value FROM bloodpg_multisession.items WHERE value = 42",
            "value",
            [["42"], ["42"], ["42"]],
        ),
        (
            Peer.A,
            3,
            "SELECT value FROM bloodpg_multisession.items WHERE value = 99",
            "value",
            [["99"]],
        ),
        (
            Peer.B,
            3,
            "SELECT id FROM bloodpg_multisession.items WHERE value = 99",
            "id",
            [["8"]],
        ),
    )
    if len(queries) != 6:
        raise AssertionError(f"fixed equality case query count is {len(queries)}, expected 6")

    try:
        probe.startup()
        for ticket, (peer, ordinal, sql, column, rows) in enumerate(queries, start=1):
            label = f"{peer.name} equality query {ordinal}"
            probe.query(peer, sql, label)
            probe.expect_event(
                dispatch_event(peer, ordinal, ticket, ticket),
                f"{label} dispatch",
            )
            require_equality_select(
                probe.next_response(peer, label),
                column,
                rows,
                label,
            )

        probe.send_all(probe.a_client, TERMINATE, "A Terminate")
        probe.send_all(probe.b_client, TERMINATE, "B Terminate")
        probe.expect_event(
            make_event(
                Kind.RUN_END,
                Peer.NONE,
                Peer.NONE,
                0,
                7,
                0,
                records_before_end=6,
            ),
            "equality RUN_END",
        )
        while not probe.event_eof or not all(reader.eof for reader in probe.readers.values()):
            probe.poll_once()
        probe.require_clean_shutdown()

        stdout, stderr = probe.process.communicate(timeout=probe._remaining())
        if probe.process.returncode != 0:
            raise AssertionError(
                f"equality probe exited {probe.process.returncode}: "
                f"stdout={stdout!r}, stderr={stderr!r}"
            )
        if stderr:
            raise AssertionError(f"equality probe wrote unexpected stderr: {stderr!r}")
        if stdout != b"MULTISESSION_EQUALITY_SOCKET_OK queries=6 events=7\n":
            raise AssertionError(f"equality probe success marker differs: {stdout!r}")
        print("Shared second-column equality case passed: 6 SQL queries, 7 sideband records")
    finally:
        probe.close()


def main(executable: Path) -> None:
    resolved = executable.resolve(strict=True)
    run_smoke(resolved)
    run_equality_case(resolved)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: multisession_socket_check.py PATH_TO_PROBE")
    main(Path(sys.argv[1]))
