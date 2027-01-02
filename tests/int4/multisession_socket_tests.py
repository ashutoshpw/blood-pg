"""Negative checks for the private multi-session socket controller."""

from __future__ import annotations

from collections import deque
from dataclasses import replace
import struct
import time
import unittest
from unittest.mock import patch

import multisession_socket_check as socket_check


def backend_frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


class FakeSocket:
    def __init__(
        self,
        recv_chunks: list[bytes] | None = None,
        send_counts: list[int] | None = None,
    ) -> None:
        self.recv_chunks = list(recv_chunks or [])
        self.send_counts = list(send_counts or [])
        self.recv_calls = 0
        self.sent: list[bytes] = []
        self.on_send = None

    def recv(self, maximum: int) -> bytes:
        self.recv_calls += 1
        if self.recv_chunks:
            return self.recv_chunks.pop(0)
        return b""

    def send(self, payload: bytes) -> int:
        self.sent.append(bytes(payload))
        if self.on_send is not None:
            self.on_send(payload)
        if self.send_counts:
            return min(self.send_counts.pop(0), len(payload))
        return len(payload)


class MultiSessionSocketControllerTests(unittest.TestCase):
    def equality_result(
        self,
        column: str,
        rows: list[list[str]],
    ) -> dict[str, object]:
        return {
            "command": f"SELECT {len(rows)}",
            "descriptor": [
                {
                    "name": column,
                    "table_oid": socket_check.FIXTURE_RELATION_OID,
                    "attribute_number": {"id": 1, "value": 2}[column],
                    "type_oid": 23,
                    "type_size": 4,
                    "type_modifier": -1,
                    "format_code": 0,
                }
            ],
            "rows": rows,
            "error": None,
            "protocol": {
                "message_kinds": ["T", *("D" for _ in rows), "C", "Z"],
                "ready_status": "I",
            },
        }

    def empty_probe(self) -> socket_check.RunningProbe:
        probe = object.__new__(socket_check.RunningProbe)
        probe.a_client = FakeSocket()
        probe.b_client = FakeSocket()
        probe.event_client = FakeSocket()
        probe.clients = {
            socket_check.Peer.A: probe.a_client,
            socket_check.Peer.B: probe.b_client,
        }
        probe.readers = {
            socket_check.Peer.A: socket_check.BackendReplies(),
            socket_check.Peer.B: socket_check.BackendReplies(),
        }
        probe.decoder = socket_check.EventDecoder()
        probe.events = deque()
        probe.event_pending_bytes = 0
        probe.event_eof = False
        probe.blocked_validated = False
        probe.release_grants_sent = 0
        probe.deadline = time.monotonic() + 1.0
        probe.poll_once = lambda timeout=None: None
        return probe

    def test_equality_zero_matches_keep_descriptor_and_omit_data_rows(self) -> None:
        result = self.equality_result("id", [])

        socket_check.require_equality_select(result, "id", [], "zero-match SELECT")

    def test_equality_preserves_repeated_values_and_scan_order(self) -> None:
        values = self.equality_result("value", [["42"], ["42"], ["42"]])
        ids = self.equality_result("id", [["9"], ["2"], ["7"]])

        socket_check.require_equality_select(
            values,
            "value",
            [["42"], ["42"], ["42"]],
            "repeated projected values",
        )
        socket_check.require_equality_select(
            ids,
            "id",
            [["9"], ["2"], ["7"]],
            "scan order differs from signed-key order",
        )

    def test_equality_rejects_wrong_rows_and_sorted_reordering(self) -> None:
        with self.assertRaisesRegex(AssertionError, "rows"):
            socket_check.require_equality_select(
                self.equality_result("id", [["9"], ["2"], ["8"]]),
                "id",
                [["9"], ["2"], ["7"]],
                "wrong fixture row",
            )

        with self.assertRaisesRegex(AssertionError, "rows"):
            socket_check.require_equality_select(
                self.equality_result("id", [["2"], ["7"], ["9"]]),
                "id",
                [["9"], ["2"], ["7"]],
                "unexpected sorted ordering",
            )

    def test_equality_rejects_lost_duplicate_rows(self) -> None:
        result = self.equality_result("value", [["42"], ["42"]])
        result["command"] = "SELECT 3"

        with self.assertRaisesRegex(AssertionError, "rows"):
            socket_check.require_equality_select(
                result,
                "value",
                [["42"], ["42"], ["42"]],
                "lost duplicate",
            )

    def test_equality_rejects_bad_command_count(self) -> None:
        result = self.equality_result("id", [["9"], ["2"], ["7"]])
        result["command"] = "SELECT 2"

        with self.assertRaisesRegex(AssertionError, "command"):
            socket_check.require_equality_select(
                result,
                "id",
                [["9"], ["2"], ["7"]],
                "bad SELECT count",
            )

    def test_equality_rejects_wrong_descriptor_source_metadata(self) -> None:
        result = self.equality_result("value", [["42"]])
        result["descriptor"][0]["attribute_number"] = 1

        with self.assertRaisesRegex(AssertionError, "descriptor"):
            socket_check.require_equality_select(
                result,
                "value",
                [["42"]],
                "wrong source attribute",
            )

    def test_equality_rejects_wrong_frame_order_and_ready_status(self) -> None:
        result = self.equality_result("id", [["8"]])
        result["protocol"]["message_kinds"] = ["T", "C", "D", "Z"]

        with self.assertRaisesRegex(AssertionError, "message order"):
            socket_check.require_equality_select(
                result,
                "id",
                [["8"]],
                "wrong frame order",
            )

        result = self.equality_result("id", [["8"]])
        result["protocol"]["ready_status"] = "T"
        with self.assertRaisesRegex(AssertionError, "ReadyForQuery"):
            socket_check.require_equality_select(
                result,
                "id",
                [["8"]],
                "wrong ReadyForQuery",
            )

    def test_waiter_bytes_before_release_fail_closed(self) -> None:
        probe = self.empty_probe()
        probe.readers[socket_check.Peer.B].feed(b"Z\x00")

        with self.assertRaisesRegex(AssertionError, "B produced bytes before A's release"):
            probe.require_waiter_quiet()

    def test_waiter_eof_before_release_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.readers[socket_check.Peer.B].mark_eof("B")

        with self.assertRaisesRegex(AssertionError, "B reached EOF before A's release"):
            probe.require_waiter_quiet()

    def test_holder_bytes_before_release_grant_fail_closed(self) -> None:
        probe = self.empty_probe()
        probe.readers[socket_check.Peer.A].feed(b"Z\x00")

        with self.assertRaisesRegex(AssertionError, "A produced bytes before A's release"):
            probe.require_waiter_quiet()

    def test_holder_eof_before_release_grant_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.readers[socket_check.Peer.A].mark_eof("A")

        with self.assertRaisesRegex(AssertionError, "A reached EOF before A's release"):
            probe.require_waiter_quiet()

    def test_b_byte_injected_inside_final_release_send_fails_before_grant(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.a_client.on_send = lambda _: probe.b_client.recv_chunks.append(b"Z\x00")

        def release_writable(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [], [probe.a_client], []

        def poll_after_release(timeout=None):
            self.assertEqual(timeout, 0.0)
            if probe.b_client.recv_chunks:
                probe._drain_readable([probe.b_client])

        probe.poll_once = poll_after_release
        with patch.object(socket_check.select, "select", side_effect=release_writable):
            with self.assertRaisesRegex(AssertionError, "before release grant was sent"):
                probe.release_query("ROLLBACK", "A ROLLBACK release")

        self.assertEqual(len(probe.a_client.sent), 1)
        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_a_byte_injected_inside_final_release_send_fails_before_grant(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.a_client.on_send = lambda _: probe.a_client.recv_chunks.append(
            backend_frame(b"C", b"ROLLBACK\x00") + backend_frame(b"Z", b"I")
        )

        def release_writable(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [], [probe.a_client], []

        def poll_after_release(timeout=None):
            self.assertEqual(timeout, 0.0)
            if probe.a_client.recv_chunks:
                probe._drain_readable([probe.a_client])

        probe.poll_once = poll_after_release
        with patch.object(socket_check.select, "select", side_effect=release_writable):
            with self.assertRaisesRegex(AssertionError, "A produced bytes before release grant was sent"):
                probe.release_query("ROLLBACK", "A ROLLBACK release")

        self.assertEqual(len(probe.a_client.sent), 1)
        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_a_reply_arriving_before_final_release_query_write_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.a_client.send_counts = [1, 100]
        probe.a_client.on_send = lambda _: probe.a_client.recv_chunks.append(
            backend_frame(b"C", b"ROLLBACK\x00") + backend_frame(b"Z", b"I")
        )
        calls = 0

        def reply_before_final_write(readable, writable, exceptional, timeout):
            nonlocal calls
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            calls += 1
            if calls == 1:
                return [], [probe.a_client], []
            return [probe.a_client], [probe.a_client], []

        with patch.object(socket_check.select, "select", side_effect=reply_before_final_write):
            with self.assertRaisesRegex(
                AssertionError,
                "A produced bytes before A's release send completed",
            ):
                probe.release_query("ROLLBACK", "A ROLLBACK release")

        self.assertEqual(calls, 2)
        self.assertEqual(len(probe.a_client.sent), 1)
        self.assertEqual(probe.a_client.send_counts, [100])
        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_a_reply_before_release_grant_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.a_client.recv_chunks = [
            backend_frame(b"C", b"ROLLBACK\x00") + backend_frame(b"Z", b"I")
        ]

        def holder_reply_ready(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [probe.a_client], [probe.event_client], []

        with patch.object(socket_check.select, "select", side_effect=holder_reply_ready):
            with self.assertRaisesRegex(
                AssertionError,
                "A produced bytes before release grant was sent",
            ):
                probe.send_release_grant()

        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_a_eof_before_release_grant_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.a_client.recv_chunks = [b""]

        def holder_eof_ready(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [probe.a_client], [probe.event_client], []

        with patch.object(socket_check.select, "select", side_effect=holder_eof_ready):
            with self.assertRaisesRegex(
                AssertionError,
                "A reached EOF before release grant was sent",
            ):
                probe.send_release_grant()

        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_sideband_eof_before_release_grant_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.event_eof = True

        def event_writable(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [], [probe.event_client], []

        with patch.object(socket_check.select, "select", side_effect=event_writable):
            with self.assertRaisesRegex(
                AssertionError,
                "sideband reached EOF before release grant was sent",
            ):
                probe.send_release_grant()

        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_post_query_hold_rejects_partial_output_over_multiple_poll_turns(self) -> None:
        sources = (
            ("A", socket_check.Peer.A, b"C\x00", "A produced bytes"),
            ("B", socket_check.Peer.B, b"C\x00", "B produced bytes"),
            ("sideband", None, b"\x00\x00", "partial sideband bytes arrived"),
        )

        for label, peer, partial_frame, expected_error in sources:
            with self.subTest(source=label):
                probe = self.empty_probe()
                probe.blocked_validated = True
                if peer is None:
                    probe.event_client.recv_chunks = [partial_frame]
                else:
                    probe.clients[peer].recv_chunks = [partial_frame]
                probe.poll_once = lambda timeout=None: socket_check.RunningProbe.poll_once(
                    probe,
                    timeout,
                )
                calls = 0

                def delayed_partial_frame(readable, writable, exceptional, timeout):
                    nonlocal calls
                    self.assertEqual(
                        set(readable),
                        {probe.a_client, probe.b_client, probe.event_client},
                    )
                    calls += 1
                    if calls == 1:
                        self.assertEqual(writable, [probe.a_client])
                        return [], [probe.a_client], []
                    if calls == 2:
                        self.assertEqual(timeout, 0.0)
                        return [], [], []
                    if calls == 3:
                        self.assertGreater(timeout, 0.0)
                        self.assertLessEqual(
                            timeout,
                            socket_check.PREGRANT_POLL_SECONDS,
                        )
                        return [], [], []
                    if calls == 4:
                        ready_socket = (
                            probe.event_client if peer is None else probe.clients[peer]
                        )
                        return [ready_socket], [], []
                    self.fail("post-query hold made an unexpected extra poll")

                with patch.object(
                    socket_check.select,
                    "select",
                    side_effect=delayed_partial_frame,
                ):
                    with self.assertRaisesRegex(
                        AssertionError,
                        expected_error,
                    ):
                        probe.release_query("ROLLBACK", "A ROLLBACK release")

                self.assertEqual(calls, 4)
                self.assertEqual(probe.event_client.sent, [])
                self.assertEqual(probe.release_grants_sent, 0)

    def test_release_grant_is_exactly_one_byte_and_only_once(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True

        def event_writable(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [], [probe.event_client], []

        with patch.object(socket_check.select, "select", side_effect=event_writable):
            probe.send_release_grant()

        self.assertEqual(probe.event_client.sent, [b"R"])
        self.assertEqual(probe.release_grants_sent, 1)
        with self.assertRaisesRegex(AssertionError, "already sent"):
            probe.send_release_grant()

    def test_release_grant_requires_validated_blocked(self) -> None:
        probe = self.empty_probe()

        with self.assertRaisesRegex(AssertionError, "before validated BLOCKED"):
            probe.send_release_grant()

    def test_partial_event_bytes_before_grant_fail_closed(self) -> None:
        probe = self.empty_probe()
        probe.blocked_validated = True
        probe.event_client.recv_chunks = [b"\x00"]

        def partial_event_ready(readable, writable, exceptional, timeout):
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [probe.event_client], [probe.event_client], []

        with patch.object(socket_check.select, "select", side_effect=partial_event_ready):
            with self.assertRaisesRegex(AssertionError, "partial sideband bytes arrived"):
                probe.send_release_grant()

        self.assertEqual(probe.event_client.sent, [])
        self.assertEqual(probe.release_grants_sent, 0)

    def test_wrong_blocked_identity_fails_event_equality(self) -> None:
        expected = socket_check.make_event(
            socket_check.Kind.BLOCKED,
            socket_check.Peer.B,
            socket_check.Peer.A,
            0,
            7,
            2,
            2,
            actor_book_id=socket_check.FIXTURE_BOOK_ID,
            actor_xid=12,
            other_book_id=socket_check.FIXTURE_BOOK_ID,
            other_xid=11,
            relation_oid=16_400,
            stable_row_id=1,
            wait_ticket=8,
            actor_transport_ticket=4,
            other_transport_ticket=2,
        )
        wrong = replace(expected, actor_xid=13)

        with self.assertRaisesRegex(AssertionError, "event differs"):
            socket_check.require_event(wrong, expected, "actual BLOCKED")

    def test_backend_response_can_arrive_in_partial_frames(self) -> None:
        reader = socket_check.BackendReplies()
        response = backend_frame(b"C", b"BEGIN\x00") + backend_frame(b"Z", b"T")

        reader.feed(response[:5])
        self.assertFalse(reader.responses)
        reader.feed(response[5:-2])
        self.assertFalse(reader.responses)
        reader.feed(response[-2:])

        self.assertEqual(len(reader.responses), 1)
        self.assertEqual(reader.responses[0]["command"], "BEGIN")
        self.assertEqual(reader.responses[0]["protocol"]["ready_status"], "T")

    def test_truncated_backend_frame_fails_at_eof(self) -> None:
        reader = socket_check.BackendReplies()
        reader.feed(backend_frame(b"C", b"BEGIN\x00")[:-1])

        with self.assertRaisesRegex(AssertionError, "EOF truncated a backend response"):
            reader.mark_eof("B")

    def test_absolute_deadline_fails_closed(self) -> None:
        probe = self.empty_probe()
        probe.deadline = time.monotonic() - 0.001

        with self.assertRaisesRegex(TimeoutError, "absolute deadline"):
            probe._remaining()

    def test_same_batch_waiter_bytes_precede_release_write(self) -> None:
        probe = self.empty_probe()
        probe.b_client.recv_chunks = [b"Z\x00"]
        probe.event_client.recv_chunks = [b"\x00"]

        def same_batch(readable, writable, exceptional, timeout):
            self.assertEqual(
                set(readable),
                {probe.a_client, probe.b_client, probe.event_client},
            )
            self.assertEqual(writable, [probe.a_client])
            return [probe.b_client, probe.event_client], [probe.a_client], []

        with patch.object(socket_check.select, "select", side_effect=same_batch):
            with self.assertRaisesRegex(AssertionError, "before A's release send completed"):
                probe.send_all(
                    probe.a_client,
                    b"release",
                    "A release",
                    monitor_waiter=True,
                )

        self.assertEqual(probe.a_client.sent, [])
        self.assertEqual(probe.b_client.recv_calls, 1)
        self.assertEqual(probe.event_client.recv_calls, 1)

    def test_waiter_bytes_in_partial_final_write_batch_precede_send(self) -> None:
        probe = self.empty_probe()
        probe.a_client.send_counts = [1, 100]
        probe.b_client.recv_chunks = [b"Z\x00"]
        calls = 0

        def partial_then_waiter(readable, writable, exceptional, timeout):
            nonlocal calls
            calls += 1
            if calls == 1:
                self.assertEqual(
                    readable,
                    [probe.a_client, probe.b_client, probe.event_client],
                )
                return [], [probe.a_client], []
            self.assertEqual(
                readable,
                [probe.a_client, probe.b_client, probe.event_client],
            )
            return [probe.b_client], [probe.a_client], []

        with patch.object(socket_check.select, "select", side_effect=partial_then_waiter):
            with self.assertRaisesRegex(AssertionError, "before A's release send completed"):
                probe.send_all(
                    probe.a_client,
                    b"release-frame",
                    "A release",
                    monitor_waiter=True,
                )

        self.assertEqual(len(probe.a_client.sent), 1)
        self.assertEqual(probe.a_client.sent[0], b"release-frame")
        self.assertEqual(probe.a_client.send_counts, [100])
        self.assertEqual(probe.b_client.recv_calls, 1)

    def test_already_buffered_run_end_is_accepted_after_eof(self) -> None:
        probe = self.empty_probe()
        run_end = socket_check.make_event(
            socket_check.Kind.RUN_END,
            socket_check.Peer.NONE,
            socket_check.Peer.NONE,
            0,
            15,
            0,
            records_before_end=14,
        )
        probe.events.append(run_end)
        probe.event_eof = True

        self.assertEqual(probe.expect_event(run_end, "RUN_END"), run_end)

    def test_clean_shutdown_rejects_trailing_backend_response(self) -> None:
        probe = self.empty_probe()
        probe.event_eof = True
        probe.readers[socket_check.Peer.A].feed(
            backend_frame(b"C", b"ROLLBACK\x00") + backend_frame(b"Z", b"I")
        )
        for reader in probe.readers.values():
            reader.mark_eof("socket")

        with self.assertRaisesRegex(AssertionError, "unexpected backend response after A Terminate"):
            probe.require_clean_shutdown()


if __name__ == "__main__":
    unittest.main()
