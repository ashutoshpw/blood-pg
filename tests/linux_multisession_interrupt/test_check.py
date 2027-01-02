"""Offline controls for the fixed two-peer publication response ledger."""

from __future__ import annotations

import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

import check


def command_complete(tag: str) -> bytes:
    payload = tag.encode("ascii") + b"\0"
    return b"C" + struct.pack("!I", len(payload) + 4) + payload


def ready_for_query(status: bytes) -> bytes:
    return b"Z" + struct.pack("!I", 5) + status


def response(tag: str, status: bytes) -> bytes:
    return command_complete(tag) + ready_for_query(status)


def ack(operation: str, peer: str) -> check.Acknowledgment:
    tag, status = check.REPLY_SPECS[operation]
    return check.Acknowledgment(operation, peer, response(tag, status))


def acknowledged_prefix() -> tuple[check.Acknowledgment, ...]:
    return tuple(
        ack(operation, peer)
        for operation, peer in check.PREFIX_OPERATIONS
    )


def reopen(
    rows: check.Rows,
    certified_end: int,
    *,
    control: bytes = b"control-image",
    wal: bytes = b"wal-image",
    data: bytes = b"data-image",
) -> check.VerifiedReopenObservation:
    return check.VerifiedReopenObservation(rows, certified_end, control, wal, data)


def evaluate(
    boundary: check.Boundary,
    rows: check.Rows,
    certified_end: int,
    *,
    commit_bytes: bytes = b"",
    acknowledgments: tuple[check.Acknowledgment, ...] | None = None,
    reopens: tuple[check.VerifiedReopenObservation, ...] | None = None,
    wal_ends: check.WalEnds | None = None,
) -> check.ValidationReport:
    if reopens is None:
        reopens = (reopen(rows, certified_end), reopen(rows, certified_end))
    return check.validate_scenario(
        boundary,
        acknowledged_prefix() if acknowledgments is None else acknowledgments,
        commit_bytes,
        reopens,
        check.WalEnds(17, 91) if wal_ends is None else wal_ends,
    )


class ScheduleContractTests(unittest.TestCase):
    def test_fixed_prefix_tracks_both_reset_acknowledgments(self) -> None:
        self.assertEqual(
            check.PREFIX_OPERATIONS,
            (
                ("A1", "A"),
                ("A2", "A"),
                ("A3", "A"),
                ("A4", "A"),
                ("B1", "B"),
                ("B2", "B"),
            ),
        )
        self.assertEqual(check.baseline_rows(), ((1, 10), (2, 200)))
        self.assertEqual(check.REPLY_SPECS["A1"], ("UPDATE 1", b"I"))
        self.assertEqual(check.REPLY_SPECS["A2"], ("UPDATE 1", b"I"))
        self.assertEqual(check.REPLY_SPECS["A3"], ("BEGIN", b"T"))
        self.assertEqual(check.REPLY_SPECS["A4"], ("UPDATE 1", b"T"))
        self.assertEqual(check.REPLY_SPECS["B1"], ("BEGIN", b"T"))
        self.assertEqual(check.REPLY_SPECS["B2"], ("UPDATE 1", b"T"))

    def test_all_four_boundaries_accept_only_their_whole_states(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        old_end, new_end = 17, 91

        pre_marker = evaluate(check.Boundary.PRE_MARKER, baseline, old_end)
        self.assertEqual(pre_marker.recovered_rows, baseline)
        self.assertFalse(pre_marker.commit_acknowledged)
        self.assertEqual(pre_marker.certified_wal_end, old_end)

        uncertain_old = evaluate(check.Boundary.MARKER_UNCERTAIN, baseline, old_end)
        self.assertEqual(uncertain_old.recovered_rows, baseline)
        self.assertEqual(uncertain_old.certified_wal_end, old_end)
        uncertain_new = evaluate(check.Boundary.MARKER_UNCERTAIN, committed, new_end)
        self.assertEqual(uncertain_new.recovered_rows, committed)
        self.assertEqual(uncertain_new.certified_wal_end, new_end)

        synced = evaluate(check.Boundary.MARKER_SYNCED_REPLY_LOST, committed, new_end)
        self.assertEqual(synced.recovered_rows, committed)
        self.assertFalse(synced.commit_acknowledged)
        acknowledged = evaluate(
            check.Boundary.COMMIT_ACKNOWLEDGED,
            committed,
            new_end,
            commit_bytes=response("COMMIT", b"I"),
        )
        self.assertTrue(acknowledged.commit_acknowledged)

    def test_reset_acknowledgments_are_required_without_inventing_publications(self) -> None:
        prefix = acknowledged_prefix()
        report = evaluate(check.Boundary.PRE_MARKER, check.baseline_rows(), 17)
        self.assertEqual(report.acknowledged_operations, ("A1", "A2", "A3", "A4", "B1", "B2"))
        self.assertEqual(len(prefix), 6)
        self.assertEqual(prefix[0].operation, "A1")
        self.assertEqual(prefix[1].operation, "A2")

        with self.assertRaisesRegex(check.CheckError, "operation order"):
            evaluate(check.Boundary.PRE_MARKER, check.baseline_rows(), 17, acknowledgments=prefix[1:])
        with self.assertRaisesRegex(check.CheckError, "operation order"):
            evaluate(
                check.Boundary.PRE_MARKER,
                check.baseline_rows(),
                17,
                acknowledgments=(prefix[1], prefix[0], *prefix[2:]),
            )


class ExactResponseTests(unittest.TestCase):
    def test_partial_or_extra_pre_b3_response_frames_are_rejected(self) -> None:
        prefix = acknowledged_prefix()
        expected_a1 = prefix[0].raw_response
        for raw in (
            expected_a1[:4],
            expected_a1[:-1],
            expected_a1 + ready_for_query(b"I"),
        ):
            with self.subTest(raw=raw):
                changed = (check.Acknowledgment("A1", "A", raw), *prefix[1:])
                with self.assertRaisesRegex(check.CheckError, "exactly the expected"):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        17,
                        acknowledgments=changed,
                    )

    def test_wrong_peer_tag_or_transaction_status_is_rejected(self) -> None:
        prefix = acknowledged_prefix()
        mutations = (
            (check.Acknowledgment("A1", "B", prefix[0].raw_response), *prefix[1:]),
            (check.Acknowledgment("A4", "A", response("UPDATE 0", b"T")), *prefix[1:]),
            (*prefix[:3], check.Acknowledgment("A4", "A", response("UPDATE 1", b"I")), *prefix[4:]),
            (*prefix[:4], check.Acknowledgment("B1", "B", response("BEGIN", b"I")), *prefix[5:]),
        )
        for changed in mutations:
            with self.subTest(changed=changed[0]):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        17,
                        acknowledgments=changed,
                    )

    def test_pre_reply_stops_reject_every_b3_byte(self) -> None:
        for boundary in (
            check.Boundary.PRE_MARKER,
            check.Boundary.MARKER_UNCERTAIN,
            check.Boundary.MARKER_SYNCED_REPLY_LOST,
        ):
            for partial in (b"C", command_complete("COMMIT"), response("COMMIT", b"I")):
                with self.subTest(boundary=boundary, partial=partial):
                    with self.assertRaisesRegex(check.CheckError, "B3 bytes"):
                        evaluate(
                            boundary,
                            check.baseline_rows() if boundary is check.Boundary.PRE_MARKER else ((1, 10), (2, 201)),
                            17 if boundary is not check.Boundary.MARKER_SYNCED_REPLY_LOST else 91,
                            commit_bytes=partial,
                        )

    def test_acknowledged_boundary_requires_complete_commit_and_idle_status(self) -> None:
        for raw in (b"", b"C", command_complete("COMMIT"), response("COMMIT", b"T")):
            with self.subTest(raw=raw):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.COMMIT_ACKNOWLEDGED,
                        ((1, 10), (2, 201)),
                        91,
                        commit_bytes=raw,
                    )


class ReopenStateTests(unittest.TestCase):
    def test_staged_a_effect_and_hybrid_rows_are_rejected(self) -> None:
        for rows in (
            ((1, 11), (2, 200)),
            ((1, 11), (2, 201)),
            ((1, 10), (2, 199)),
            ((1, 10), (2, 200), (3, 300)),
        ):
            with self.subTest(rows=rows):
                with self.assertRaisesRegex(check.CheckError, "whole permitted state"):
                    evaluate(check.Boundary.MARKER_UNCERTAIN, rows, 17)

    def test_boundary_does_not_accept_the_wrong_publication_state(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        cases = (
            (check.Boundary.PRE_MARKER, committed, 91),
            (check.Boundary.MARKER_SYNCED_REPLY_LOST, baseline, 17),
            (check.Boundary.COMMIT_ACKNOWLEDGED, baseline, 17),
        )
        for boundary, rows, end in cases:
            with self.subTest(boundary=boundary, rows=rows):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        boundary,
                        rows,
                        end,
                        commit_bytes=(response("COMMIT", b"I") if boundary is check.Boundary.COMMIT_ACKNOWLEDGED else b""),
                    )

    def test_uncertain_marker_rows_must_match_their_certified_end(self) -> None:
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        for rows, end in ((baseline, 91), (committed, 17)):
            with self.subTest(rows=rows, end=end):
                with self.assertRaisesRegex(check.CheckError, "whole permitted state"):
                    evaluate(check.Boundary.MARKER_UNCERTAIN, rows, end)

    def test_requires_two_matching_reopen_observations_and_stable_images(self) -> None:
        rows = check.baseline_rows()
        one = (reopen(rows, 17),)
        three = (reopen(rows, 17), reopen(rows, 17), reopen(rows, 17))
        changed_rows = (reopen(rows, 17), reopen(((1, 10), (2, 201)), 17))
        changed_control = (reopen(rows, 17), reopen(rows, 17, control=b"changed"))
        changed_wal = (reopen(rows, 17), reopen(rows, 17, wal=b"changed"))
        changed_data = (reopen(rows, 17), reopen(rows, 17, data=b"changed"))
        for pair in (one, three, changed_rows, changed_control, changed_wal, changed_data):
            with self.subTest(pair=pair):
                with self.assertRaises(check.CheckError):
                    evaluate(check.Boundary.PRE_MARKER, rows, 17, reopens=pair)

    def test_wal_ends_are_parameterized_and_must_match_boundary(self) -> None:
        bounds = check.WalEnds(4096, 12544)
        report = evaluate(
            check.Boundary.MARKER_SYNCED_REPLY_LOST,
            ((1, 10), (2, 201)),
            12544,
            wal_ends=bounds,
        )
        self.assertEqual(report.certified_wal_end, 12544)

        for invalid in (check.WalEnds(12544, 4096), check.WalEnds(9, 9), check.WalEnds(True, 12)):
            with self.subTest(invalid=invalid):
                with self.assertRaises(check.CheckError):
                    evaluate(
                        check.Boundary.PRE_MARKER,
                        check.baseline_rows(),
                        9,
                        wal_ends=invalid,
                    )


def owner_prefix(
    *,
    xid_a: int = 4,
    xid_b: int = 5,
    b2_ordinal: int = 2,
    include_b3: bool = False,
) -> bytes:
    events = check.owner_events
    dispatches = (
        (events.Peer.A, 1, 1),
        (events.Peer.A, 2, 2),
        (events.Peer.A, 3, 3),
        (events.Peer.A, 4, 4),
        (events.Peer.B, 1, 5),
        (events.Peer.B, b2_ordinal, 6),
    )
    if include_b3:
        dispatches = (*dispatches, (events.Peer.B, 3, 7))
    records: list[events.Event] = []
    sequence = 0
    for dispatch_index, (peer, ordinal, ticket) in enumerate(dispatches):
        sequence += 1
        records.append(
            events.Event(
                events.Kind.QUERY_DISPATCH,
                peer,
                events.Peer.NONE,
                0,
                sequence,
                ordinal,
                0,
                actor_transport_ticket=ticket,
            )
        )
        if dispatch_index == 2:
            sequence += 1
            records.append(
                events.Event(
                    events.Kind.TXN_BEGIN,
                    events.Peer.A,
                    events.Peer.NONE,
                    0,
                    sequence,
                    3,
                    0,
                    actor_book_id=7,
                    actor_xid=xid_a,
                    actor_transport_ticket=3,
                )
            )
        elif dispatch_index == 4:
            sequence += 1
            records.append(
                events.Event(
                    events.Kind.TXN_BEGIN,
                    events.Peer.B,
                    events.Peer.NONE,
                    0,
                    sequence,
                    1,
                    0,
                    actor_book_id=7,
                    actor_xid=xid_b,
                    actor_transport_ticket=5,
                )
            )
    return b"".join(events.encode_event(event) for event in records)


class LivePrefixContractTests(unittest.TestCase):
    def test_owner_decoder_validates_each_boundary_prefix_without_run_end(self) -> None:
        before_b3 = check.validate_owner_prefix(owner_prefix(), check.Boundary.PRE_MARKER)
        after_b3 = check.validate_owner_prefix(
            owner_prefix(include_b3=True),
            check.Boundary.COMMIT_ACKNOWLEDGED,
        )
        self.assertEqual(len(before_b3), 8)
        self.assertEqual(len(after_b3), 9)
        self.assertEqual((before_b3[3].actor_xid, before_b3[6].actor_xid), (4, 5))
        self.assertEqual(after_b3[-1].kind, check.owner_events.Kind.QUERY_DISPATCH)
        self.assertEqual(after_b3[-1].actor_peer, check.owner_events.Peer.B)
        self.assertEqual(after_b3[-1].actor_query_ordinal, 3)

    def test_owner_prefix_rejects_partial_frames_and_wrong_begin_identity(self) -> None:
        with self.assertRaisesRegex(check.CheckError, "partial frame body"):
            check.validate_owner_prefix(owner_prefix()[:-1], check.Boundary.PRE_MARKER)
        with self.assertRaisesRegex(check.CheckError, "xid 4 and B xid 5"):
            check.validate_owner_prefix(owner_prefix(xid_b=6), check.Boundary.PRE_MARKER)

    def test_owner_prefix_rejects_wrong_dispatch_and_extra_record(self) -> None:
        with self.assertRaises(check.CheckError):
            check.validate_owner_prefix(owner_prefix(b2_ordinal=1), check.Boundary.PRE_MARKER)
        run_end = check.owner_events.Event(
            check.owner_events.Kind.RUN_END,
            check.owner_events.Peer.NONE,
            check.owner_events.Peer.NONE,
            0,
            9,
            0,
            0,
            records_before_end=8,
        )
        with self.assertRaises(check.CheckError):
            check.validate_owner_prefix(
                owner_prefix() + check.owner_events.encode_event(run_end),
                check.Boundary.PRE_MARKER,
            )

    def test_backend_capture_rejects_partial_or_trailing_frames(self) -> None:
        raw = check.expected_response("A1")
        with self.assertRaisesRegex(check.CheckError, "before a complete"):
            check.validate_backend_response(raw[:-1], "A1")
        with self.assertRaisesRegex(check.CheckError, "trail ReadyForQuery"):
            check.validate_backend_response(raw + check.expected_response("A2"), "A1")

    def test_reopener_marker_is_exact_and_end_selects_only_whole_rows(self) -> None:
        self.assertEqual(check.parse_recovered_end(b"MSL_RECOVERED_END=8304\n"), 8304)
        self.assertEqual(
            check.rows_for_verified_end(8304, check.INTERRUPT_WAL_ENDS),
            check.baseline_rows(),
        )
        self.assertEqual(
            check.rows_for_verified_end(12472, check.INTERRUPT_WAL_ENDS),
            ((1, 10), (2, 201)),
        )
        for raw in (
            b"MSL_RECOVERED_END=8304",
            b"MSL_RECOVERED_END=08304\n",
            b"MSL_RECOVERED_END=8304\nextra\n",
        ):
            with self.subTest(raw=raw), self.assertRaises(check.CheckError):
                check.parse_recovered_end(raw)
        with self.assertRaisesRegex(check.CheckError, "uncertified WAL end"):
            check.rows_for_verified_end(9000, check.INTERRUPT_WAL_ENDS)

    def test_after_marker_write_accepts_either_whole_adr_outcome(self) -> None:
        bounds = check.INTERRUPT_WAL_ENDS
        baseline = check.baseline_rows()
        committed = ((1, 10), (2, 201))
        self.assertEqual(
            evaluate(check.Boundary.MARKER_UNCERTAIN, baseline, 8304, wal_ends=bounds).recovered_rows,
            baseline,
        )
        self.assertEqual(
            evaluate(check.Boundary.MARKER_UNCERTAIN, committed, 12472, wal_ends=bounds).recovered_rows,
            committed,
        )

    def test_post_interrupt_images_keep_control_and_wal_and_stable_data(self) -> None:
        layout = check.check_linux
        control = b"BPGCTL01" + b"c" * (layout.CONTROL_BYTES - 8)
        wal = b"known-wal-image"
        stopped = layout.FileSnapshot(control, wal, b"d" * layout.DATA_BYTES)
        first = layout.FileSnapshot(control, wal, b"r" * layout.DATA_BYTES)
        second = layout.FileSnapshot(control, wal, b"r" * layout.DATA_BYTES)
        check.validate_post_interrupt_images(stopped, first, second)

        changed_control = layout.FileSnapshot(control[:-1] + b"x", wal, first.data)
        with self.assertRaisesRegex(check.CheckError, "control image changed"):
            check.validate_post_interrupt_images(stopped, changed_control, second)
        changed_wal = layout.FileSnapshot(control, wal + b"x", first.data)
        with self.assertRaisesRegex(check.CheckError, "WAL image changed"):
            check.validate_post_interrupt_images(stopped, first, changed_wal)
        changed_data = layout.FileSnapshot(control, wal, b"q" * layout.DATA_BYTES)
        with self.assertRaisesRegex(check.CheckError, "repaired data image changed"):
            check.validate_post_interrupt_images(stopped, first, changed_data)


class DiagnosticAndStopTests(unittest.TestCase):
    @staticmethod
    def diagnostic_contract() -> check.BuilderDiagnosticContract:
        events = set(check.EVENT_FOR_BOUNDARY.values())
        return check.BuilderDiagnosticContract(
            stdout_by_event={event: f"test stdout {event}".encode() for event in events},
            stderr_by_event={event: f"test stderr {event}".encode() for event in events},
        )

    def test_live_launch_requires_a_staged_executable(self) -> None:
        with self.assertRaisesRegex(check.CheckError, "cannot stat Blood binary"):
            check.run_controller(Path("/not-launched"), check.Boundary.PRE_MARKER)

    def test_archived_builder_records_are_exact_and_post_reply_has_no_stop_line(self) -> None:
        contract = check._require_builder_diagnostics()
        pending = (
            b"MSI_PENDING A=Active xid=4 B=PublicationPending xid=5 "
            b"pending_token_xid=5 pending_token_matches=true prepared_token_matches=true "
            b"certified_start=8304 wal_transaction=2 terminal_lsn=5 end=12472 bytes=4168\n"
        )
        for boundary in (
            check.Boundary.PRE_MARKER,
            check.Boundary.MARKER_UNCERTAIN,
            check.Boundary.MARKER_SYNCED_REPLY_LOST,
        ):
            event = check.EVENT_FOR_BOUNDARY[boundary]
            self.assertEqual(contract.stdout_by_event[event], b"")
            self.assertEqual(
                contract.stderr_by_event[event],
                pending + f"MSI_STOP={event}\n".encode(),
            )
        post_reply = contract.stderr_by_event[
            check.EVENT_FOR_BOUNDARY[check.Boundary.COMMIT_ACKNOWLEDGED]
        ]
        self.assertEqual(
            post_reply,
            pending
            + b"MSI_POST_REPLY A=Active xid=4 B=Idle xid=none certified_end=12472\n",
        )
        self.assertNotIn(b"MSI_STOP", post_reply)

    def test_synthetic_wrong_stop_record_is_rejected(self) -> None:
        contract = self.diagnostic_contract()
        event = check.EVENT_FOR_BOUNDARY[check.Boundary.PRE_MARKER]
        with self.assertRaisesRegex(check.CheckError, "child stderr differs"):
            check.validate_builder_output(
                event,
                contract.stdout_by_event[event],
                b"test stderr for a different hook\n",
                contract,
            )

    def test_self_stop_diagnostic_contract_must_distinguish_each_hook(self) -> None:
        events = set(check.EVENT_FOR_BOUNDARY.values())
        contract = check.BuilderDiagnosticContract(
            stdout_by_event={event: b"" for event in events},
            stderr_by_event={event: b"" for event in events},
        )
        with self.assertRaisesRegex(check.CheckError, "nonempty and event-specific"):
            check.validate_builder_output(
                check.EVENT_FOR_BOUNDARY[check.Boundary.PRE_MARKER],
                b"",
                b"",
                contract,
            )

    def test_kernel_stop_signal_mismatch_is_rejected(self) -> None:
        status = SimpleNamespace(
            si_pid=123,
            si_code=os.CLD_STOPPED,
            si_status=signal.SIGTSTP,
        )
        with self.assertRaisesRegex(check.CheckError, "expected SIGSTOP"):
            check._wait_status_state(status, "synthetic-boundary")

    def test_stalled_peer_times_out_without_a_partial_success(self) -> None:
        controller, silent_peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        controller.setblocking(False)
        try:
            with self.assertRaisesRegex(check.CheckError, "timed out waiting for ReadyForQuery"):
                check._read_ready_response(controller, 0.02, "synthetic stalled peer")
        finally:
            controller.close()
            silent_peer.close()

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux waitid semantics")
    def test_direct_child_sigstop_is_observed_then_sigkilled_and_reaped(self) -> None:
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os, signal, time; os.kill(os.getpid(), signal.SIGSTOP); time.sleep(20)",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        pipes = check._PipeCollector(child)
        try:
            check._wait_for_kernel_sigstop(child, pipes, "synthetic-boundary", 2.0)
            returncode, killed = check._kill_and_reap(child, pipes, 2.0)
            self.assertTrue(killed)
            self.assertEqual(returncode, -signal.SIGKILL)
        finally:
            pipes.close()
            if child.poll() is None:
                child.kill()
                child.wait(timeout=2)


    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux waitid semantics")
    def test_no_stop_times_out_and_cleanup_reaps_child(self) -> None:
        child = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(20)"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        pipes = check._PipeCollector(child)
        try:
            with self.assertRaisesRegex(check.CheckError, "did not enter SIGSTOP"):
                check._wait_for_kernel_sigstop(child, pipes, "synthetic-timeout", 0.03)
            returncode, killed = check._kill_and_reap(child, pipes, 2.0)
            self.assertTrue(killed)
            self.assertEqual(returncode, -signal.SIGKILL)
        finally:
            pipes.close()
            if child.poll() is None:
                child.kill()
                child.wait(timeout=2)


    def test_reopener_capture_is_bounded_and_preserves_exact_output(self) -> None:
        with tempfile.TemporaryDirectory(prefix="multisession-command-test-") as temporary:
            root = Path(temporary) / "root"
            root.mkdir(mode=0o700)
            trace = check.ControllerTrace(
                check.Boundary.PRE_MARKER,
                check.EVENT_FOR_BOUNDARY[check.Boundary.PRE_MARKER],
            )
            capture = check._run_bounded_command(
                (
                    sys.executable,
                    "-c",
                    "import os; os.write(1, b'MSL_RECOVERED_END=8304\\n')",
                ),
                root,
                2.0,
                trace,
            )
        self.assertEqual(capture.stdout, b"MSL_RECOVERED_END=8304\n")
        self.assertEqual(capture.stderr, b"")
        self.assertEqual(check.parse_recovered_end(capture.stdout), 8304)
        self.assertEqual(len(trace.reopen_captures), 1)

    def test_reopener_timeout_kills_and_records_the_direct_child(self) -> None:
        with tempfile.TemporaryDirectory(prefix="multisession-timeout-test-") as temporary:
            root = Path(temporary) / "root"
            root.mkdir(mode=0o700)
            trace = check.ControllerTrace(
                check.Boundary.PRE_MARKER,
                check.EVENT_FOR_BOUNDARY[check.Boundary.PRE_MARKER],
            )
            with self.assertRaisesRegex(check.CheckError, "reopener exceeded"):
                check._run_bounded_command(
                    (sys.executable, "-c", "import time; time.sleep(20)"),
                    root,
                    0.03,
                    trace,
                )
        self.assertEqual(len(trace.reopen_captures), 1)
        self.assertEqual(trace.reopen_captures[0].returncode, -signal.SIGKILL)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux waitid semantics")
    def test_reported_stop_without_kernel_sigstop_times_out_and_reaps_child(self) -> None:
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os, time; os.write(2, b'synthetic-stop-report\\n'); time.sleep(20)",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        pipes = check._PipeCollector(child)
        try:
            deadline = time.monotonic() + 2.0
            while not pipes.stderr and time.monotonic() < deadline:
                pipes.drain(0.01)
            self.assertEqual(bytes(pipes.stderr), b"synthetic-stop-report\n")
            with self.assertRaisesRegex(check.CheckError, "did not enter SIGSTOP"):
                check._wait_for_kernel_sigstop(child, pipes, "synthetic-boundary", 0.03)
            returncode, killed = check._kill_and_reap(child, pipes, 2.0)
            self.assertTrue(killed)
            self.assertEqual(returncode, -signal.SIGKILL)
        finally:
            pipes.close()
            if child.poll() is None:
                child.kill()
                child.wait(timeout=2)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux waitid semantics")
    def test_child_exit_before_stop_is_rejected_and_reaped(self) -> None:
        child = subprocess.Popen(
            [sys.executable, "-c", "pass"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        pipes = check._PipeCollector(child)
        try:
            with self.assertRaisesRegex(check.CheckError, "exited with status 0"):
                check._wait_for_kernel_sigstop(child, pipes, "synthetic-early-exit", 2.0)
            self.assertEqual(child.wait(timeout=2), 0)
            pipes.finish(2.0)
        finally:
            pipes.close()


if __name__ == "__main__":
    unittest.main()
