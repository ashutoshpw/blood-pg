from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
from types import SimpleNamespace
from unittest.mock import patch
import unittest

import check as guest_restart


def command_reply(command: str, status: str) -> bytes:
    payload = command.encode("ascii") + b"\0"
    complete = b"C" + struct.pack("!I", len(payload) + 4) + payload
    ready = b"Z" + struct.pack("!I", 5) + status.encode("ascii")
    return complete + ready


def committed_seed_replies() -> bytes:
    responses = (
        ("CREATE TABLE", "I"),
        ("INSERT 0 1", "I"),
        ("BEGIN", "T"),
        ("UPDATE 1", "T"),
        ("CREATE TABLE", "T"),
        ("INSERT 0 1", "T"),
        ("COMMIT", "I"),
    )
    return b"".join(command_reply(command, status) for command, status in responses)


def interrupted_seed_prefix() -> bytes:
    return committed_seed_replies()[: -len(command_reply("COMMIT", "I"))]


def commit_stop_line(event: str, prefix: bytes | None = None) -> bytes:
    response_prefix = interrupted_seed_prefix() if prefix is None else prefix
    marker_size = len(f"STOP {event}\n".encode("ascii"))
    return (
        f"BPG:COMMIT-STOPPED:{event}:pid=42:state=T:stdout={len(response_prefix)}:"
        f"stderr={marker_size}\n"
    ).encode("ascii")


def partial_repair_stop_line(
    *, pid: int = 42, stdout_bytes: int = 0, event: str = "partial_repair_write"
) -> bytes:
    marker_size = len(guest_restart.PARTIAL_REPAIR_STOP_STDERR)
    return (
        f"BPG:PARTIAL-REPAIR-STOPPED:{event}:pid={pid}:state=T:stdout={stdout_bytes}:"
        f"stderr={marker_size}\n"
    ).encode("ascii")


def partial_publication_stop_line(
    event: str,
    prefix: bytes | None = None,
    *,
    pid: int = 42,
    state: str = "T",
) -> bytes:
    response_prefix = interrupted_seed_prefix() if prefix is None else prefix
    marker_size = len(guest_restart.PARTIAL_PUBLICATION_STOP_STDERR[event])
    return (
        f"BPG:PARTIAL-PUBLICATION-STOPPED:{event}:pid={pid}:state={state}:"
        f"stdout={len(response_prefix)}:stderr={marker_size}\n"
    ).encode("ascii")


def frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def select_response(table_oid: int, first: int, second: int) -> bytes:
    descriptor = bytearray(struct.pack("!H", 2))
    for name, attribute in ((b"id", 1), (b"amount", 2)):
        descriptor.extend(name + b"\0")
        descriptor.extend(struct.pack("!IhIhih", table_oid, attribute, 23, 4, -1, 0))
    row = bytearray(struct.pack("!H", 2))
    for value in (str(first).encode("ascii"), str(second).encode("ascii")):
        row.extend(struct.pack("!i", len(value)))
        row.extend(value)
    return (
        frame(b"T", bytes(descriptor))
        + frame(b"D", bytes(row))
        + frame(b"C", b"SELECT 1\0")
        + frame(b"Z", b"I")
    )


def recovery_observation(state: guest_restart.ledger.RecoveryState) -> guest_restart.ledger.RecoveryObservation:
    if state is guest_restart.ledger.RecoveryState.PUBLISHED:
        return guest_restart.ledger.RecoveryObservation(
            items=select_response(16_384, 7, 80),
            created=select_response(16_385, 9, 90),
        )
    missing_created = (
        b"SERROR\0VERROR\0C42P01\0Mrelation \"created\" does not exist\0P15\0\0"
    )
    return guest_restart.ledger.RecoveryObservation(
        items=select_response(16_384, 7, 70),
        created=frame(b"E", missing_created) + frame(b"Z", b"I"),
    )


def uncertain_operations() -> tuple[guest_restart.ledger.OperationResponse, ...]:
    setup = (
        ("CREATE TABLE", "I"),
        ("INSERT 0 1", "I"),
        ("BEGIN", "T"),
        ("UPDATE 1", "T"),
        ("CREATE TABLE", "T"),
        ("INSERT 0 1", "T"),
    )
    return tuple(
        guest_restart.ledger.OperationResponse(name, command_reply(command, status))
        for name, (command, status) in zip(guest_restart.ledger.OPERATION_PREFIX, setup, strict=True)
    ) + (guest_restart.ledger.OperationResponse("commit", b"", disconnected_after=True),)


def uncertain_ledger_report(
    first: guest_restart.ledger.RecoveryState,
    second: guest_restart.ledger.RecoveryState,
) -> guest_restart.ledger.LedgerReport:
    return guest_restart.ledger.evaluate_process_run(
        guest_restart.ledger.ProcessRun(
            guest_restart.ledger.Outcome.MARKER_UNCERTAIN,
            uncertain_operations(),
            (recovery_observation(first), recovery_observation(second)),
        )
    )


def fake_guest_with_reads(*chunks: bytes) -> guest_restart.QemuGuest:
    guest = object.__new__(guest_restart.QemuGuest)
    guest.serial = bytearray()
    remaining = iter(chunks)

    def read_more() -> None:
        try:
            guest.serial.extend(next(remaining))
        except StopIteration as error:
            raise guest_restart.GuestRestartError("test serial stream closed") from error

    guest._read_more = read_more
    return guest


class GuestRestartControllerTests(unittest.TestCase):
    def test_guest_hex_image_capture_requires_ascii_hex_and_exact_file_length(self) -> None:
        image = bytes((index % 251 for index in range(guest_restart.DATA_BYTES)))
        hex_image = image.hex()
        wrapped = b"\n".join(
            hex_image[start : start + 120].encode("ascii")
            for start in range(0, len(hex_image), 120)
        )
        self.assertEqual(guest_restart.decode_data_hex(wrapped, "before"), image)
        for invalid in (wrapped[:-1] + b"z", wrapped[:-2], b"BPG:FAIL:bad\n"):
            with self.subTest(invalid_tail=invalid[-16:]), self.assertRaises(guest_restart.GuestRestartError):
                guest_restart.decode_data_hex(invalid, "before")

    def test_partial_repair_stop_requires_exact_event_state_marker_and_no_sql_output(self) -> None:
        stop_line = partial_repair_stop_line()
        self.assertEqual(
            guest_restart.validate_partial_repair_stop(b"", stop_line),
            {
                "event": "partial_repair_write",
                "pid": 42,
                "state": "T",
                "stdout_bytes": 0,
                "stderr_bytes": len(guest_restart.PARTIAL_REPAIR_STOP_STDERR),
            },
        )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "SQL bytes"):
            guest_restart.validate_partial_repair_stop(b"C\x00\x00\x00", stop_line)
        for invalid in (
            partial_repair_stop_line(event="after_repair_write"),
            stop_line.replace(b"state=T", b"state=R"),
            stop_line.replace(b"stdout=0", b"stdout=1"),
            stop_line.replace(
                f"stderr={len(guest_restart.PARTIAL_REPAIR_STOP_STDERR)}".encode(), b"stderr=0"
            ),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(guest_restart.GuestRestartError):
                guest_restart.validate_partial_repair_stop(b"", invalid)

    def test_partial_publication_stop_requires_exact_event_marker_and_six_sql_replies(self) -> None:
        clean = committed_seed_replies()
        prefix = interrupted_seed_prefix()
        for event in guest_restart.PARTIAL_PUBLICATION_EVENTS:
            marker = guest_restart.PARTIAL_PUBLICATION_STOP_STDERR[event]
            operations, stopped = guest_restart.validate_partial_publication_stop(
                prefix,
                partial_publication_stop_line(event, prefix),
                marker,
                event,
                clean,
            )
            self.assertEqual(len(operations), 7)
            self.assertEqual(
                tuple(operation.operation for operation in operations[:6]),
                guest_restart.ledger.OPERATION_PREFIX,
            )
            self.assertEqual(operations[-1].raw, b"")
            self.assertTrue(operations[-1].disconnected_after)
            self.assertEqual(stopped["event"], event)
            self.assertEqual(stopped["state"], "T")
            self.assertEqual(stopped["response_count"], 6)
            self.assertEqual(stopped["stop_marker"], marker.decode("ascii").rstrip("\n"))

            for invalid_marker in (marker[:-1] + b"\0", marker + b"extra"):
                with self.subTest(event=event, marker=invalid_marker), self.assertRaisesRegex(
                    guest_restart.GuestRestartError, "marker bytes differ"
                ):
                    guest_restart.validate_partial_publication_stop(
                        prefix,
                        partial_publication_stop_line(event, prefix),
                        invalid_marker,
                        event,
                        clean,
                    )
            for invalid_line in (
                partial_publication_stop_line(event, prefix, state="R"),
                partial_publication_stop_line("partial_body_write" if event == "partial_wal_write" else "partial_wal_write", prefix),
                partial_publication_stop_line(event, prefix).replace(
                    f"stderr={len(marker)}".encode(), b"stderr=0"
                ),
            ):
                with self.subTest(event=event, line=invalid_line), self.assertRaises(
                    guest_restart.GuestRestartError
                ):
                    guest_restart.validate_partial_publication_stop(
                        prefix, invalid_line, marker, event, clean
                    )

        for invalid_prefix in (
            prefix + command_reply("COMMIT", "I"),
            prefix[:-len(command_reply("INSERT 0 1", "T"))],
            prefix[: -1],
        ):
            with self.subTest(invalid_prefix=invalid_prefix[-16:]), self.assertRaises(
                guest_restart.GuestRestartError
            ):
                guest_restart.validate_partial_publication_stop(
                    invalid_prefix,
                    partial_publication_stop_line("partial_wal_write", invalid_prefix),
                    guest_restart.PARTIAL_PUBLICATION_STOP_STDERR["partial_wal_write"],
                    "partial_wal_write",
                    clean,
                )

    def test_partial_publication_input_is_checked_separately_from_stop_output(self) -> None:
        digest = hashlib.sha256(b"six SQL operations and COMMIT").hexdigest()
        line = f"BPG:PARTIAL-PUBLICATION-INPUT:28:{digest}\n".encode("ascii")
        self.assertEqual(
            guest_restart.validate_partial_publication_input(
                line, expected_bytes=28, expected_sha256=digest
            ),
            {"bytes": 28, "sha256": digest, "checked_separately_from_stop_output": True},
        )
        for invalid in (
            line.replace(b":28:", b":27:"),
            line.replace(digest.encode(), b"0" * 64),
            line.replace(b"28", b"x", 1),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(guest_restart.GuestRestartError):
                guest_restart.validate_partial_publication_input(
                    invalid, expected_bytes=28, expected_sha256=digest
                )

    def test_partial_publication_layout_checks_strict_wal_and_ambiguous_body_prefixes(self) -> None:
        old_control = bytes(guest_restart.check_linux.CONTROL_BYTES)
        old_data = bytes(guest_restart.DATA_BYTES)
        old_wal = b"pinned old WAL"
        committed_control = bytearray(old_control)
        slot = guest_restart.PARTIAL_PUBLICATION_SLOT
        committed_control[slot : slot + 8] = bytes(range(1, 9))
        committed_control[slot + 11] = 12
        marker_offset = slot + guest_restart.linux_partial_check.CONTROL_SLOT_BYTES - 1
        committed_control[marker_offset] = 0xA5
        committed_wal = old_wal + bytes(range(1, 100))
        old_layout = SimpleNamespace(control=old_control, wal=old_wal, data=old_data)
        committed_layout = SimpleNamespace(
            control=bytes(committed_control), wal=committed_wal, data=b"c" * guest_restart.DATA_BYTES
        )

        wal_result = guest_restart.validate_partial_publication_layout(
            "partial_wal_write",
            old_layout,
            committed_layout,
            old_control,
            committed_wal[: len(old_wal) + 37],
            old_data,
        )
        self.assertEqual(wal_result["observed_wal_append_prefix_bytes"], 37)
        self.assertIn("file-size delta", wal_result["byte_evidence"])

        body_result = guest_restart.validate_partial_publication_layout(
            "partial_body_write",
            old_layout,
            committed_layout,
            bytes(committed_control[: slot + 11] + old_control[slot + 11 :]),
            committed_wal,
            old_data,
        )
        self.assertEqual(body_result["image_equivalent_prefix_lengths"], list(range(8, 12)))
        self.assertEqual(
            body_result["actual_syscall_byte_count"], "not measured by this file-image comparison"
        )

        with self.assertRaisesRegex(guest_restart.GuestRestartError, "marker"):
            bad_control = bytearray(committed_control[: slot + 11] + old_control[slot + 11 :])
            bad_control[marker_offset] = 0xA5
            guest_restart.validate_partial_publication_layout(
                "partial_body_write",
                old_layout,
                committed_layout,
                bytes(bad_control),
                committed_wal,
                old_data,
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "direct prefix"):
            guest_restart.validate_partial_publication_layout(
                "partial_wal_write",
                old_layout,
                committed_layout,
                old_control,
                old_wal + b"x" + committed_wal[len(old_wal) + 1 : len(old_wal) + 37],
                old_data,
            )

    def test_partial_publication_reboot_comparison_keeps_identical_data_separate_from_metadata(self) -> None:
        old_control = bytes(guest_restart.check_linux.CONTROL_BYTES)
        old_wal = b"native old WAL"
        old_data = b"o" * guest_restart.DATA_BYTES
        reboot_data = b"r" * guest_restart.DATA_BYTES
        complete_control_mutable = bytearray(old_control)
        slot = guest_restart.PARTIAL_PUBLICATION_SLOT
        complete_control_mutable[slot : slot + 8] = bytes(range(1, 9))
        complete_control_mutable[slot + 11] = 12
        complete_control_mutable[slot + 39] = 0xA5
        complete_control = bytes(complete_control_mutable)
        complete_wal = old_wal + bytes(range(1, 80))
        complete_data = b"c" * guest_restart.DATA_BYTES
        old_layout = SimpleNamespace(control=old_control, wal=old_wal, data=old_data)
        complete_layout = SimpleNamespace(control=complete_control, wal=complete_wal, data=complete_data)

        stopped_wal = complete_wal[: len(old_wal) + 3]
        wal_result = guest_restart.compare_partial_publication_reboot_files(
            "partial_wal_write",
            {"control": old_control, "wal": stopped_wal, "data": reboot_data},
            {"control": old_control, "wal": old_wal, "data": reboot_data},
            old_layout,
            complete_layout,
            old_data,
            complete_data,
        )
        self.assertTrue(wal_result["files"]["data"]["matches_stopped_guest"])
        self.assertFalse(wal_result["files"]["data"]["matches_native_old"])
        self.assertFalse(wal_result["files"]["data"]["matches_native_complete"])
        self.assertFalse(wal_result["files"]["wal"]["matches_stopped_guest"])
        self.assertTrue(wal_result["files"]["wal"]["matches_native_old"])
        self.assertEqual(
            wal_result["target_file_relationship"],
            "exact native old file image is present; stopped-guest image is absent",
        )

        stopped_control = complete_control[: slot + 4] + old_control[slot + 4 :]
        body_result = guest_restart.compare_partial_publication_reboot_files(
            "partial_body_write",
            {"control": stopped_control, "wal": complete_wal, "data": reboot_data},
            {"control": old_control, "wal": complete_wal, "data": reboot_data},
            old_layout,
            complete_layout,
            old_data,
            complete_data,
        )
        self.assertTrue(body_result["files"]["data"]["matches_stopped_guest"])
        self.assertFalse(body_result["files"]["control"]["matches_stopped_guest"])
        self.assertTrue(body_result["files"]["control"]["matches_native_old"])
        self.assertTrue(body_result["files"]["wal"]["matches_stopped_guest"])
        self.assertTrue(body_result["files"]["wal"]["matches_native_complete"])

        unrelated_control = old_control[:100] + b"\x01" + old_control[101:]
        unrelated_result = guest_restart.compare_partial_publication_reboot_files(
            "partial_body_write",
            {"control": stopped_control, "wal": complete_wal, "data": reboot_data},
            {"control": unrelated_control, "wal": complete_wal, "data": reboot_data},
            old_layout,
            complete_layout,
            old_data,
            complete_data,
        )
        self.assertEqual(unrelated_result["files"]["control"]["exact_matches"], [])
        self.assertEqual(
            unrelated_result["target_file_relationship"],
            "new-boot file matches none of the exact known images",
        )

        synced_result = guest_restart.compare_partial_publication_reboot_files(
            "partial_wal_write",
            {"control": old_control, "wal": stopped_wal, "data": reboot_data},
            {"control": old_control, "wal": stopped_wal, "data": reboot_data},
            old_layout,
            complete_layout,
            old_data,
            complete_data,
        )
        self.assertTrue(synced_result["target_file_matches_stopped_guest"])
        self.assertEqual(
            synced_result["target_file_relationship"],
            "exact stopped-guest file image is present on new boot",
        )

    def test_partial_publication_reopens_require_the_pinned_old_image_twice(self) -> None:
        old = bytes((index % 237) + 1 for index in range(guest_restart.DATA_BYTES))
        committed = bytes((index % 239) + 1 for index in range(guest_restart.DATA_BYTES))
        # Use the pinned image itself as the native reference and verify both full bytes.
        with patch.object(guest_restart, "EXPECTED_UNPUBLISHED_DATA_SHA256", hashlib.sha256(old).hexdigest()):
            result = guest_restart.validate_partial_publication_reopens(old, old, old, old, old)
            self.assertTrue(result["both_reopens_match_old_native_reference"])
            with self.assertRaisesRegex(guest_restart.GuestRestartError, "first clean recovery reopen"):
                guest_restart.validate_partial_publication_reopens(old, old, committed, old, old)
            with self.assertRaisesRegex(guest_restart.GuestRestartError, "second clean recovery reopen"):
                guest_restart.validate_partial_publication_reopens(old, old, old, committed, old)

    def test_partial_repair_prefix_matches_exact_clean_prefix_and_unchanged_suffix(self) -> None:
        before = bytes(guest_restart.DATA_BYTES)
        clean = bytes((index % 239) + 1 for index in range(guest_restart.DATA_BYTES))
        prefix_length = 317
        intermediate = clean[:prefix_length] + before[prefix_length:]
        self.assertEqual(
            guest_restart.validate_partial_repair_prefix(before, intermediate, clean),
            (prefix_length,),
        )
        for invalid in (
            before,
            clean,
            clean[:prefix_length] + b"\x01" + before[prefix_length + 1 :],
            clean[: guest_restart.PARTIAL_REPAIR_WRITE_REQUEST_CAP + 1]
            + before[guest_restart.PARTIAL_REPAIR_WRITE_REQUEST_CAP + 1 :],
        ):
            with self.subTest(invalid_prefix=invalid[:4]), self.assertRaises(
                guest_restart.GuestRestartError
            ):
                guest_restart.validate_partial_repair_prefix(before, invalid, clean)

    def test_partial_image_equivalence_ranges_do_not_report_syscall_counts(self) -> None:
        self.assertEqual(
            guest_restart.integer_ranges((88, 89, 90, 1021)),
            ((88, 90), (1021, 1021)),
        )
        self.assertEqual(guest_restart.integer_ranges(()), ())

    def test_partial_repair_reopens_distinguish_unchanged_clean_input_from_repair(self) -> None:
        clean = bytes((index % 239) + 1 for index in range(guest_restart.DATA_BYTES))
        zero = bytes(guest_restart.DATA_BYTES)

        unchanged = guest_restart.validate_partial_repair_reopens(clean, clean, clean, clean)
        self.assertEqual(unchanged["classification"], "already_clean_unchanged")
        self.assertTrue(unchanged["restart_input_matches_clean_reference"])
        self.assertFalse(unchanged["first_reopen_changed_restart_input"])

        repaired = guest_restart.validate_partial_repair_reopens(zero, clean, clean, clean)
        self.assertEqual(repaired["classification"], "observed_repair_transition")
        self.assertFalse(repaired["restart_input_matches_clean_reference"])
        self.assertTrue(repaired["first_reopen_changed_restart_input"])

    def test_native_clean_reference_rejects_stable_wrong_data_across_both_reopens(self) -> None:
        wrong_data = bytes(guest_restart.DATA_BYTES)
        layout = SimpleNamespace(control=b"stable-control", wal=b"stable-wal", data=wrong_data)
        published = recovery_observation(guest_restart.ledger.RecoveryState.PUBLISHED)
        reopen_responses = published.items + published.created

        with tempfile.TemporaryDirectory() as temporary:
            with (
                patch.object(guest_restart.check_linux, "_create_empty_root"),
                patch.object(
                    guest_restart.check_linux,
                    "run_child",
                    side_effect=(committed_seed_replies(), reopen_responses, reopen_responses),
                ),
                patch.object(guest_restart.check_linux, "read_layout", side_effect=(layout, layout, layout)),
            ):
                with self.assertRaisesRegex(
                    guest_restart.GuestRestartError,
                    "native clean reference data SHA-256 .* does not match the expected clean image",
                ):
                    guest_restart.native_clean_reference(
                        Path("/private/pinned-probe"),
                        Path(temporary),
                        guest_restart.EXPECTED_REOPEN_DATA_SHA256,
                    )

    def test_data_image_measurement_rejects_mismatched_captured_bytes(self) -> None:
        image = bytes(guest_restart.DATA_BYTES)
        measurement = guest_restart.DataMeasurement(
            "before", guest_restart.sha256_bytes(image), guest_restart.DATA_BYTES
        )
        guest_restart.validate_data_image(measurement, image, "pre-write")
        altered = image[:-1] + b"\x01"
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "differs from guest measurement"):
            guest_restart.validate_data_image(measurement, altered, "pre-write")

    def test_busybox_cmp_rejects_nul_instead_of_stop_marker_newline(self) -> None:
        busybox = shutil.which("busybox")
        if busybox is None:
            self.skipTest("BusyBox is unavailable for the guest marker regression")
        expected_stop = "STOP after_marker_sync"
        with tempfile.TemporaryDirectory() as temporary:
            expected_file = Path(temporary) / "expected-stop"
            marker_file = Path(temporary) / "probe-stderr"
            generated = subprocess.run(
                [
                    busybox,
                    "sh",
                    "-c",
                    'printf "%s\\n" "$1" > "$2"',
                    "marker",
                    expected_stop,
                    str(expected_file),
                ],
                capture_output=True,
                check=False,
                timeout=5,
            )
            self.assertEqual(generated.returncode, 0, generated.stderr)
            expected_bytes = f"{expected_stop}\n".encode("ascii")
            self.assertEqual(expected_file.read_bytes(), expected_bytes)

            marker_file.write_bytes(expected_bytes)
            exact = subprocess.run(
                [busybox, "cmp", "-s", str(marker_file), str(expected_file)],
                capture_output=True,
                check=False,
                timeout=5,
            )
            self.assertEqual(exact.returncode, 0, exact.stderr)

            marker_file.write_bytes(expected_bytes[:-1] + b"\0")
            legacy = subprocess.run(
                [
                    busybox,
                    "sh",
                    "-c",
                    'observed=$("$0" cat "$1"); [ "$observed" = "$2" ]',
                    busybox,
                    str(marker_file),
                    expected_stop,
                ],
                capture_output=True,
                check=False,
                timeout=5,
            )
            self.assertEqual(legacy.returncode, 0, legacy.stderr)
            rejected = subprocess.run(
                [busybox, "cmp", "-s", str(marker_file), str(expected_file)],
                capture_output=True,
                check=False,
                timeout=5,
            )
            self.assertEqual(rejected.returncode, 1, rejected.stderr)

    def test_commit_interrupt_accepts_exact_pre_marker_after_write_and_post_sync_stops(self) -> None:
        for event in guest_restart.COMMIT_INTERRUPT_EVENTS:
            with self.subTest(event=event):
                operations, stopped = guest_restart.validate_commit_interrupt_stop(
                    interrupted_seed_prefix(), commit_stop_line(event), event
                )
                self.assertEqual(len(operations), 7)
                self.assertEqual(tuple(item.operation for item in operations[:6]), guest_restart.ledger.OPERATION_PREFIX)
                self.assertEqual(operations[-1].raw, b"")
                self.assertTrue(operations[-1].disconnected_after)
                self.assertEqual(stopped["event"], event)
                self.assertEqual(stopped["state"], "T")
                self.assertEqual(stopped["response_count"], 6)

    def test_commit_interrupt_rejects_wrong_event_state_and_capture_length(self) -> None:
        event = "before_marker_write"
        prefix = interrupted_seed_prefix()
        valid = commit_stop_line(event, prefix)
        marker_size = len(f"STOP {event}\n".encode("ascii"))
        for invalid_line in (
            valid.replace(b"before_marker_write", b"after_marker_sync"),
            valid.replace(b"state=T", b"state=R"),
            valid.replace(f"stdout={len(prefix)}".encode(), b"stdout=1"),
            valid.replace(f"stderr={marker_size}".encode(), b"stderr=0"),
        ):
            with self.subTest(invalid_line=invalid_line), self.assertRaises(
                guest_restart.GuestRestartError
            ):
                guest_restart.validate_commit_interrupt_stop(prefix, invalid_line, event)
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "stop status is not ASCII"):
            guest_restart.validate_commit_interrupt_stop(prefix, b"\xff\n", event)

    def test_commit_interrupt_rejects_missing_extra_and_partial_commit_responses(self) -> None:
        event = "after_marker_sync"
        prefix = interrupted_seed_prefix()
        missing = prefix[: -len(command_reply("INSERT 0 1", "T"))]
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "expected 6 ReadyForQuery"):
            guest_restart.validate_commit_interrupt_stop(
                missing, commit_stop_line(event, missing), event
            )
        for extra in (command_reply("COMMIT", "I"), b"C\x00\x00"):
            extended = prefix + extra
            with self.subTest(extra=extra), self.assertRaisesRegex(
                guest_restart.GuestRestartError, "exactly six valid SQL responses with no COMMIT bytes"
            ):
                guest_restart.validate_commit_interrupt_stop(
                    extended, commit_stop_line(event, extended), event
                )

    def test_marker_uncertain_ledger_accepts_both_states_and_uses_sql_state_for_image(self) -> None:
        for state, expected_digest in (
            (
                guest_restart.ledger.RecoveryState.UNPUBLISHED,
                guest_restart.EXPECTED_UNPUBLISHED_DATA_SHA256,
            ),
            (
                guest_restart.ledger.RecoveryState.PUBLISHED,
                guest_restart.EXPECTED_REOPEN_DATA_SHA256,
            ),
        ):
            with self.subTest(state=state):
                report = uncertain_ledger_report(state, state)
                self.assertIs(report.outcome, guest_restart.ledger.Outcome.MARKER_UNCERTAIN)
                self.assertIs(report.recovered_state, state)
                self.assertFalse(report.commit_acknowledged)
                self.assertEqual(report.recovery_pass_count, 2)
                first = guest_restart.DataMeasurement("after1", expected_digest, guest_restart.DATA_BYTES)
                second = guest_restart.DataMeasurement("after2", expected_digest, guest_restart.DATA_BYTES)
                selected = guest_restart.validate_commit_interrupt_image(report.recovered_state, first, second)
                self.assertEqual(selected, expected_digest)

                wrong = "e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c"
                for bad_first, bad_second, label in (
                    (wrong, expected_digest, "first recovery reopen"),
                    (expected_digest, wrong, "second recovery reopen"),
                ):
                    with self.subTest(state=state, label=label), self.assertRaisesRegex(
                        guest_restart.GuestRestartError, label
                    ):
                        guest_restart.validate_commit_interrupt_image(
                            report.recovered_state,
                            guest_restart.DataMeasurement("after1", bad_first, guest_restart.DATA_BYTES),
                            guest_restart.DataMeasurement("after2", bad_second, guest_restart.DATA_BYTES),
                        )

    def test_marker_uncertain_ledger_rejects_partial_and_drifting_reopens(self) -> None:
        published = guest_restart.ledger.RecoveryState.PUBLISHED
        unpublished = guest_restart.ledger.RecoveryState.UNPUBLISHED
        with self.assertRaisesRegex(guest_restart.ledger.LedgerMismatch, "repeated recovery changed"):
            uncertain_ledger_report(published, unpublished)

        partial = recovery_observation(published)
        partial = guest_restart.ledger.RecoveryObservation(
            items=partial.items,
            created=recovery_observation(unpublished).created,
        )
        with self.assertRaisesRegex(guest_restart.ledger.LedgerMismatch, "partial cross-table visibility"):
            guest_restart.ledger.evaluate_process_run(
                guest_restart.ledger.ProcessRun(
                    guest_restart.ledger.Outcome.MARKER_UNCERTAIN,
                    uncertain_operations(),
                    (partial, partial),
                )
            )

    def test_commit_interrupt_kills_only_after_stop_and_prefix_validation(self) -> None:
        class FakeGuest:
            killed = False

            def kill_direct_child(self, *, require_live: bool) -> int:
                self.killed = True
                self.assert_require_live = require_live
                return -9

        event = "before_marker_write"
        guest = FakeGuest()
        operations, stopped, status = guest_restart.validate_and_stop_during_commit(
            guest, interrupted_seed_prefix(), commit_stop_line(event), event
        )
        self.assertTrue(guest.killed)
        self.assertTrue(guest.assert_require_live)
        self.assertEqual(status, -9)
        self.assertEqual(stopped["state"], "T")
        self.assertEqual(operations[-1].raw, b"")

        invalid_guest = FakeGuest()
        with self.assertRaises(guest_restart.GuestRestartError):
            guest_restart.validate_and_stop_during_commit(
                invalid_guest, interrupted_seed_prefix(), commit_stop_line(event).replace(b"state=T", b"state=R"), event
            )
        self.assertFalse(invalid_guest.killed)

    def test_commit_interrupt_stage_rejects_serial_bytes_after_stop_report(self) -> None:
        source = Path(guest_restart.__file__).read_text(encoding="utf-8")
        stop_line = source.index("stop_line = bytes(seed.serial[stop_start:stop_end])")
        trailing_check = source.index("if seed.serial[stop_end:]:", stop_line)
        kill = source.index("validate_and_stop_during_commit(", trailing_check)
        self.assertLess(stop_line, trailing_check)
        self.assertLess(trailing_check, kill)

    def test_extract_phase_preserves_binary_reply_and_skips_earlier_newline(self) -> None:
        reply = b"\x00Z\n\xff\x00"
        serial = b"kernel\nBPG:SQL-BEGIN:reopen1\n" + reply + b"BPG:SQL-END:reopen1:0\n"
        self.assertEqual(guest_restart.extract_phase(serial, "reopen1"), reply)

    def test_wait_for_reports_complete_fragmented_failure_line(self) -> None:
        guest = fake_guest_with_reads(
            b"BPG:FAIL:comm",
            b"it-stop-marker\n",
            b"BPG:PHASE-COMPLETE:seed\n",
        )
        with self.assertRaisesRegex(
            guest_restart.GuestRestartError,
            "guest init reported BPG:FAIL:commit-stop-marker",
        ):
            guest.wait_for(b"BPG:PHASE-COMPLETE:seed\n")

    def test_wait_for_fails_closed_when_truncated_failure_precedes_success_marker(self) -> None:
        for later_success in (b"BPG:PHASE-COMPLETE:seed\n", b"BPG:COMMIT-STOPPED:"):
            with self.subTest(later_success=later_success):
                guest = fake_guest_with_reads(b"BPG:FAIL:comm", later_success)
                with self.assertRaisesRegex(
                    guest_restart.GuestRestartError,
                    "failure line was truncated before a later success marker",
                ):
                    guest.wait_for(later_success)

    def test_wait_for_fails_closed_when_fragmented_failure_line_truncates(self) -> None:
        guest = fake_guest_with_reads(b"BPG:FAIL:comm")
        with self.assertRaisesRegex(
            guest_restart.GuestRestartError,
            "failure line was truncated",
        ):
            guest.wait_for(b"BPG:PHASE-COMPLETE:seed\n")

    def test_extract_phase_rejects_nonzero_probe_exit(self) -> None:
        serial = b"BPG:SQL-BEGIN:seed\nBPG:SQL-END:seed:1\n"
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "status b'1'"):
            guest_restart.extract_phase(serial, "seed")

    def test_measurement_requires_expected_tag_and_exact_file_size(self) -> None:
        digest = hashlib.sha256(bytes(guest_restart.DATA_BYTES)).hexdigest()
        measured = guest_restart.parse_data_measurement(
            f"BPG:DATA:before:{digest}:{guest_restart.DATA_BYTES}".encode(), "before"
        )
        self.assertEqual(measured.sha256, guest_restart.ZERO_DATA_SHA256)
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "expected 65536"):
            guest_restart.parse_data_measurement(f"BPG:DATA:before:{digest}:65535".encode(), "before")

    def test_repair_reopens_match_clean_reference_and_reject_wrong_digest(self) -> None:
        before = guest_restart.DataMeasurement("before", guest_restart.ZERO_DATA_SHA256, guest_restart.DATA_BYTES)
        repaired = guest_restart.EXPECTED_REOPEN_DATA_SHA256
        after1 = guest_restart.DataMeasurement("after1", repaired, guest_restart.DATA_BYTES)
        after2 = guest_restart.DataMeasurement("after2", repaired, guest_restart.DATA_BYTES)
        guest_restart.validate_repair(before, after1, after2)

        wrong_but_stable = "e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c"
        self.assertNotEqual(wrong_but_stable, repaired)
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "independent clean reference"):
            guest_restart.validate_repair(
                before,
                guest_restart.DataMeasurement("after1", wrong_but_stable, guest_restart.DATA_BYTES),
                guest_restart.DataMeasurement("after2", wrong_but_stable, guest_restart.DATA_BYTES),
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "second recovery reopen"):
            guest_restart.validate_repair(
                before,
                after1,
                guest_restart.DataMeasurement("after2", wrong_but_stable, guest_restart.DATA_BYTES),
            )

    def test_commit_stop_image_requires_the_exact_reference_on_both_reopens(self) -> None:
        expected = guest_restart.EXPECTED_REOPEN_DATA_SHA256
        first = guest_restart.DataMeasurement("after1", expected, guest_restart.DATA_BYTES)
        second = guest_restart.DataMeasurement("after2", expected, guest_restart.DATA_BYTES)
        guest_restart.validate_recovery_image(first, second)

        wrong = "e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c"
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "first recovery reopen"):
            guest_restart.validate_recovery_image(
                guest_restart.DataMeasurement("after1", wrong, guest_restart.DATA_BYTES), second
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "second recovery reopen"):
            guest_restart.validate_recovery_image(
                first, guest_restart.DataMeasurement("after2", wrong, guest_restart.DATA_BYTES)
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "lowercase SHA-256"):
            guest_restart.validate_recovery_image(first, second, "not-a-digest")

    def test_interrupted_repair_records_dirty_input_and_exact_pre_sync_bytes(self) -> None:
        before = guest_restart.DataMeasurement("before", guest_restart.ZERO_DATA_SHA256, guest_restart.DATA_BYTES)
        intermediate = guest_restart.DataMeasurement(
            "intermediate", guest_restart.EXPECTED_REOPEN_DATA_SHA256, guest_restart.DATA_BYTES
        )
        guest_restart.validate_interrupted_repair(before, intermediate)

        wrong_image = "e37eafd44176c1d18f558d2bef47d6a75b183faf0e71aa9835902414f5254f2c"
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "all-zero"):
            guest_restart.validate_interrupted_repair(
                guest_restart.DataMeasurement("before", wrong_image, guest_restart.DATA_BYTES), intermediate
            )
        after1 = guest_restart.DataMeasurement(
            "after1", guest_restart.EXPECTED_REOPEN_DATA_SHA256, guest_restart.DATA_BYTES
        )
        after2 = guest_restart.DataMeasurement(
            "after2", guest_restart.EXPECTED_REOPEN_DATA_SHA256, guest_restart.DATA_BYTES
        )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "all-zero"):
            guest_restart.validate_repair(
                guest_restart.DataMeasurement("before", wrong_image, guest_restart.DATA_BYTES), after1, after2
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "post-write, pre-sync"):
            guest_restart.validate_interrupted_repair(
                before, guest_restart.DataMeasurement("intermediate", wrong_image, guest_restart.DATA_BYTES)
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "post-write data measurement"):
            guest_restart.validate_interrupted_repair(
                before, guest_restart.DataMeasurement("after1", intermediate.sha256, guest_restart.DATA_BYTES)
            )

    def test_interrupt_stop_requires_exact_event_stopped_state_and_no_sql_output(self) -> None:
        marker_bytes = len(guest_restart.INTERRUPT_STOP_STDERR)
        line = (
            "BPG:INTERRUPT-STOPPED:after_repair_write:pid=42:state=T:stdout=0:"
            f"stderr={marker_bytes}\n"
        ).encode("ascii")
        self.assertEqual(
            guest_restart.validate_interrupt_stop(b"", line),
            {"pid": 42, "state": "T", "stdout_bytes": 0, "stderr_bytes": marker_bytes},
        )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "SQL bytes"):
            guest_restart.validate_interrupt_stop(b"C\x00\x00\x00", line)
        for invalid in (
            line.replace(b"after_repair_write", b"before_repair_write"),
            line.replace(b"state=T", b"state=R"),
            line.replace(b"stdout=0", b"stdout=1"),
            line.replace(f"stderr={marker_bytes}".encode(), b"stderr=0"),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(guest_restart.GuestRestartError):
                guest_restart.validate_interrupt_stop(b"", invalid)

    def test_interrupt_kill_stage_is_recorded_after_successful_direct_qemu_kill(self) -> None:
        source = Path(guest_restart.__file__).read_text(encoding="utf-8")
        request = source.index('set_stage("repair-interrupt-qemu-kill-requested")')
        kill = source.index("interrupted.kill_direct_child(require_live=True)", request)
        stop_evidence = source.index('evidence["repair_interrupt_qemu_stop"] = {', kill)
        completed = source.index('set_stage("repair-interrupt-child-killed")', stop_evidence)
        self.assertLess(request, kill)
        self.assertLess(kill, stop_evidence)
        self.assertLess(stop_evidence, completed)

    def test_seed_acknowledgment_is_parsed_before_guest_kill(self) -> None:
        operations = guest_restart.validate_seed_acknowledgment(committed_seed_replies())
        self.assertEqual(len(operations), 7)
        self.assertEqual(operations[-1].operation, "commit")
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "acknowledgment validation failed"):
            guest_restart.validate_seed_acknowledgment(
                committed_seed_replies()[:-len(command_reply("COMMIT", "I"))]
                + command_reply("ROLLBACK", "I")
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "acknowledgment validation failed"):
            guest_restart.validate_seed_acknowledgment(
                committed_seed_replies()[:-len(command_reply("COMMIT", "I"))]
                + command_reply("COMMIT", "T")
            )

    def test_commit_stop_kills_only_after_complete_idle_commit_validation(self) -> None:
        class FakeGuest:
            killed = False

            def kill_direct_child(self, *, require_live: bool) -> int:
                self.killed = True
                self.assert_require_live = require_live
                return -9

        guest = FakeGuest()
        operations, status = guest_restart.validate_and_stop_after_commit(guest, committed_seed_replies())
        self.assertTrue(guest.killed)
        self.assertTrue(guest.assert_require_live)
        self.assertEqual(status, -9)
        self.assertEqual(operations[-1].operation, "commit")

        invalid_guest = FakeGuest()
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "acknowledgment validation failed"):
            guest_restart.validate_and_stop_after_commit(invalid_guest, committed_seed_replies()[:-1])
        self.assertFalse(invalid_guest.killed)

    def test_stage_evidence_records_schedule_and_ordered_stages(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            workspace = Path(temporary)
            evidence: dict[str, object] = {
                "schedule": guest_restart.COMMIT_STOP_SCHEDULE,
                "stage_history": ["workspace-created"],
            }
            guest_restart._record_stage(workspace, evidence, "seed-commit-stop-child-killed")
            guest_restart._record_stage(workspace, evidence, "completed")
            self.assertEqual((workspace / "stage.txt").read_text(), "completed\n")
            ledger = json.loads((workspace / "ledger.json").read_text())
            self.assertEqual(ledger["schedule"], guest_restart.COMMIT_STOP_SCHEDULE)
            self.assertEqual(
                ledger["stage_history"],
                ["workspace-created", "seed-commit-stop-child-killed", "completed"],
            )

    def test_console_archive_contains_serial_console_character_device(self) -> None:
        archive = guest_restart._console_device_archive()
        header = archive[:110]
        self.assertEqual(header[:6], b"070701")
        mode = int(header[14:22], 16)
        rdev_major = int(header[78:86], 16)
        rdev_minor = int(header[86:94], 16)
        name_size = int(header[94:102], 16)
        name_start = 110
        self.assertEqual(mode, 0o020600)
        self.assertEqual((rdev_major, rdev_minor), (5, 1))
        self.assertEqual(archive[name_start:name_start + name_size], b"dev/console\0")

    def test_qemu_command_explicitly_uses_tcg_and_one_private_block_device(self) -> None:
        command = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed.sock"),
            "seed",
            275,
        )
        self.assertEqual(command[command.index("-machine") + 1], "pc,accel=tcg")
        self.assertEqual(command[command.index("-nic") + 1], "none")
        self.assertEqual(command.count("-drive"), 1)
        self.assertEqual(command.count("-device"), 1)
        self.assertNotIn("-enable-kvm", command)
        self.assertNotIn("-netdev", command)
        self.assertNotIn("-net", command)
        append = command[command.index("-append") + 1]
        self.assertIn("guest_schedule=synced-dirty-repair", append)
        immediate = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed.sock"),
            "seed",
            275,
            guest_restart.COMMIT_STOP_SCHEDULE,
        )
        self.assertIn("guest_schedule=commit-stop", immediate[immediate.index("-append") + 1])
        interrupted = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/interrupt-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/interrupt.sock"),
            "interrupt",
            275,
            guest_restart.RECOVERY_WRITE_INTERRUPT_SCHEDULE,
        )
        self.assertIn(
            "guest_stage=interrupt guest_schedule=recovery-write-interrupt",
            interrupted[interrupted.index("-append") + 1],
        )
        partial_interrupted = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/partial-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/partial.sock"),
            "interrupt",
            275,
            guest_restart.PARTIAL_REPAIR_RESTART_SCHEDULE,
        )
        self.assertIn(
            "guest_stage=interrupt guest_schedule=recovery-partial-write",
            partial_interrupted[partial_interrupted.index("-append") + 1],
        )
        commit_interrupted = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/interrupt-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed.sock"),
            "seed",
            275,
            guest_restart.COMMIT_INTERRUPT_SCHEDULE,
            "before_marker_write",
        )
        self.assertIn(
            "guest_stage=seed guest_schedule=commit-interrupt guest_input_bytes=275 "
            "guest_event=before_marker_write",
            commit_interrupted[commit_interrupted.index("-append") + 1],
        )
        after_marker_write = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/interrupt-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed.sock"),
            "seed",
            275,
            guest_restart.COMMIT_INTERRUPT_SCHEDULE,
            "after_marker_write",
        )
        self.assertIn(
            "guest_event=after_marker_write",
            after_marker_write[after_marker_write.index("-append") + 1],
        )
        partial_publication = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/partial-publication-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed.sock"),
            "seed",
            275,
            guest_restart.PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE,
            partial_event="partial_wal_write",
        )
        self.assertIn(
            "guest_stage=seed guest_schedule=partial-publication-interrupt guest_input_bytes=275 "
            "guest_event=partial_wal_write",
            partial_publication[partial_publication.index("-append") + 1],
        )
        partial_sync_control = guest_restart.qemu_command(
            Path("/usr/bin/qemu-system-x86_64"),
            Path("/tmp/kernel"),
            Path("/tmp/partial-publication-initramfs"),
            Path("/tmp/private-ext4.img"),
            Path("/tmp/bpg/seed-sync.sock"),
            "seed",
            275,
            guest_restart.PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE,
            partial_event="partial_body_write",
        )
        self.assertIn(
            "guest_stage=seed guest_schedule=partial-publication-sync-control guest_input_bytes=275 "
            "guest_event=partial_body_write",
            partial_sync_control[partial_sync_control.index("-append") + 1],
        )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "requires a supported write event"):
            guest_restart.qemu_command(
                Path("/usr/bin/qemu-system-x86_64"),
                Path("/tmp/kernel"),
                Path("/tmp/initramfs"),
                Path("/tmp/private-ext4.img"),
                Path("/tmp/bpg/seed.sock"),
                "seed",
                275,
                guest_restart.PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE,
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "requires a supported marker event"):
            guest_restart.qemu_command(
                Path("/usr/bin/qemu-system-x86_64"),
                Path("/tmp/kernel"),
                Path("/tmp/interrupt-initramfs"),
                Path("/tmp/private-ext4.img"),
                Path("/tmp/bpg/seed.sock"),
                "seed",
                275,
                guest_restart.COMMIT_INTERRUPT_SCHEDULE,
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "only valid"):
            guest_restart.qemu_command(
                Path("/usr/bin/qemu-system-x86_64"),
                Path("/tmp/kernel"),
                Path("/tmp/initramfs"),
                Path("/tmp/private-ext4.img"),
                Path("/tmp/bpg/interrupt.sock"),
                "interrupt",
                275,
                guest_restart.DEFAULT_SCHEDULE,
            )
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "input length"):
            guest_restart.qemu_command(
                Path("/usr/bin/qemu-system-x86_64"),
                Path("/tmp/kernel"),
                Path("/tmp/initramfs"),
                Path("/tmp/private-ext4.img"),
                Path("/tmp/bpg/seed.sock"),
                "seed",
                guest_restart.MAX_INPUT_BYTES + 1,
            )

    def test_schedule_flag_keeps_synced_repair_default_and_allows_commit_stop(self) -> None:
        required = [
            "--kernel-image-deb", "/tmp/image.deb",
            "--kernel-modules-deb", "/tmp/modules.deb",
            "--probe", "/tmp/probe",
        ]
        self.assertEqual(guest_restart._arguments(required).schedule, guest_restart.DEFAULT_SCHEDULE)
        self.assertEqual(
            guest_restart._arguments([*required, "--schedule", "commit-stop"]).schedule,
            guest_restart.COMMIT_STOP_SCHEDULE,
        )
        interrupted = guest_restart._arguments(
            [
                *required,
                "--schedule",
                "recovery-write-interrupt",
                "--interrupt-probe",
                "/tmp/probe-interrupt",
            ]
        )
        self.assertEqual(interrupted.schedule, guest_restart.RECOVERY_WRITE_INTERRUPT_SCHEDULE)
        self.assertEqual(interrupted.interrupt_probe, Path("/tmp/probe-interrupt"))
        partial_interrupted = guest_restart._arguments(
            [
                *required,
                "--schedule",
                "recovery-partial-write",
                "--partial-probe",
                "/tmp/probe-partial",
            ]
        )
        self.assertEqual(partial_interrupted.schedule, guest_restart.PARTIAL_REPAIR_RESTART_SCHEDULE)
        self.assertEqual(partial_interrupted.partial_probe, Path("/tmp/probe-partial"))
        partial_publication = guest_restart._arguments(
            [
                *required,
                "--schedule",
                guest_restart.PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE,
                "--partial-probe",
                "/tmp/probe-partial",
                "--partial-event",
                "partial_body_write",
            ]
        )
        self.assertEqual(partial_publication.schedule, guest_restart.PARTIAL_PUBLICATION_INTERRUPT_SCHEDULE)
        self.assertEqual(partial_publication.partial_probe, Path("/tmp/probe-partial"))
        self.assertEqual(partial_publication.partial_event, "partial_body_write")
        partial_sync_control = guest_restart._arguments(
            [
                *required,
                "--schedule",
                guest_restart.PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE,
                "--partial-probe",
                "/tmp/probe-partial",
                "--partial-event",
                "partial_wal_write",
            ]
        )
        self.assertEqual(
            partial_sync_control.schedule, guest_restart.PARTIAL_PUBLICATION_SYNC_CONTROL_SCHEDULE
        )
        self.assertEqual(partial_sync_control.partial_event, "partial_wal_write")
        commit_interrupted = guest_restart._arguments(
            [
                *required,
                "--schedule",
                "commit-interrupt",
                "--commit-event",
                "after_marker_sync",
                "--interrupt-probe",
                "/tmp/probe-interrupt",
            ]
        )
        self.assertEqual(commit_interrupted.schedule, guest_restart.COMMIT_INTERRUPT_SCHEDULE)
        self.assertEqual(commit_interrupted.commit_event, "after_marker_sync")
        self.assertEqual(commit_interrupted.interrupt_probe, Path("/tmp/probe-interrupt"))

    def test_guest_init_keeps_default_dirty_sync_and_has_no_commit_stop_disk_work(self) -> None:
        init = Path(__file__).with_name("guest_init.sh").read_text(encoding="utf-8")

        def branch(name: str) -> str:
            for line in init.splitlines():
                if (
                    line.startswith("    ")
                    and line.endswith(")")
                    and name in line[4:-1].split("|")
                ):
                    start = init.index(line)
                    end = init.index("\n        ;;", start)
                    return init[start:end]
            self.fail(f"guest init has no case branch for {name}")
            raise AssertionError("unreachable")

        immediate_seed = branch("seed:commit-stop")
        self.assertIn("run_probe seed fresh yes", immediate_seed)
        for forbidden in ("/dev/zero", "sync", "measure_data", "BPG:DATA:"):
            self.assertNotIn(forbidden, immediate_seed)

        commit_interrupted_seed = branch("seed:commit-interrupt")
        self.assertIn('run_commit_interrupt "$event"', commit_interrupted_seed)
        for forbidden in ("/dev/zero", "sync", "measure_data", "BPG:DATA:"):
            self.assertNotIn(forbidden, commit_interrupted_seed)
        commit_function = init.split("run_commit_interrupt() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn("before_marker_write|after_marker_write|after_marker_sync", commit_function)
        self.assertNotIn("/bin/busybox sync", commit_function)
        commit_interrupted_verify = branch("verify:commit-interrupt")
        self.assertLess(
            commit_interrupted_verify.index("measure_data before"),
            commit_interrupted_verify.index("run_probe reopen1"),
        )
        self.assertLess(
            commit_interrupted_verify.index("run_probe reopen1"),
            commit_interrupted_verify.index("run_probe reopen2"),
        )
        self.assertNotIn("/bin/busybox sync", commit_interrupted_verify)
        self.assertIn('confirm_stopped_probe "$probe_pid" commit', commit_function)
        self.assertIn("/tmp/probe-output", commit_function)
        self.assertIn("/tmp/probe-stderr", commit_function)
        self.assertLess(
            commit_function.index("verify_stop_marker commit"),
            commit_function.index("cat /tmp/probe-output"),
        )
        repair_function = init.split("run_repair_interrupt() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn('confirm_stopped_probe "$probe_pid" interrupt', repair_function)
        self.assertIn("verify_stop_marker interrupt", repair_function)
        stopped_helper = init.split("confirm_stopped_probe() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn('/proc/$probe_pid/status', stopped_helper)
        self.assertIn('[ "$state" = T ]', stopped_helper)
        marker_helper = init.split("verify_stop_marker() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn("/bin/busybox printf '%s\\n'", marker_helper)
        self.assertIn('/bin/busybox cmp -s "$marker_file" "$expected_file"', marker_helper)
        self.assertNotIn("stop_text=$(", marker_helper)
        run_probe = init.split("run_probe() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn('if [ "$keep_input" = no ]; then', run_probe)
        self.assertIn("rm -f /tmp/probe-input", run_probe)
        self.assertLess(
            run_probe.index('if [ "$keep_input" = no ]; then'),
            run_probe.index("printf 'BPG:SQL-END:"),
        )

        default_seed = branch("seed:synced-dirty-repair")
        interrupted_seed = branch("seed:recovery-write-interrupt")
        self.assertEqual(default_seed, interrupted_seed)
        self.assertLess(default_seed.index("run_probe seed fresh"), default_seed.index("/dev/zero"))

        self.assertLess(default_seed.index("/dev/zero"), default_seed.index("/bin/busybox sync"))
        self.assertLess(default_seed.index("/bin/busybox sync"), default_seed.index("measure_data dirty"))

        interrupt_stage = branch("interrupt:recovery-write-interrupt")
        self.assertLess(interrupt_stage.index("measure_data before"), interrupt_stage.index("run_repair_interrupt"))
        self.assertLess(interrupt_stage.index("run_repair_interrupt"), interrupt_stage.index("measure_data intermediate"))
        self.assertNotIn("sync", interrupt_stage)
        interrupt_function = init.split("run_repair_interrupt() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn("/probe reopen /mnt/db/runtime after_repair_write", interrupt_function)
        self.assertIn('confirm_stopped_probe "$probe_pid" interrupt', interrupt_function)
        self.assertIn("/tmp/probe-output", interrupt_function)
        self.assertIn("[ \"$stdout_bytes\" = 0 ]", interrupt_function)
        self.assertIn("/tmp/probe-stderr", interrupt_function)

        partial_interrupt_stage = branch("interrupt:recovery-partial-write")
        self.assertLess(
            partial_interrupt_stage.index("measure_data before"),
            partial_interrupt_stage.index("run_partial_repair_interrupt"),
        )
        self.assertLess(
            partial_interrupt_stage.index("run_partial_repair_interrupt"),
            partial_interrupt_stage.index("measure_data intermediate"),
        )
        self.assertNotIn("sync", partial_interrupt_stage)
        partial_function = init.split("run_partial_repair_interrupt() {", 1)[1].split("\n}\n", 1)[0]
        self.assertIn("/probe reopen /mnt/db/runtime partial_repair_write", partial_function)
        self.assertIn("verify_stop_marker partial-repair 'STOP partial_repair_write'", partial_function)
        self.assertIn("[ \"$stdout_bytes\" = 0 ]", partial_function)
        self.assertIn("state=%s:stdout=%s:stderr=%s", partial_function)

        partial_verify = branch("verify:recovery-partial-write")
        self.assertLess(
            partial_verify.index("measure_data restart_input"),
            partial_verify.index("run_probe reopen1"),
        )
        self.assertLess(partial_verify.index("run_probe reopen1"), partial_verify.index("measure_data after1"))
        self.assertLess(partial_verify.index("measure_data after1"), partial_verify.index("run_probe reopen2"))
        self.assertLess(partial_verify.index("run_probe reopen2"), partial_verify.index("measure_data after2"))
        self.assertIn("emit_data_hex restart_input", partial_verify)
        self.assertIn("emit_data_hex after1", partial_verify)
        self.assertIn("emit_data_hex after2", partial_verify)
        self.assertNotIn("sync", partial_verify)

        immediate_verify = branch("verify:commit-stop")
        self.assertNotIn("measure_data before", immediate_verify)
        self.assertLess(immediate_verify.index("run_probe reopen1"), immediate_verify.index("measure_data after1"))
        self.assertLess(immediate_verify.index("run_probe reopen2"), immediate_verify.index("measure_data after2"))

        interrupted_verify = branch("verify:recovery-write-interrupt")
        default_verify = branch("verify:synced-dirty-repair")
        self.assertEqual(default_verify, interrupted_verify)
        self.assertEqual(default_verify, commit_interrupted_verify)
        self.assertLess(default_verify.index("measure_data before"), default_verify.index("run_probe reopen1"))
        self.assertLess(default_verify.index("run_probe reopen1"), default_verify.index("measure_data after1"))
        self.assertLess(default_verify.index("run_probe reopen2"), default_verify.index("measure_data after2"))

    def test_guest_init_partial_publication_sync_control_runs_after_stop_before_file_capture(self) -> None:
        init = Path(__file__).with_name("guest_init.sh").read_text(encoding="utf-8")
        start = init.index("run_partial_publication_interrupt() {")
        end = init.index("\n}\n", start) + 3
        function = init[start:end]
        for expected in (
            "partial_wal_write|partial_body_write",
            "verify_stop_marker partial-publication",
            "BPG:PARTIAL-PUBLICATION-STOPPED:%s",
            "BPG:PARTIAL-PUBLICATION-MARKER-BEGIN:%s",
            "BPG:PARTIAL-PUBLICATION-MARKER-END:%s",
            "emit_file_hex control stopped",
            "emit_file_hex wal stopped",
            "emit_data_hex stopped",
            'if [ "$sync_after_stop" = yes ]',
            "/bin/busybox sync || fail partial-publication-post-stop-sync",
            "BPG:PARTIAL-PUBLICATION-SYNC-COMPLETE:%s",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, function)
        self.assertLess(function.index("confirm_stopped_probe"), function.index("busybox sync"))
        self.assertLess(function.index("verify_stop_marker"), function.index("busybox sync"))
        self.assertLess(
            function.index("BPG:PARTIAL-PUBLICATION-STOPPED:%s"),
            function.index("BPG:PARTIAL-PUBLICATION-SYNC-COMPLETE:%s"),
        )
        self.assertLess(function.index("busybox sync"), function.index("emit_file_hex control stopped"))

        verify_start = init.index("verify:partial-publication-interrupt|verify:partial-publication-sync-control)")
        verify_end = init.index("\n        ;;", verify_start)
        verify = init[verify_start:verify_end]
        self.assertLess(verify.index("emit_file_hex control restart_input"), verify.index("run_probe reopen1"))
        self.assertLess(verify.index("emit_file_hex wal restart_input"), verify.index("run_probe reopen1"))
        self.assertLess(verify.index("emit_data_hex restart_input"), verify.index("run_probe reopen1"))

    def test_guest_materializes_serial_input_to_a_regular_file_for_eof(self) -> None:
        init = Path(__file__).with_name("guest_init.sh").read_text(encoding="utf-8")
        self.assertIn('dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes"', init)
        self.assertIn('< /tmp/probe-input', init)


if __name__ == "__main__":
    unittest.main()
