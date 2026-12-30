from __future__ import annotations

import hashlib
from pathlib import Path
import struct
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


class GuestRestartControllerTests(unittest.TestCase):
    def test_extract_phase_preserves_binary_reply_and_skips_earlier_newline(self) -> None:
        reply = b"\x00Z\n\xff\x00"
        serial = b"kernel\nBPG:SQL-BEGIN:reopen1\n" + reply + b"BPG:SQL-END:reopen1:0\n"
        self.assertEqual(guest_restart.extract_phase(serial, "reopen1"), reply)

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
        repaired = guest_restart.EXPECTED_REPAIRED_DATA_SHA256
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

    def test_seed_acknowledgment_is_parsed_before_guest_kill(self) -> None:
        operations = guest_restart.validate_seed_acknowledgment(committed_seed_replies())
        self.assertEqual(len(operations), 7)
        self.assertEqual(operations[-1].operation, "commit")
        with self.assertRaisesRegex(guest_restart.GuestRestartError, "acknowledgment validation failed"):
            guest_restart.validate_seed_acknowledgment(
                committed_seed_replies()[:-len(command_reply("COMMIT", "I"))]
                + command_reply("ROLLBACK", "I")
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

    def test_guest_materializes_serial_input_to_a_regular_file_for_eof(self) -> None:
        init = Path(__file__).with_name("guest_init.sh").read_text(encoding="utf-8")
        self.assertIn('dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes"', init)
        self.assertIn('< /tmp/probe-input', init)


if __name__ == "__main__":
    unittest.main()
