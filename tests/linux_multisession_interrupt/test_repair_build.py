"""Pure source-anchor and partial-image checks for the repair-only builder."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parent))
import build  # noqa: E402
import repair_build  # noqa: E402


class RepairStopMarkerTests(unittest.TestCase):
    def test_requires_the_exact_first_capped_write_marker(self) -> None:
        marker = (
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n"
        )
        self.assertEqual(repair_build.parse_repair_stop(marker), 1021)

    def test_rejects_malformed_or_ambiguous_marker_bytes(self) -> None:
        for marker in (
            b"",
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021",
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\nextra\n",
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n"
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1021\n",
            b"STOP partial_repair_write\n",
            b"MSR_STOP=other offset=0 requested=1021 written=1021\n",
            b"MSR_STOP=partial_repair_write offset=00 requested=1021 written=1021\n",
            b"MSR_STOP=partial_repair_write offset=0 requested=01021 written=1021\n",
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=+1021\n",
        ):
            with self.subTest(marker=marker), self.assertRaises(build.BuildError):
                repair_build.parse_repair_stop(marker)

    def test_rejects_wrong_offset_or_short_kernel_write(self) -> None:
        for marker in (
            b"MSR_STOP=partial_repair_write offset=1 requested=1021 written=1021\n",
            b"MSR_STOP=partial_repair_write offset=0 requested=1020 written=1020\n",
            b"MSR_STOP=partial_repair_write offset=0 requested=1021 written=1020\n",
        ):
            with self.subTest(marker=marker), self.assertRaises(build.BuildError):
                repair_build.parse_repair_stop(marker)


class PartialImageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.expected = bytes(index % 256 for index in range(repair_build.DATA_FILE_BYTES))
        self.dirty = repair_build.dirty_complement(self.expected)
        self.observed = (
            self.expected[: repair_build.DATA_WRITE_REQUEST_CAP]
            + self.dirty[repair_build.DATA_WRITE_REQUEST_CAP :]
        )

    def test_complement_differs_at_every_byte_and_exact_prefix_passes(self) -> None:
        self.assertEqual(len(self.dirty), repair_build.DATA_FILE_BYTES)
        self.assertTrue(all(left != right for left, right in zip(self.expected, self.dirty, strict=True)))
        repair_build.verify_partial_image(
            self.expected,
            self.dirty,
            self.observed,
            repair_build.DATA_WRITE_REQUEST_CAP,
        )

    def test_rejects_no_write_complete_write_and_bad_count(self) -> None:
        with self.assertRaisesRegex(build.BuildError, "no visible prefix"):
            repair_build.verify_partial_image(
                self.expected,
                self.dirty,
                self.dirty,
                repair_build.DATA_WRITE_REQUEST_CAP,
            )
        with self.assertRaisesRegex(build.BuildError, "complete instead"):
            repair_build.verify_partial_image(
                self.expected,
                self.dirty,
                self.expected,
                repair_build.DATA_WRITE_REQUEST_CAP,
            )
        with self.assertRaisesRegex(build.BuildError, "expected 1021"):
            repair_build.verify_partial_image(
                self.expected,
                self.dirty,
                self.observed,
                repair_build.DATA_WRITE_REQUEST_CAP - 1,
            )

    def test_rejects_holes_tail_changes_and_wrong_lengths(self) -> None:
        hole = bytearray(self.observed)
        hole[17] = self.dirty[17]
        tail_change = bytearray(self.observed)
        tail_change[repair_build.DATA_WRITE_REQUEST_CAP + 1] ^= 0x01
        for observed in (bytes(hole), bytes(tail_change)):
            with self.subTest(observed_kind="hole-or-tail"), self.assertRaises(build.BuildError):
                repair_build.verify_partial_image(
                    self.expected,
                    self.dirty,
                    observed,
                    repair_build.DATA_WRITE_REQUEST_CAP,
                )

        for expected, dirty, observed in (
            (self.expected[:-1], self.dirty, self.observed),
            (self.expected, self.dirty[:-1], self.observed),
            (self.expected, self.dirty, self.observed[:-1]),
        ):
            with self.subTest(lengths=(len(expected), len(dirty), len(observed))), self.assertRaises(
                build.BuildError
            ):
                repair_build.verify_partial_image(
                    expected,
                    dirty,
                    observed,
                    repair_build.DATA_WRITE_REQUEST_CAP,
                )


class StagingTests(unittest.TestCase):
    def test_repair_entry_is_recovery_only_and_checkout_sources_stay_unchanged(self) -> None:
        source_paths = (
            build.REPO_ROOT / "src/storage/linux_publish.blood",
            build.REPO_ROOT / "src/storage/linux_repair.blood",
            build.REPO_ROOT / "tests/int4/multisession_linux_publisher.blood",
            build.REPO_ROOT / "tests/int4/multisession_candidate.blood",
            build.REPO_ROOT / "tests/int4/package.blood",
        )
        before = {path: path.read_bytes() for path in source_paths}
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-repair-stage-test-") as temporary:
            stage = Path(temporary)
            repair_build.stage_workspace(stage)
            staged_repair = (stage / "src/storage/linux_repair.blood").read_text(
                encoding="utf-8"
            )
            staged_adapter = (
                stage / "tests/int4/multisession_linux_publisher.blood"
            ).read_text(encoding="utf-8")
            staged_candidate = (
                stage / "tests/int4/multisession_candidate.blood"
            ).read_text(encoding="utf-8")

            apply_body = build.declaration_text(
                staged_repair,
                "pub fn apply(",
                "test staged repair apply",
            )
            repair_entry = build.declaration_text(
                staged_candidate,
                "pub fn main()",
                "test staged repair entrypoint",
            )
            self.assertIn("const DATA_WRITE_REQUEST_CAP: u64 = 1021", staged_repair)
            self.assertIn("let request = target[offset..offset + request_size]", apply_body)
            self.assertIn("requested: request_size", apply_body)
            self.assertIn(
                "stop_after_first_repair_write(write_offset, request_size, written)?",
                apply_body,
            )
            self.assertLess(
                apply_body.index("stop_after_first_repair_write("),
                apply_body.index("let sync_result = try { std.os.Libc.fsync"),
            )
            self.assertIn("pub fn verify_recovery_locked(", staged_adapter)
            self.assertIn("std.sys.Process, std.sys.Stdio", staged_adapter)
            self.assertEqual(repair_build.REPAIR_ENTRY, "int4_probe.multisession_candidate.main")
            self.assertIn("fn publication_main()", staged_candidate)
            self.assertIn('if mode != "reopen-interrupt"', repair_entry)
            self.assertIn("reopen_interrupted(args[1])?", repair_entry)
            self.assertLess(
                repair_entry.index('if mode != "reopen-interrupt"'),
                repair_entry.index("reopen_interrupted(args[1])?"),
            )
            self.assertNotIn("fresh(", repair_entry)
            self.assertNotIn("interrupt(", repair_entry)

        self.assertEqual({path: path.read_bytes() for path in source_paths}, before)

    def test_anchor_drift_fails_without_partially_rewriting_the_staged_repair(self) -> None:
        source = (build.REPO_ROOT / "src/storage/linux_repair.blood").read_text(
            encoding="utf-8"
        )
        anchor = (
            "        let remaining = storage.redo_apply.DATA_FILE_BYTES - offset\n"
            "        let write_result = try { data_fd.pwrite(target[offset..], offset)? }\n"
        )
        duplicated = source.replace(
            anchor,
            anchor + anchor,
            1,
        )
        self.assertNotEqual(duplicated, source)
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-repair-anchor-test-") as temporary:
            stage = Path(temporary)
            source_path = stage / "src/storage/linux_repair.blood"
            source_path.parent.mkdir(parents=True)
            source_path.write_text(duplicated, encoding="utf-8")
            before = source_path.read_bytes()
            with self.assertRaisesRegex(build.BuildError, "expected one exact anchor in staged function"):
                repair_build.patch_linux_repair(stage)
            self.assertEqual(source_path.read_bytes(), before)

    def test_identical_repair_text_outside_apply_does_not_change_anchor_count(self) -> None:
        source = (build.REPO_ROOT / "src/storage/linux_repair.blood").read_text(
            encoding="utf-8"
        )
        unrelated = "\nfn unrelated() {\n        offset += written\n}\n"
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-repair-scope-test-") as temporary:
            stage = Path(temporary)
            source_path = stage / "src/storage/linux_repair.blood"
            source_path.parent.mkdir(parents=True)
            source_path.write_text(source + unrelated, encoding="utf-8")
            repair_build.patch_linux_repair(stage)
            staged = source_path.read_text(encoding="utf-8")
            self.assertTrue(staged.endswith(unrelated))
            self.assertIn("stop_after_first_repair_write(", staged)


if __name__ == "__main__":
    unittest.main()
