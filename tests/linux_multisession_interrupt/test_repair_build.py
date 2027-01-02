"""Pure source-contract, capability, and partial-image checks for repair staging."""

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
            self.assertIn("pub fn recover_verified_locked(", staged_adapter)
            self.assertIn("std.sys.Process, std.sys.Stdio", staged_adapter)
            typed_recovery = build.declaration_text(
                staged_adapter,
                "pub fn recover_verified_locked(",
                "test staged typed recovery helper",
            )
            self.assertIn("std.sys.Process", typed_recovery)
            self.assertIn("std.sys.Stdio", typed_recovery)
            self.assertEqual(repair_build.REPAIR_ENTRY, "int4_probe.multisession_candidate.main")
            self.assertIn("fn publication_main()", staged_candidate)
            staged_reopen = build.declaration_text(
                staged_candidate,
                "fn reopen_interrupted(",
                "test staged typed recovery caller",
            )
            self.assertIn("recover_verified_locked(", staged_reopen)
            self.assertIn("recovery.relation != relation()", staged_reopen)
            self.assertIn("recovery.rows != expected_rows", staged_reopen)
            self.assertIn('if mode != "reopen-interrupt"', repair_entry)
            self.assertIn("reopen_interrupted(args[1])?", repair_entry)
            self.assertLess(
                repair_entry.index('if mode != "reopen-interrupt"'),
                repair_entry.index("reopen_interrupted(args[1])?"),
            )
            self.assertNotIn("fresh(", repair_entry)
            self.assertNotIn("interrupt(", repair_entry)

        self.assertEqual({path: path.read_bytes() for path in source_paths}, before)

    def test_typed_recovery_source_returns_decoded_rows_and_keeps_wrapper_thin(self) -> None:
        source = (
            build.REPO_ROOT / "tests/int4/multisession_linux_publisher.blood"
        ).read_text(encoding="utf-8")
        result = build.declaration_text(
            source,
            "pub struct VerifiedRecovery {",
            "verified recovery result type",
        )
        helper = build.declaration_text(
            source,
            "pub fn recover_verified_locked(",
            "verified recovery implementation",
        )
        wrapper = build.declaration_text(
            source,
            "pub fn verify_recovery_locked(",
            "end-only recovery wrapper",
        )

        self.assertIn("pub certified_end: u64", result)
        self.assertIn("pub relation: storage.int4_catalog.Relation", result)
        self.assertIn("pub rows: Vec<storage.int4_heap.Row>", result)
        self.assertIn("let recovered_rows = storage.int4_heap.read_all(heap)", helper)
        self.assertIn("relation: found_relation", helper)
        self.assertIn("rows: recovered_rows", helper)
        self.assertNotIn("rows: expected_rows", helper)
        self.assertIn("recover_verified_locked(", wrapper)
        self.assertIn("recovered.certified_end", wrapper)
        self.assertNotIn("storage.linux_repair.apply(", wrapper)

    def test_missing_typed_recovery_marker_fails_before_capability_rewrite(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-capability-test-") as temporary:
            stage = Path(temporary)
            build.stage_workspace(stage)
            adapter = stage / "tests/int4/multisession_linux_publisher.blood"
            source = adapter.read_text(encoding="utf-8")
            marker = "pub fn recover_verified_locked("
            self.assertEqual(source.count(marker), 1)
            drifted = source.replace(marker, "pub fn recover_verified_locked_missing(", 1)
            adapter.write_text(drifted, encoding="utf-8")
            before = adapter.read_bytes()

            with self.assertRaisesRegex(build.BuildError, "expected one top-level declaration"):
                repair_build._patch_recovery_capabilities(stage)

            self.assertEqual(adapter.read_bytes(), before)

    def test_typed_reopen_patch_rejects_anchor_drift_without_rewriting_candidate(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-reopen-anchor-test-") as temporary:
            stage = Path(temporary)
            build.stage_workspace(stage)
            candidate = stage / "tests/int4/multisession_candidate.blood"
            source = candidate.read_text(encoding="utf-8")
            marker = "fn reopen_interrupted("
            start, end = build._declaration_bounds(source, marker, "test reopen declaration")
            region = source[start:end]
            anchor = "        expected_rows,\n    )?\n    if recovered_end != certified_end {"
            self.assertEqual(region.count(anchor), 1)
            drifted = region.replace(anchor, anchor.replace("expected_rows", "expected_rows.clone()"), 1)
            candidate.write_text(source[:start] + drifted + source[end:], encoding="utf-8")
            before = candidate.read_bytes()

            with self.assertRaisesRegex(build.BuildError, "expected 1 exact anchors"):
                repair_build._patch_verified_reopen(stage)

            self.assertEqual(candidate.read_bytes(), before)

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
