"""Fail-closed staging and reopen-marker contract checks."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parent))
import build  # noqa: E402


class FunctionScopedAnchorTests(unittest.TestCase):
    def _source(self, temporary: str, text: str) -> Path:
        path = Path(temporary) / "probe.blood"
        path.write_text(text, encoding="utf-8")
        return path

    def test_same_text_outside_target_function_is_untouched(self) -> None:
        source = (
            "fn target() {\n"
            "    let shared = 1\n"
            "}\n"
            "fn other() {\n"
            "    let shared = 1\n"
            "}\n"
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = self._source(temporary, source)
            build.replace_in_declaration(
                path,
                "fn target(",
                "    let shared = 1\n",
                "    let shared = 2\n",
                "test scoped anchor",
            )
            self.assertEqual(
                path.read_text(encoding="utf-8"),
                "fn target() {\n"
                "    let shared = 2\n"
                "}\n"
                "fn other() {\n"
                "    let shared = 1\n"
                "}\n",
            )

    def test_duplicate_anchor_inside_target_fails_without_writing(self) -> None:
        source = "fn target() {\n    let x = 1\n    let x = 1\n}\n"
        with tempfile.TemporaryDirectory() as temporary:
            path = self._source(temporary, source)
            with self.assertRaisesRegex(build.BuildError, "expected 1 exact anchors"):
                build.replace_in_declaration(
                    path,
                    "fn target(",
                    "    let x = 1\n",
                    "    let x = 2\n",
                    "duplicate scoped anchor",
                )
            self.assertEqual(path.read_text(encoding="utf-8"), source)

    def test_missing_or_renamed_function_fails_closed(self) -> None:
        source = "fn renamed() {\n    let x = 1\n}\n"
        with tempfile.TemporaryDirectory() as temporary:
            path = self._source(temporary, source)
            with self.assertRaisesRegex(build.BuildError, "expected one top-level declaration"):
                build.replace_in_declaration(
                    path,
                    "fn target(",
                    "    let x = 1\n",
                    "    let x = 2\n",
                    "renamed function",
                )
            self.assertEqual(path.read_text(encoding="utf-8"), source)

    def test_capability_update_is_limited_to_named_function(self) -> None:
        source = (
            "fn target() needs { std.sys.Fs } {\n"
            "    ()\n"
            "}\n"
            "fn other() needs { std.sys.Fs } {\n"
            "    ()\n"
            "}\n"
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = self._source(temporary, source)
            build.add_capabilities(path, "fn target(", ("std.sys.Process",), "capability scope")
            self.assertEqual(
                path.read_text(encoding="utf-8"),
                "fn target() needs { std.sys.Fs, std.sys.Process } {\n"
                "    ()\n"
                "}\n"
                "fn other() needs { std.sys.Fs } {\n"
                "    ()\n"
                "}\n",
            )


class ReopenMarkerContractTests(unittest.TestCase):
    def test_event_to_allowed_end_mapping(self) -> None:
        self.assertEqual(
            [build.allowed_ends_for_event(event) for event in build.INTERRUPT_EVENTS],
            [(8304,), (8304, 12472), (12472,), (12472,)],
        )
        with self.assertRaisesRegex(build.BuildError, "unknown interruption event"):
            build.allowed_ends_for_event("after_marker_sync_before_reply")

    def test_recovered_end_requires_one_canonical_line(self) -> None:
        self.assertEqual(build.parse_recovered_end(b"MSL_RECOVERED_END=8304\n"), 8304)
        self.assertEqual(build.parse_recovered_end(b"MSL_RECOVERED_END=12472\n"), 12472)
        for output in (
            b"",
            b"MSL_RECOVERED_END=8304",
            b"MSL_RECOVERED_END=08304\n",
            b"MSL_RECOVERED_END=8304\nextra\n",
            b"prefix\nMSL_RECOVERED_END=8304\n",
            b"MSL_RECOVERED_END=-1\n",
            b"MSL_RECOVERED_END=8305\n",
        ):
            with self.subTest(output=output), self.assertRaises(build.BuildError):
                build.parse_recovered_end(output)

    def test_after_marker_write_accepts_both_uncertain_outcomes(self) -> None:
        for end in (8304, 12472):
            output = f"MSL_RECOVERED_END={end}\n".encode("ascii")
            with self.subTest(end=end):
                self.assertEqual(
                    build.check_event_reopen_end("after_marker_write", output), end
                )
                self.assertEqual(
                    build.check_event_reopen_pair("after_marker_write", output, output), end
                )

    def test_event_end_mismatch_is_rejected(self) -> None:
        self.assertEqual(
            build.check_event_reopen_end("before_marker_write", b"MSL_RECOVERED_END=8304\n"),
            8304,
        )
        with self.assertRaisesRegex(build.BuildError, "expected 8304"):
            build.check_event_reopen_end(
                "before_marker_write",
                b"MSL_RECOVERED_END=12472\n",
            )
        with self.assertRaisesRegex(build.BuildError, "expected 12472"):
            build.check_event_reopen_end(
                "after_marker_sync",
                b"MSL_RECOVERED_END=8304\n",
            )
        with self.assertRaisesRegex(build.BuildError, "expected 12472"):
            build.check_event_reopen_end(
                "post_reply",
                b"MSL_RECOVERED_END=8304\n",
            )

    def test_marker_uncertain_reopens_must_agree_and_reject_unrelated_end(self) -> None:
        with self.assertRaisesRegex(build.BuildError, "reopens disagreed"):
            build.check_event_reopen_pair(
                "after_marker_write",
                b"MSL_RECOVERED_END=8304\n",
                b"MSL_RECOVERED_END=12472\n",
            )
        with self.assertRaisesRegex(build.BuildError, "must be 8304 or 12472"):
            build.check_event_reopen_pair(
                "after_marker_write",
                b"MSL_RECOVERED_END=8305\n",
                b"MSL_RECOVERED_END=8305\n",
            )


class StagingTests(unittest.TestCase):
    def test_every_anchor_stages_only_a_private_copy(self) -> None:
        source_paths = (
            build.REPO_ROOT / "src/storage/linux_publish.blood",
            build.REPO_ROOT / "tests/int4/multisession_linux_publisher.blood",
            build.REPO_ROOT / "tests/int4/multisession_candidate.blood",
            build.REPO_ROOT / "tests/int4/package.blood",
        )
        before = {path: path.read_bytes() for path in source_paths}
        with tempfile.TemporaryDirectory(prefix="bloodpg-msi-stage-test-") as temporary:
            stage = Path(temporary)
            build.stage_workspace(stage)
            staged_publish = (stage / "src/storage/linux_publish.blood").read_text(
                encoding="utf-8"
            )
            staged_candidate = (stage / "tests/int4/multisession_candidate.blood").read_text(
                encoding="utf-8"
            )
            staged_adapter = (
                stage / "tests/int4/multisession_linux_publisher.blood"
            ).read_text(encoding="utf-8")
            self.assertIn("pub fn publish_interruptible(", staged_publish)
            self.assertIn('interrupt_stop(event, "before_marker_write")?', staged_publish)
            self.assertIn('interrupt_stop(event, "after_marker_write")?', staged_publish)
            self.assertIn('interrupt_stop(event, "after_marker_sync")?', staged_publish)
            self.assertIn("fn reopen_interrupted(root: str)", staged_candidate)
            self.assertIn("MSI_PENDING A=Active xid=", staged_candidate)
            self.assertIn("MSI_POST_REPLY A=Active xid=4 B=Idle xid=none", staged_candidate)
            self.assertIn("publish_interruptible(", staged_adapter)
        self.assertEqual({path: path.read_bytes() for path in source_paths}, before)


if __name__ == "__main__":
    unittest.main()
