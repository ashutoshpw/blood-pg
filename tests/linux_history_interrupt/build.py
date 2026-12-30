#!/usr/bin/env python3
"""Build clean and temporarily instrumented Linux probes for the history gate."""

from __future__ import annotations

import os
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType

from history_schedule import (
    combined_statements,
    final_commit_query,
    target_publication_query,
)


REPO_ROOT = Path(__file__).resolve().parents[2]
INTERRUPT_BUILDER_DIR = REPO_ROOT / "tests/linux_interrupt"


class BuildError(RuntimeError):
    """A pinned compiler, staged source anchor, or output error."""


def fail(message: str) -> None:
    raise BuildError(message)


def _load_staged_builder() -> ModuleType:
    path = INTERRUPT_BUILDER_DIR / "build.py"
    spec = spec_from_file_location("_bloodpg_existing_linux_interrupt_builder", path)
    if spec is None or spec.loader is None:
        fail(f"cannot load existing staged builder at {path}")
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


staged_builder = _load_staged_builder()


def retarget_instrumentation(stage: Path, publication: int, reply: int) -> None:
    """Retarget only the staged source created by linux_interrupt/build.py."""
    publish_source = stage / "src/storage/linux_publish.blood"
    probe_source = stage / "tests/int4/linux.blood"
    replacements = (
        (publish_source, "publication_number == 3", f"publication_number == {publication}", 12, "publication hooks"),
        (probe_source, "reply_count == 7", f"reply_count == {reply}", 2, "reply hooks"),
    )
    for source_path, anchor, replacement, total, label in replacements:
        try:
            text = source_path.read_text(encoding="utf-8")
        except OSError as error:
            fail(f"cannot read staged source for {label}: {error}")
        count = text.count(anchor)
        if count != total:
            fail(f"source drift at {label}: expected {total} exact anchors, found {count}")
        for remaining in range(total, 0, -1):
            try:
                staged_builder.replace_exact(
                    source_path,
                    anchor,
                    replacement,
                    f"history interrupt {label}",
                    expected_count=remaining,
                )
            except staged_builder.BuildError as error:
                fail(str(error))
    try:
        publish_text = publish_source.read_text(encoding="utf-8")
        probe_text = probe_source.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot verify retargeted staged source: {error}")
    if publish_text.count(f"publication_number == {publication}") != 12:
        fail("retargeted publication hook count changed after exact replacement")
    if probe_text.count(f"reply_count == {reply}") != 2:
        fail("retargeted reply hook count changed after exact replacement")
    if "publication_number == 3" in publish_text or "reply_count == 7" in probe_text:
        fail("staged source retained an old interrupt target")


def validate_output(argument: str) -> Path:
    path = Path(argument).expanduser()
    if not path.is_absolute():
        fail(f"output path must be absolute: {argument}")
    resolved = path.resolve(strict=False)
    if resolved.exists():
        fail(f"refusing to overwrite an existing output: {resolved}")
    if not resolved.parent.is_dir():
        fail(f"output parent directory does not exist: {resolved.parent}")
    return resolved


def build_clean(blood: Path, output: Path) -> None:
    env = os.environ.copy()
    env["BLOOD_NO_VERDICT_CACHE"] = "1"
    try:
        result = subprocess.run(
            [str(blood), "build", "int4_probe.linux.main", "--offline", "-o", str(output)],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=300,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        fail(f"could not build unmodified int4_probe.linux.main: {error}")
    if result.returncode != 0:
        fail(
            "pinned offline clean build failed\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )
    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success but clean output is not executable: {output}")


def build_instrumented(blood: Path, output: Path, publication: int, reply: int) -> None:
    env = os.environ.copy()
    env["BLOOD_NO_VERDICT_CACHE"] = "1"
    with tempfile.TemporaryDirectory(prefix="bloodpg-linux-history-interrupt-stage-") as temporary:
        stage = Path(temporary).resolve(strict=True)
        try:
            staged_builder.stage_workspace(stage)
        except staged_builder.BuildError as error:
            fail(f"base linux_interrupt staging failed: {error}")
        retarget_instrumentation(stage, publication, reply)
        try:
            result = subprocess.run(
                [str(blood), "build", "int4_probe.linux.main", "--offline", "-o", str(output)],
                cwd=stage,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=300,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            fail(f"could not build staged history interrupt probe: {error}")
        if result.returncode != 0:
            fail(
                "pinned offline staged history interrupt build failed\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )
    if not output.is_file() or not os.access(output, os.X_OK):
        fail(f"Blood reported success but instrumented output is not executable: {output}")


def build(instrumented_argument: str, clean_argument: str) -> tuple[Path, Path]:
    instrumented = validate_output(instrumented_argument)
    clean = validate_output(clean_argument)
    if instrumented == clean:
        fail("instrumented and clean outputs must be different paths")
    schedule = combined_statements()
    target_publication_query(schedule)
    publication_number = 4
    reply = final_commit_query(schedule)
    try:
        blood = staged_builder.pinned_blood()
    except staged_builder.BuildError as error:
        fail(str(error))
    build_clean(blood, clean)
    build_instrumented(blood, instrumented, publication_number, reply)
    return instrumented, clean


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        fail("usage: python3 tests/linux_history_interrupt/build.py ABSOLUTE_INSTRUMENTED ABSOLUTE_CLEAN")
    instrumented, clean = build(args[0], args[1])
    print(f"built history instrumented probe at {instrumented}")
    print(f"built unmodified clean probe at {clean}")
    print(
        "staged hooks target publication query "
        f"{target_publication_query(combined_statements())} (publication four) and final reply query "
        f"{final_commit_query(combined_statements())}"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BuildError as error:
        print(f"linux history interrupt build failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
