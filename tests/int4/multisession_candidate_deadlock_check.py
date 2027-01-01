#!/usr/bin/env python3
"""Private process check for deadlock completion and late event input."""

from __future__ import annotations

import argparse
from pathlib import Path
import socket
import subprocess
import sys
import tempfile


def _launch(binary: Path) -> tuple[Path, subprocess.Popen[bytes], tuple[socket.socket, ...]]:
    root = Path(tempfile.mkdtemp(prefix="bloodpg-deadlock-check-", dir="/tmp"))
    pairs = [socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM) for _ in range(3)]
    clients = tuple(pair[0] for pair in pairs)
    servers = tuple(pair[1] for pair in pairs)
    server_fds = tuple(sock.fileno() for sock in servers)
    try:
        process = subprocess.Popen(
            [str(binary), "deadlock", *map(str, server_fds), str(root)],
            pass_fds=server_fds,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            close_fds=True,
        )
    except BaseException:
        for sock in (*clients, *servers):
            sock.close()
        raise
    for sock in servers:
        sock.close()
    return root, process, clients


def _collect(process: subprocess.Popen[bytes], label: str) -> tuple[bytes, bytes]:
    try:
        return process.communicate(timeout=20)
    except subprocess.TimeoutExpired as error:
        if process.poll() is None:
            process.kill()
        stdout, stderr = process.communicate(timeout=5)
        raise AssertionError(
            f"{label}: candidate process exceeded its bound; stdout={stdout!r}; stderr={stderr!r}"
        ) from error


def _close_clients(clients: tuple[socket.socket, ...]) -> None:
    for sock in clients:
        try:
            sock.close()
        except OSError:
            pass


def _check_success(driver_module: object, binary: Path) -> None:
    root, process, clients = _launch(binary)
    try:
        result = driver_module.run_deadlock_candidate(*clients)
        stdout, stderr = _collect(process, binary.name)
        if process.returncode != 0:
            raise AssertionError(
                f"{binary.name}: successful driver run exited {process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if stdout != b"MSL_CERTIFIED_END=12472\n":
            raise AssertionError(f"{binary.name}: wrong certified marker {stdout!r}")
        if len(result.captures) != 11 or len(result.events) != 31:
            raise AssertionError(
                f"{binary.name}: captures={len(result.captures)} events={len(result.events)}"
            )
        if result.certified_end != 12472 or result.final_rows != (("1", "11"), ("2", "111")):
            raise AssertionError(
                f"{binary.name}: end={result.certified_end} rows={result.final_rows!r}"
            )

        for attempt in (1, 2):
            reopened = subprocess.run(
                [str(binary), "reopen-deadlock", str(root), "12472"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=20,
                check=False,
            )
            if reopened.returncode != 0 or reopened.stdout != b"MSL_RECOVERED_END=12472\n":
                raise AssertionError(
                    f"{binary.name}: reopen {attempt} failed with {reopened.returncode}; "
                    f"stdout={reopened.stdout!r}; stderr={reopened.stderr!r}"
                )
        print(
            f"PASS {binary.name}: captures=11 events=31 certified_end=12472 "
            f"final_rows=((1,11),(2,111)) locked_reopens=2 root={root}"
        )
    finally:
        _close_clients(clients)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def _check_late_input(driver_module: object, binary: Path) -> None:
    root, process, clients = _launch(binary)
    queued = False

    class LateInputDriver(driver_module.DeadlockCandidateDriver):
        def _read_events(self) -> None:
            nonlocal queued
            super()._read_events()
            if self.event_records and self.event_records[-1].kind.name == "RUN_END" and not queued:
                self.event_stream.sendall(b"\0")
                queued = True

    driver_error: BaseException | None = None
    try:
        late_driver = LateInputDriver(*clients)
        try:
            late_driver.run()
        except Exception as error:
            driver_error = error
        terminate_frame = b"X\x00\x00\x00\x04"
        for peer, sock in zip(("A", "B"), clients):
            if peer not in late_driver._terminated:
                try:
                    sock.sendall(terminate_frame)
                except OSError:
                    pass
        stdout, stderr = _collect(process, f"{binary.name} late-input case")
        if not queued:
            raise AssertionError(
                f"{binary.name}: could not queue late NUL after RUN_END; "
                f"controller={driver_error!r}; exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if process.returncode == 0 or b"MSL_CERTIFIED_END=" in stdout:
            raise AssertionError(
                f"{binary.name}: late event input was accepted; exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        driver_status = type(driver_error).__name__ if driver_error is not None else "returned"
        print(
            f"PASS {binary.name}: late NUL queued after B7 RUN_END and before Terminate; "
            f"exit={process.returncode} marker=absent controller={driver_status} root={root}"
        )
    finally:
        _close_clients(clients)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--normal", type=Path, required=True)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--driver-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    if not sys.platform.startswith("linux"):
        parser.error("the locked candidate process check requires Linux")
    driver_dir = args.driver_dir.resolve()
    if not (driver_dir / "deadlock_candidate.py").is_file():
        parser.error(f"no deadlock_candidate.py in {driver_dir}")
    sys.path.insert(0, str(driver_dir))
    import deadlock_candidate

    for binary in (args.normal.resolve(), args.release.resolve()):
        if not binary.is_file():
            parser.error(f"candidate binary not found: {binary}")
        _check_success(deadlock_candidate, binary)
        _check_late_input(deadlock_candidate, binary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
