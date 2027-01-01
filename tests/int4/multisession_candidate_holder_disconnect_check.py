#!/usr/bin/env python3
"""Exercise live v3 holder disconnects and reject bytes after Terminate."""

from __future__ import annotations

import argparse
from pathlib import Path
import socket
import subprocess
import sys
import tempfile


_TRAILING_BYTE = b"\x00"
_CERTIFIED = b"MSL_CERTIFIED_END=12472\n"


def _launch(
    binary: Path, method: str, label: str
) -> tuple[Path, subprocess.Popen[bytes], tuple[socket.socket, ...]]:
    root = Path(tempfile.mkdtemp(prefix=f"bloodpg-holder-{label}-", dir="/tmp"))
    pairs = [socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM) for _ in range(3)]
    clients = tuple(pair[0] for pair in pairs)
    servers = tuple(pair[1] for pair in pairs)
    server_fds = tuple(sock.fileno() for sock in servers)
    try:
        process = subprocess.Popen(
            [str(binary), "holder-disconnect", method, *map(str, server_fds), str(root)],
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
        return process.communicate(timeout=15)
    except subprocess.TimeoutExpired as error:
        if process.poll() is None:
            process.kill()
        stdout, stderr = process.communicate(timeout=5)
        raise AssertionError(
            f"{label}: candidate exceeded its bound; stdout={stdout!r}; stderr={stderr!r}"
        ) from error


def _close_clients(clients: tuple[socket.socket, ...]) -> None:
    for sock in clients:
        try:
            sock.close()
        except OSError:
            pass


def _stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.kill()
        process.wait(timeout=5)


def _run_controller(driver_module: object, clients: tuple[socket.socket, ...], method: str):
    return driver_module.run_holder_disconnect_candidate(
        *clients,
        expected_method=method,
        startup_timeout=5.0,
        query_timeout=5.0,
        run_timeout=40.0,
        shutdown_timeout=5.0,
    )


def _check_success(driver_module: object, binary: Path, method: str) -> None:
    root, process, clients = _launch(binary, method, f"{binary.name}-{method}")
    try:
        result = _run_controller(driver_module, clients, method)
        stdout, stderr = _collect(process, f"{binary.name} {method} success")
        if process.returncode != 0:
            raise AssertionError(
                f"{binary.name} {method}: exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if stdout != _CERTIFIED:
            raise AssertionError(f"{binary.name} {method}: wrong marker {stdout!r}")
        if (
            result.certified_end != 12472
            or result.final_rows != (("1", "20"), ("2", "200"))
            or len(result.captures) != 6
            or len(result.events) != 21
            or result.received_bytes.get("events") != 1080
        ):
            raise AssertionError(
                f"{binary.name} {method}: end={result.certified_end}; "
                f"rows={result.final_rows!r}; captures={len(result.captures)}; "
                f"events={len(result.events)}; event_bytes={result.received_bytes.get('events')}"
            )
        for attempt in (1, 2):
            reopened = subprocess.run(
                [str(binary), "reopen-holder-disconnect", str(root), "12472"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=15,
                check=False,
            )
            if reopened.returncode != 0 or reopened.stdout != b"MSL_RECOVERED_END=12472\n":
                raise AssertionError(
                    f"{binary.name} {method}: reopen {attempt} failed with "
                    f"{reopened.returncode}; stdout={reopened.stdout!r}; "
                    f"stderr={reopened.stderr!r}"
                )
        print(
            f"PASS {binary.name} {method}: captures=6 events=21 bytes=1080 "
            f"certified_end=12472 final_rows=((1,20),(2,200)) locked_reopens=2 root={root}"
        )
    finally:
        _close_clients(clients)
        _stop(process)


def _check_trailing_after_holder_disconnect(driver_module: object, binary: Path) -> None:
    root, process, clients = _launch(binary, "terminate", f"{binary.name}-late-a")
    queued = False
    controller_error: BaseException | None = None
    base = driver_module.HolderDisconnectCandidateDriver

    class LateAByteDriver(base):
        def _accept_event(self, event: object) -> None:
            nonlocal queued
            super()._accept_event(event)
            if (
                event.kind == driver_module.holder_events.Kind.HOLDER_DISCONNECTED
                and not queued
            ):
                # The event proves the separate Terminate frame was consumed.
                # This NUL is a later write while A remains open.
                self.sockets["A"].sendall(_TRAILING_BYTE)
                queued = True

    try:
        driver = LateAByteDriver(
            *clients,
            expected_method="terminate",
            startup_timeout=5.0,
            query_timeout=5.0,
            run_timeout=40.0,
            shutdown_timeout=5.0,
        )
        try:
            driver.run()
        except Exception as error:
            controller_error = error
        stdout, stderr = _collect(process, f"{binary.name} late A input")
        if not queued:
            raise AssertionError(
                f"{binary.name}: late A NUL was not sent after HOLDER_DISCONNECTED; "
                f"controller={controller_error!r}; exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if process.returncode == 0 or b"MSL_CERTIFIED_END=" in stdout:
            raise AssertionError(
                f"{binary.name}: separate A NUL after Terminate was accepted; "
                f"exit={process.returncode}; stdout={stdout!r}; stderr={stderr!r}"
            )
        print(
            f"PASS {binary.name}: separate A NUL after observed HOLDER_DISCONNECTED "
            f"was rejected; marker=absent root={root}"
        )
    finally:
        _close_clients(clients)
        _stop(process)


def _check_trailing_after_b_terminate(driver_module: object, binary: Path) -> None:
    root, process, clients = _launch(binary, "terminate", f"{binary.name}-late-b")
    queued = False
    controller_error: BaseException | None = None
    base = driver_module.HolderDisconnectCandidateDriver

    class LateBByteDriver(base):
        def _send_terminate(self, peer: str, deadline: float) -> None:
            nonlocal queued
            super()._send_terminate(peer, deadline)
            if peer == "B":
                # Keep the byte in a distinct send call after B's X frame.
                self.sockets["B"].sendall(_TRAILING_BYTE)
                queued = True

    try:
        driver = LateBByteDriver(
            *clients,
            expected_method="terminate",
            startup_timeout=5.0,
            query_timeout=5.0,
            run_timeout=40.0,
            shutdown_timeout=5.0,
        )
        try:
            driver.run()
        except Exception as error:
            controller_error = error
        stdout, stderr = _collect(process, f"{binary.name} late B input")
        if not queued:
            raise AssertionError(
                f"{binary.name}: separate B NUL could not be queued after Terminate; "
                f"controller={controller_error!r}; exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if process.returncode == 0 or b"MSL_CERTIFIED_END=" in stdout:
            raise AssertionError(
                f"{binary.name}: separate B NUL after Terminate was accepted; "
                f"exit={process.returncode}; stdout={stdout!r}; stderr={stderr!r}"
            )
        print(
            f"PASS {binary.name}: separate B NUL at the final drain was rejected; "
            f"marker=absent root={root}"
        )
    finally:
        _close_clients(clients)
        _stop(process)


def _check_reverse_event_input(driver_module: object, binary: Path) -> None:
    root, process, clients = _launch(binary, "terminate", f"{binary.name}-reverse-event")
    queued = False
    controller_error: BaseException | None = None
    base = driver_module.HolderDisconnectCandidateDriver

    class ReverseEventDriver(base):
        def _accept_event(self, event: object) -> None:
            nonlocal queued
            super()._accept_event(event)
            if event.kind == driver_module.holder_events.Kind.RUN_END and not queued:
                self.event_stream.sendall(_TRAILING_BYTE)
                queued = True

    try:
        driver = ReverseEventDriver(
            *clients,
            expected_method="terminate",
            startup_timeout=5.0,
            query_timeout=5.0,
            run_timeout=40.0,
            shutdown_timeout=5.0,
        )
        try:
            driver.run()
        except Exception as error:
            controller_error = error
        stdout, stderr = _collect(process, f"{binary.name} reverse event input")
        if not queued:
            raise AssertionError(
                f"{binary.name}: reverse event NUL was not queued after RUN_END; "
                f"controller={controller_error!r}; exit={process.returncode}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        if process.returncode == 0 or b"MSL_CERTIFIED_END=" in stdout:
            raise AssertionError(
                f"{binary.name}: reverse event input was accepted; "
                f"exit={process.returncode}; stdout={stdout!r}; stderr={stderr!r}"
            )
        print(
            f"PASS {binary.name}: reverse event NUL after RUN_END was rejected; "
            f"marker=absent root={root}"
        )
    finally:
        _close_clients(clients)
        _stop(process)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--normal", type=Path, required=True)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--driver-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    if not sys.platform.startswith("linux"):
        parser.error("the locked candidate process check requires Linux")
    driver_dir = args.driver_dir.resolve(strict=True)
    if not (driver_dir / "holder_disconnect_candidate.py").is_file():
        parser.error(f"no holder_disconnect_candidate.py in {driver_dir}")
    sys.path.insert(0, str(driver_dir))
    import holder_disconnect_candidate

    for path in (args.normal, args.release):
        binary = path.resolve(strict=True)
        if not binary.is_file():
            parser.error(f"candidate binary not found: {binary}")
        _check_success(holder_disconnect_candidate, binary, "terminate")
        _check_success(holder_disconnect_candidate, binary, "socket-close")
        _check_trailing_after_holder_disconnect(holder_disconnect_candidate, binary)
        _check_trailing_after_b_terminate(holder_disconnect_candidate, binary)
        _check_reverse_event_input(holder_disconnect_candidate, binary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
