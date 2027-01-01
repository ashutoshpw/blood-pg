"""Small nonblocking transport primitives shared by live candidate drivers."""

from __future__ import annotations

import time
from typing import Callable, Sequence


SelectFunction = Callable[
    [Sequence[object], Sequence[object], Sequence[object], float],
    tuple[Sequence[object], Sequence[object], Sequence[object]],
]


class TransportError(RuntimeError):
    """A bounded candidate transport operation could not complete."""


def wait_ready(
    readers: Sequence[object],
    writers: Sequence[object],
    deadline: float,
    *,
    context: str,
    clock: Callable[[], float] = time.monotonic,
    select_fn: SelectFunction,
) -> tuple[tuple[object, ...], tuple[object, ...]]:
    """Wait for a ready descriptor without extending an absolute deadline."""

    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            raise TransportError(f"{context}: timed out")
        try:
            readable, writable, _exceptional = select_fn(
                list(readers), list(writers), [], remaining
            )
        except InterruptedError:
            continue
        except (OSError, ValueError, TypeError) as error:
            raise TransportError(f"{context}: poll failed: {error}") from error
        if not readable and not writable:
            raise TransportError(f"{context}: timed out")
        return tuple(readable), tuple(writable)


def readable_now(
    readers: Sequence[object],
    deadline: float,
    *,
    context: str,
    clock: Callable[[], float] = time.monotonic,
    select_fn: SelectFunction,
) -> tuple[object, ...]:
    """Return descriptors readable now, retrying interrupts only to deadline."""

    while True:
        if deadline - clock() <= 0:
            raise TransportError(f"{context}: timed out")
        try:
            readable, _writable, _exceptional = select_fn(list(readers), [], [], 0)
        except InterruptedError:
            continue
        except (OSError, ValueError, TypeError) as error:
            raise TransportError(f"{context}: read poll failed: {error}") from error
        return tuple(readable)


def send_all(
    sock: object,
    data: bytes,
    deadline: float,
    *,
    context: str,
    readers: Sequence[object],
    on_readable: Callable[[object], None],
    clock: Callable[[], float] = time.monotonic,
    select_fn: SelectFunction,
    on_sent: Callable[[int], None] | None = None,
    before_send: Callable[[], None] | None = None,
) -> int:
    """Write all bytes, polling and servicing readers before every attempt.

    ``before_send`` runs after the blocking readiness poll and after ready input
    has been handled. Drivers can use it for an additional zero-time guard at
    a causality-sensitive write boundary. Short writes and EAGAIN always return
    through the absolute-deadline poll before retrying.
    """

    offset = 0
    while offset < len(data):
        readable, writable = wait_ready(
            readers,
            (sock,),
            deadline,
            context=context,
            clock=clock,
            select_fn=select_fn,
        )
        for reader in readers:
            if reader in readable:
                on_readable(reader)
        if sock not in writable:
            continue

        if before_send is not None:
            before_send()
        if deadline - clock() <= 0:
            raise TransportError(f"{context}: timed out")
        try:
            sent = sock.send(data[offset:])  # type: ignore[attr-defined]
        except (BlockingIOError, InterruptedError):
            continue
        except OSError as error:
            raise TransportError(f"{context}: socket write failed: {error}") from error
        if sent <= 0:
            raise TransportError(f"{context}: socket write made no progress")
        offset += sent
        if on_sent is not None:
            on_sent(sent)
    return offset
