# Interactive Linux socket interruption regression

This focused controller drives the merged `int4_probe.linux_socket.main`
directly through an inherited private Unix `socketpair`. It builds the existing
entry from the checkout without copying or editing Blood source. The controller
reuses frame construction and parsing from
[`tests/int4/linux_socket_check.py`](../int4/linux_socket_check.py).

## Run

From the repository root on Linux with the pinned Blood 0.0.26 compiler:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-linux-socket-interrupt.XXXXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD="${BLOOD:-$HOME/.blood/blood}"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.linux_socket.main \
  --offline -o "$build_dir/probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_socket_interrupt -p 'test_*.py' -v
python3 tests/linux_socket_interrupt/check.py "$build_dir/probe"
```

The probe process is the direct child; no listener or wrapper shell is involved.
The controller sends complete SQL requests only after consuming the previous
complete backend response. There are no sleeps or stop-event timing assumptions.
Socket reads and child reap operations have bounded timeouts.

## Schedule and acknowledgment ledger

1. A fresh private root creates `items`, inserts `(7, 70)`, begins a
   transaction, and updates the row to `99`.
2. The controller accepts a COMMIT acknowledgment only when it reads exactly
   `CommandComplete("COMMIT")` followed by `ReadyForQuery("I")`. With that
   complete response consumed and the socket still open, it sends SIGKILL to
   the direct child without sending `X`, reaps it, and requires return code
   `-9`.
3. A separate `reopen` process reads `(7, 99)`. The same connection begins a
   new transaction and updates the row to `55`. The exact response is
   `CommandComplete("UPDATE 1")` followed by `ReadyForQuery("T")`. This staged
   result is recorded separately and never added to the COMMIT acknowledgment
   ledger. Control and WAL bytes must still equal the snapshot taken after the
   acknowledged COMMIT. The connected child is then SIGKILLed and reaped
   without COMMIT or `X`.
4. The controller overwrites the derived data file with a known private
   65,536-byte pattern, confirms this did not alter control or WAL, and runs
   two separate SQL `reopen` processes. Both must return `(7, 99)`. The first
   must replace the dirty data image; the second must preserve the repaired
   image byte-for-byte. Both reopens must leave control and WAL unchanged.

The standard-library tests reject a partial COMMIT response, an UPDATE response
standing in for COMMIT, `ReadyForQuery("T")` after COMMIT, and normal or
SIGTERM process exits in place of the required direct SIGKILL result.

## Failure artifacts and limits

Passing runs remove their private temporary workspace. A failing run keeps a
private `0700` workspace and prints its path, plus the `failure-artifacts` path
when that directory can be created. Artifacts use `0600` files and contain raw
socket requests and responses, child stdout and stderr, child argv/status,
controller events, the acknowledgment ledger, and bounded control/WAL/data
snapshots. Cleanup timeouts, fallback-kill failures, unreaped children, and
artifact-write failures are recorded alongside the original check failure.
The original error and workspace location are printed even when artifact writes
fail. No process environment is serialized.

This is process-interruption evidence on the running Linux kernel. SIGKILL does
not reset the kernel, page cache, filesystem, or storage device, so the result
does not establish power-loss or device-failure durability. The check covers a
single acknowledged transaction and one later uncommitted update. It does not
exercise competing writers, spontaneous short I/O, syscall fault injection,
network transport, or production endpoints. The only query values are local
synthetic int4 rows; no external service, real user data, credential, secret,
or third-party code or fixture is used.

## Recorded local evidence

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, and Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`) on 2026-12-30.

| Check | Result |
|---|---|
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux_socket.main --offline -o "$build_dir/probe"` | Built the original entry directly from the checkout. |
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests/linux_socket_interrupt -p 'test_*.py' -v` | 10 tests passed, including partial/wrong acknowledgment, Ready status, killed-child output, cleanup timeout/fallback/reap, artifact-write failure, and one-byte repair drift controls. |
| `python3 tests/linux_socket_interrupt/check.py "$build_dir/probe"` | Passed both connected direct-child SIGKILL cases, the exact COMMIT reply check, unchanged certified files and data after the uncommitted update, and two byte-identical `99` reads after dirty-data repair. |
| `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` | Passed the uncached shared suite. `PG_BIN` was unset, so live PostgreSQL checks were not run. |

The focused controller is standalone and is not added to the shared gate by
this slice. The shared `scripts/check` run therefore verifies the existing
gate on this base, while the first three rows verify this new check separately.
