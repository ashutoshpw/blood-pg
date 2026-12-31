# Two-peer transport probe

`int4_probe.multiplex.main` is a test-only process entry for two distinct
inherited, nonblocking AF_UNIX stream sockets. The controller owns both socket
pairs and passes only the two server descriptors. The Blood process opens no
listener.

Each peer has an 8 KiB input buffer and an 8 KiB output queue. One turn reads at
most 4 KiB, dispatches at most 16 complete protocol steps, and attempts at most
8 KiB of writes per peer. Poll events are serviced for both peers before the
loop waits again. A five-second monotonic deadline bounds the process lifetime.
Output retains its unsent suffix across short writes and `WouldBlock`; read
interest is reduced when the bounded output queue has no room for one more
reply. EOF drains already-complete requests and queued replies, then closes that
peer. EOF in a partial startup or query frame discards that peer's incomplete
input and still lets the other peer progress. A `Terminate` frame closes its
peer after pending output drains.

Startup uses `bloodpg.session.test_startup_step` in preauthorized synthetic
mode. Post-startup requests use the existing `bloodpg.session.step`, including
its real literal `SELECT 42` response. The transport does not construct SQL
replies. `dispatch_query` is a single bounded synchronous adapter call; there
is no blocking socket operation or wait inside it. The dispatch result has an
explicit `Pending { ticket }` state; the peer parks on that ticket, and
`resume_pending` accepts only its matching result. The poll loop continues to
service the other peer and can observe EOF while one ticket is parked. The
current literal-query adapter never returns `Pending`, and this slice does not
wire a shared scheduler or its wakeup source.

## Manual testing guide

From the repository root, build the named entry and run the private controller:

```sh
set -eu
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/bloodpg-multiplex.XXXXXX")
trap 'rm -rf "$build_dir"' EXIT
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.multiplex.main \
  --offline -o "$build_dir/multiplex-probe"
python3 tests/int4/multiplex_check.py "$build_dir/multiplex-probe"
```

The Python 3.10+ standard-library controller verifies exact startup and
`SELECT 42` response bytes for both peers. Blood writes a `MUX_NEED_MORE` marker
after it parses A's incomplete startup or query, and a `MUX_BLOCKED` marker
after A's socket send returns `WouldBlock`. The controller waits for those
markers before sending B's complete request. It reads B's complete expected
wire response and EOF before completing or draining A. The backpressure case
uses 1,024 genuine literal queries, a 1,024-byte requested server send buffer,
and checks both `WouldBlock` and partial-send counters in Blood's final report.
The EOF cases close A during a partial startup and after a complete query; they
check cleanup of incomplete input, delivery of the completed response, B's
progress, and the process's bounded exit.

Run the local package check, then the existing full uncached gate:

```sh
set -eu
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
git diff --check
```

On Linux, `scripts/check` builds the probe in its temporary directory and
runs all five controller cases even when `PG_BIN` is unset. The standalone
commands above reproduce this part of the gate.

## Evidence and limits

Environment: Linux `5.15.0-198-generic` x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`). On 2026-12-31 the uncached local
checks passed:

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check`: passed.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test`: 309/309 passed.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.multiplex.main --offline -o "$build_dir/multiplex-probe"` followed by `python3 tests/int4/multiplex_check.py "$build_dir/multiplex-probe"`: passed all five controller cases. The final observed counters included startup fragment `startup_partial=2`, query fragment `query_partial=2`, backpressure `partial_sends=1` and `send_would_block=10`, partial-startup EOF `eof=1` and `truncated=1`, and complete-query EOF `eof=1`; every case closed both peers.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check`: passed with 309 Blood tests, 44 oracle regressions, 19 offline multi-session controls, the local M3 process/recovery checks, and 31 benchmark contract checks. `PG_BIN` was unset, so live PostgreSQL checks did not run.
- `git diff --check`: run before delivery.

The scoped `tests/linux_interrupt/build.py` update keeps the added `.Net` and
`.Clock` package caps in its staged manifest while adding `.Process` for the
existing M3 interruption probe. Its publication, repair, and contention
schedules passed in the full gate.

This is transport evidence only. Both clients run in one process against
private local sockets and issue literal read-only queries. It does not
establish concurrent transaction execution, isolation, locks, recovery,
storage durability, listener behavior, TCP behavior, or performance. M4
remains open.

The transport and Python controller are original BloodPG test code. The
controller compares returned frames with the existing PostgreSQL 18.6 capture
in `tests/oracle/fixtures.json`; fixture provenance and PostgreSQL License
context are recorded in `tests/oracle/README.md`. No external source code,
fixtures, generated translation, production endpoint, user data, or secret is
used.
