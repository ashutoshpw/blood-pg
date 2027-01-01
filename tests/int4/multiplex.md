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
explicit pending state. Each complete Query receives a bounded transport
identity with a per-peer ordinal starting at 1 and a checked process-wide
ticket. Partial queries, startup and `Terminate` do not allocate identities.
The pending core keeps the exact identity until one matching resume succeeds.
If the output queue is full, it retains the bounded resumed reply and queues it
once space is available. A second resume, stale identity or oversized reply
fails explicitly. Write-side EOF keeps complete input, pending work and unsent
output until they drain; a write failure marks a disconnected peer and clears
its undeliverable state explicitly. An input overrun while parked fails with
`InputLimit`.

The current literal-query adapter never returns pending. The pure state tests
exercise this path directly; this slice does not wire a shared scheduler
wakeup source, a third event descriptor or a real Shared rollback wait.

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
uses 1,024 genuine literal queries and a 1,024-byte requested server send
buffer. It requires a server `WouldBlock`; the host may accept each submitted
write in full, so a kernel short-write count is recorded without being required.
The EOF cases close A during a partial startup and after 32 pipelined complete
queries; they check cleanup of incomplete input, delivery of every completed
response, B's progress, and the process's bounded exit.

Run the pending-state tests in both build modes:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test tests/int4/multiplex_tests.blood
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release tests/int4/multiplex_tests.blood
```

These pure tests check identity allocation and overflow, per-peer ordinals,
global ticket uniqueness, wrong and stale resume identities, output capacity,
short-write compaction, one-time resume, write-side EOF retention, full-input
overflow, and explicit disconnect cleanup. They do not model a Shared owner or
produce SQL replies.

Run the local package check, then the existing full uncached gate:

```sh
set -eu
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
git diff --check
```

On Linux, `scripts/check` builds the probe in its temporary directory and runs
all five controller cases. The standalone commands above reproduce the pure
identity tests and socket probe.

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

### Transport identity and pending core on 2027-01-01

At the accepted M4 base `05e41cb04f6e84a7beef9bc5958dde3707c5558b`, the
dependency-free transport slice added a per-peer Query ordinal and one checked
process-wide ticket source. Only complete Query replies or pending outcomes
receive identities. Invalid consumed lengths fail before either counter moves.
Pending results retain their identity; a result that cannot fit in the output
queue stays in the bounded pending slot until queue space is available. Resume
after write-side EOF is allowed, and completion cannot close a peer while
buffered input remains. A disconnect clears undeliverable state explicitly.
An over-capacity pending input or oversized reply returns `InputLimit` or
`OutputLimit`; it does not clear pending state.

On Linux `5.15.0-198-generic` x86-64 with Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`) and PostgreSQL 18.6:

- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test tests/int4/multiplex_tests.blood --show-output`: 4/4 passed.
- The same focused command with `--release`: 4/4 passed.
- The offline build and `python3 tests/int4/multiplex_check.py` in `scripts/check`: all five socket cases passed. The backpressure case sent 1,024 literal queries and observed `send_would_block=11` in this run. The EOF case returned all 32 pipelined complete Query replies before close.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check`: passed.
- `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test` and `test --release`: 352/352 passed in each mode.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`: passed. This included the local multiplex cases and five PostgreSQL 18.6 multi-session reference schedules.
- `git diff --check`: passed.

The focused pure tests cover peer ordinals, interleaved global tickets,
partial/startup/Terminate non-allocation, checked exhaustion, wrong and stale
identities, full-output retention, short-write compaction, one-time resume,
write EOF, input overflow, oversized replies and disconnect cleanup. The
literal adapter still does not park. There is no Shared wait, rollback wakeup
source or third event descriptor in this slice. A parked live peer without a
read/write event source fails `NoInterest` instead of polling in a busy loop.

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
