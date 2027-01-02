# Private Shared rollback and equality socket probes

This focused live probe drives the merged `concurrent_session.Shared` adapter
through two PostgreSQL wire connections. A third inherited private socket
carries events from the actual `multisession_events.Recorder` and accepts one
reverse release grant. The controller creates local AF_UNIX socketpairs; the
probe opens no listener and uses no database files or production endpoints.

## Build and run

From the repository root, build into a private temporary directory and run the
normal and release probes:

```sh
set -eu
tmp_dir="$(mktemp -d /tmp/bloodpg-shared-socket.XXXXXX)"
trap 'rm -rf "$tmp_dir"' EXIT
BLOOD="${BLOOD:-$HOME/.blood/blood}"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build int4_probe.multisession_socket.main --offline -o "$tmp_dir/probe"
python3 tests/int4/multisession_socket_check.py "$tmp_dir/probe"
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" build --release int4_probe.multisession_socket.main --offline -o "$tmp_dir/probe-release"
python3 tests/int4/multisession_socket_check.py "$tmp_dir/probe-release"
```

Run the transport regressions in both builds and the controller checks with:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test tests/int4/multiplex_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$BLOOD" test --release tests/int4/multiplex_tests.blood --show-output
PYTHONDONTWRITEBYTECODE=1 python3 tests/int4/multisession_socket_tests.py
```

Run the full local gate with the private PostgreSQL 18.6 reference binaries:

```sh
BLOOD="$BLOOD" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

The probe makes each inherited socket nonblocking. Each poll turn reads at most
4 KiB from each ready descriptor and writes at most 4 KiB to each output. A
50 ms poll slice and one 8 second absolute deadline bound the run. SQL peers
and the event socket remain in the same poll set, with peer processing order
rotated between turns.

## Fixed schedule and evidence

The `Shared` fixture is constructed once with book ID `45325`, the descriptor
for `bloodpg_multisession.items(id int4, value int4)` at relation OID `16400`,
and seed rows `(1,10)` and `(2,200)`. The probe obtains row 1's stable ID from
`Shared.seeded_row_id_for_key` and the relation OID from `Shared.relation`.
It uses the original decoded Query strings when calling `Shared.step`.

The seven SQL Queries are:

1. A begins Read Committed and stages `value = 11` for row 1.
2. B begins Read Committed and submits the predicate update for row 1 where
   the visible value is still 10. `Shared.step` must return an actual wait.
3. The probe records and sends the actual `BLOCKED` event, including the
   owner-issued row identity, both xids, the relation, the lock wait ticket,
   and the two query identities. The controller validates it before release.
4. A sends the literal `ROLLBACK`. The probe holds its decoded Query without
   mutating state until it has both that complete Query and the controller's
   single `R` grant. The grant is accepted only after the full BLOCKED record
   has left the event socket.
5. A's real rollback transition wakes B. The probe calls `Shared.resume` with
   B's retained wait token exactly once. B's predicate is rechecked and the
   same request returns `UPDATE 1` with Ready status `T`.
6. B rolls back.
7. A selects row 1 and the controller verifies the actual descriptor, row
   value `10`, `SELECT 1`, and Ready status `I`.

The Recorder stream has 15 records: seven `QUERY_DISPATCH`, two
`TXN_BEGIN`, one five-record correlated rollback wait chain, and `RUN_END`.
The controller requires clean EOF on all three server-to-client streams after
both SQL Terminate messages. Before every chunk of A's release Query, it polls
A, B, and the sideband together. After the complete Query is sent, it performs
a zero-time poll of all three streams, then checks them again before each
attempt to send the `R` grant. It rejects SQL data or EOF and partial or
complete sideband bytes that are observable at those checks, as well as
duplicate grants, truncated responses, unexpected pending results, and
deadline expiry. The regression suite injects an A reply between partial
release-query writes and verifies that the final Query write and grant are
withheld; it also checks A data and EOF at the grant barrier.

After the complete release Query and its immediate zero-time check, the
controller holds the grant for 200 ms, polling in 50 ms slices within the
existing absolute deadline. The live smoke therefore exercises several server
poll turns with no grant. A controller regression introduces partial SQL and
sideband frames on a later slice and requires failure before `R` is sent.

Separate sockets cannot establish an atomic order between the controller's
last poll and the syscall that sends `R`. The server enforces the release
ordering: it retains A's decoded release Query without calling `Shared.step`
until it has received the complete Query, the `R` grant, and the fully emitted
`BLOCKED` record. Any `PendingPublication` result fails closed; this rollback
schedule has no successful publication path.

The implicit final SELECT has an unrelated scheduler terminal. Version 1
records only correlated wait-chain events, so the probe records the SELECT's
actual dispatch and wire response while omitting that unrelated terminal.

## Bounded second-column equality case

The same controller also launches one separate fixed `equality` mode. It
constructs a fresh `Shared` with rows `(9,42)`, `(2,42)`, `(7,42)`, `(8,99)`,
and `(1,10)`. Both inherited PostgreSQL wire peers execute three literal
queries against that same scheduler:

| Peer/query | SQL | Expected rows |
|---|---|---|
| A1 | `SELECT id FROM bloodpg_multisession.items WHERE value = -7` | no rows |
| B1 | `SELECT value FROM bloodpg_multisession.items WHERE value = -7` | no rows |
| A2 | `SELECT id FROM bloodpg_multisession.items WHERE value = 42` | `9`, `2`, `7` |
| B2 | `SELECT value FROM bloodpg_multisession.items WHERE value = 42` | `42`, `42`, `42` |
| A3 | `SELECT value FROM bloodpg_multisession.items WHERE value = 99` | `99` |
| B3 | `SELECT id FROM bloodpg_multisession.items WHERE value = 99` | `8` |

Each query is checked as an implicit `SELECT` with the exact `SELECT n`
command count, `ReadyForQuery` status `I`, `RowDescription` before every
`DataRow`, and `CommandComplete` then `ReadyForQuery`. The descriptor must name
the projected column and carry relation OID 16400, source attribute 1 for `id`
or 2 for `value`, int4 type OID 23, four-byte length, typmod -1 and text format.
The zero-match results still require their sourced descriptor and contain no
`DataRow` frames. The controller checks every cell, so losing one of the three
repeated `42` rows or changing the `SELECT n` count fails.

The multi-row `id` projection deliberately returns `[9,2,7]`, reflecting this
fixed seed's scheduler scan/RowId order and differing from signed-key order
`[2,7,9]`. No SQL `ORDER BY` is present, and this does not establish a general
ordering guarantee. The six `QUERY_DISPATCH` records must use per-peer
ordinals 1 through 3 and global transport tickets 1 through 6, followed by
`RUN_END` with six prior records. There are no explicit transactions or wait
chains in this case. Both peers terminate, all three streams reach clean EOF,
and the probe must exit with its exact success marker.

The standard controller command above runs the original rollback case first,
then the equality case. The existing `scripts/check` controller invocation
therefore includes both without changing the shared gate or its fixed seven
query rollback fixture. The equality seed, expected rows and event count are
separate from that rollback fixture.

## Limits

This proves one local in-process rollback wait and predicate recheck plus one
fixed second-column equality case on the int4 adapter. The equality case uses
one statement-visible scheduler scan per query and does not prove
transaction-level repeatable-read isolation. Neither case proves a certified
publisher, durability, recovery, commit wake behavior, production listener
behavior, TLS, broad SQL, or the full five-schedule client/validator run. It
does not apply the 82-record full-suite event schedule from
`tests/live_multisession/events.md`; the rollback probe retains its original
seven-query, one-wait schedule and the equality run has six SELECTs plus
`RUN_END`. No benchmark or resource soak is part of this check. The
controller's 200 ms observation is finite. It can reject bytes or EOF that
arrive during its polls, but it does not prove the absence of a response after
the observation window or establish atomic socket ordering. The server-side
gate is responsible for preventing pre-grant release processing.

The local Python controller consumes the repository's v1 `EventDecoder` and
uses the repository oracle parser for actual backend wire frames. The Blood
server emits its event bytes only through the merged Recorder. No external
engine implementation or generated translation is used; Python tooling uses
the standard library.

## Local run record

On 2027-01-01 on Linux x86-64 with Blood 0.0.26 (`#9278c48e`), Python 3.14.5,
and PostgreSQL 18.6, the normal and release transport suites each passed 5/5
tests. The controller suite passed 22/22 tests. Both normal and release socket
probes completed all seven SQL queries, emitted all 15 validated sideband
records, observed row 1 as `10` after A's rollback, and shut down all three
streams cleanly.

`BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1
PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` passed with 366 Blood checks, 44
Oracle checks, 19 offline multi-session controls, three lifecycle controls,
five PostgreSQL reference schedules, and 31 benchmark contract checks.

On 2027-01-02, the focused normal and release runs each passed the unchanged
rollback case (7 queries, 15 sideband records) and the equality case (6
queries, 7 sideband records). The normal and release multiplex suites each
passed 5/5, and `PYTHONDONTWRITEBYTECODE=1 python3
tests/int4/multisession_socket_tests.py` passed 29/29.

The full gate also passed with this exact command:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It exited 0 on Linux 5.15.0-198-generic x86-64 with Python 3.14.5, Blood
0.0.26 (`#9278c48e`, store vintage `#33f2e756`) and PostgreSQL 18.6. It passed
400/400 Blood checks, the existing five PostgreSQL multi-session reference
schedules, 29 controller regressions, and the original plus equality socket
cases. The PostgreSQL schedules are separate oracle evidence; the equality
case itself uses only the local `Shared` probe, hand-authored rows and private
Unix socketpairs. It is not a PostgreSQL comparison or general server claim.

The equality implementation calls the in-repository
[`Shared.step`](../../src/session/concurrent_session.blood) path and the
snapshot-scoped [`indexed_read.read_equal`](../../src/session/indexed_read.blood)
implementation, whose [`int4_index` contract](../../src/storage/int4_index.md)
preserves scan insertion order and duplicate multiplicity. The fixture and
expected results are authored in this test; no third-party engine source,
fixtures or generated translation were used. The controller uses Python's
standard library plus the repository's event decoder, wire oracle and
`multiplex_check` helpers. No production endpoint, user data or real secret is
used.
