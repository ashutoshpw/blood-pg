# Locked Linux unique-conflict candidate probe

This test-only executable runs the two PostgreSQL 18.6 conflicting `UPDATE`
schedules from the unique-conflict reference in #196 against the real
`Shared.new_with_unique_int4_waits` owner and the Linux locked publisher. The
controller starts a new executable process and database root for each outcome.
It uses two inherited private AF_UNIX SQL socket descriptors and one dedicated
bidirectional event descriptor. It does not open a listener or remove the root.

The probe is a bounded test candidate. It does not claim durable uniqueness,
general SQL support, PostgreSQL parity, crash safety under a live wait, or
performance.

## Build and run

On Linux with the pinned Blood 0.0.26 toolchain:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-unique-conflict.XXXXXX)
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
  int4_probe.unique_conflict_candidate.main --offline \
  -o "$build_dir/unique-conflict"
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/unique_conflict_candidate_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/unique_conflict_candidate_tests.blood --show-output
PYTHONDONTWRITEBYTECODE=1 python3 \
  tests/int4/unique_conflict_candidate_check.py "$build_dir/unique-conflict"
```

The controller starts the same Linux executable in two independent processes:

```text
unique-conflict commit  <fd_A> <fd_B> <fd_event> <empty_root>
unique-conflict rollback <fd_A> <fd_B> <fd_event> <empty_root>
```

Each invocation gets its own fresh root. The program requires an absolute,
existing empty directory, creates `bloodpg-data`, takes the exclusive database
lock, initializes the files, and seeds the reference table before reading SQL.
It retains successful and failed roots and writes evidence below the printed
`/tmp/bloodpg-unique-conflict-*` directory. Pass `--evidence-dir PATH` to use a
specific path that does not already exist.

The clean reopen command used twice after each schedule is:

```text
unique-conflict reopen <commit|rollback> <ROOT> <CERTIFIED_END>
```

Both reopens are separate processes. Each validates the locked recovery image,
expected rows, and exact certified WAL end. The runner retains their stdout and
stderr beside the original stream and candidate logs.

## Fixture and SQL schedule

The shared fixture matches #197: schema `bloodpg_multisession`, table
`unique_items`, relation OID `16401`, constraint `unique_items_value_key` on
`value`, and initial rows `(1, 10)` and `(2, 20)`. Both runtime sessions use
Read Committed.

| Ticket | Peer | SQL |
|---:|:---:|---|
| 1 | A1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 2 | A2 | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 1` |
| 3 | B1 | `BEGIN ISOLATION LEVEL READ COMMITTED` |
| 4 | B2 | `UPDATE bloodpg_multisession.unique_items SET value = 99 WHERE id = 2` |
| 5 | A3 | `COMMIT` or `ROLLBACK` |

A2 reserves unique int4 value `99`; B2 must return the actual scheduler wait on
that reservation. Before sending one `R` byte, the controller validates the
entire ten-record prefix through the merged #198 `EventDecoder` and
`EventValidator`. That check includes every dispatch and ticket, both explicit
transaction identities and their BEGIN tickets, all preceding replies, and
the typed BLOCKED identities, relation OID, column, value, and nonzero wait
ticket. Mutation controls alter those fields and require rejection before the
grant. A clock deadline only fails a stuck run; it never releases the holder.

The two schedule processes cover both release write orders. The commit case
sends the whole A3 Query before `R`. The rollback case splits A3 around `R`;
the server must retain the grant and wait for the full Query before executing it.

The two outcomes then diverge:

| Holder outcome | B2 response | Further B SQL outside the five-ticket event chain | Final rows |
|---|---|---|---|
| A3 `COMMIT` | Named unique violation `23505`, Ready `E` | `SELECT id, value FROM bloodpg_multisession.unique_items ORDER BY id` returns `25P02`, Ready `E`; `ROLLBACK` returns Ready `I`; the same SELECT then returns final rows | `(1, 99)`, `(2, 20)` |
| A3 `ROLLBACK` | Actual wake and resume returns `UPDATE 1`, Ready `T` | B `COMMIT` publishes under the database lock and resolves before its reply; `SELECT id, value FROM bloodpg_multisession.unique_items ORDER BY id` returns final rows | `(1, 10)`, `(2, 99)` |

The runner parses the final SQL result, including the relation OID and int4
descriptor, and checks exact row order and values. The candidate then verifies
the corresponding locked file image before it prints `UCC_CERTIFIED_END`.

## Publication and event behavior

For A3 commit and the later B commit after A3 rollback, the candidate prepares
the actual `Shared` pending token from the locked current files, submits the
sealed transaction bytes with `linux_publish.publish`, checks the real receipt,
and resolves the exact `Prepared` value through `Shared.resolve_publication`.
The SQL commit reply is queued only after successful resolution and an advanced
certified end. An error or uncertain publication fails the process without a
success reply.

The fixed v3 sideband contains only the five ticket chain. Its order is:

```text
QUERY_DISPATCH A1, TXN_BEGIN A1, REPLY_READY A1,
QUERY_DISPATCH A2, REPLY_READY A2,
QUERY_DISPATCH B1, TXN_BEGIN B1, REPLY_READY B1,
QUERY_DISPATCH B2, BLOCKED B2/A2,
QUERY_DISPATCH A3,
```

The committed chain continues with `PUBLICATION_COMMITTED`, actual committed
terminal, actual wake, A3 reply, B2 rejected recheck, and B2 `23505` reply.
The rollback chain continues with actual aborted terminal, actual wake, A3
reply, B2 accepted recheck, and B2 `UPDATE 1` reply. Both end with `RUN_END`.
The recorder enforces 17 records and 876 bytes for rollback, or 18 records and
944 bytes for commit. B's failed `SELECT`, rollback or commit, and final SQL
verification occur after `RUN_END` and do not enter the fixed ticket stream.

The controller validates the whole v3 stream with the merged #198 validator,
then requires EOF with no trailing bytes. The candidate closes the inherited
event descriptor only after the complete `RUN_END` frame has drained. In the
commit schedule, the first B followup repeats the final-row SELECT text while
the transaction is failed; it must return `25P02` and must not satisfy the
candidate's final-row completion flag. The candidate accepts B Terminate only
after the true final followup ordinal: B3 for rollback or B5 for commit. Both
SQL sockets handle fragmented startup and Query packets, bounded reads,
partial writes, EOF, and a 180 second monotonic deadline. Input, output, event
stream, records, queries, and polling are capped; malformed or unexpected
traffic fails closed.

## Negative controls and retained evidence

The Blood tests check that holder release requires all three facts: the full
`BLOCKED` frame drained, the reverse `R` received, and the complete holder
Query buffered. They check that the repeated failed SELECT cannot satisfy the
final-row flag and that B cannot terminate before its true final followup. They
also check that the event descriptor stays open until `RUN_END` output drains.
Before granting `R`, the live smoke mutates its ten-record prefix and requires
the merged validator to reject mismatched dispatch tickets, a reused BEGIN
identity, a mismatched BEGIN ticket, a mismatched reply ticket, altered
BLOCKED waiter or holder identities, a wrong B2 ordinal, and altered
reservation relation, column, value, or wait ticket. It also mutates the
completed stream and requires rejection of each of these cases:

- truncated `RUN_END`;
- bytes after `RUN_END`;
- sequence gap;
- a `WAKE` substituted for `BLOCKED`;
- a wrong run outcome;
- a mismatched frame length.

Each outcome directory retains `events.v3.bin`, `run.json`, candidate stdout
and stderr, final SQL reply frames, and two independent reopen captures. The
top-level `summary.json` records both results. A failed run also retains its
partial event stream and SQL timeline.

The local Python controller uses only the standard library and the merged
project-owned #198 event contract module. It does not import the in-flight
comparison controller and does not run PostgreSQL.
The `scripts/check` PostgreSQL reference cases remain separate behavioral
references; they do not prove this candidate matches PostgreSQL. There are no
engine, CI, existing-mode, benchmark, or shared-document changes in this slice.

## Initial local verification on 2027-01-02

With Blood 0.0.26 (`9278c48e`, store `33f2e756`):

- The focused candidate suite passed 3/3 tests in normal and release mode.
- The local socket controller passed both schedules. Commit emitted 18 records
  and 944 bytes; rollback emitted 17 records and 876 bytes. Both final SQL
  results matched, and each certified end passed two independent reopens.
- All six mutated-stream negative controls were rejected for each outcome.
- `git diff --check` passed.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
  exited 0. Its uncached workspace run passed 461/461 Blood checks; the
  PostgreSQL 18.6 reference checks and existing Linux and multi-session suites
  completed. This full gate did not execute the new candidate controller.

The initial retained local candidate artifacts were printed under
`/tmp/bloodpg-unique-conflict-a2jvlyqi/`. The retained full-check log is
`/tmp/bloodpg-ucc-full-check.log`. Those paths are host-local and are not
committed. The candidate stream evidence and reopen captures stay in the
outcome subdirectories under the printed candidate artifact root.

## Repair verification on 2027-01-02

The repair branch merged `origin/main` at #198 (`5acc954`) so the controller
could use the merged v3 decoder and validator. With Blood 0.0.26, the focused
candidate tests passed 5/5 in normal and release mode. The controller used
Python's standard library plus the merged project-owned event contract module.

The focused commands were:

```sh
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --offline \
  tests/int4/unique_conflict_candidate_tests.blood --show-output
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --offline \
  tests/int4/unique_conflict_candidate_tests.blood --show-output
build_dir=$(mktemp -d /tmp/bloodpg-unique-conflict-build.XXXXXX)
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build \
  int4_probe.unique_conflict_candidate.main --offline \
  -o "$build_dir/unique-conflict"
PYTHONDONTWRITEBYTECODE=1 python3 -B \
  tests/int4/unique_conflict_candidate_check.py "$build_dir/unique-conflict"
```

The controller retained its repair run under
`/tmp/bloodpg-unique-conflict-kng6gacm/`. Both release write orders passed:

| Outcome | A3 and `R` order | v3 records / bytes | Certified end | Final rows | Clean reopens |
|---|---|---:|---:|---|---:|
| Commit | complete A3 sent before `R` | 18 / 944 | 12472 | `(1, 99)`, `(2, 20)` | 2 |
| Rollback | A3 fragmented around `R` | 17 / 876 | 12472 | `(1, 10)`, `(2, 99)` | 2 |

For each schedule, the controller validated all ten prefix records before the
grant and rejected 18 prefix mutations covering all four dispatch tickets,
both BEGIN identities and tickets, all three initial reply tickets, BLOCKED
waiter/holder identity and B2 ordinal, and reservation relation/column/value
and wait ticket. The completed stream also
passed the merged validator and rejected all six retained full-stream
mutations. The commit case's failed B3 SELECT used the exact final SELECT SQL
and returned `25P02`/Ready `E`; the subsequent rollback returned Ready `I`, and
the true final SELECT returned the expected rows.

The retained evidence includes raw v3 streams, query/reply frames, mutation
results, process output, and two independent locked reopen captures per
outcome. The paths are local artifacts, not committed files.

The requested full check also passed with:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

It exited 0 with 463/463 workspace Blood checks and the PostgreSQL 18.6
reference and existing multi-session checks. The retained log is
`/tmp/bloodpg-ucc-repair-final-full-check.log`. The candidate controller was
run separately as shown above; `scripts/check` does not invoke this candidate.

## Provenance

The SQL schedule and constraint name come from the project-owned unique-conflict
reference trace and fixture in #196/#197, captured against PostgreSQL 18.6.
The implementation uses project-owned BloodPG `Shared`, recorder, publisher,
Linux file, and protocol modules. The low-level bounded socket and poll helpers
are exposed from `multisession_candidate` for reuse. `blood guide std` and
`blood map` were used to check the pinned standard-library I/O signatures and
the unique `Shared` constructor. Pregrant and completed-stream validation reuse
the merged #198 `tests/live_multisession/unique_conflict_events.py` contract.
No pgrust source, fixture, generated
translation, production endpoint, or third-party code is used.
