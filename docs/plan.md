# Milestones and evidence

Integration snapshot on 2026-12-31. Each gate requires a dated commit, commands, environment, counts, failures and artifacts. A green library suite cannot advance a server gate.

| Gate | State | Exit evidence |
|---|---|---|
| M0 foundations | complete | pins verified, clean scaffold check, remote main and hosted CI verified before integration |
| M1 independent contracts | complete | five reviewed slices below with negative cases and reproducible tests |
| M2 vertical read | complete for bounded int4 | private socket, actual libpq and Blood client startup, SELECT literals, typed rows, failures, recovery to next query, simple and extended transcripts |
| M3 durable single writer | [complete for bounded int4](#bounded-m3-exit-on-2026-12-31) | VFS, heap, DDL, transactional catalogs, insert/read/update/delete, rollback, restart, torn writes and crash during recovery, zero lost acknowledgments |
| M4 concurrent OLTP | [in progress](#m4-concurrent-oltp) | indexes, uniqueness, lock waits, isolation schedules, vacuum, bounded resource soak, pgbench correctness |
| M5 workload decision | needs M4 and baseline | InstantDB subset including UUID, JSONB, functions, conflict handling and RETURNING, three-engine measurements and go/change decision |
| M6 broader parity | per capability | regression and isolation suites, driver/ORM matrix, operational recovery drills, security review, remaining SQL, replication and extension decisions |

## M1 ownership

One Luna worktree and PR per row. No imports from another pending branch. Local APIs are provisional. The parent owns adapters, shared contracts, evidence and integration. CI discovers each package or executable check independently.

| Owner and sole path | Inputs | Required result |
|---|---|---|
| Oracle, tests/oracle | PG 18.6 binaries | private disposable cluster, version guard, machine-readable positive and negative fixtures with metadata and error fields, mismatch self-test |
| Baseline, benchmarks | protocol in benchmarks.md | deterministic workload inputs, pgbench command manifest, footprint sampler and offline validation, no performance claim |
| Wire, src/wire | PG protocol docs | pure Blood startup decoder, SSLRequest and 3.0 parameter vectors, fragmented input, invalid lengths and termination, no listener |
| SQL, src/sql | PG grammar and type catalog | pure Blood SELECT signed int4 subset, typed descriptor, positions, unsupported and boundary cases, no executor |
| Storage, src/storage | crash contract | pure Blood model of append, flush, ack and reopen, exhaustive small failure traces, no real durability claim |

Review independent slices as their dependencies land. For each PR inspect the diff and source provenance, run tests at the exact head and against current main, require approval and successful CI on current revisions, resolve discussions and recheck base/head before guarded merge. Return defects to the owner. Re-run checks on merged main and record results via a tracker PR. Stop integration on red. The next M2 workstreams cover response encoding in src/wire and reference transcripts in tests/oracle. The integration owner will compare the encoded responses with the captured bytes before connecting the SQL and session layers.

## M1 integration evidence

On 2026-12-30 the parent reviewed each candidate and tested it against the current base. The following entries identify the reviewed heads and resulting main commits.

| PR | Reviewed head | Merge | Evidence and limits |
|---|---|---|---|
| [#1](https://github.com/ashutoshpw/blood-pg/pull/1) | d73b5bb | b0c2fa8 | 6 offline regressions and 3 live reference fixtures. Wrong ready status and extra messages are detected. |
| [#2](https://github.com/ashutoshpw/blood-pg/pull/2) | 598d888 | dd5063c | 12 startup tests. The [wire notes](../src/wire/README.md) record two stricter malformed-packet checks. |
| [#3](https://github.com/ashutoshpw/blood-pg/pull/3) | 739b96d | ae19621 | 9 model tests. Recovery reserves incomplete transaction IDs. No filesystem durability evidence. |
| [#4](https://github.com/ashutoshpw/blood-pg/pull/4) | 7379c23 | 7f93761 | 6 signed int4 tests. Empty and zero-column queries are outside the subset. No executor. |
| [#5](https://github.com/ashutoshpw/blood-pg/pull/5) | 58f12eb | b54cea1 | 31 benchmark tests. Two samples from a private PostgreSQL tree validated. No performance trial. |

Reproduce the combined local check at `b54cea122d64c75de0ad7f787c8f5ee7c023627d` with the [reference build](testing.md) and Blood 0.0.26.

```sh
PG_BIN="${PG_BIN:?set the PostgreSQL 18.6 bin directory}" BLOOD_NO_VERDICT_CACHE=1 BLOOD="$HOME/.blood/blood" scripts/check
```

All 27 Blood tests, 6 oracle regressions, 3 live PostgreSQL fixtures and 31 benchmark tests passed. Hosted CI runs the offline checks. The live checks exercise PostgreSQL only.

## M2 integration evidence

On 2026-12-30 the integrated base at `426cf23` passed 40 Blood tests, 12 offline oracle regressions, 12 live PostgreSQL fixtures and 31 benchmark tests. This includes #8 response encoders, #7 reference transcripts, #9 workspace and single-query probe, #11 frontend decoder and #10 incomplete-sign diagnostics.

The [session step](../src/session/session.blood) now connects these components. The [test adapter](../tests/int4/main.blood) replays nine Query messages and Terminate through one process. Its [comparison](../tests/int4/check.py) covers seven successes and two errors, each followed immediately by a success. See [the comparison limits](testing.md#m2-post-startup-replay).

On 2026-12-30, #12 added single-process replay, #13 added startup encoders, #14 verified libpq against PostgreSQL including a separate live notice, and #15 added synthetic startup policy. Merged main at `23921ba` passed 53 Blood tests, 22 oracle regressions, 12 live fixtures, the nine-query reference driver replay, the finite Blood replay and 31 benchmark tests.

The [private socket check](testing.md#m2-private-socket-check) connects the Blood startup and session steps. Reference and candidate use the same nine queries. The test harness supplies the listener.

On 2026-12-30, #16 added the Blood reference client, #19 captured PostgreSQL extended transcripts, #18 decoded the bounded extended frames, #20 added the synthetic client mode and #17 connected the Blood session to an inherited socket. At `0098b4a`, uncached `scripts/check` with PostgreSQL 18.6 passed 66 Blood tests, 34 oracle regressions, 12 live simple fixtures, 3 live extended exchanges, both nine-query libpq runs and 31 benchmark checks. The separate `tests/blood_client/check` passed 11 peer cases and the PostgreSQL smoke. Hosted checks passed without PostgreSQL.

The shared driver gate now runs the Blood client directly against the synthetic peer and includes its offline regressions. With `PG_BIN`, it also runs the reference client smoke.

On 2026-12-30, [#22](https://github.com/ashutoshpw/blood-pg/pull/22) added the extended session at `41ed0d4`, [#21](https://github.com/ashutoshpw/blood-pg/pull/21) integrated the paired Blood clients at `529c8d2`, [#24](https://github.com/ashutoshpw/blood-pg/pull/24) accepted one explicit text result format at `e71b3b7` and [#23](https://github.com/ashutoshpw/blood-pg/pull/23) integrated raw extended replay at `8cda58cec08c7e86604311573a6a763c5fe0e24a`.

At that last commit, the uncached command above with Blood 0.0.26 and PostgreSQL 18.6 passed 72/72 Blood tests, 34 oracle tests, 12 live simple fixtures, 3 live extended exchanges, both nine-query libpq sessions, both Blood client smokes, 11 client peer cases and 31 benchmark contract checks. The private Blood peer matched all three raw extended exchanges and switched between protocols in both directions. [Hosted offline checks](https://github.com/ashutoshpw/blood-pg/actions/runs/52706155977) passed. At this point repeatable live libpq extended replay on both peers was still pending. No filesystem durability or performance trial ran.

### M2 exit on 2026-12-30

[#25](https://github.com/ashutoshpw/blood-pg/pull/25) added reference driver replay at `dd8dbf6`.
[#26](https://github.com/ashutoshpw/blood-pg/pull/26) recorded the earlier evidence at `0ce23c9`.
[#27](https://github.com/ashutoshpw/blood-pg/pull/27) connected the Blood peer at
`5281e11d585b622fe7d27ba48df6f49571265479`. Reproduce with the uncached command above
using Blood 0.0.26 and PostgreSQL 18.6. All 72 Blood tests, 35 oracle regressions,
12 live simple fixtures, 3 raw extended exchanges, 11 client peer regressions and
31 benchmark checks passed. Both Blood client smokes passed. On each peer libpq
completed 9 simple and 3 extended cases on one connection. The extended sequence
returned 42, then SQLSTATE 42601 at position 9, then 42. Each result left the
connection idle. The [comparison limits](testing.md#m2-private-socket-check) apply.

This closes only the private int4 read gate. No standalone database, persistence,
transaction support or performance result follows from these checks.

## M3 initial ownership and dependencies

Each row starts from the M2 exit commit in its own worktree. No row consumes another
open branch. The integration owner reviews the byte contracts before connecting them.

| Owner | Scope | Acceptance |
|---|---|---|
| WAL codec | `src/storage/wal_codec*` | Bounded versioned page image, commit and abort records, checksum and corruption tests. Truncation alone never authorizes discard. |
| Fault device | `src/storage/fault_file*` | Pure byte model, short writes, stable and volatile state, failed sync, crash and repeated reopen. No host durability inference. |
| Reference | `tests/oracle/` | PostgreSQL 18.6 transaction trace with DDL, DML, rollback, error state and recovery. Preserve raw evidence and detect drift. |

Next combine the codec and device with a durable boundary and independent acknowledgment
ledger. Test incomplete tails, repeated recovery and failure during replay before adding
real filesystem I/O. Use the reference trace to constrain parser, catalog and heap work.
M3 requires both paths to converge on a single writer that passes the failure gates
in [testing](testing.md#failure-gates).

### M3 integration evidence on 2026-12-30

- [#29](https://github.com/ashutoshpw/blood-pg/pull/29) at `7d7c2bc` added a
  [20-query reference session](../tests/oracle/README.md) with rollback and
  failed-transaction recovery. The parent repeated it with a different relation
  OID and confirmed that changing the OID mid-session fails comparison.
- [#31](https://github.com/ashutoshpw/blood-pg/pull/31) at `75963c9` added the
  [fault file](../src/storage/fault_file.md). Empty persistence selections preserve
  stable EOF. A failed sync still fences the file.
- [#30](https://github.com/ashutoshpw/blood-pg/pull/30) at
  `4e2650047f730f0e8ec617433577f8135f448a88` added the
  [WAL codec](../src/storage/wal_codec.md). It rejects impossible prefixes and
  distinguishes partial header errors from a complete invalid header length.
  The uncached live command above passed 93 Blood tests, 44 oracle regressions,
  the M2 driver checks, the 20-query PostgreSQL trace and 31 benchmark checks.
  [Hosted offline checks](https://github.com/ashutoshpw/blood-pg/actions/runs/52712253422) passed.

The [paired WAL tests](../src/storage/wal_crash_tests.blood) exercise the codec
and file together under the [bounded crash schedule](testing.md#paired-wal-crash-schedule).
M3 remains open. Next design a recoverable durable boundary independent of the test
ledger and exercise crashes during actual redo. The SQL parser and wire encoders
can proceed separately against the merged reference trace.

### M3 integration through 2026-12-30 at 0666df1

[#33](https://github.com/ashutoshpw/blood-pg/pull/33) added pure response
encoders and [#34](https://github.com/ashutoshpw/blood-pg/pull/34) added private
page images. [#32](https://github.com/ashutoshpw/blood-pg/pull/32) exercised
paired WAL faults including an independently verified intact terminal after a
torn image. [#36](https://github.com/ashutoshpw/blood-pg/pull/36) validated
caller-bounded WAL prefixes. [#35](https://github.com/ashutoshpw/blood-pg/pull/35)
added the bounded SQL AST. At `0666df17c305da68ead3fd67a5a743667ba66210`,
the uncached live command above passed 130 Blood tests, 44 oracle regressions,
the M2 client checks, the PostgreSQL 20-query trace and 31 benchmark checks.
The parser and encoders have no transactional executor yet.

[ADR 0002](adr/0002-simulated-publication.md) proposes the next simulated
commit boundary. Control validation and redo planning can proceed independently
from the merged scanner and page codec. The integration owner connects them to
the fault file and external acknowledgment ledger. Catalog and heap payloads
remain separate until their formats have passed review. M3 remains open.

### M3 integration at 185b96c

The [heap](../src/storage/int4_heap.md) from [#37](https://github.com/ashutoshpw/blood-pg/pull/37)
preserves each matching row's other field during a single-column update.
The [catalog](../src/storage/int4_catalog.md) from [#39](https://github.com/ashutoshpw/blood-pg/pull/39)
identifies up to 15 two-int4 relations. The [redo planner](../src/storage/redo_plan.md)
from [#41](https://github.com/ashutoshpw/blood-pg/pull/41) checks every committed
image and verifies catalog and heap identities at each transaction boundary.
It returns a repair plan without modifying any files.

At `185b96c4d868be0fbf8c21e5ee25ccadabff20b2`, the live check passed 154 Blood
tests, 44 oracle regressions, private client checks, the PostgreSQL 18.6
transaction trace and 31 benchmark contract checks. The 13 synthetic tests for
the [response comparator](../tests/transaction/README.md) from
[#40](https://github.com/ashutoshpw/blood-pg/pull/40) passed separately.
The shared check now runs them in both offline and live modes.

M3 remains open. The integration owner must connect certified WAL metadata to
the planner, exercise interrupted writes and repeated repairs against the
independent ledger, and supply actual BloodPG responses for the 20-query
trace. The synthetic comparator tests establish no transaction execution or
durability guarantee.

### M3 integration at 1f9ecd4

- [#43](https://github.com/ashutoshpw/blood-pg/pull/43) validates published WAL
  boundaries. [#44](https://github.com/ashutoshpw/blood-pg/pull/44) applies the
  checked plan to a simulated 65,536-byte file. Tests reopen the file after
  interrupted repairs and compare stable bytes and decoded rows. The tests
  construct control slots directly and do not establish writer ordering.
- [#45](https://github.com/ashutoshpw/blood-pg/pull/45) adds the
  [in-memory executor](compatibility.md#m3-in-memory-transaction-replay).
  At `1f9ecd42fac183a64ede9a15c1aa37a98c6f860c`, a separate candidate run
  matched all 20 responses. The live gate passed 175 Blood tests, 44 oracle
  checks, the PostgreSQL 18.6 trace, client checks, 13 synthetic comparator
  tests and 31 benchmark contract checks. The shared gate now builds and
  runs the candidate in both offline and live modes.

M3 remains open. Next verify actual publication and interrupted repair together
against an independent acknowledgment ledger, then connect staged SQL changes
to that path. Real filesystem crash tests remain separate.

### M3 simulated publication at f7b65f3

[#46](https://github.com/ashutoshpw/blood-pg/pull/46) added the 20-response
candidate comparison to CI. [#47](https://github.com/ashutoshpw/blood-pg/pull/47)
added the single-writer simulator. At `f7b65f3f6afa63615a6d5053190ca3b52cdb6f35`,
the live gate passed with 187 Blood tests and all 20 candidate responses.

### M3 interrupted recovery at 1a2c2bd

At `1a2c2bd33363dbf6b4ab423af9a99a0925476eee` in
[#48](https://github.com/ashutoshpw/blood-pg/pull/48), the uncached release
suite and offline and live checks each passed 188/188 Blood tests. One new
test exercised all 18 [publication and repair schedules](testing.md#publication-and-applied-recovery).
It compared stable rows with an independent acknowledgment ledger after
repeated interruptions in the byte simulator.

M3 remains open. Next stage SQL changes for publication, withhold success
until the commit is eligible, and restore the session from repaired pages.
Real process and filesystem failure gates remain separate.

### M3 SQL publication and simulated restart

At `b66987d`, [#49](https://github.com/ashutoshpw/blood-pg/pull/49) and
[#50](https://github.com/ashutoshpw/blood-pg/pull/50) supplied the delta builder
and committed session restore. The merged live gate passed 204 Blood tests.

The [publication session](../src/session/publication.md) now gates simple Query
replies on simulated publication and restores SQL state from synchronized
repair. M3 remains open. Next exercise generated multi-transaction histories
against an independent ledger and define the OS file and directory sync
contract before testing real process crashes.

On the integration branch, 207 Blood tests passed in normal and release
builds. All 20 actual clean-path stdio responses matched the reference
capture. Separate simulated restart tests checked the expected SQL rows.

### M3 simulated SQL histories and Linux locking

At `4eba2b7cb76ac20a48c00755cfb634b62f2b624c`, the live gate passed 217
Blood tests and 20 actual SQL response comparisons. The [cross-table
tests](../src/session/publication_atomicity.md) check catalog and heap
visibility together. The [seven histories](../src/session/publication_history.md)
check ordered DML acknowledgments separately from recovered rows. An omitted
transaction 4 acknowledgment failed all seven histories in a temporary
release build. Forcing transaction 5 to commit failed only seed 3.

The [Linux lock probe](../tests/os_lock/README.md) passed separately on
Linux 5.15.0-198-generic x86-64 with Blood 0.0.26. The shared Linux gate now
requires reacquisition while the original process stays alive after close,
and separately after SIGTERM. Run `BLOOD="$HOME/.blood/blood" scripts/check`
with PG_BIN set as in [testing](testing.md) for the live reference checks.

M3 remains open. The [filesystem contract](../src/storage/os_contract.md)
requires positional I/O and sync preflight, then a real single-writer
adapter and independent process-crash ledger. Power loss requires separate
evidence.

### M3 Linux file API checks

On 2026-12-30 at `4bd7db9b465df556019734582dc01c7fb35cbc26`, the
[standalone I/O probe](../tests/os_io/README.md) passed on Linux
5.15.0-198-generic x86-64 with Blood 0.0.26. The live gate passed 217 Blood
tests and the separate lock check. In private copies, replacing positional
writes with sequential writes failed the byte comparison. Requesting 0666
files or 0777 directories failed independent mode checks.

The shared Linux gate now runs both probes with the selected compiler.
Run `BLOOD="$HOME/.blood/blood" scripts/check` for the offline path.
Next connect the validated WAL and repair logic to one locked database
directory and test restart under a separate process ledger. Successful
sync returns alone establish no crash or power-loss guarantee.

### M3 cross-table restart ledger

At `a6ce8286591b459f8499ef021938d7b3ae16f9a9`, the 14 synthetic ledger
controls passed separately from the 217 Blood tests. The shared gate now
includes a fifteenth control for contradictory whole states and a separate
[Blood replay](../tests/process_ledger/README.md#shared-simulated-restart-gate).
The parent checks two simulated reopens after COMMIT and two after ROLLBACK.
M3 still requires real file publication, recovery and process interruption.

### M3 Linux file adapters

At `78c97d45fa5287c6f2ffe156509e562879a889b6`, local normal and release
runs passed 222 Blood tests each. The three standalone Linux probes passed
alongside the live PostgreSQL 18.6 checks. The [Linux gate](testing.md#linux-file-adapters)
now runs the probes individually. They exercise real file operations on
synthetic inputs. SQL restart evidence still comes from the simulator.

M3 remains open. Next run the same COMMIT and ROLLBACK schedules through
the locked file adapters, collect actual SQL responses in a separate parent
and compare both tables after two independent process reopens. Then interrupt
publication and repair at controlled boundaries and reconcile acknowledged
commits. A clean process exit cannot establish crash or power-loss durability.

### M3 clean Linux process restarts

On 2026-12-30 at `bf39d66ad48ca43989d5729ec6af4a26e2d9d191`, the local
run on Linux 5.15.0-198-generic x86-64 with Python 3.14.5 passed
222 Blood tests in both builds and 30 synthetic ledger and controller tests.
The separate [real-file run](testing.md#clean-linux-process-restarts) passed
both schedules with Blood 0.0.26. Each fresh process returned seven actual
SQL responses. After replacing the derived data with a dirty image, two new
processes each returned both expected SELECT responses.

- COMMIT recovered items (7,80) and created (9,90).
- ROLLBACK recovered items (7,70) and the missing-relation error for created.

The two recovered images agreed byte-for-byte in each schedule. WAL and
control stayed unchanged across reads. These finite processes buffer replies
until clean close. M3 remains open for interruption during publication,
response delivery and recovery, including repeated repair interruption and
reconciliation of acknowledged commits. Power loss requires separate evidence.

### M3 Linux process interruptions

On 2026-12-30 at `e88115b0fe94f3b42b454c19c80f053b7cec6325`, the
[Linux interruption run](testing.md#linux-process-interruptions) passed
18/18 schedules with no skips on Linux 5.15.0-198-generic x86-64, ext4
(`rw,relatime`), Python 3.14.5 and Blood 0.0.26. The parent confirmed
kernel stops and lock contention before 22 direct-child kills. Two clean
reopens per schedule agreed on both tables and the repaired data bytes.

| Interruption | Schedules | Observed final transaction |
|---|---:|---|
| Before the marker write, including earlier WAL and body boundaries | 9 | Unpublished |
| After marker write or before marker sync | 2 | Published on this host. Either complete state is allowed |
| After marker sync or before reply | 2 | Published despite the lost reply |
| After the complete COMMIT reply | 1 | Published |
| Two successive repair kills after an acknowledged COMMIT | 4 | Published |

No acknowledged final COMMIT was lost in these five acknowledged schedules.
The child streams replies in a staged test build. The kernel and page cache
survive. This result cannot predict a power cut or device failure.

M3 remains open. Next exercise partial transfers, error fencing and longer
acknowledged histories across repeated interruptions. Keep power-loss
testing separate and retain failure artifacts for each failing schedule.

### M3 Linux histories and bounded writes

On 2026-12-30 the parent ran the [focused commands](testing.md#linux-histories-and-bounded-writes)
on merged main `a771d8771887552b913dfbf540f43d1d9ed17aef` with Linux
5.15.0-198-generic x86-64, ext4 (`rw,relatime`), Python 3.14.5 and Blood
0.0.26. The uncached release and normal suites passed 222/222 each and
`scripts/check` passed with private PostgreSQL 18.6. Both focused checks
were separate at that commit.

* [#73](https://github.com/ashutoshpw/blood-pg/pull/73) at `e20df3b`
  merged as `641599e`. Seeds 3, 13 and 29 passed across 18 clean processes
  including nine dirty-data repairs. The maximum WAL was 20,808 bytes.
  Actual SQL replies matched the acknowledged model across commits,
  rollbacks and failed transactions.
* [#74](https://github.com/ashutoshpw/blood-pg/pull/74) at `3a93706`
  merged as `a771d87`. Five matcher tests passed. The WAL append left
  389 bytes and the repair left a 1,021-byte prefix. Control bytes were
  consistent with any write of 8 through 11 bytes under the cap. Two SQL
  reopens per stop recovered the previous state for both pre-marker kills
  and retained the acknowledged commit after interrupted repair.

M3 remains open for later interrupted commits, competing writers and
I/O error handling. These staged requests do not establish spontaneous
short syscall behavior or power-loss durability.

### M3 Linux writer exclusion, error handling and later commits

On 2026-12-30 the parent ran the [focused checks](testing.md#linux-writer-exclusion-longer-histories-and-io-errors)
on Linux 5.15.0-198-generic x86-64, ext4 (`rw,relatime`), Python 3.14.5 and
Blood 0.0.26. These checks ran separately from the shared gate at each
listed merge.

* [#75](https://github.com/ashutoshpw/blood-pg/pull/75) at `af7b859`
  merged as `bb145e4`. Eight controls and three competing writer cases
  passed. The refused UPDATE left file contents and identities unchanged
  before the marker, after the COMMIT reply and during repair before sync.
  The unlocked change survived two clean reopens in each case.
* [#76](https://github.com/ashutoshpw/blood-pg/pull/76) at `7ba114e`
  merged as `1313ce4`. Fourteen controls and two wrong-phase injections
  passed. In 11 targeted strace 5.16 EIO cases the probe exited 1 with
  the expected error type, empty stdout and no subsequent traced database
  mutation or sync. No failed root was reopened. Substitution
  skips the syscall and cannot reproduce hardware writeback failure.
* [#78](https://github.com/ashutoshpw/blood-pg/pull/78) at `4651aae`
  merged as `30c7bd1`. Eight controls and four interruption cases passed.
  Query 36 followed two acknowledged COMMITs. The previous state survived
  before marker write. The new state survived after marker write on this
  host and after marker sync, without a reply in either case. Query 99
  acknowledged the ninth COMMIT. Eight repair interruptions without
  reseeding and two clean SQL reopens retained that full state.

M3 remains open for capacity and corruption checks. None of these runs
demonstrates power-loss durability.

### M3 Linux corruption and WAL capacity

On 2026-12-30 with pinned Blood 0.0.26 on Linux, the focused
[recovery and capacity checks](testing.md#linux-recovery-with-corrupt-files-or-a-full-wal)
passed on their respective merged trees. Both now run in `scripts/check`.

* [#79](https://github.com/ashutoshpw/blood-pg/pull/79) at `482ee4f`
  merged as `a81532a`. Five corrupt inputs failed without changing file
  bytes or identities. Two positive controls retained the acknowledged
  state across two SQL reopens each. The extra row was visible on the
  published source and absent from the copy with only the WAL suffix.
* [#81](https://github.com/ashutoshpw/blood-pg/pull/81) at `a7a902d`
  merged as `16d6228`. CREATE, INSERT and 248 changed updates used
  250 of 251 slots and 1,046,136 of 1,048,576 WAL bytes. The next update
  needed 4,168 bytes with 2,440 left. Rejection preserved the files and a
  fresh process read amount 248. The diagnostic names the error module.
  The specific capacity error is inferred from the source and byte counts.

M3 remains open. Next compare actual seeded transaction responses with
PostgreSQL 18.6 and test interactive acknowledgments before disconnect
and restart. These process tests keep the kernel running throughout.

### M3 live histories and interactive transactions

On 2026-12-30 on Linux with Blood 0.0.26, the [focused checks](testing.md#linux-interactive-transactions-and-reference-replay)
passed on their respective merged trees.

* [#83](https://github.com/ashutoshpw/blood-pg/pull/83) at `5c788e2`
  merged as `b8b91d5`. Across seeds 3, 13 and 29, 119 replies in 18
  sessions matched private PostgreSQL 18.6. Of these, 74 matched exactly
  and 45 matched under the documented comparison rules. A missing writer
  stream and a truncated final read retained 13 and two reference replies
  respectively in separate failure tests.
* [#84](https://github.com/ashutoshpw/blood-pg/pull/84) at `a33c879`
  merged as `f39dc1b`. The private socket probe returned COMMIT before
  disconnect and a new process read the committed row. Four malformed
  response controls failed as expected. The test checks fragmented
  startup, Query and Terminate using a synthetic preauthorized client.

M3 remains open. Next verify committed deletes with duplicates, automate
process kills after observed socket acknowledgments, and check transaction
status and restart reads through libpq. Power loss remains untested.

### M3 DELETE, socket interruption and driver evidence

On 2026-12-30 on Linux with Blood 0.0.26, the [focused checks](testing.md#committed-deletes-socket-interruption-and-libpq)
passed on their respective merged trees. DELETE used PostgreSQL 18.6,
the driver check used libpq 18.6 and the socket test used BloodPG alone.

* [#87](https://github.com/ashutoshpw/blood-pg/pull/87) at `6fced5a`
  merged as `91b16d4`. Across 42 sessions, 93 replies matched the
  reference and independent model. Twelve dirty reopens matched clean
  recovery images. A separate control changed byte 65,535 after a valid
  read and the controller rejected the image at that offset.
* [#88](https://github.com/ashutoshpw/blood-pg/pull/88) at `2a6ff8e`
  merged as `6bae240`. The client observed COMMIT and idle status before
  SIGKILL. A later update to 55 was still in a transaction at the second
  kill. Both recovery reads returned 99 with matching data images.
* [#86](https://github.com/ashutoshpw/blood-pg/pull/86) at `9aedfab`
  merged as `2019272`. Two libpq connections checked 42P01, 25P02,
  rollback to 70, commit and a fresh process reading 99. The forced
  failure control reported both client and probe exits.

M3 remains open for client disconnects around COMMIT and Linux no-space
error handling. These checks cover one writer with a running kernel.
Controlled power-loss evidence remains outstanding.

### M3 Linux I/O failures and client write EOF

* [#90](https://github.com/ashutoshpw/blood-pg/pull/90) at `a5d43a4`
  merged as `d5bb778`. Local strace runs passed 11 EIO and 10 ENOSPC
  cases and five negative controls. No subsequent database writes or
  barriers appeared in the traces. Failed roots stayed quarantined.
  Only the offline controls run in CI.
* [#91](https://github.com/ashutoshpw/blood-pg/pull/91) at `0e585e3`
  merged as `bfdd562`. All three [half-close schedules](testing.md#linux-client-write-eof)
  and eight negative controls passed. Forcing a wrong exit status after
  the complete reply failed the check and retained both acknowledgments
  in the saved ledger.

M3 remains open for partial and lost COMMIT replies and controlled
restart evidence. Syscall substitution and process exits on a running
kernel do not establish power-loss durability.

### M3 Linux COMMIT reply loss

[#93](https://github.com/ashutoshpw/blood-pg/pull/93) at `ccd2834` merged
as `174cce6`. The [reply-loss checks](testing.md#linux-commit-reply-loss)
passed 16 unit tests and three delivery schedules. All nine SQL reopens
returned 99, including when the client received no reply or only
CommandComplete. Both reopens after dirtying the data in each schedule
matched all 65,536 bytes of the clean reference. Independent controls
rejected a single command tag, an extra ReadyForQuery tag and a dirty
last byte on either recovery read.

M3 remains open for controlled restart evidence. The relay tests use
clean server exits and a running kernel.

### M3 Linux server send failure

[#96](https://github.com/ashutoshpw/blood-pg/pull/96) at `160cf83` merged
as `71f4b8c`. The [local trace](testing.md#linux-commit-send-failure)
showed the server's COMMIT send returning `EPIPE` after publication.
Only the baseline acknowledgment reached the client in that case.
Across the clean and failed sends, six SQL reopens returned 99 and four
dirty images matched their clean references after repair.

Five altered observations stopped before the post-COMMIT snapshot and
reopen. They covered signal termination, unexpected diagnostics, a failed
sync followed by success, reordered barriers and a failed close.
The shared suite runs the offline controls. Controlled restart and
power-loss evidence remain open.

### M3 guest restart after sync

[#95](https://github.com/ashutoshpw/blood-pg/pull/95) at `2edea28` merged
as `b30774c`. With a generic CPU build, the [QEMU restart check](testing.md#linux-guest-restart-after-sync)
verified the COMMIT reply before stopping the synced guest. Both SQL
reopens in a new guest returned `items=(7,80)` and `created=(9,90)`.
Both recovered data images matched the clean native reference. A separate
control changed byte 65,535 after each reopen. The SQL ledger still
reported the published rows, but the image check rejected the corruption
and retained the disk and logs.

M3 remains open. Next test a guest stop without the extra sync. The
default CPU build's stat failure under emulation remains unexplained.
Host cache loss and power loss remain untested.

### M3 guest stop after COMMIT

On 2026-12-30 [#99](https://github.com/ashutoshpw/blood-pg/pull/99) at
`2d78c9f` merged as `367c253`. On Linux with Blood 0.0.26, the release and
normal suites each passed 222 tests. The PostgreSQL 18.6 check passed
119 history replies and 93 DELETE queries. All 13 offline guest tests,
both opt-in [restart schedules](testing.md#linux-guest-stop-after-commit)
and [main CI](https://github.com/ashutoshpw/blood-pg/actions/runs/52854396286)
passed.

Without an extra guest sync, both reopens returned `items=(7,80)` and
`created=(9,90)`. Both data images matched the clean reference. In a
private control, setting byte 65,535 to 1 after the second reopen left
both SQL observations intact. The second image check rejected the change
at `committed-image-validation` and preserved the ledger and disk.

QEMU 6.2 TCG lacks AVX2 required by the default build. Keep the pinned
generic build for guest runs. The earlier incorrect stat offsets remain
unexplained. M3 stays open. Next interrupt a guest during recovery and
check both the SQL results and applied file contents after restart.

### M3 guest interruption during recovery and COMMIT

On 2026-12-31 the parent reran the integrated cases on Linux with
Blood 0.0.26, generic probes and QEMU 6.2 TCG. The
[guest test procedure](testing.md#guest-interruption-during-recovery-and-commit)
separates SQL responses from derived file measurements.

| PR | Reviewed head | Merge | Observed result |
|---|---|---|---|
| [#101](https://github.com/ashutoshpw/blood-pg/pull/101) | `798f3f7` | `83e25bd` | A stopped recovery process had written the clean image before sync. The next guest saw zeros and repaired the file again. |
| [#102](https://github.com/ashutoshpw/blood-pg/pull/102) | `78b7511` | `e2d4c50` | Before the marker write, both reopens returned the old state. After marker sync, both returned the new state. Neither stop produced a COMMIT reply. |
| [#103](https://github.com/ashutoshpw/blood-pg/pull/103) | `3d61855` | `4004d55` | After the marker write and before sync, both reopens returned the old state. A separate control with an added guest sync returned the new state. |

[Merged main at `4004d55`](https://github.com/ashutoshpw/blood-pg/actions/runs/52870650458)
passed hosted CI. Local checks passed six full-system cases, 27 focused tests and
222 Blood tests in both normal and release builds. With PostgreSQL 18.6,
`scripts/check` passed 119 history replies, 93 DELETE queries and the
libpq smoke test. Both malformed-marker controls failed as intended and
reported the complete guest error. The fragmented failure handling and
the controller's earlier reporting failures are documented in the
[guest notes](../tests/guest_restart/README.md#result).

### M3 partial writes across guest restart on 2026-12-31

| PR | Reviewed head | Merged main and hosted CI | Observed result |
|---|---|---|---|
| [#105](https://github.com/ashutoshpw/blood-pg/pull/105) | `f22f22819361250a0222b4898d1771aef4abf0b8` | [`3e36862955d33bbe2cf3a31336bde03e21148bc4`](https://github.com/ashutoshpw/blood-pg/actions/runs/52877171530) | After an acknowledged COMMIT, the interrupted repair left a visible prefix. The next guest started with zeros and recovered the published rows twice. |
| [#106](https://github.com/ashutoshpw/blood-pg/pull/106) | `fb645b6a4c4e3747183a90d8077529676d65ac37` | [`232364f3c7f635c63b05af31d999e30d52b36e8f`](https://github.com/ashutoshpw/blood-pg/actions/runs/52887050248) | Both pre-marker stops emitted no COMMIT bytes. With and without an added guest sync, both reopens returned the old SQL state and reconstructed the old data image. |

On merged main at `232364f`, 11 QEMU cases and 40 focused tests passed.
Blood 0.0.26 passed 222 tests in each of the normal and release builds.
With PostgreSQL 18.6, uncached `scripts/check` passed 119 history replies
in 18 sessions, 93 DELETE queries in 42 sessions and the libpq smoke test.
The [reproduction and negative controls](testing.md#partial-writes-across-guest-restart)
separate the files present before SQL from the rows and images after recovery.

M3 remains open. These bounded requests exercise guest interruption while
the host page cache survives. They establish neither spontaneous short
writes nor physical power-loss durability.

### M3 shorter SQL retry on 2026-12-31

[PR #108](https://github.com/ashutoshpw/blood-pg/pull/108) merged
`ba04307f706e053884754bcafb3893424a3e0f0f` at
`261b1dca28f9758e8be4d21e972cba8996448139`. On Linux with Blood 0.0.26,
the [retry check](../tests/linux_retry/README.md#reproduce) passed 23 tests,
14 negative controls and a 15-process run. After an interrupted COMMIT
with no reply, two reopens read the old row. A shorter SQL transaction
received a complete COMMIT reply and advanced the certified WAL end from
12,472 to 16,640 bytes, preserving 8,272 trailing bytes. After the test
dirtied the data file, two reopens returned `items=(7,71)`, found no
`created` table and produced the expected full retry image.

The [file checks](testing.md#shorter-sql-retry) now run in the Linux
`scripts/check` path. M3 remains open pending assessment of the bounded
single-writer exit criteria. The host kernel and page cache survived.

### Bounded M3 exit on 2026-12-31

[PR #109](https://github.com/ashutoshpw/blood-pg/pull/109) integrated the
shorter SQL retry at reviewed head `83f9ebcb108bfb00db13c89fd9f435e4f5b9e852`.
The [main run](https://github.com/ashutoshpw/blood-pg/actions/runs/52894784467)
covers merge `2ca7b6ecb27ab2b6003f07f514b9125b8df22399`. The exit applies
to the bounded int4 single writer. Earlier open items describe the state
at those commits.

| Requirement | Evidence and scope |
|---|---|
| Catalog, heap and SQL transactions | [Linux SQL and reference replay](testing.md#linux-interactive-transactions-and-reference-replay) and [DELETE and libpq](testing.md#committed-deletes-socket-interruption-and-libpq) exercised transactional table creation, insert, read, update, delete, failed transactions and rollback. |
| Publication and restart | [Modeled faults](testing.md#publication-and-applied-recovery) exercise partial persistence. [Linux process interruptions](testing.md#linux-process-interruptions) passed 18 schedules, including repeated stops during repair. A competing writer was refused at three tested stops. |
| Acknowledgments | No acknowledged commit was lost in the tested schedules. [Reply loss](testing.md#linux-commit-reply-loss) separates the client's complete reply from a committed transaction whose reply was lost. |
| Applied recovery | [Shorter retry](testing.md#shorter-sql-retry) passed 23 focused tests, 14 controls and 15 child processes. Actual SQL replies, retained WAL bytes and the complete repaired data images were checked separately. |

On Linux 5.15.0-198-generic x86-64 with Python 3.14.5 and Blood 0.0.26,
the merged tree passed 222 Blood tests in each build. Local PostgreSQL
18.6 comparisons passed 119 history replies in 18 sessions and 93 DELETE
queries in 42 sessions. The libpq smoke passed. To reproduce these local
checks, first build the [private reference](testing.md#reproduction-and-fault-model)
and keep its exported `PG_BIN` in the same shell.

~~~sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
export BLOOD_HISTORY_ORACLE_EVIDENCE_DIR=$(mktemp -d)
export BLOOD_LINUX_DELETE_EVIDENCE_DIR=$(mktemp -d)
"$BLOOD" test --release
scripts/check
~~~

The [11 separate guest runs](testing.md#partial-writes-across-guest-restart)
at `232364f` kept the host kernel and page cache running. Hosted CI runs
the offline checks. Host restart, controlled power loss and production
storage durability remain unverified. M4 concurrency work remains pending.

## M4 concurrent OLTP

At the M4 kickoff on 2026-12-31, [green main was `19ac44e`](https://github.com/ashutoshpw/blood-pg/actions/runs/52895699712).
At that point no concurrent BloodPG execution had been demonstrated. Later
sections record bounded multi-session evidence; M4 remains open. Keep the
[bounded M3 checks](#bounded-m3-exit-on-2026-12-31) green through every step.

### Integration boundaries

* [TransactionEngine](../src/session/transaction.blood) stages a private
  database copy. Publishing two such copies independently could overwrite
  an intervening commit. A shared owner must apply validated changes to
  current committed state, including catalog changes.
* The [int4 heap](../src/storage/int4_heap.md) allows duplicate keys and
  compacts on delete. An ordinal belongs to one immutable image. Define
  stable row and version identities before using row locks across images.
* The [Linux socket probe](../tests/int4/linux_socket.blood) serves one
  session. Keep the exclusive database file lock and one ordered publisher
  inside one process. Route multiple sessions through that owner. Keep
  runtime transaction IDs distinct from [WAL publication order](../src/storage/int4_delta.md).
  Validate the receipt before exposing a new commit or replying. Fence
  all sessions on uncertain storage failure and recover before reopening.
  Retain the current file formats and capacity errors until a separately
  reviewed migration covers compatibility and interrupted recovery.

### Independent first wave

Each row has one isolated owner and PR. Use only merged dependencies.
The parent integrates reviewed checks into `scripts/check`. Keep live
PostgreSQL evidence separate from offline checks.

| Scope | Acceptance before integration | Evidence |
|---|---|---|
| `tests/pg_multisession/` | Two PostgreSQL 18.6 clients and an observer on a private Unix socket. Prove blocker identity, no dirty read, Read Committed predicate recheck after commit and rollback, Repeatable Read snapshot retention and conflicting update failure (`40001`). | Reference only |
| `src/session/visibility*` | Exercise statement and transaction snapshots, active and completed IDs, own command order, aborted changes, reversed commit order and checked bounds. Reject inconsistent inputs. | Pure Blood visibility tests |
| `src/storage/int4_index*` | Compare derived equality lookups with heap scans on both columns across duplicates, extremes, update and delete. Bind results to one heap image. | Pure Blood index tests |

For every schedule record the seed or fixed operation order, backend and
session identities, transaction boundaries, barriers, replies and final rows.
Verify waits with observable state and deadlines. Elapsed time alone cannot
establish blocking. Preserve failing traces, reject deliberately altered
outcomes and clean up clients and temporary clusters on every exit.

### First wave evidence on 2026-12-31

The [PostgreSQL reference](../tests/pg_multisession/README.md) passed five
schedules with two clients and an observer on PostgreSQL 18.6. The
[standard checks](testing.md#m4-multi-session-reference) run offline controls
by default. Live schedules require `PG_BIN`.

On Linux x86-64 with Blood 0.0.26 and Python 3.14.5, the tree of
[`93d4f9c`](https://github.com/ashutoshpw/blood-pg/commit/93d4f9cbe2d16c2ab9629ac8f6ca4abce88fd231)
passed `PG_BIN= scripts/check` and `PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`
with `BLOOD="$HOME/.blood/blood"` and `BLOOD_NO_VERDICT_CACHE=1`.
Both runs passed 251 Blood tests and 19 offline controls. The live run
also passed three lifecycle controls and all five PostgreSQL 18.6 schedules
with zero cleanup errors. The [hosted offline run](https://github.com/ashutoshpw/blood-pg/actions/runs/52916416855)
passed. The local live log is `/tmp/tmp.lJUbKIQBzr/suite.log`.
The private `summary.json` and `trace.jsonl` in
`/tmp/bloodpg-multisession-e13sjuf_/` are temporary local artifacts.

The [equality index](../src/storage/int4_index.md),
[visibility](../src/session/visibility.md) and
[row-lock queue](../src/session/row_locks.md) have pure Blood tests.

### Fixed-relation scheduler and SQL syntax on 2026-12-31

The [shared owner](../src/session/shared_owner.md) tracks stable row and
version identities, snapshots and private writes. The [scheduler](../src/session/row_scheduler.md)
uses one catalog-validated descriptor and one lock queue per contended row.
The [13 acceptance cases](../src/session/row_schedule_cases.md) exercise
overlapping transactions, disjoint commits in both orders, atomic rollback,
predicate rechecks after release, cancellation, disconnect, deadlock victim
cleanup, queue exhaustion and an uncertain publication fence.

This covers the fixed-relation model in step 1. The descriptor cannot change
during a transaction. Visibility of concurrent catalog changes remains open.
The [SQL parser](../src/sql/README.md#concurrent-statement-api) recognizes
the schedule statements. It does not dispatch them to the shared owner.

On Linux x86-64 with Blood 0.0.26 and Python 3.14.5, run from the root with
`PG_BIN` pointing to PostgreSQL 18.6 binaries:

```sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1
"$BLOOD" test --release
PG_BIN="${PG_BIN:?set PG_BIN for the live reference}" scripts/check
```

| Merged revision | Default and release tests per build | Local suite log | Private PostgreSQL evidence directory |
|---|---:|---|---|
| [`bfbdf61`](https://github.com/ashutoshpw/blood-pg/commit/bfbdf617dda6d4f01e4578d76764d71415939964) | 309/309 | `/tmp/tmp.Uty8Fw3TZO/suite.log` | `/tmp/bloodpg-multisession-gwo9of7d/` |
| [`9809189`](https://github.com/ashutoshpw/blood-pg/commit/98091895155c810b877c9121e820d3a52dbdb2c9) | 314/314 | `/tmp/tmp.gHLXiosKVZ/suite.log` | `/tmp/bloodpg-multisession-1qxnh6ho/` |

Both runs passed 19 offline controls, three lifecycle checks and five
PostgreSQL reference schedules with no failures. The local logs and
`summary.json` and `trace.jsonl` files are temporary. The live schedules
ran only on PostgreSQL. The M3 checks still use a single writer.

### Offline comparison of the five schedules

At [`e45dc44`](https://github.com/ashutoshpw/blood-pg/commit/e45dc44ea92c0d43a2f309af97cd77deea336bd8),
all 22 [comparator tests](testing.md#m4-response-comparison) passed.
The comparator checks 47 operations across the five schedules, including
per-session replies and cross-session release order. The standard checks
run these synthetic cases independently of the PostgreSQL reference.
Those synthetic cases provide no live blocker or wake evidence.

The [reference and event checks](testing.md#m4-multi-session-reference)
now run offline in the standard suite. With PostgreSQL 18.6 configured,
the suite also validates the trace from the same five reference schedules.
The event checks use synthetic records.

The [Linux checks](testing.md#m4-two-client-transport) exercise one live
rollback wait and predicate recheck on two BloodPG connections to an in-memory
owner. The [publication-interruption check](testing.md#m4-linux-publication-interruption)
runs a fixed two-client schedule to four process-stop boundaries with a real
locked Linux publisher and two locked reopens per boundary. Its normal staged
run is now part of `scripts/check` on Linux, independent of `PG_BIN`; release
mode remains a separate local companion. The [candidate driver](../tests/live_multisession/candidate.md)
has offline coverage with scripted replies.

The [matched Linux run](testing.md#matched-linux-schedules) at
`76155fe` used the file-backed owner and process wrapper in normal and release
builds. Both matched all five PostgreSQL 18.6 schedules, including the two
observed waits, across 47 workload operations and 12 resets. Two clean
reopens per build recovered WAL end 54152 with stable file images.

The [deadlock and failed-block comparison](testing.md#matched-linux-deadlock)
uses a separate PostgreSQL 18.6 trace. In local normal and release runs of
the integrated tree at `28ac0d9`, PostgreSQL chose A as victim and BloodPG
chose B. Both matched all 11 response roles under the permitted branches.
BloodPG recovered rows (1,11) and (2,111) at WAL end 12472 with stable images
across two clean reopens per build. The PostgreSQL B-victim branch has
offline coverage.

The [holder-disconnect check](testing.md#matched-linux-holder-disconnect)
matched fresh PostgreSQL 18.6 Terminate and socket-close traces in local
normal and release builds based on `324c329`. Before B committed, the
BloodPG locked storage snapshot and PostgreSQL observer both showed
(1,10) and (2,200). B’s final SELECT matched the observer at (1,20) and
(2,200). All four runs recovered WAL end 12472 twice with stable file images.

### Linux publication interruption gate at `215d01b`

On 2027-01-02, the normal staged gate passed on Linux 5.15.0-198-generic
x86-64 with Python 3.14.5 and pinned Blood 0.0.26. The exact full command was
`PG_BIN= BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check`;
it exited 0 with PostgreSQL checks disabled. The focused suites passed 10/10
`test_build.py` controls and 38/38 `test_check.py` controls.

The normal staged probe reported these outcomes:

| Event | Reopened rows | Certified WAL end | B3 acknowledged |
|---|---|---:|---|
| `before_marker_write` | `(1,10), (2,200)` | 8304 | No |
| `after_marker_write` | `(1,10), (2,201)` | 12472 | No |
| `after_marker_sync` | `(1,10), (2,201)` | 12472 | No |
| `post_reply` | `(1,10), (2,201)` | 12472 | Yes |

The `after_marker_write` contract still permits either 8304 or 12472 when
both locked reopens agree. Each event also passed the held-lock refusal and
two-reopen image checks. A separate release companion built and passed all
four events; it is not part of `scripts/check`.

The full normal evidence directories are `/tmp/bloodpg-multisession-interrupt-jbjxv30r/`,
`/tmp/bloodpg-multisession-interrupt-up5ssbny/`,
`/tmp/bloodpg-multisession-interrupt-ax45ft39/`, and
`/tmp/bloodpg-multisession-interrupt-8iyzi0pw/`. Release evidence is in
`/tmp/bloodpg-multisession-interrupt-4wlldvd3/`,
`/tmp/bloodpg-multisession-interrupt-btsn385m/`,
`/tmp/bloodpg-multisession-interrupt-uf8qhtvc/`, and
`/tmp/bloodpg-multisession-interrupt-me9n8tlk/`. These are host-local
temporary paths. `scripts/check` removes its staged build directory on exit;
the GitHub workflow does not upload controller evidence.

The publication-interruption controller stops B while A remains active, then
kills the owner before running two locked reopens. It does not establish the
normal server startup path or prove that sessions remain blocked until repair
finishes. Architecture requires startup recovery and repair to hold the
exclusive database lock and complete before admitting sessions. Concurrent
online repair remains unverified. M4 step 2 remains open for the startup-repair
and session-admission evidence; steps 3 through 6 remain open.

### Linux multi-session repair interruption gate at `e80cd1b`

At integration commit
[`e80cd1ba9be1b80d61368144a38452f36f988d21`](https://github.com/ashutoshpw/blood-pg/commit/e80cd1ba9be1b80d61368144a38452f36f988d21),
the Linux gate kept all four publication-only cases and added two distinct
publication-to-repair cases. The four direct reopens begin from their
post-publication files. Each repair case starts from its own published root,
captures an independent clean reference, deliberately dirties the data file,
stops recovery after its first capped write, checks lock refusal, and requires
two clean reopens to match the reference. These repair cases repeat the
`after_marker_sync` and `post_reply` publication boundaries to exercise a
different recovery path; they do not replace the direct publication-only
reopens.

On Linux 5.15.0-198-generic x86-64, ext4 (`rw,relatime`), Python 3.14.5 and
pinned Blood 0.0.26, the exact normal command
`PG_BIN= BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check`
exited 0 with PostgreSQL checks disabled. The single focused discovery passed
67/67 tests: 10 publication builder controls, 38 publication controller
controls, 9 repair builder controls and 10 repair controller controls. The
10/38 publication counts recorded at #169 remain historical; the 67/67 result
includes both repair suites at this revision.

The gate reported these six cases separately:

| Path | Event | Reopened rows | Certified WAL end | B3 acknowledged |
|---|---|---|---:|---|
| Publication only | `before_marker_write` | `(1,10), (2,200)` | 8304 | No |
| Publication only | `after_marker_write` | `(1,10), (2,201)` | 12472 | No |
| Publication only | `after_marker_sync` | `(1,10), (2,201)` | 12472 | No |
| Publication only | `post_reply` | `(1,10), (2,201)` | 12472 | Yes |
| Publication plus repair | `after_marker_sync` | `(1,10), (2,201)` | 12472 | No |
| Publication plus repair | `post_reply` | `(1,10), (2,201)` | 12472 | Yes |

The `after_marker_write` publication-only contract still allows either end
8304 or 12472 if both locked reopens agree; this run observed 12472. Both
publication-to-repair cases stopped at the 1,021-byte data write, rejected a
concurrent opener while repair held the lock, and returned matching complete
data images on two separate clean reopens. The uncommitted A row `(1,11)` was
absent from every reported state.

A separate local release companion built both release probes and passed all
four publication-only cases and both publication-to-repair cases. The
reproduction commands are in the [Linux testing guide](testing.md#m4-linux-publication-interruption)
and the [repair guide](../tests/linux_multisession_interrupt/repair.md#manual-controller-commands).

Normal evidence directories, in table order, were
`/tmp/bloodpg-multisession-interrupt-_zt38ot6/`,
`/tmp/bloodpg-multisession-interrupt-5sq80ovd/`,
`/tmp/bloodpg-multisession-interrupt-cigiujjt/`,
`/tmp/bloodpg-multisession-interrupt-gn8_ac7t/`,
`/tmp/bloodpg-multisession-interrupt-4xiub1m3/`, and
`/tmp/bloodpg-multisession-interrupt-vbv5d3ej/`. Release evidence directories
were `/tmp/bloodpg-multisession-interrupt-1maxp3jk/`,
`/tmp/bloodpg-multisession-interrupt-ebnu9dvl/`,
`/tmp/bloodpg-multisession-interrupt-8hmdpn5l/`,
`/tmp/bloodpg-multisession-interrupt-2e0tb7ng/`,
`/tmp/bloodpg-multisession-interrupt-dub6ea64/`, and
`/tmp/bloodpg-multisession-interrupt-_y6rvy7m/`. They are host-local temporary
paths. The shared script removes its staged binaries on exit, and GitHub CI
does not upload controller evidence.

These are process interruptions with the Linux kernel and page cache running.
The 1,021-byte cap stages a caller request boundary and does not model
spontaneous short writes. The direct publication and repair cases do not test
the normal server startup path. The fixed synthetic startup-admission check and
its limits are recorded below. Online repair, host reset, power loss and
production storage durability remain unverified; M4 step 2 remains open.

### Linux two-peer startup admission gate on 2027-01-02

At the tested integration revision, the normal Linux gate
`PG_BIN= BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check`
exited 0 on Linux 5.15.0-198-generic x86-64 with Python 3.14.5 and pinned
Blood 0.0.26. PostgreSQL checks were disabled. The gate kept the four direct
publication cases and two direct publication-to-repair cases, then reused their
normal staged publication and repair probes for the startup handoff.

The fixed candidate passed both `after_marker_sync` and `post_reply`. Both
recovered certified WAL end 12472 and rows `(1,10), (2,201)`. The first run's
persisted manifest contained one positive and all eight negative controls:
malformed and incomplete startup, wrong, duplicate and early grants, an
unsupported query, invalid published WAL, and an extra final grant. The second
run's manifest contained its one positive case. Positive candidate children
were reaped with complete pipe drains, and the persisted per-peer captures were
reconstructed by the controller.

Both positive runs sampled lock contention at P, R and Q and reacquired the
lock after candidate exit. The separate source regression checked that one lock
descriptor remains deferred through both replies and sideband EOF. The
controller's injected pipe-drain, child-wait-timeout and post-spawn launch
failure cleanup checks also passed. The manual six-input both-profile command
passed all four normal and release boundary runs.

This is a fixed int4 adapter using synthetic preauthorized startup,
two inherited sockets, local temporary copies, and the Linux lock and repair
adapters. The finite P/R/Q samples do not prove uninterrupted runtime ownership
between samples; the source regression is a separate source-level check. This
does not establish general listener, authentication or database startup
behavior, production recovery, online repair, host-reset behavior or power-loss
durability. M4 remains open.

### Pre-merge #177 pending-startup repair gate on 2027-01-02

The normal Linux gate ran on the #177 changes based on
`9d977a3f2bec89f8a4fa720f8ab755747faecd23`, with this exact command:

```sh
PG_BIN= BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

It exited 0 on Linux 5.15.0-198-generic x86-64 with Python 3.14.5 and pinned
Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`). PostgreSQL checks were
disabled. The full gate passed 389/389 Blood tests, the existing
focused multi-session interruption discovery passed 75/75 tests, and the new
startup-repair discovery passed 10/10 tests. The four publication-only cases,
two publication-to-repair cases, and existing normal startup-admission check
also passed. That admission check remains in place with its eight negative
controls.

The new normal startup-repair controller passed both `after_marker_sync` and
`post_reply`. Each run started from its own private root, sent both complete
StartupMessages, observed `P`, granted `p`, and stopped the candidate after
exactly 1,021 repair bytes before `R` or a startup response. No peer bytes were
captured before admission. Each stopped child was killed and reaped with
complete pipe drains; lock refusal while stopped and reacquisition after kill
passed. Both separate clean reopens used the normal publication probe and
returned rows `(1,10), (2,201)` at certified WAL end 12472. Both manifests
recorded `clean_reopen_count=2`, no cleanup errors, and no controller failure.

The local evidence directories are
`/tmp/bloodpg-multisession-interrupt-ceppb6dr/` for `after_marker_sync` and
`/tmp/bloodpg-multisession-interrupt-l558zuo3/` for `post_reply`. These
process-interruption observations ran with the Linux kernel and page cache
active. They do not establish active-SQL repair, online repair, general
listener or authentication behavior, host-reset behavior, power-loss behavior,
media durability, production recovery, or performance. M4 remains open.

### #177 reviewed and merged integration evidence on 2027-01-02

The independent review of [#177](https://github.com/ashutoshpw/blood-pg/pull/177)
recorded head `1d248ead840ba5aaed9afbd511fb0d82c14a6ca2` against base
`9d977a3f2bec89f8a4fa720f8ab755747faecd23`. It merged into main commit
`745b01444488de384e47f8a8b16cb1c92a0b5ebe`, whose tree is
`0d95ee9daa6be89ff2750a844658a6ba95a37286`.

The hosted Linux contract check passed on the reviewed PR head
([run 53262553854](https://github.com/ashutoshpw/blood-pg/actions/runs/53262553854))
and on merged main ([run 53263618293](https://github.com/ashutoshpw/blood-pg/actions/runs/53263618293)).
The exact-head PG-enabled local check passed from a clean Git clone, recorded
at `/tmp/bpg-177-check.tj3fQq17/check.log`. An earlier source archive lacked
Git metadata, which the PG-enabled check requires, so that archive attempt is
not counted as evidence.

The separate post-merge local check ran on merged main with PostgreSQL 18.6:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD=$HOME/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

It passed with PostgreSQL checks enabled. The log is
`/tmp/bpg-177-main.mDKbEFDT/check.log`. The two pending-startup repair
manifests are `/tmp/bloodpg-multisession-interrupt-ww7ezyzh/manifest.json`
and `/tmp/bloodpg-multisession-interrupt-nyndn0be/manifest.json`. They record
the `after_marker_sync` and `post_reply` boundaries, respectively; both stop
after the 1,021-byte repair write, capture no peer bytes, and record two clean
reopens at certified WAL end 12472 with rows `(1,10), (2,201)`.

### Remaining M4 step 2 boundary

The #177 pending-startup case exercises PostgreSQL startup protocol state
while recovery runs. Its `P`/`p` handoff is not active SQL: the candidate is
stopped during the capped repair write, before `R`, either startup response,
or any Query dispatch. Recovery is therefore observed before admission. The
earlier fixed startup-admission candidate does execute its fixed SELECTs, but
only after verified recovery in a synthetic preauthorized adapter. Existing
matched five-schedule, deadlock, and holder-disconnect results above remain
evidence within their recorded scopes. The #177 pending-repair test adds a
stop during recovery before session admission; it does not exercise
publication or repair interruption with active SQL peers, or the acknowledgment
and reopen reconciliation required by the existing step 2 criteria. Step 2
and M4 exit criteria are unchanged. These checks make no online-repair,
production-recovery, or benchmark claim.

### Historical #178 step 3 read proposal

The [#178](https://github.com/ashutoshpw/blood-pg/pull/178) proposal to add an
all-matches equality read over one visible scheduler snapshot is now
historical. [#179](https://github.com/ashutoshpw/blood-pg/pull/179)
added the bounded scheduler read; [#180](https://github.com/ashutoshpw/blood-pg/pull/180)
connected the restricted second-column equality form to the in-memory SQL
adapter. `read_equal` returns matches in the scheduler scan's stable RowId
order and preserves duplicate rows. The SQL form refuses `ORDER BY`;
PostgreSQL gives no order guarantee for the form without it. These changes do
not add durable index state, uniqueness, general SQL support, or benchmark
evidence. The M4 step 2 startup and recovery gate remains open.

### Indexed equality read and SQL adapter evidence on 2027-01-02

- **#179:** The integration owner's mutation experiment at
  `0a0982ea0fd320b4736965a008208d9f69e46e87` made the lookup return stale
  scheduler state; all six original focused tests still passed. The first
  independent review accepted that head. After the owner revised the tests,
  the mutation failed in three cases. A fresh independent review accepted
  exact head `26ad1637808dbf56d00dd152555bc8567b79b40d` and its proposed merge
  tree with #178's merge `f4a9884bcf720b3c744060fd26a34c1720c5721e`. Merge
  `a81b097b22360ac497e14eb36fcaf1a8f62f7053`
  has parents `f4a9884bcf720b3c744060fd26a34c1720c5721e` and
  `26ad1637808dbf56d00dd152555bc8567b79b40d`, and tree
  `09104eb1af9fec149425453722695b38e3d7f5ad`. Hosted offline checks passed on
  the [PR head](https://github.com/ashutoshpw/blood-pg/actions/runs/53267636578)
  and [merged main](https://github.com/ashutoshpw/blood-pg/actions/runs/53268415212).
  Separately, the PostgreSQL 18.6 enabled local `scripts/check` passed on
  merged main;
  normal and release builds each passed 395/395 Blood tests. Logs:
  `/tmp/bpg-179-main.3ejqAnDR/check.log` and
  `/tmp/bpg-179-main.3ejqAnDR/release.log`.
- **#180:** A separate independent review of exact head
  `69adedcca4687454b49dfd86071c3d39689d00a3` found no blockers. Merge
  `1626a7ed91131abd4c319fba659a0260743c2fd6` has parents
  `a81b097b22360ac497e14eb36fcaf1a8f62f7053` and
  `69adedcca4687454b49dfd86071c3d39689d00a3`, and tree
  `417fbb97cc5f06e5abb540dd9bb518c1905066d9`. Hosted offline checks passed on
  the [PR head](https://github.com/ashutoshpw/blood-pg/actions/runs/53270562113)
  and [merged main](https://github.com/ashutoshpw/blood-pg/actions/runs/53271587590).
  Separately, the PostgreSQL 18.6 enabled local log records release checks
  followed by
  `scripts/check`; both runs passed 400/400 Blood tests:
  `/tmp/bpg-180-main.CQNjCIIZ/check.log`.

Reproduce the local PostgreSQL-enabled main check with:

```sh
PG_BIN=/tmp/bpg-ref/pg/bin BLOOD=$HOME/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

Four private fixed-query socket experiments under
`/tmp/bpg-180-socket.WTVKOhfV/` matched PostgreSQL 18.6 staged results for
empty, single-row, duplicate projected-value, and two distinct IDs sharing
value 10. These are supplemental temporary fixtures. They do not establish
checked-in socket regression coverage, general socket behavior, persistence,
or performance.

### PostgreSQL reference and hosted CI records for #182 and #183 on 2027-01-02

The #182 equality-read integration PR head `e781428df55054e0be4188e0bdec6018bb40f682`
has tree `3ef0bdf108163fd0f161868d2f302df3ebfbc9d1` and parent
`1626a7ed91131abd4c319fba659a0260743c2fd6`. Merged commit
`1d89857c1edfcb3604769a2664d40ab2884b147c` has tree
`8bc3ced14b5098e6b3074a46200ed13d22ae6c2f` and parents
`ac72d78c671c07c2652fbf51d413e2b8bf7a1a51` and the PR head. Its local
PostgreSQL-enabled `scripts/check` passed 28 offline multi-session controls,
the five PostgreSQL schedules, the deadlock reference, and both
holder-disconnect references. The log is
`/tmp/bpg-182-main.JvaVPeR5/check.log`.

The same run's [private BloodPG socket controller](../tests/int4/multisession_socket.md)
passed 29 controller tests. On private BloodPG sockets, the original rollback
wait completed 7 SQL queries with 15 sideband records; the second-column
equality case completed 6 queries with 7 sideband records. This is candidate
socket evidence, separate from the PostgreSQL reference results above.

Hosted Linux offline checks passed on the
[#182 PR head](https://github.com/ashutoshpw/blood-pg/actions/runs/53274860139)
and [#182 merge](https://github.com/ashutoshpw/blood-pg/actions/runs/53276511853).

The #183 unique-conflict reference PR head
`9c074f8825f9751a2d8f86d29fb3fb5150a7eaf9` has tree
`350feca4fc922a8ee40760e55e5122dc5e10368c` and parent
`1d89857c1edfcb3604769a2664d40ab2884b147c`. Merged commit
`55f97cfba1a2a83cd9176a76022df5b0bf45ae73` has that same tree and parents
`1d89857c1edfcb3604769a2664d40ab2884b147c` and the PR head. Its local
PostgreSQL-enabled `scripts/check` passed 30 offline multi-session controls,
the five PostgreSQL schedules, the deadlock reference, and both
holder-disconnect references. The log is
`/tmp/bpg-183-main.anuIm6kW/check.log`. A separately invoked
`--unique-conflicts` reference passed all four commit/rollback insert and
update cases. Its summary and trace are
`/tmp/bpg-183-main.anuIm6kW/unique/summary.json` and
`/tmp/bpg-183-main.anuIm6kW/unique/unique-conflicts-trace.jsonl`. Hosted Linux
offline checks passed on the [#183 PR head](https://github.com/ashutoshpw/blood-pg/actions/runs/53278289645)
and [#183 merge](https://github.com/ashutoshpw/blood-pg/actions/runs/53279267206).

The hosted runs above have no PostgreSQL service and cover only the offline
path. Local PostgreSQL logs and the separately retained unique-conflict
summary/trace are PostgreSQL 18.6 reference evidence only. They make no claim
that BloodPG enforces uniqueness.

### M4 unique-conflict reference and opt-in checks on 2027-01-02

[#184](https://github.com/ashutoshpw/blood-pg/pull/184) wired four
PostgreSQL 18.6 unique-conflict reference cases into `scripts/check`:
equal-value insert and conflicting update, each with commit and rollback
outcomes. Its head `55f7188383bb1a76331b41ed331ffc81f1f0815e` has parent
`9affb1c7950d0e8f031569a748374148d05cc02f` and tree
`032478b18e2a23e6d76d3a11907d8803ea6c61a8`. Merge
`a6d7173593da6b40fa09783b2a7a7df1c036e34d` has parents
`55f97cfba1a2a83cd9176a76022df5b0bf45ae73` and the PR head, and tree
`032478b18e2a23e6d76d3a11907d8803ea6c61a8`.

[#185](https://github.com/ashutoshpw/blood-pg/pull/185) added an opt-in
owner-level prepare check for one fixed unique int4 column; the default owner
remains unconstrained. Head `83d17375b791763611b25ab95d662d4ad984bb13` has
parent `271971a70cf626263a2dc649b229a091a9203f45` and tree
`2c0888816c2e12dd3c37edb53bafbe62cfddefe1`. Merge
`d3033bfd42983bbcf86d041574b89dc5d44947ce` has parents
`a6d7173593da6b40fa09783b2a7a7df1c036e34d` and the PR head, and tree
`26dab49c9471cd2e03bcb5e252d2ad3c3ac66a81`.

[#186](https://github.com/ashutoshpw/blood-pg/pull/186) added an opt-in
scheduler constructor that delegates prepare-time uniqueness checks to that
owner. Head `941b7e6bda5541806700360e9df98ae6018a21b4` has parent
`d3033bfd42983bbcf86d041574b89dc5d44947ce` and tree
`6f30d3da0b3f2824974bb679105e634ad2c4d8ce`. Merge
`cbd4fb945c4cb1e546909004e6510d742b39d470` has parents
`d3033bfd42983bbcf86d041574b89dc5d44947ce` and the PR head, and the same
tree. The owner and scheduler checks are deterministic in-memory model
transitions; the scheduler adds no unique-key lock or wait path and the option
is not wired to SQL DDL or the SQL adapter.

Hosted Linux `checks` passed on each PR head and merged main:
[#184 head](https://github.com/ashutoshpw/blood-pg/actions/runs/53281101411),
[#184 main](https://github.com/ashutoshpw/blood-pg/actions/runs/53282068305),
[#185 head](https://github.com/ashutoshpw/blood-pg/actions/runs/53282096001),
[#185 main](https://github.com/ashutoshpw/blood-pg/actions/runs/53283126982),
[#186 head](https://github.com/ashutoshpw/blood-pg/actions/runs/53285001815),
and [#186 main](https://github.com/ashutoshpw/blood-pg/actions/runs/53285741318).
Those hosted jobs are offline and do not provide PostgreSQL reference evidence.

With `PG_BIN=/tmp/bpg-ref/pg/bin`, `BLOOD=$HOME/.blood/blood`, and
`BLOOD_NO_VERDICT_CACHE=1`, merged-main local checks passed the five existing
PostgreSQL multi-session schedules and all four unique-conflict reference
cases. The #184 `scripts/check` and separate release run each passed 400/400;
#185 passed 407/407 in both normal and release builds; #186 passed 411/411 in
both builds. Logs: `/tmp/bpg-184-main.82ECZmze/{check,release}.log`,
`/tmp/bpg-185-main.PQmcN1vc/check.log`, and
`/tmp/bpg-186-main.OsgdEFr4/check.log`.

These records do not establish live BloodPG uniqueness, a unique-key wait and
recheck, SQL constraint or SQLSTATE behavior, or interrupted publication and
recovery with sessions active. SQL/catalog integration, live multi-client
unique waits, and the concurrent recovery gate remain open below. No benchmark
trial ran.

### M4 step 3 unique-int4 reservation evidence on 2027-01-02

These six slices passed internal independent review and add bounded shared
reservations and opt-in unique-int4 wait behavior. The final reviewed heads,
main merge commits and trees below are verified from Git. GitHub's formal
review list has no submitted reviews for these PRs; internal independent
review is recorded separately from GitHub approvals.

| PR | Scope | Reviewed head | Main merge / tree | Hosted offline checks, PR / main |
|---|---|---|---|---|
| [#188](https://github.com/ashutoshpw/blood-pg/pull/188) | Shared unique-int4 reservations | [`0b853ed`](https://github.com/ashutoshpw/blood-pg/commit/0b853edc2f739cd7334590057f4d75f673f2c480) | [`13e0b35`](https://github.com/ashutoshpw/blood-pg/commit/13e0b3576ad4e3d48cf1213bc2f921779e076aad) / `c89fed25fa373b7755d3861ab79caa3e1052cd84` | [53287898768](https://github.com/ashutoshpw/blood-pg/actions/runs/53287898768) / [53289231387](https://github.com/ashutoshpw/blood-pg/actions/runs/53289231387) |
| [#189](https://github.com/ashutoshpw/blood-pg/pull/189) | Reject mixed-book row keys exposed by #188 | [`7e42d8d`](https://github.com/ashutoshpw/blood-pg/commit/7e42d8dce0b2da5328149aa86c6f0072fd8e092f) | [`49c099f`](https://github.com/ashutoshpw/blood-pg/commit/49c099f95e422a0303d6111a00b64c342b05297a) / `47d0f4029166e2ec6201f32ccf06f6b10e57f5a8` | [53290753612](https://github.com/ashutoshpw/blood-pg/actions/runs/53290753612) / [53291998956](https://github.com/ashutoshpw/blood-pg/actions/runs/53291998956) |
| [#190](https://github.com/ashutoshpw/blood-pg/pull/190) | UPDATE destination-value waits and recheck | [`e91da6e`](https://github.com/ashutoshpw/blood-pg/commit/e91da6eb579d8aa8a1066d426860db1939b1c750) | [`db680a3`](https://github.com/ashutoshpw/blood-pg/commit/db680a3ffee407763a6d834379b2368a2e9f4c65) / `19e4b4df2c49ea4244b535645dc9556a2a24c2f4` | [53296875146](https://github.com/ashutoshpw/blood-pg/actions/runs/53296875146) / [53298602137](https://github.com/ashutoshpw/blood-pg/actions/runs/53298602137) |
| [#191](https://github.com/ashutoshpw/blood-pg/pull/191) | INSERT waits, including deadlock-victim cleanup | [`55e88bd`](https://github.com/ashutoshpw/blood-pg/commit/55e88bd7fff99e08534c19442ecc3a817b675046) | [`5ca4daf`](https://github.com/ashutoshpw/blood-pg/commit/5ca4daf0866e6d78e26cc240bfbaf4b98a93a41c) / `4fe0c42afee8fd96cd2df544f4f2dff232bfe8ad` | [53305571948](https://github.com/ashutoshpw/blood-pg/actions/runs/53305571948) / [53306912251](https://github.com/ashutoshpw/blood-pg/actions/runs/53306912251) |
| [#192](https://github.com/ashutoshpw/blood-pg/pull/192) | Named unique-violation `23505` wire subset | [`03b6400`](https://github.com/ashutoshpw/blood-pg/commit/03b640041e30a64830a7a44b4317cfa9cb3f0e36) | [`c07388a`](https://github.com/ashutoshpw/blood-pg/commit/c07388a0175bf9b3c8a0fff9dfc6791d3301a51f) / `44b2a18b5f2d63bd61ea5c9961c1a8bb6534aa2c` | [53308695671](https://github.com/ashutoshpw/blood-pg/actions/runs/53308695671) / [53310212113](https://github.com/ashutoshpw/blood-pg/actions/runs/53310212113) |
| [#193](https://github.com/ashutoshpw/blood-pg/pull/193) | Opt-in named unique-int4 binding | [`479e422`](https://github.com/ashutoshpw/blood-pg/commit/479e42203f8f9e0645ffe06ca09f5d201637bcb0) | [`02d47d6`](https://github.com/ashutoshpw/blood-pg/commit/02d47d6a568fc9b73327115df14c017d3ab540f6) / `a149c4414ccb22e17691b7066733d99c67b0707d` | [53309568491](https://github.com/ashutoshpw/blood-pg/actions/runs/53309568491) / [53310770151](https://github.com/ashutoshpw/blood-pg/actions/runs/53310770151) |

All hosted Linux offline `checks` runs passed. From each merged main root, the
local checks ran in this order:

```sh
export BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin
"$BLOOD" test --release
scripts/check
```

Both outputs were appended to that tree's `check.log` after its Git metadata
line. Line 1 records the merge commit, first parent, reviewed head and merged
tree SHAs. Lines 2 through 5 record the full release result, Blood version,
`ok: check`, and the normal `scripts/check` result, respectively.

| PR | Release tests | Normal `scripts/check` tests | Log |
|---|---:|---:|---|
| #188 | 416/416 | 416/416 | `/tmp/bpg-188-main.UZ6em3rB/check.log` |
| #189 | 417/417 | 417/417 | `/tmp/bpg-189-main.ljUd7DAM/check.log` |
| #190 | 427/427 | 427/427 | `/tmp/bpg-190-main.ZVis0GUG/check.log` |
| #191 | 438/438 | 438/438 | `/tmp/bpg-191-main.UYNGZn3L/check.log` |
| #192 | 440/440 | 440/440 | `/tmp/bpg-192-main.dkPD5aK8/check.log` |
| #193 | 443/443 | 443/443 | `/tmp/bpg-193-main.NTG0MXBA/check.log` |

Each normal `scripts/check` run also passed five PostgreSQL 18.6 multi-session
reference schedules and four PostgreSQL 18.6 unique-conflict reference cases.
Those PostgreSQL runs establish reference behavior only. They do not execute
the BloodPG scheduler through live SQL.

Through #193, the reservation and wait tests covered deterministic in-memory
owner and scheduler transitions. #193 opted a named fixed int4 binding into
that mode. The #192 encoder had constructed a bounded `23505` frame but was
still unconnected to the SQL session path at #193. #195 subsequently connected
named `23505` replies to the in-memory `Shared` UPDATE adapter and added
replacement wait-token handling. Live socket behavior remains unverified.
This evidence does not establish live SQL uniqueness, durable unique-index
behavior, reuse of an UPDATE's old value, concurrent recovery with sessions
active, or performance. The M4 gates and exit criteria remain unchanged.

### M4 unique-conflict candidate evidence on 2027-01-02

The merged PR heads and main commits are verified against GitHub and the local
main history. Each listed hosted `checks` run completed successfully on a push
to `main`; the `contracts` job uses `ubuntu-24.04`.

| PR | Scope | Reviewed head | Main merge | Hosted Linux main run | Release tests | `scripts/check` | Parent log |
|---|---|---|---|---|---:|---:|---|
| [#195](https://github.com/ashutoshpw/blood-pg/pull/195) | Shared named unique UPDATE waits | [`ca152fddd3a4152af534183243de83b5188aaf50`](https://github.com/ashutoshpw/blood-pg/commit/ca152fddd3a4152af534183243de83b5188aaf50) | [`d27824f58988a84f3cccf915fbaaa27c36a833b2`](https://github.com/ashutoshpw/blood-pg/commit/d27824f58988a84f3cccf915fbaaa27c36a833b2) | [53315140546](https://github.com/ashutoshpw/blood-pg/actions/runs/53315140546) success | 449/449 | 449/449 | `/tmp/bpg-195-main.Unxpagn3/check.log` |
| [#196](https://github.com/ashutoshpw/blood-pg/pull/196) | PostgreSQL 18.6 unique-conflict reference extractor | [`faebf9d44d0bd74bfdd9d254fe9b00e4d08fa4eb`](https://github.com/ashutoshpw/blood-pg/commit/faebf9d44d0bd74bfdd9d254fe9b00e4d08fa4eb) | [`8ddce8dfaeaf8e76bbee64675bf0083b87e15127`](https://github.com/ashutoshpw/blood-pg/commit/8ddce8dfaeaf8e76bbee64675bf0083b87e15127) | [53324017220](https://github.com/ashutoshpw/blood-pg/actions/runs/53324017220) success | 449/449 | 449/449 | `/tmp/bpg-196-main.dZaaH9DY/check.log` |
| [#197](https://github.com/ashutoshpw/blood-pg/pull/197) | Typed v3 Shared event recorder | [`ab7030034c917bec04682706a1688de671f2f530`](https://github.com/ashutoshpw/blood-pg/commit/ab7030034c917bec04682706a1688de671f2f530) | [`e408626c988ff27af307f34635d1af9600997a35`](https://github.com/ashutoshpw/blood-pg/commit/e408626c988ff27af307f34635d1af9600997a35) | [53326262768](https://github.com/ashutoshpw/blood-pg/actions/runs/53326262768) success | 458/458 | 458/458 | `/tmp/bpg-197-main.vxwTFZol/check.log` |
| [#198](https://github.com/ashutoshpw/blood-pg/pull/198) | v3 unique-conflict stream validator | [`830cdcccd37b8973b582e5a6eeff8498c5fd29ce`](https://github.com/ashutoshpw/blood-pg/commit/830cdcccd37b8973b582e5a6eeff8498c5fd29ce) | [`5acc9541abe4aae425016a257c1db16b714b2432`](https://github.com/ashutoshpw/blood-pg/commit/5acc9541abe4aae425016a257c1db16b714b2432) | [53330044110](https://github.com/ashutoshpw/blood-pg/actions/runs/53330044110) success | 458/458 | 458/458 | `/tmp/bpg-198-main.TViekRQX/check.log` |
| [#199](https://github.com/ashutoshpw/blood-pg/pull/199) | Linux locked unique-conflict candidate | [`e5a55e365f0d10177469d1076fa4c23f0301c0bd`](https://github.com/ashutoshpw/blood-pg/commit/e5a55e365f0d10177469d1076fa4c23f0301c0bd) | [`1bdcb4e7dd29f91c497c908a28c0c76a18ab25b7`](https://github.com/ashutoshpw/blood-pg/commit/1bdcb4e7dd29f91c497c908a28c0c76a18ab25b7) | [53335512691](https://github.com/ashutoshpw/blood-pg/actions/runs/53335512691) success | 463/463 | 463/463 | `/tmp/bpg-199-main.uq4uzruq/check.log` |
| [#200](https://github.com/ashutoshpw/blood-pg/pull/200) | Reject inconsistent `RUN_END` outcome copies | [`ad57abcc214b1b4d7ecdc0fb64684dbfa4cfc613`](https://github.com/ashutoshpw/blood-pg/commit/ad57abcc214b1b4d7ecdc0fb64684dbfa4cfc613) | [`fde7708b6ce7d6bc1ee4b67f872a7f2d3a59f5c8`](https://github.com/ashutoshpw/blood-pg/commit/fde7708b6ce7d6bc1ee4b67f872a7f2d3a59f5c8) | [53336322306](https://github.com/ashutoshpw/blood-pg/actions/runs/53336322306) success | 463/463 | 463/463 | `/tmp/bpg-200-main.5xm3xRW5/check.log` |

On each merge root, the parent separately ran the pinned release tests and
`BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`.
The table gives distinct release and `scripts/check` counts; the latter
includes PostgreSQL 18.6 reference checks. The hosted runs are separate CI
evidence.

The [#199 manual guide](../tests/int4/unique_conflict_candidate.md) records the
local Linux probe. Both holder outcomes rejected 18 pregrant mutations,
validated typed v3 wait linkage, and passed two independent locked clean
reopens at the certified end. In a separate parent-run comparison,
`/tmp/bpg-199-main.uq4uzruq/compare.py` compared 15 captured replies (eight
commit, seven rollback) with a fresh PostgreSQL 18.6 trace. All matched SQL,
command tags, rows, ReadyForQuery states, SQLSTATE values, and constraint names.
That comparison was manual; it is not an automated gate.

These are local probe and reference results plus hosted Linux check runs. They
do not establish live INSERT, durable index or uniqueness behavior, recovery
with sessions active, deterministic server-side short writes, or performance.
No #201 evidence is included.

### Dependent work and exit criteria

1. **Shared transactions and waits.** After visibility tests, add a bounded
   shared owner, per-session write sets and stable version identities.
   Test two overlapping transactions, disjoint updates without lost writes,
   consistent catalog visibility and atomic rollback. Add bounded lock
   queues, wakeup with predicate recheck, cancellation, disconnect and
   deadlock victim cleanup. Exercise queue exhaustion and require no leaked
   holders or waiters. Keep unsupported isolation levels explicit.
2. **Concurrent SQL and recovery.** After step 1 and the reference schedules,
   replay every PostgreSQL 18.6 schedule against two independent BloodPG
   connections to one database. Use the same initial rows, isolation levels,
   SQL operations, transaction boundaries and release barriers. Prove overlap
   and the same blocker relationship using BloodPG owner events in place of
   PostgreSQL observer queries. Require the independent-row update to finish
   while the other transaction remains open. Compare per-session replies,
   rows, command tags, SQLSTATE, transaction status and final rows against
   the reference. Predeclare allowed outcomes for nondeterministic schedules.
   Add a deadlock (`40P01`), failed blocks and disconnects on both engines.
   Interrupt BloodPG publication and repair with other sessions active.
   Reconcile each client's acknowledgments with two clean reopens and
   verified file images. Require zero lost acknowledged commits, no aborted
   effects and only whole outcomes for ambiguous replies.
3. **Indexes and uniqueness.** After step 1 and the index tests, integrate
   indexed reads and explicit unique definitions. Preserve duplicates on
   unconstrained heaps. Check scan equivalence and rollback. With step 2's
   clients, race equal inserts and conflicting updates against commit and
   abort. Verify waiting, recheck, `23505` where required, and heap/index
   agreement after recovery.
4. **Vacuum.** After steps 2 and 3, pin an old snapshot through updates,
   deletes and cleanup. Retain every version needed by readers or recovery.
   Release the snapshot, reclaim eligible versions and index entries, then
   demonstrate safe reuse, stable results and repeated recovery. Keep WAL
   recycling separate from tuple reclamation.
5. **Resource soak.** After step 4, predeclare session, memory, descriptor,
   queue, pin and storage limits, workload length and seeds. Run repeated
   contention, rollback, disconnect and vacuum cycles. Record high-water
   marks, progress and end counts. Require bounded growth, released resources,
   explicit capacity failures and clean restart. Respect the M3 WAL cap.
6. **pgbench correctness.** The current single-page heaps and bounded WAL
   cannot support the [primary workload](benchmarks.md#predeclared-primary-experiment).
   Track these prerequisites against the [manifest](../benchmarks/manifest.json).

   * Capture the initialization and prepared execution exchanges on private
     PostgreSQL 18.6. Use `pgbench --show-script=tpcb-like` to identify
     statement shapes. Require support for the initializer's schema, data
     loading, keys and maintenance commands. Verify balance arithmetic,
     account reads and timestamped history inserts against the reference.
   * After step 3, review a versioned storage migration for multi-page
     relations, indexes and adequate WAL capacity. Verify upgrade from M3
     images, recovery after interruption at each migration boundary and
     refusal of incompatible formats. Require full scale-1 initialization
     per database with 100,000 accounts, ten tellers, one branch and empty
     history. Check counts, keys and balances again after restart. Before
     reusing WAL, prove a durable checkpoint and safe replay across reuse.
   * After step 2, connect prepared execution to the shared transaction
     owner. Replay named Parse, parameterized Bind, Describe, Execute and
     Sync with repeated binds and independent session lifetimes. Compare
     parameter types, results, errors and recovery after Sync. Require
     unmodified pgbench 18.6 to complete prepared transactions on BloodPG
     using the initialized schema and verify committed effects on reopen.

   Once these prerequisites and steps 2–5 pass, run pgbench 18.6
   against BloodPG with the declared workload. Reconcile accounts,
   tellers, branches and history against an independent client ledger and
   compare fixed semantic replay with PostgreSQL under the
   [correctness rules](benchmarks.md#correctness-checks). Reject unresolved
   outcomes, unexpected errors, timeouts and lost acknowledgments. Record
   unsupported cases as open. A reduced smoke test cannot close this gate.

M4 stays open until reviewed integrated runs cover all six steps. Record
exact commits, commands, environment, counts, failures and exclusions by
evidence type. Performance comparisons and operational durability require
separate evidence.
