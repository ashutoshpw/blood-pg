# Linux WAL capacity boundary

This standalone check builds the repository's unmodified `int4_probe.linux.main`
and drives its real Linux files with committed SQL. It uses a private database
root and bounded simple-query batches. Run from any directory on Linux:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 tests/linux_capacity/check
```

The probe's `Stdio.read_all_bytes` budget is 8,192 bytes. The controller checks
each complete input stream before launch and sends at most 64 updates in one
child process. The only build is the normal workspace build of
`int4_probe.linux.main`; no source is copied or instrumented.

## Workload and derived limit

The initial committed SQL creates one two-column table and inserts one row.
`CREATE TABLE` changes the catalog page and creates an empty heap page, so its
WAL transaction uses two 4,136-byte page-image records and a 32-byte terminal.
The insert and each subsequent changed update use one image and one terminal:

| Work | WAL bytes |
|---|---:|
| Create table: 2 images + terminal | 8,304 |
| Insert: 1 image + terminal | 4,168 |
| Seed total | 12,472 |
| One changed `UPDATE` | 4,168 |
| WAL capacity (ADR 0002) | 1,048,576 |

The exact fit is `(1,048,576 - 12,472) // 4,168 = 248` changed updates.
After those updates, the WAL is 1,046,136 bytes, leaving 2,440 bytes. Update
249 needs 4,168 bytes and must fail in `storage.int4_delta.build` with
`WalCapacityExceeded` before publication. Blood's top-level failure printer
reports the typed module (`storage.int4_delta.Error`) without the enum variant
or fields. The controller checks that exact error type; the workload and
source branch establish the `WalCapacityExceeded` variant and its exact
certified end, required bytes, and maximum. The 250 acknowledged publications
(two seed transactions and 248 updates) leave the 251st control slot unused.
This workload reaches the WAL byte limit before the publication counter limit.

The harness checks the exact response bytes for the seed, every update, and
the clean read-only recovery SELECT. It checks the contiguous control
generations and certified WAL end after every batch. Before testing overflow,
it reopens and executes only `SELECT * FROM items`, verifies the last row, and
confirms that read-only work adds no WAL publication. It then sends update 249
followed by another SELECT in the same process. The expected typed capacity
error must produce no stdout, and the following SELECT must not produce a
reply. Control, WAL, and data bytes plus all four file identities are compared
against the post-repair snapshot. A separate clean reopen after this
deterministic rejection must still return amount 248.

## Negative controls and artifacts

Two controls run before and during the workload:

* An 8,193-byte stdin stream must fail before fresh database setup and return
  no stdout.
* An unchanged `UPDATE ... SET amount = 0` returns `UPDATE 1` but produces no
  WAL publication. This distinguishes unchanged state from update 249, which
  changes the heap page and cannot fit.

Successful runs remove their mode-0700 private workspace. On failure, the
workspace is retained with the database, input streams, stdout, stderr,
per-child status/timing metadata, and a failure summary. Set
`BLOOD_CAPACITY_FAILURE_DIR` to an existing private parent directory to choose
where unique failure workspaces are created. No external service, production
endpoint, user data, paid service, or secret is used.

## Provenance and limits

The workload and arithmetic are based on original repository code in
`docs/adr/0002-simulated-publication.md`,
`src/storage/wal_codec.blood`, `src/storage/int4_delta.blood`,
`src/storage/wal_control.blood`, `src/session/transaction.blood`, and
`tests/int4/linux.blood`. The controller uses Python 3 standard-library
process, filesystem, framing, timing, and JSON code under the Python Software
Foundation License 2.0. No pgrust code, fixture, generated translation,
third-party implementation, or external license material is used.

The clean reopens exercise Linux process exits and successful host syscall
returns. They do not inject OS errors, kill a process during publication,
reboot, simulate power loss, or establish device durability. The overflow
comparison checks file bytes and identities; the required repair on each
`reopen` rewrites and syncs the full derived data file before SQL admission.
This check is not wired into the shared gate in this worktree; the integration
owner can add it after review.

## Local results

Linux 5.15.0-198-generic x86_64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`).

* `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 tests/linux_capacity/check`
  passed. It acknowledged 248 changed updates and 250 total publications,
  stopped at 1,046,136 / 1,048,576 WAL bytes, verified the deterministic
  typed `storage.int4_delta.Error`, and observed no file-byte or file-identity
  changes on overflow. The oversized-input and unchanged-update controls
  passed. Total focused runtime was 12.163 seconds. The four update batches
  took 0.894, 2.416, 3.990, and 4.657 seconds; the largest stdin stream was
  3,077 / 8,192 bytes.
* `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  passed: 222 Blood tests, 44 oracle regressions, 13 transaction comparator
  tests, 44 process-ledger tests, 31 benchmark contract tests, Linux file,
  publication, repair, clean restart, history, interruption and partial-write
  checks, and offline client checks. `PG_BIN` was unset, so live PostgreSQL
  oracle/client checks were not run.

The focused check remains a standalone command in this branch. Adding it to
the shared `scripts/check` gate is the integration owner's follow-up after
review.
