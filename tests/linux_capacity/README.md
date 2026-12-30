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
or fields. The controller requires exit status 1, empty stdout, and that exact
diagnostic. The enum variant and fields are inferred from the source branch
and checked boundary arithmetic; they are not rendered by the runtime. The
250 acknowledged publications
(two seed transactions and 248 updates) leave the 251st control slot unused.
This workload reaches the WAL byte limit before the publication counter limit.

The harness checks the exact response bytes for the seed, every update, and
the clean read-only recovery SELECT. It checks the contiguous control
generations and certified WAL end after every batch. Before testing overflow,
it reopens and executes only `SELECT * FROM items`, verifies the last row, and
confirms that read-only work adds no WAL publication. Control and WAL bytes
and all four file identities must match the pre-repair snapshot. It then sends
update 249 followed by another SELECT in the same process. The expected typed
capacity diagnostic must produce no stdout. Because the probe buffers all
replies until a clean Terminate, empty stdout alone cannot prove whether the
trailing read-only SELECT was evaluated. The capacity diagnostic establishes
which error was surfaced; the later clean reopen checks the durable last
acknowledged row. Control, WAL, and data bytes plus all four file identities
must match the post-repair snapshot after overflow. A separate clean reopen
after this deterministic rejection must return amount 248 and leave all four
files byte-for-byte unchanged.

## Negative controls and artifacts

Two controls run before and during the workload:

* An 8,193-byte stdin stream must exit 1 with exact `std.sys.IoError`
  diagnostic and empty stdout before fresh database setup.
* An unchanged `UPDATE ... SET amount = 0` returns `UPDATE 1` but produces no
  WAL publication. This distinguishes unchanged state from update 249, which
  changes the heap page and cannot fit.
* Synthetic failure-classifier inputs with return code `-9` and with
  unexpected stderr must be rejected, so a signal exit or mismatched error
  cannot authorize a clean reopen.

Successful runs remove their mode-0700 private workspace. On failure, the
workspace is retained with the database, input streams, stdout, stderr,
per-child status/timing metadata, and a failure summary. Set
`BLOOD_CAPACITY_FAILURE_DIR` to an existing private parent directory to choose
where unique failure workspaces are created. The controller stats each file,
checks it is regular and within its fixed or WAL size bound, then reads it.
If writing `failure.json` fails, stderr reports that artifact error together
with the original test error and retained workspace path. No external service,
production endpoint, user data, paid service, or secret is used.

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
  exit-1 `storage.int4_delta.Error` diagnostic, and observed no file-byte or
  file-identity changes on overflow. The oversized-input and unchanged-update
  controls passed, as did synthetic signal-exit and wrong-stderr classifier
  controls. Total focused runtime was 11.740 seconds. The four update batches
  took 0.838, 2.297, 3.835, and 4.512 seconds; the largest stdin stream was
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
