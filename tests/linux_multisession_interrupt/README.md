# Linux two-client publication interruption probe

This directory builds a test-only, staged copy of the merged
`int4_probe.multisession_candidate.main`. The builder copies the BloodPG
workspace members to a private temporary directory, checks exact anchors scoped
to their top-level Blood functions, instruments only that copy, and builds
offline with pinned Blood 0.0.26. It does not edit the engine or candidate
sources in the checkout.

The probe exercises the fixed disjoint two-client prefix through a real locked
Linux publisher. Its stops are process interruptions while the kernel remains
running. They do not model a host reset, power loss, volatile device cache loss,
short writes, or failed I/O. Repair remains a separate fenced startup experiment.

## Build and anchor controls

Run from the repository root on Linux:

```sh
set -eu
build_dir=$(mktemp -d /tmp/bloodpg-msi-build.XXXXXXXX)
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py "$build_dir/probe"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/build.py --release "$build_dir/probe-release"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_build.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_check.py' -v
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe"
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe-release"
```

The output parent must already exist and each output path must be new and
absolute. `BLOOD` must report exactly
`blood 0.0.26 (#9278c48e, store vintage #33f2e756)`. The builder sets
`BLOOD_NO_VERDICT_CACHE=1` and uses `blood build --offline`, optionally with
`--release`.

The builder copies the SQL, wire, storage, session, int4 probe, and Blood client
workspace members. Its fail-closed anchors name one function or declaration and
require exact occurrence counts there. The Python controls verify that an
identical string elsewhere is not changed, a duplicate or renamed anchor fails
without writing, the stage transformation succeeds, and the original source
files remain byte-identical.

## Client schedule

The staged executable accepts three inherited connected
`AF_UNIX/SOCK_STREAM` socket descriptors and one existing empty private root.
The first two sockets carry PostgreSQL 3.0 startup and simple Query traffic for
physical sessions A and B. The full-duplex event socket carries the candidate's
owner events. This v1 prefix has no wait and requires no reverse `R` grant.
Keep draining owner events, send no event input, and keep both SQL streams open
until the selected stop.

After startup, send each Query and read its complete backend response before
sending the next Query:

| Session/query | SQL | Exact command and ReadyForQuery |
|---|---|---|
| A1 | reset row 1 to 10 | `UPDATE 1`, `I` |
| A2 | reset row 2 to 200 | `UPDATE 1`, `I` |
| A3 | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, `T` |
| A4 | update row 1 to 11 | `UPDATE 1`, `T` |
| B1 | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, `T` |
| B2 | update row 2 to 201 | `UPDATE 1`, `T` |
| B3 | `COMMIT` | `COMMIT`, `I` |

A1 and A2 are same-value SQL updates against the seeded rows. They return
`UPDATE 1` but do not append publications. A remains active with its private
row 1 value 11 while B commits its disjoint row 2 update. The selected B3
publication must have the prepared identity described below.

## Executable and stream contract

The fresh-stop invocation is:

```text
probe interrupt <event> <fd_A> <fd_B> <fd_event> <empty_root>
```

`event` must be `before_marker_write`, `after_marker_write`,
`after_marker_sync`, or `post_reply`. The root must already exist, be absolute,
empty, and private to the controller. The probe creates `root/database`, opens
its lock file with the merged Linux file adapter, and holds the exclusive
nonblocking lock from fixture initialization through the stop.

The process does not read stdin. The controller may use `DEVNULL`. On a
successful stop, stdout is empty because the full candidate schedule did not
finish. Do not use stdout as the stop barrier. Stderr is the barrier channel:

```text
MSI_PENDING A=Active xid=4 B=PublicationPending xid=5 pending_token_xid=5 pending_token_matches=true prepared_token_matches=true certified_start=8304 wal_transaction=2 terminal_lsn=5 end=12472 bytes=4168
MSI_STOP=<event>
```

The first line is emitted after preparation and before B3 publication. The
probe fails closed unless `Shared` reports A active at runtime xid 4 and B
publication-pending at xid 5 with the exact pending token. It checks that
`Prepared.token` matches that token and that the prepared publication starts at
certified end 8304, has WAL transaction 2 and terminal LSN 5, ends at 12472,
and contains 4168 bytes.

For the first three events, the staged publisher emits the exact second line
at the selected boundary and sends `SIGSTOP` to its own PID. The controller
must confirm a waitable direct-child stop with `waitid` (`CLD_STOPPED`,
`SIGSTOP`) before killing and reaping the child. No COMMIT response may be
readable from B at these stops.

For `post_reply`, the publisher does not stop itself. After B's complete B3
response has been written, the probe emits:

```text
MSI_POST_REPLY A=Active xid=4 B=Idle xid=none certified_end=12472
```

The controller must first parse and validate the complete `COMMIT` plus
ReadyForQuery `I` response on B, then send `SIGSTOP` to the direct child and
confirm the same waitable stop state. Do not send a later SQL Query or
Terminate before stopping it.

The reopen invocation is:

```text
probe reopen-interrupt <root>
```

It acquires the same exclusive nonblocking database lock before reading
control, WAL, or data. Under that lock it calls `redo_apply.prepare` and reads
the certified end from `PreparedRepair.certified_end`. It accepts only 8304
(baseline rows) or 12472 (B committed rows), selects the corresponding exact
row set, then calls the existing locked recovery/catalog/heap validator under
the same lock. Success writes exactly one stdout line,
`MSL_RECOVERED_END=<decimal>\n`, and no stderr. There is no caller-supplied
expected end, physical WAL-length guess, or fallback repair attempt.

## Controller evidence and negative controls

A separate Python controller should:

1. Create the three socket pairs and the private empty root. Pass only the
   server socket ends through `pass_fds`; close those parent copies after
   spawning the direct child.
2. Verify both startup exchanges and all seven exact Query responses. For the
   marker stops, send B3 only after A1 through B2 have completed, then require
   no B3 response before the stop. For `post_reply`, receive and validate all
   B3 bytes before sending SIGSTOP.
3. Check the exact stderr evidence, the kernel stop state, and that a
   concurrent `reopen-interrupt` child fails while the stopped server still
   holds the lock. Compare database file images before and after that refused
   reopen.
4. Send SIGKILL and reap the stopped server. Start two separate
   `reopen-interrupt` children. Require both exact end markers to be allowed
   for the event and to agree with each other. Each reopen validates the
   catalog and heap rows selected by its certified end. Require the control,
   WAL, and data images to be identical after the first repair and the second
   reopen. `build.check_event_reopen_pair` enforces the end and agreement
   contract for the two captured marker lines.
5. Preserve the private root, raw peer captures, sideband bytes, stderr,
   waitid observations, return codes, and file hashes whenever a case fails.

Reject a missing, duplicated, reordered, or altered `MSI_PENDING` identity;
the wrong or missing stop marker; a marker-stop COMMIT reply; a post-reply stop
before complete B3 response bytes; a successful concurrent reopen while the
lock is held; any end outside the allowed set for that event; disagreement
between the two reopens; and any reopen that reports the wrong rows or changes
file images on the second pass. `after_marker_write` is `MARKER_UNCERTAIN`:
both 8304 (baseline) and 12472 (B committed) are allowed, but both reopens must
return the same end. Other events retain their single exact allowed end. The
included unit suite supplies negative controls for duplicate or renamed source
anchors, malformed or extra reopen marker output, unrelated ends, disagreement,
and wrong ends at the other events.

The expected locked reopen evidence is:

| Stop | Allowed end | Catalog and heap rows checked by Blood |
|---|---:|---|
| before marker write | 8304 | `(1, 10), (2, 200)` |
| after marker write, before marker sync | 8304 or 12472 | 8304: `(1, 10), (2, 200)`<br>12472: `(1, 10), (2, 201)` |
| after marker sync, before reply | 12472 | `(1, 10), (2, 201)` |
| after complete B3 reply | 12472 | `(1, 10), (2, 201)` |

`after_marker_write` is a completed host write followed by process termination
while the kernel and page cache remain alive. In the recorded host runs, both
reopens observed 12472 after this stop and validated B's committed row. The
contract also permits 8304 if both reopens agree and validate the baseline
rows. The observed 12472 remains evidence from this host run, not a narrower
expectation for every `MARKER_UNCERTAIN` stop. This says nothing about a power
cut or device cache loss. The exact row check ensures A's uncommitted `(1, 11)`
never leaks into the reopened heap.

## Local evidence

On Linux 5.15.0-198-generic x86-64, ext4 (`rw,relatime`), Python 3.14.5, and
pinned Blood 0.0.26:

* The 8/8 `test_build.py` result is historical for the initial builder commit
  `0f452ad`. Follow-up `0d93e94`, merged in #166, added two uncertain-marker
  controls. The #169 publication-gate baseline recorded 10 `test_build.py`
  controls and 38 `test_check.py` controls, 48 combined, in the
  [publication controller evidence](controller.md#phase-2b-observed-evidence).
  Those are historical publication-only counts. The #170 repair-focused suites
  are separate and their integrated gate evidence is recorded in
  [repair.md](repair.md#integrated-linux-gate-evidence).
* The staged normal and release binaries both built offline.
* A disposable local socket controller exercised all four events in both
  profiles. All eight direct-child stops were confirmed as `SIGSTOP`; the
  post-reply cases stopped only after the complete B3 response. Each case
  verified the held-lock rejection and two separate locked reopens.
* Both reopens returned end 8304 before marker write. Both reopens returned
  12472 after marker write in these runs; the other four cases also returned
  12472. The marker-uncertain contract permits either 8304 or 12472 when both
  reopens agree. All second reopens preserved the repaired control, WAL, and
  data images. Blood's locked recovery path validated the catalog and heap
  against baseline or B-committed rows as appropriate.

The disposable controller and its temporary roots are not repository files.
This probe uses only the repository's original BloodPG candidate and storage
code, local Unix sockets, temporary directories, and Python's standard
library. It uses no PostgreSQL server, external fixture, production endpoint,
user data, secret, paid service, benchmark, or trailer.
