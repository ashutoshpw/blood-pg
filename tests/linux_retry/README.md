# Linux SQL retry over a retained WAL suffix

This focused integration check runs a longer real BloodPG SQL transaction to
the existing staged `before_marker_write` stop, kills and reaps that process,
then commits a shorter, different SQL transaction on the same database root
with the ordinary `int4_probe.linux.main` binary. It checks SQL replies and
exact control, WAL, and data snapshots against independent clean roots.

## Reproduce

On Linux with Python 3.10+ and the pinned Blood 0.0.26 compiler:

```sh
retry_build_dir=$(mktemp -d "/tmp/bloodpg-linux-retry-build.XXXXXXXX")
trap 'rm -rf "$retry_build_dir"' EXIT
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_interrupt/build.py "$retry_build_dir/staged-probe"
(
  cd tests/int4
  BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
    "$HOME/.blood/blood" build int4_probe.linux.main --offline \
    -o "$retry_build_dir/ordinary-probe"
)
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_retry -p 'test_*.py' -v
PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_retry/check.py \
  "$retry_build_dir/staged-probe" "$retry_build_dir/ordinary-probe"
```

The CLI accepts exactly two absolute executable paths: the existing staged
interrupt probe and an ordinary probe. The checker creates private `0700`
roots under the system temporary directory and removes them on success. On a
failure it keeps the workspace, prints its path, and writes private captures,
snapshots, process status, kernel and mount metadata under each root's
`failure-artifacts/` directory.

## Schedule and assertions

The common base schedule publishes `items(7,70)` in two transactions, then
opens a longer transaction that updates it to `80`, creates `created`, and
inserts `(9,90)`. The staged fresh process receives those six queries plus
`COMMIT`. The existing `tests/linux_interrupt/build.py` stops publication
three at `before_marker_write`, after the WAL and control body operations and
immediately before the marker write in its staged source. The controller
requires the exact `STOP before_marker_write\n` bytes, confirms the kernel
`SIGSTOP` and lock contention through `tests/process_ledger/check_interrupt.py`,
then sends direct-child `SIGKILL` and reaps it. Stdout must be exactly the six
complete pre-COMMIT replies; any COMMIT frame or partial frame fails.

The controller compares that stopped root with a clean prefix root. It
decodes the contiguous control markers independently, requires exactly two
published slots, verifies the old certified end and complete old WAL prefix,
requires a staged third slot with marker zero, and snapshots all three files.
It then runs two ordinary `reopen` processes with `SELECT * FROM items` and
`SELECT * FROM created`. The existing process ledger checks every actual
operation reply, confirms the old `70` row and absent `created` table, and
requires the control and WAL bytes to stay unchanged. No SQL state is
reseeded before retry.

The same root then receives `BEGIN`, `UPDATE items SET amount = 71 WHERE id =
7`, and `COMMIT` in one ordinary reopened process. Each raw reply must equal a
complete CommandComplete/ReadyForQuery pair with these tags and statuses:

| Query | Command tag | Ready status |
|---|---|---|
| `BEGIN` | `BEGIN` | `T` |
| `UPDATE ...` | `UPDATE 1` | `T` |
| `COMMIT` | `COMMIT` | `I` |

An independently seeded clean retry root runs the same earlier SQL and short
retry. The checker requires byte-identical retry replies and control bytes,
the exact clean WAL through the new end, and identical derived data. The
target WAL must retain its pre-retry physical length. Its slice from the old
certified end through the new end must match the clean short transaction, and
every byte after the new end must match the stale pre-retry suffix. The
measured retry append must be shorter than the actual interrupted suffix.

After the commit, the checker writes the same known dirty image to only the
derived data file on target and clean-control roots. Two more separate
ordinary reopens per root check every response: `items` contains only `(7,71)`
and `created` remains absent. The first reopen must replace the dirty data
image, with exact bytes matching the clean control; the second must return the
same SQL responses and preserve those repaired bytes. These data-only writes
are explicitly test setup after the retry, not a database reseed.

The focused unit suite has 23 tests. Its 14 negative controls reject an early
or wrong stop marker, COMMIT output before the stop, incomplete or incorrect
COMMIT replies, marker holes, a changed certified prefix, no stale suffix,
appending at physical EOF, truncation of the remaining suffix, changes to
trailing bytes, mismatched control/data snapshots, nonzero control padding,
stale SQL effects, identical stale images on both roots, and identical stable
wrong-byte images on both roots.

## Local results

On 2026-12-31, the staged probe built from this checkout with Blood 0.0.26
using `tests/linux_interrupt/build.py`; the ordinary probe built offline from
`tests/int4/int4_probe.linux.main` using the pinned compiler. The focused
unit suite passed 23/23 tests and the live checker passed 14 negative
controls and 15 child processes across the interrupted target, prefix
control, and clean retry control.

The actual interrupted run had an old certified end of 12,472 bytes and a
physical WAL length of 24,912 bytes. Its unpublished suffix was 12,440 bytes.
The shorter SQL retry appended 4,168 bytes at the old end, published end
16,640, and left 8,272 exact stale trailing bytes beyond the new end. Both
final target reopens returned the retry state and matched the clean control's
repaired data bytes.

The checker pins SHA-256 for each complete 65,536-byte derived image on both
reopens per root. I independently measured the old-state image on two
successive ordinary reopens of a clean prefix root as
`a65ea7a1542f4404591259940b3ba25014ce24a45f62f30eda3a9ef5fef96f21`. On a
separate clean retry root, after the old-state reopens, short `BEGIN`/`UPDATE`
and `COMMIT`, and the same dirty-data setup, both retry-state reopens measured
`9b0303467083b5af10e1f54e0b340907d38ce27e4236f958122c705893b9677e`. The
checker still compares exact target and control image bytes after digest
validation. Identical stale or identically corrupted images now fail even
when they are stable across reopens and equal across roots.

The shared gate command for this checkout is:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

That exact command exited 0 on this base, including 222/222 Blood checks and
the existing offline Linux, oracle, transaction, client, and benchmark gates.
It reported that PostgreSQL live checks were not selected because `PG_BIN`
was unset.

The checker is not added to `scripts/check` in this slice. The parent
integration owner can add its two-binary build and invocation after review.

## Provenance and limits

The test reuses the staged-copy builder in `tests/linux_interrupt/build.py`,
the Linux stop/kill supervisor and file snapshots in
`tests/process_ledger/check_interrupt.py` and `check_linux.py`, the independent
raw SQL ledger in `tests/process_ledger/ledger.py`, and response helpers from
`tests/linux_history/check.py`. The ordinary process is the repository's
original `tests/int4/linux.blood` entry. Publication slot offsets and the
certified boundary follow local `src/storage/wal_control.md` and ADR 0002.
The new controller and its fixtures are original Python standard-library
test code. No pgrust code, fixtures, generated translations, external service,
production endpoint, user data, paid service, host device, or secret is used.

The observations are bounded to this SQL shape, the existing single-writer
probe, private temporary roots, current Linux process and filesystem views,
and WAL below the existing 1 MiB limit. `SIGKILL` leaves the kernel and page
cache running. Hook placement shows the staged process reached the marker
call site after preceding calls returned; byte snapshots show the files the
parent could read. The check does not establish persistence through kernel
crash, reboot, power loss, storage-controller cache loss, or a production
filesystem, and does not inject syscall failures.
