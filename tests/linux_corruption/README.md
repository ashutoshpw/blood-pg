# Linux certified-state corruption checks

This standalone check builds a successful real-file COMMIT schedule through
the unmodified `int4_probe.linux.main`, then makes private independent copies
of its files. Each corrupt copy receives one failed `reopen` with a changing
`INSERT` request. The check requires exit status 1, empty stdout, the exact
diagnostic currently exposed by the unmodified entry, and byte-for-byte and
identity-for-identity preservation of the already-corrupt files and known
dirty derived data. A corrupt root is never reopened a second time.

The five rejected inputs cover a changed byte in the last certified WAL
record, the last certified byte missing from the WAL file, a bad checksum in
the final published control slot, an unknown marker in the final published
slot, and a zero marker before a later published slot. Each fixture has an
older published state before corruption. The changing request makes a
fallback that admits work observable as SQL output or changed file bytes.

Two positive controls each perform two actual SQL recovery observations and
send both response pairs to `tests/process_ledger/ledger.py`. One starts with
only known dirty derived data. The other also has a complete valid later
transaction appended after the certified boundary without its control slot.
That suffix comes from a separate successful BloodPG `INSERT` process and is
copied as raw bytes from its newly published WAL extension. Before using those
bytes, a second successful SQL reopen of the source requires `items` to contain
both `(7,80)` and `(10,100)`, `created` to remain `(9,90)`, and control/WAL
bytes and identities to remain unchanged. The positive target ledger must
still observe exactly the earlier acknowledged COMMIT, and the two repair
images must agree.

The controller uses only fixed-size control and data files, a WAL below 1 MiB,
an 8 KiB-bounded query stream, a 10-second child timeout, a finite set of
private roots, and one failed process per corrupt case. Successful temporary
artifacts are removed; a failed check prints and retains its mode-0700 private
workspace for inspection.

## Reproduce

Build the real process entry and run this check from the repository root:

```sh
set -eu
corruption_tmpdir="$(mktemp -d /tmp/bloodpg-linux-corruption-build.XXXXXXXX)"
trap 'rm -rf "$corruption_tmpdir"' EXIT
(
  cd tests/int4
  BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux.main \
    -o "$corruption_tmpdir/linux-probe"
)
PYTHONDONTWRITEBYTECODE=1 python3 tests/linux_corruption/check.py \
  "$corruption_tmpdir/linux-probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_corruption -v
```

The requested uncached shared check remains:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

The shared script does not invoke this new directory yet because its integration
is outside the assigned path. Run the focused controller separately as shown
above.

## Evidence and limits

The clean response schedule is the local cross-table ledger case in
`tests/process_ledger/check_linux.py`. Its actual responses are passed unchanged
to the independent response ledger, which validates the operation tags,
descriptors, rows, error and transaction status. The controller checks that
the success fixture has multiple published slots and that each appended suffix
comes from exactly one later successful publication.

For all nested control/WAL validation failures, the unmodified entry currently
prints only `blood failure: storage.redo_apply.Error`; the error type does not
derive a more detailed display representation. The check pins that complete
available diagnostic including its terminating newline, plus status 1 and empty
stdout. The unit negative controls show that appended stderr bytes and a
signalled exit are rejected. It does not claim to observe a specific inner
`ControlError` variant from stderr.

ADR 0002 says a published marker reverting to zero is indistinguishable from an
interrupted publication in this model. The marker cases therefore use an
unknown nonzero marker and a genuine hole with a later published marker; the
check does not claim that clearing only the last marker is detected. Direct
file comparisons establish only the current process's local view after clean
failure and successful reopen. There is no injected syscall failure, process
kill, kernel restart, power-loss, storage-device, concurrency, or production
recovery evidence here.

## Provenance

The new controller is original Python standard-library code. It reuses the
local framing, private-layout, dirty-data and response-ledger helpers from
`tests/process_ledger/`. SQL operations and expected committed rows come from
the local process-ledger schedule. Control slot offsets and marker value come
from `docs/adr/0002-simulated-publication.md`. No external code or fixtures,
pgrust material, production endpoint, user data, paid service or real secret is
used. No third-party license material was added; this records no project-level
license claim.

## Local results

Run on 2026-12-30 on Linux 5.15.0-198-generic x86_64 with Python 3.14.5 and
Blood 0.0.26 (`#9278c48e`, store `#33f2e756`).

- The uncached build of `int4_probe.linux.main` succeeded. The focused
  `python3 tests/linux_corruption/check.py ABSOLUTE_BINARY` run passed both
  two-observation positive controls and all five rejected corruption cases.
  The suffix source's separate SQL reopen returned both `(7,80)` and `(10,100)`
  from `items`, retained `(9,90)` in `created`, and left control/WAL unchanged.
- `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s
  tests/linux_corruption -v` passed three failure-envelope tests, including
  rejection of extra stderr bytes and a signal exit.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` passed
  222/222 Blood tests, 44 process-ledger tests, 13 transaction comparator
  tests, the existing Linux file, publication and repair checks, Linux history
  and interruption checks, and 31 benchmark contract tests.
- `PG_BIN` was not set, so the shared script ran its 44 offline oracle checks
  and skipped live PostgreSQL reference checks. This focused check uses actual
  BloodPG responses and no PostgreSQL process.
