# Seeded Linux history interruptions

This focused controller concatenates the merged `tests/linux_history/check.py`
histories for seeds `3`, `13`, and `29` into one fresh SQL process. It keeps all
six idle SELECTs, removes only the duplicate CREATE statements, and validates
each complete raw response through the existing acknowledged row model. The
combined stream is bounded by the existing 8 KiB probe input limit.

The fourth publication is the third explicit COMMIT: CREATE is publication one,
then COMMITs at queries 8, 24, and 36 are publications two through four. The
controller interrupts the selected COMMIT at query 36 before its marker write,
after marker write and before marker sync, and after marker sync before the
reply. A fourth case stops after the final COMMIT reply at query 99, which is
publication ten and the ninth explicit COMMIT.
It requires the interrupted stdout to equal the matching complete prefix from
an unmodified clean baseline and separately applies every response to the
acknowledged model. This checks the earlier failed block, its rollback, and all
other operations before the fourth publication.

For `before_marker_write`, clean recovery must retain the previous complete
state. After marker write and before sync, recovery may expose either complete
state, but repeated clean reopens must agree. After marker sync with no COMMIT
reply delivered, recovery must expose the complete candidate transaction while
the harness still records the selected query-36 COMMIT as unacknowledged. The
two earlier COMMIT responses are still counted as acknowledged. The final
query-99 case reports eight prior acknowledged COMMITs and counts its selected
COMMIT only after the complete reply is observed.

Every publication case writes one known dirty derived-data image and then runs
two separate unmodified Linux probe `reopen` processes. Both SELECTs in each
process must match the entire allowed row state. Control and WAL bytes must be
unchanged, the dirty image must be replaced, and repaired data bytes must stay
stable. For the acknowledged case, the same root gets two stopped repair
processes at each existing repair boundary, without reseeding between stops.
The final two unmodified clean SQL reopens must return the entire acknowledged
history and preserve the same repaired bytes.

The stage builder reuses `tests/linux_interrupt/build.py` to copy workspace
members and add test hooks. It then performs exact-count, anchor-checked edits
only inside that private staged copy: publication hook number four and reply
number 99. A separate clean probe is built directly from the unmodified
workspace. The process supervisor reuses `tests/process_ledger/check_interrupt.py`
for bounded pipe draining, `waitid` confirmation of direct-child `SIGSTOP`,
lock contention checks, `SIGKILL`, and reaping. File layout, query framing,
response splitting, and the acknowledged history model come from the merged
process-ledger and Linux-history helpers.

## Reproduce

Run on Linux with the pinned Blood 0.0.26 compiler. The output directory must
already exist and the two binary paths must be unused absolute paths.

```sh
build_dir="$(mktemp -d "/tmp/bloodpg-linux-history-interrupt.XXXXXXXX")"
trap 'rm -rf "$build_dir"' EXIT
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  python3 tests/linux_history_interrupt/build.py \
    "$build_dir/instrumented-probe" "$build_dir/clean-probe"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_history_interrupt -p 'test_*.py' -v
python3 tests/linux_history_interrupt/check.py \
  "$build_dir/instrumented-probe" "$build_dir/clean-probe"
```

The shared Linux gate also runs these unit and process checks.

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check
```

Failures create a unique `0700` child under
`tests/linux_history_interrupt/failures/` by default. `0600` files include the
combined SQL manifest, event and acknowledgment summary, raw process streams,
control/WAL/data snapshots, kernel and mount details, and the original failure.
Set `BLOOD_HISTORY_INTERRUPT_FAILURE_DIR` to use another parent; an existing
parent's mode is preserved. If that configured destination fails, the
controller preserves a fallback bundle under the private source workspace,
reports both the original schedule error and artifact destination error, and
retains and prints the workspace path.

## Provenance and limits

The SQL statements, deterministic row values, raw response comparators, and
acknowledged model are loaded from this checkout's merged
`tests/linux_history/check.py`. The staged builder composes the merged
`tests/linux_interrupt/build.py`, and interruption supervision composes the
merged `tests/process_ledger/check_interrupt.py` and `check_linux.py`. New code
in this directory is original Python standard-library scheduling,
instrumentation retargeting, complete-state comparison, and failure evidence.
No shared source or engine algorithm is edited or duplicated. No pgrust code,
fixtures, external service, production endpoint, user data, paid service, or
secret is used; no third-party source or fixture was imported.

The hooks surround complete existing write and sync calls. They do not split a
write mid-syscall or inject I/O errors. `SIGKILL` leaves the kernel and page
cache running. These process-interruption checks make no power-loss, device
durability, or real I/O failure claim. They do not reopen after an actual
I/O error. Results and unresolved limits are recorded below.

## Local results

Recorded on 2026-12-30 on Linux 5.15.0-198-generic x86_64 with Python 3.14.5
and Blood 0.0.26 (`#9278c48e`, store `#33f2e756`).

- The focused unittest suite passed 8/8 controls, including schedule bounds,
  response-prefix rejection, selected-COMMIT and prior-ack counts, exact staged
  source-anchor counts, source-drift rejection, private artifact modes, and
  fallback preservation when the requested failure parent is a regular file.
- The focused staged build and real process controller passed. The combined
  input was 99 queries and 3,581 bytes. It stopped and killed at all four
  requested publication/reply boundaries. The three early cases recovered
  `pre-marker`, `marker-uncertain`, and `marker-synced-reply-lost` respectively;
  each reports `selected-query=36`, `prior-commit-acks=2`, and
  `selected-commit-acknowledged=false`. The final reply case reports
  `selected-query=99`, `prior-commit-acks=8`, and
  `selected-commit-acknowledged=true`, then retained the acknowledged complete
  state. That case
  passed eight interrupted repair processes, two at each repair boundary,
  without reseeding, then two clean full-state SQL reopens with stable repaired
  data and unchanged WAL/control.
- `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 scripts/check` exited
  zero: 222/222 Blood checks, 44 process-ledger tests, 9 existing interrupt
  tests, all 18 existing process-interruption schedules, and 31 benchmark
  contract tests passed. The oracle ran offline fixture and transcript checks;
  `PG_BIN` was unset, so live PostgreSQL checks were not run.

These are local process and page-cache observations only. Short writes,
mid-syscall termination, failed I/O, kernel restart, and power loss remain
unverified.
