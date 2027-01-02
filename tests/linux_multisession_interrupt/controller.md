# Linux two-peer publication interruption controller

## Builder contract and controller entry point

`check.py` contains the offline response/state validator and the bounded Linux
controller for the fixed two-peer schedule. It takes an explicit executable
path and optional event name. With no event argument it runs each event once:

```sh
python3 tests/linux_multisession_interrupt/check.py /absolute/path/probe
python3 tests/linux_multisession_interrupt/check.py /absolute/path/probe-release after_marker_write
```

The staged child command is `interrupt <event> <fd_A> <fd_B> <fd_event>
<empty_root>`. The four hook names are `before_marker_write`,
`after_marker_write`, `after_marker_sync`, and `post_reply`. The first three
must stop themselves. For `post_reply`, the controller sends `SIGSTOP` only
after it has captured the complete B3 `COMMIT` and ReadyForQuery `I` reply.

The child CLI and diagnostic records were read from a private archive of
BloodPG commit `0f452ad5cc5570bcd87c3d5fd27450df5194ff39` (the builder change
for PR #166). The archive was used only to build staged executables; it is not
a dependency of this branch. `BUILDER_DIAGNOSTICS` records the exact empty
stdout and per-event stderr bytes from that builder. For the first three
events stderr contains `MSI_PENDING` followed by the exact `MSI_STOP=<event>`
line. For `post_reply`, stderr contains `MSI_PENDING` followed by
`MSI_POST_REPLY`; it contains no `MSI_STOP` line.

The controller uses two private Unix socketpairs plus one private event
socketpair, passes only the child ends to the staged executable, and bounds
startup, query, stop, reopen, frame, stream, and child-output capture. It
captures exact per-peer frontend/backend bytes and the complete event prefix.
For self-stopping hooks it observes the direct child with `waitid`, requires
kernel `SIGSTOP`, probes the held exclusive file lock, then sends `SIGKILL`
and verifies the direct child was reaped with that signal. For `post_reply`,
it receives B3 completely before issuing the same kernel stop and kill check.

The owner prefix ends at B3 dispatch and has nine records: seven ordered query
dispatches and the A/B transaction begins. The shared v1 decoder and semantic
validator check framing, sequence, dispatch order, transport tickets, shared
book identity, and transaction identities A xid 4 and B xid 5. This is a
prefix check, so the full-stream `finish()` method is not called and no
`RUN_END` is expected. A remains active through B3. Before B3's complete reply,
B's captured ReadyForQuery status remains `T`; the acknowledged case requires
the full B3 reply with status `I`.

## Fixed schedule ledger

| Operation | Peer | SQL effect | Required complete response |
|---|---|---|---|
| A1 | A | Reset row 1 to 10 | `UPDATE 1`, Ready `I` |
| A2 | A | Reset row 2 to 200 | `UPDATE 1`, Ready `I` |
| A3 | A | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T` |
| A4 | A | Set row 1 to 11 | `UPDATE 1`, Ready `T` |
| B1 | B | `BEGIN ISOLATION LEVEL READ COMMITTED` | `BEGIN`, Ready `T` |
| B2 | B | Set row 2 to 201 | `UPDATE 1`, Ready `T` |
| B3 | B | `COMMIT` | `COMMIT`, Ready `I`, only after the reply boundary |

A1/A2 are required response acknowledgments. `baseline_rows()` already has
their reset values, so the validator does not infer extra publication steps or
claim that an unchanged row proves a reset write persisted. A4 and B2 are
acknowledged statements inside transactions; their row effects are not
committed until B3. A remains active through B3’s publication boundary. After
the interrupted child is killed, A’s staged row 1 value must be absent.

`Acknowledgment.raw_response` is compared byte-for-byte with the fixed
CommandComplete and ReadyForQuery frames, including command tag and transaction
status. The six pre-B3 acknowledgments must appear in exact A1, A2, A3, A4,
B1, B2 order. The separate `b3_bytes` input preserves any bytes captured after
B3 dispatch: it must be empty before a reply is allowed, and complete through
ReadyForQuery `I` at the acknowledged boundary. A partial response is never an
acknowledgment.

## Whole recovery outcomes

| Semantic boundary | B3 response | Allowed rows | Certified WAL end |
|---|---|---|---|
| `before_marker_write` | Empty | `(1,10), (2,200)` | 8304 |
| `after_marker_write` | Empty | `(1,10), (2,200)` or `(1,10), (2,201)` | 8304 or 12472 |
| `after_marker_sync` | Empty | `(1,10), (2,201)` | 12472 |
| `post_reply` | Full `COMMIT` + Ready `I` | `(1,10), (2,201)` | 12472 |

These are whole states. The validator rejects the staged A value `(1,11)`,
partial rows, unexpected rows, an old state after marker sync, and a new state
before marker write. The builder contract fixes the certified ends at 8304 and
12472; the controller rejects every other end without trying an alternate.

The staged `reopen-interrupt <root>` command must verify catalog and heap under
its lock and emit exactly `MSL_RECOVERED_END=<actual>\n`. The controller maps
only 8304 to the baseline state and 12472 to the committed row-2 update,
according to that reopener contract. It does not issue SQL or invent a second
lock query. It snapshots the stopped-child files and both clean reopens. The
reopen snapshots must keep control and WAL byte-identical to the stopped-child
snapshot, and the two repaired data images must match. `read_layout()` also
requires actual nonempty, correctly sized files and a zero-length lock file.

## Offline controls

`test_check.py` covers all four semantic boundaries, both permitted outcomes
for the uncertain marker, exact status/tag frames, reset acknowledgment order,
partial/trailing backend response frames, partial/wrong owner event prefixes,
wrong xid and end markers, hybrid row states, changed reopen images, a
mismatched synthetic stop record, a wrong stop signal, a direct-child stop and
kill/reap, and the no-stop timeout cleanup. These deterministic controls use
local synthetic records and Python subprocesses. Passing them is not evidence
that the Blood child reached a publication hook or that a live database
reopened under a lock.

## Phase 2b observed evidence

On Linux 5.15.0-198-generic x86-64 with Python 3.14.5 and pinned Blood 0.0.26,
the staged normal and release build commands from commit `0f452ad` each ran all
four events. All eight controller runs completed with no recorded failure.
Each first-three-event stop was emitted by the builder and observed with
`waitid` as `CLD_STOPPED` plus `SIGSTOP`. Each `post_reply` stop was sent by the
controller after the full B3 reply and observed with the same wait status. The
controller then sent `SIGKILL` and reaped each direct child with return code
`-9`.

Every run rejected a concurrent `reopen-interrupt` while the stopped owner
held its lock. The refusal exited 1 with exact stderr
`blood failure: std.sys.IoError\n`; control, WAL, and data images were
unchanged across the refusal. Both subsequent clean reopens exited 0, emitted
the exact same certified end, and left matching control, WAL, and repaired
data images. The normal and release runs returned 8304 before marker write.
Both observed 12472 after marker write, after marker sync, and after the
acknowledged B3 reply. The `after_marker_write` validator accepts either whole
end, 8304 or 12472, as required by [ADR 0002](../../docs/adr/0002-simulated-publication.md).

The binary files produced by the separate normal and release build commands
had identical SHA-256 `1653f553ab452e6bd05c7925b100d2b65e4fd43b2439cd7a53a79b456b172f9f`
on this host. Their build modes were requested separately by the archived
builder; byte identity is recorded as an observation, not evidence that the
modes produce different machine code.

The focused `test_check.py` suite passed 31/31. The requested uncached,
PostgreSQL-enabled `scripts/check` command also completed with exit code 0
using `/tmp/bpg-ref/pg/bin` (PostgreSQL 18.6). That repository gate remains
separate from the explicit controller commands below.

The successful run evidence directories are:

| Profile | Event | Private evidence directory |
|---|---|---|
| normal | `before_marker_write` | `/tmp/bloodpg-multisession-interrupt-orgtc2su/` |
| normal | `after_marker_write` | `/tmp/bloodpg-multisession-interrupt-h__i7f06/` |
| normal | `after_marker_sync` | `/tmp/bloodpg-multisession-interrupt-n9vgvqdn/` |
| normal | `post_reply` | `/tmp/bloodpg-multisession-interrupt-ydiub5jf/` |
| release | `before_marker_write` | `/tmp/bloodpg-multisession-interrupt-kt7y_uyr/` |
| release | `after_marker_write` | `/tmp/bloodpg-multisession-interrupt-gpe2eyqm/` |
| release | `after_marker_sync` | `/tmp/bloodpg-multisession-interrupt-ww4eaux8/` |
| release | `post_reply` | `/tmp/bloodpg-multisession-interrupt-xo67h2tp/` |

Failed runs also retain exact wire, event, child, reopener, and file-image
captures in private temporary evidence directories. Offline negative controls
cover a mismatched stop record, a reported stop without kernel `SIGSTOP`, a
wrong stop signal, an early child exit, partial frames, hybrid rows,
reopen-image changes, and no-stop or stalled-peer timeouts with cleanup and
reaping.

## Reproduce locally

From a checkout that has commit `0f452ad5cc5570bcd87c3d5fd27450df5194ff39`
in its Git object store, extract and build the staged probe in a private
archive. The builder requires pinned Blood 0.0.26, a new absolute output path,
and an existing output parent:

```sh
set -eu
archive_dir=$(mktemp -d /tmp/bloodpg-pr166.XXXXXXXX)
git archive 0f452ad5cc5570bcd87c3d5fd27450df5194ff39 | tar -x -C "$archive_dir"
build_dir=$(mktemp -d /tmp/bloodpg-msi-build.XXXXXXXX)
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 "$archive_dir/tests/linux_multisession_interrupt/build.py" "$build_dir/probe"
BLOOD="$HOME/.blood/blood" PYTHONDONTWRITEBYTECODE=1 \
  python3 "$archive_dir/tests/linux_multisession_interrupt/build.py" --release "$build_dir/probe-release"
python3 -m unittest discover -s tests/linux_multisession_interrupt -p 'test_check.py' -v
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe"
python3 tests/linux_multisession_interrupt/check.py "$build_dir/probe-release"
```

The event argument can select one boundary for diagnosis. The controller
creates its database root, sockets, and capture files under private temporary
directories. On failure it prints the private evidence path. It kills and
reaps the direct child and removes the private database root on exit.

The current `scripts/check` does not invoke this controller, so run the focused
unit and live commands above separately. The repository gate is also run
uncached with PostgreSQL 18.6 by setting `BLOOD_NO_VERDICT_CACHE=1` and
`PG_BIN` to that installation's `bin` directory:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 \
  PG_BIN="${PG_BIN:?set the PostgreSQL 18.6 bin directory}" scripts/check
```

These checks use same-kernel process termination and clean reopen observations.
They do not model power loss, volatile device-cache loss, short writes, or
failed I/O and make no durability claim.

## Provenance

The schedule uses the repository’s existing multi-session reset values and the
M4 disjoint-row intent. The validator and synthetic protocol fixtures use only
Python 3.10+ standard-library types and byte handling. No foreign engine code,
fixtures, external service, user data, or secret is involved.
