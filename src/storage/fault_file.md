# Simulated fault file

`storage.fault_file` is a bounded, in-memory file state machine for testing
partial writes and crash persistence. It performs no filesystem or operating
system I/O and does not depend on the WAL model in `lib.blood`.

## API

- `File.new(capacity)` creates an empty file. Capacity must be between
  `MIN_CAPACITY` (65,536 bytes) and `MAX_CAPACITY` (1,048,576 bytes), inclusive.
- `File.capacity`, `File.volatile_len`, and `File.stable_len` report the bound
  and the current logical lengths. `File.is_fenced` and
  `File.invariants_hold` expose model state for tests.
- `File.write_at(offset, bytes, mode)` overwrites or extends volatile bytes.
  `File.append(bytes, mode)` writes at the current volatile EOF.
- `WriteMode.Complete` writes the full input or returns `Enospc` without a
  partial mutation. `Short { max_bytes }` writes at most that prefix and may
  stop earlier at capacity. `Zero` returns success with no progress.
  `FailEnospc` and `FailEio` inject an error without changing bytes.
- `File.read_at` and `File.read_stable_at` return the available prefix up to
  EOF. The requested range must fit the configured capacity.
- `File.sync` copies the whole volatile file to stable state on success.
- `File.persist_range(offset, length)` copies only that volatile range to
  stable state without a successful sync. Call ranges in any order to model
  unsynced writeback. Range endpoints must also fit in the current volatile
  file; an empty range at EOF is valid and never extends stable EOF.
- `File.fail_sync(ranges)` first validates every range, persists exactly those
  ranges in the listed order, fences the file, and returns `Eio`. An empty
  list models no persistence; ranges covering the whole file model complete
  persistence despite the error. It returns `Eio` and fences even if every
  supplied range is empty.
- `File.power_loss_reopen` discards volatile state, restores the stable bytes,
  and clears the fence. It can be called repeatedly.

Errors are `InvalidCapacity`, `InvalidOffset`, `InvalidRange`, `Enospc`,
`Eio`, and `Fenced`. After a failed sync, writes, range persistence, and sync
return `Fenced` until `power_loss_reopen` runs. Reads remain available for
inspection. An invalid `fail_sync` range changes no stable bytes and does not
fence the file.

## Length, holes, and bounds

The empty file has length zero. Overwrites do not shrink it. A write starting
after volatile EOF grows the file and fills the gap with zero bytes. A stable
range that extends past stable EOF also grows stable length through the end of
that range, filling any new gap with zeroes. It copies only the selected
range, so volatile data in other positions is not made stable by the length
extension. Bytes outside the range retain their previous stable values.

Offsets must be at most capacity, and lengths must fit in `capacity - offset`
before an end offset is calculated. This makes the range checks safe for
`u64` boundary values. A complete write that exceeds remaining capacity
returns `Enospc` without changing the file. A short write can accept the
available capacity prefix; a later write at EOF returns `Enospc`.

## Evidence and limits

`fault_file_tests.blood` covers 7,381 schedules of up to four actions,
all 16 byte-by-byte persistence subsets of a four-byte overwrite, unsynced
ranges applied out of order, zero-filled sparse extension, error injection,
empty-range no-op behavior, numeric boundaries, writer fencing, and repeated
power loss/reopen.

On 2026-12-30, Blood 0.0.26 `check src/storage` passed, and the focused normal
and release package runs each passed 19/19 storage tests. The full command
below passed with 82/82 Blood tests, 35 oracle checks, 12 live simple fixtures,
3 extended exchanges, both nine-query client runs, 11 client peer cases, and
31 benchmark contract checks. These are local results from this worktree.

Run the local package checks with Blood 0.0.26:

```sh
"$HOME/.blood/blood" check src/storage
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/storage --show-output --slowest 10
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/storage --release --show-output --slowest 10
```

The repository integration check also exercises unrelated packages and its
PostgreSQL reference fixtures:

```sh
BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
```

These are deterministic state-machine checks. They do not measure storage
hardware, filesystem behavior, kernel writeback, power-fail guarantees, or
the durability of a WAL or database commit. No durability inference should be
made from this model.

## Provenance

The implementation, tests, and this note are original BloodPG work for this
task. They use Blood's standard `Vec` and integer operations only. No external
source code, fixture, generated translation, or file-I/O API was copied or
used. The compiler is the repository-pinned Blood 0.0.26 build `9278c48e`
(store vintage `33f2e756`), verified with the local toolchain. This note does
not choose a project license; that remains an owner decision recorded in
`docs/adr/0001-foundations.md`.
