# Simulated WAL publication

storage.wal_publish connects the merged in-memory fault file, WAL control,
WAL scanner, and redo planner for the bounded single-writer experiment in
ADR 0002. It models publication bytes only. It performs no operating-system
I/O and makes no filesystem or hardware durability claim.

## API

- `wal_publish.prepare(control, wal, transaction_bytes)` is a pure pre-write
  check. It validates the current published history and redo plan, checks
  capacity, then checks the exact candidate against the certified prefix. A
  stale WAL suffix is ignored for validation and excluded from the candidate
  prefix. The result carries the certified append offset, prepared control
  slot, terminal abort flag, and receipt metadata for the candidate. It does
  not write bytes, make a transaction visible, or establish response eligibility.
- Simulator.new creates an empty WAL and an exact, preinitialized 65,536-byte
  control file. The control image is synced in the fault-file model.
- Simulator.publish accepts one complete encoded transaction byte sequence and
  FaultHooks. It uses `prepare` for all pre-write validation, then writes the
  candidate at the certified end and publishes the returned control slot.
  Invalid input returns RejectError without changing either file or fencing
  the writer. Reply eligibility still follows the WAL sync, control body sync,
  and marker sync.
- A successful committed transaction returns CommitEligible only after WAL
  sync, the next 32-byte control body write and sync, then the one-byte marker
  write and control sync. A successfully published abort returns Aborted and
  is never eligible for a commit response.
- Any write error, zero progress, failed sync, post-sync validation failure,
  or simulated lost reply returns Uncertain and fences the entire writer.
  Only power_loss_reopen, followed by full control, WAL-prefix, and redo-plan
  validation, clears the process fence. A marker-sync error may recover to
  either the old or the new boundary depending on the selected persisted
  marker range.
- FaultHooks.clean selects complete writes and successful barriers. Each
  write-step vector supplies one fault_file.WriteMode per underlying write;
  later calls default to Complete. Short writes are retried and therefore can
  be followed by another short write, a zero-progress result, or an error.
  SyncHook.Fail persists exactly its listed absolute file ranges before
  returning the modeled EIO; each range must fit the current volatile file.
- stable_snapshot returns only stable WAL and control bytes. Simulator.from_snapshot
  reconstructs the two files from those bytes and refuses to open unless
  control metadata, the certified prefix, and every committed image validate.
  power_loss_reopen discards volatile bytes and repeats that validation.
  RecoveryState returns the certified end, published slot count, and whole-file
  redo plan. No data-file repair is performed.

The caller supplies WAL records encoded by storage.wal_codec. The simulator
does not interpret SQL or own an acknowledgment ledger. CommitEligible is a
model result that identifies when a caller could become eligible to send a
commit response; it does not send one.

## Evidence

The focused tests cover pure preparation of an exact commit and its slot,
receipt parity with simulated publication, invalid current and prospective
histories, control and WAL bounds, abort metadata, and stale suffix handling.
The simulator tests also cover an initialized empty state; a valid catalog and
heap commit; pre-mutation rejection; short writes; zero progress; write errors
in all three phases; WAL sync failures with no, partial, and complete
transaction-byte persistence; torn and complete staged control bodies; retry
over staged bytes; marker sync failure with either old or new marker
persistence; lost reply; and a shorter retry over a longer stale suffix.
Restart checks compare the certified end, publication count, and recovered
heap value, and the stale-suffix case verifies that bytes after the new end
are not scanned.

Commands run in the assigned worktree:

    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" check src/storage/wal_publish.blood
    BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test src/storage/wal_publish_tests.blood --show-output
    BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --show-output --slowest 10
    BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" test --release --show-output --slowest 10
    BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check

`blood guide std` and `blood map --in src/storage --sig --all` were consulted
for pinned standard-library and package signatures. The focused test command
passed 16/16 tests. The uncached normal and release suites each passed 220/220
tests. `scripts/check` passed with Blood 0.0.26 and PostgreSQL 18.6: 220 Blood
tests, 44 oracle tests, 12 live simple fixtures, 20 reference transaction
queries, 3 extended exchanges, 13 transaction-comparator tests, 11 client peer
regressions, both Blood client checks, and 31 benchmark contract checks. These
are local results from this worktree and deterministic in-memory model checks
for this slice.

## Limits and provenance

The simulator assumes one writer, a preinitialized control file, bounded files,
stable bytes remaining intact, and no cross-file atomicity or reordered writes
after a successful barrier. It does not model filesystem writeback, directory
sync, device cache behavior, torn metadata outside the injected byte ranges,
actual power loss, real recovery I/O, or response delivery. The snapshot is a
byte fixture for the parent recovery tests, not evidence about real storage.

The three files in this slice are original BloodPG work. Their design follows
the repository's ADR 0002 and the merged APIs in fault_file, wal_control,
wal_scan, redo_plan, wal_codec, page_codec, int4_catalog, and int4_heap. The
new pure pre-write helper composes those APIs without OS calls. No external
code, data, fixtures, generated translations, or other worktree content was
copied. The repository pins Blood 0.0.26 build 9278c48e with store vintage
33f2e756. Project licensing remains an owner decision under ADR 0001.
