# Reproduction and fault model

Use an unprivileged Linux x86-64 account with C compiler, make, bison, flex, zlib headers, curl and bzip2. From the repository root in a fresh shell build the reference separately.

```sh
set -eu
root=$(mktemp -d)
export PG_BIN="$root/pg/bin"
(
  cd "$root"
  curl -fsSLO https://ftp.postgresql.org/pub/source/v18.6/postgresql-18.6.tar.bz2
  echo '555610c24d53e4316da5b7d3fc25c279d96856d5e0e23ee308c328c5fa881d9f  postgresql-18.6.tar.bz2' | sha256sum -c -
  tar xjf postgresql-18.6.tar.bz2
  cd postgresql-18.6
  ./configure --prefix="$root/pg" --without-icu --without-readline
  make -j4
  make install
)
"$PG_BIN/postgres" -V
"$PG_BIN/pgbench" -V
scripts/check
```

Local M0 smoke used make -j6, initdb -E UTF8 --locale=C -A trust in a private temporary directory, listen_addresses empty, a private socket directory and UTC. A psql -X query returned 180006, fsync on, synchronous_commit on and integer 1. Server stopped cleanly. This proves only oracle availability. Never use ambient PG service settings or an existing cluster. Trust is test-only inside the private directory. No insecure network listener. CI initially checks only the scaffold and offline package tests.

## Differential gates

Use identical fresh fixtures, role, search_path, UTC, DateStyle, encoding, collation and deterministic seeds. Verify server_version_num before capture. Store raw frames and normalized transcripts separately. Compare message order, descriptor fields, bytes, NULLs, row multiplicity, tags, notices, severity, SQLSTATE, message, detail, hint, position, constraint identity, transaction status and next command. Sort only explicitly unordered results. Remap volatile IDs consistently, retaining originals. Require a reviewed reason for every exclusion. Run PG src/test/regress and src/test/isolation subsets against both endpoints, list all skipped cases and expand to full suites. Never regenerate expected output from BloodPG.

Generate boundary values, byte splits, malformed lengths, UTF-8 positions, codec round trips, equivalent expressions and transaction sequences. Shrink failures and retain seed, input, event order and both transcripts. Compare permitted sets for nondeterministic histories. Exercise dirty reads, own writes, phantom and write skew schedules, lost updates, deadlock, cancellation, uniqueness races and snapshot retention across vacuum. Assert no leaked locks, pins or waiters.

## Failure gates

Model process death separately from power loss. Kill the real process before and after each persistence and response boundary. Model volatile versus stable bytes, reordered writes before barriers, short writes, partial sectors, failed sync, ENOSPC, EIO, rename and directory persistence. Successful barriers persist all covered writes on an honest device. Lying hardware and permanent media loss require separate redundancy. Save seeds, schedules, disk images and an independent client acknowledgment ledger.

Enumerate short schedules exhaustively, then seeded longer interleavings. Crash again during redo. Acknowledged durable transactions must survive every restart, aborted transactions must be absent, and a disconnected in-flight transaction may be wholly present or absent. Verify index/heap agreement, catalog integrity and repeatable recovery. Reject ambiguous corruption and fence writers after uncertain flush failure. A fake device cannot establish hardware durability. Require real filesystem restart and controlled power-loss evidence before operational claims.

## M2 post-startup replay

Blood 0.0.26 requires local path dependencies to be workspace members and the compiler pin to live at the workspace root. Run `scripts/check` from the root to check and test all members, validate the oracle, build the test adapter in a temporary directory, compare its outputs and run the benchmark contract suite. Set `PG_BIN` as above for fresh reference captures. Hosted CI uses checked-in fixtures.

The original BloodPG adapter reads at most 4,096 bytes of synthetic protocol 3.0 frames from stdin. It assumes UTF-8 and an idle session after startup. It requires a final Terminate without trailing input. Invalid frames, invalid UTF-8, incomplete input and unsupported SQL fail locally. Only incomplete unary signs produce recoverable SQL errors. The test checks these failure boundaries separately.

Compare the complete output stream byte for byte with the nine PostgreSQL 18.6 cases. For each ErrorResponse only, require the captured S/V/C/M/P/F/L/R layout and remove PostgreSQL's C file, line and routine (F/L/R) from the expected bytes, recomputing the length. Those fields describe PostgreSQL's scanner implementation. Keep the original captures unchanged. All severities, SQLSTATE, messages, positions, ReadyForQuery bytes and successful responses remain exact. This checks sequential dispatch and recovery within one process. It does not exercise startup, transport, transaction state or driver behavior.
