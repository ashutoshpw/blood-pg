# Milestones and evidence

Status at bootstrap on 2026-12-30. Each gate requires a dated commit, commands, environment, counts, failures and artifacts. A green library suite cannot advance a server gate.

| Gate | State | Exit evidence |
|---|---|---|
| M0 foundations | local inspection | pins verified, clean scaffold check, remote main and hosted CI verified before integration |
| M1 independent contracts | queued | five reviewed slices below with negative cases and reproducible tests |
| M2 vertical read | blocked on M1 wire, SQL, oracle | private socket, actual libpq and Blood client startup, SELECT literals, typed rows, failures, recovery to next query, simple and extended transcripts |
| M3 durable single writer | needs M2 and storage | VFS, heap, DDL, transactional catalogs, insert/read/update/delete, rollback, restart, torn writes and crash during recovery, zero lost acknowledgments |
| M4 concurrent OLTP | needs M3 | indexes, uniqueness, lock waits, isolation schedules, vacuum, bounded resource soak, pgbench correctness |
| M5 workload decision | needs M4 and baseline | InstantDB subset including UUID, JSONB, functions, conflict handling and RETURNING, three-engine measurements and go/change decision |
| M6 broader parity | per capability | regression and isolation suites, driver/ORM matrix, operational recovery drills, security review, remaining SQL, replication and extension decisions |

## M1 ownership

One Luna worktree and PR per row. No imports from another pending branch. Local APIs are provisional. The parent owns adapters, shared contracts, evidence and integration. CI discovers each package or executable check independently.

| Owner and sole path | Inputs | Required result |
|---|---|---|
| Oracle, tests/oracle | PG 18.6 binaries | private disposable cluster, version guard, machine-readable positive and negative fixtures with metadata and error fields, mismatch self-test |
| Baseline, benchmarks | protocol in benchmarks.md | deterministic workload inputs, pgbench command manifest, footprint sampler and offline validation, no performance claim |
| Wire, src/wire | PG protocol docs | pure Blood startup decoder, SSLRequest and 3.0 parameter vectors, fragmented input, invalid lengths and termination, no listener |
| SQL, src/sql | PG grammar and type catalog | pure Blood SELECT signed int4 subset, typed descriptor, positions, unsupported and boundary cases, no executor |
| Storage, src/storage | crash contract | pure Blood model of append, flush, ack and reopen, exhaustive small failure traces, no real durability claim |

Review oracle and baseline independently, then wire, SQL and storage. For each PR inspect the diff and source provenance, run tests at the exact head and against current main, require approval and successful CI on current revisions, resolve discussions and recheck base/head before guarded merge. Return defects to the owner. Re-run checks on merged main and record results via a tracker PR. Stop integration on red. Next independent candidates are transcript adapters, VFS fault injection and typed expression cases once their inputs land.
