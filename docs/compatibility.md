# PostgreSQL 18.6 compatibility ledger

At M1, only the protocol 3.0 startup decoder (12/12 package tests) and signed int4 SELECT parser and descriptor (6/6 shared package tests) have L1 evidence. See [the recorded exclusions](plan.md#m1-integration-evidence). All other capabilities remain L0 (unsupported). L1 means isolated fixtures pass, L2 means differential server tests pass for a named subset, L3 means upstream suites and named clients pass with published exclusions, L4 adds sustained operations and failure testing for that scope. Record numerator, denominator, skips, versions and known deviations separately per row. No aggregate parity percentage.

M2 adds L1 [post-startup replay](testing.md#m2-post-startup-replay) for 9/9 signed int4 and incomplete-sign cases with two source-location exclusions (one per error). The bounded M2 read gate passed on the private test adapter. Standalone server behavior remains unverified.

The [private socket check](testing.md#m2-private-socket-check) adds a synthetic startup and nine simple queries over one inherited connection. Record raw replay and live libpq runs separately. The harness owns the listener. The Blood client checks one SELECT 42 in each mode. Its PostgreSQL mode requires BackendKeyData and its synthetic mode rejects it. The libpq comparison covers nine queries with the documented source-field exclusions. At `8cda58c`, 3/3 raw extended exchanges match PostgreSQL 18.6 under the [same source-field exclusions](testing.md#m2-post-startup-replay). This adds L1 fixture evidence for unnamed, zero-parameter queries, syntax failure and Sync recovery. Production startup, general SQL errors, standalone service behavior and extended driver coverage remain outside that result.

At `5281e11`, the [private peer](../tests/int4/README.md) passed 9/9 simple and 3/3
extended libpq 18.6 cases with the same exclusions, alongside the PostgreSQL 18.6
reference. Both clients used protocol 3.0. The Blood client covered one simple
`SELECT 42` per peer. This is bounded differential evidence for the test adapter.
Standalone server checks remain pending. No general prepared statement lifetime,
parameter values, binary results or explicit transaction behavior is covered.

## M3 in-memory transaction replay

At `1f9ecd4`, the [Blood stdio executor](../src/session/transaction.md) produced
20/20 matching simple Query responses with zero skips against the PostgreSQL
18.6 capture. This is L1 evidence for one session with two-int4 tables, DDL and
DML, commit, rollback, missing relations and failed-block recovery. The
[comparator](../tests/transaction/README.md) maps one consistent table OID in
five named queries and removes only PostgreSQL source fields F, L and R from
expected errors. All other frame bytes must match.

Idle COMMIT and ROLLBACK and attempts to define system columns return typed
rejections. PostgreSQL warnings and errors for those cases remain unsupported.
The stdio probe now wraps the executor in a [simulated publication
session](../src/session/publication.md). Its recovery tests check SQL results
after simulated failures. Separate [Linux process tests](plan.md#m3-linux-process-interruptions)
cover one synthetic cross-table transaction on BloodPG files. They use the
local response ledger and do not increase the PostgreSQL differential counts.
Power-loss persistence, concurrent sessions and a transaction listener remain
unverified.

## Planned server checks

The table below records the M1 starting point. For M2 the test harness supplies a private
socket. Blood can refuse one SSLRequest and return the bounded simple and extended responses on
that socket. Standalone listener and general server behavior remain pending.

| Area | Pending server evidence | Later or excluded |
|---|---|---|
| Wire | 3.0 startup, SSL refusal, simple Query, ReadyForQuery | 3.2 negotiation and cancellation, extended formats, COPY, pipeline, notifications |
| SQL and errors | integer SELECT, exact tags, SQLSTATE, position, severity and message under C locale | DDL/DML, joins, subqueries, windows, procedures, multi-statement error recovery |
| Types | int4 OID 23, signed boundaries, text and binary, NULL | numeric precision, UUID, JSONB, arrays, time zones, collation, non-UTF-8 |
| Transactions | atomic rollback and failed block semantics | savepoints, read committed, repeatable read, serializable, two-phase commit |
| Catalogs | built-in OIDs, pg_type and pg_class queries | namespaces, pg_attribute, information_schema, dependencies, invalidation |
| Clients | psql/libpq 18.6 and pinned Blood pg | pgbench, JDBC, psycopg, Prisma migrations, pg_dump/restore with versioned transcripts |
| Extensions | reject loading | evaluate SQL extensions individually, native C ABI excluded pending separate design |
| Disk | own version checks and recovery | no reading PGDATA or PG WAL, logical migration first, physical interchange separate decision |
| Operations | local startup, logs, metrics, clean shutdown and replay | roles, audited auth/TLS, backup/PITR, monitoring views, upgrades, failover and replication |

Expose only tested capabilities. Unsupported SQL features use a documented error (typically 0A000), never fabricated success. Distinguish invalid syntax and protocol errors from valid features outside scope. Do not impersonate a stock release or accept external connections in research builds.
