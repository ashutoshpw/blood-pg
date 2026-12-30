# Target architecture

All nodes are planned. Arrows below mean the left side needs the right side. Keep protocol buffers, ASTs and disk records separate. Inject clock, scheduler, allocation limits, file operations and transport so the same logic can run under deterministic tests.

```text
supervisor -> configuration, resource budgets, recovery, listener
listener -> transport -> startup/auth -> per-session protocol state
session -> cancellation, transaction context, prepared statements, portals
simple Query / extended Parse -> scanner -> grammar -> raw AST + spans
analyzer -> AST, namespace/search path, catalog snapshot, types/coercion, privileges
rewrite -> analyzer, views/rules, row policies
planner -> rewritten trees, operators, statistics, indexes, cost model
Bind/Execute -> parameter codecs, plan cache, portal cursor, executor
executor -> expressions, scans/joins/sort/aggregate, constraints, triggers, DML
utility/DDL -> catalog mutations, dependency graph, locks, invalidation
catalog -> bootstrap descriptors then ordinary transactional relations
relations -> heap + indexes + overflow storage -> buffer pool -> pager -> VFS
visibility -> snapshot, transaction status, command id, tuple versions
writes -> locks, MVCC versions, WAL append -> flush coordinator -> VFS
commit -> durable WAL end -> status publication -> lock release -> response
checkpoint -> dirty pages, WAL, durable control metadata -> safe recycling
recovery -> control metadata, WAL scan, redo, status rebuild -> open for sessions
vacuum -> oldest needed snapshot, index cleanup, freeze, space reuse
backup/replication -> consistent checkpoint, WAL retention, timeline management
all paths -> structured errors, metrics, tracing, test fault points
```

## Boundaries

1. Bounded byte decoder returns need-more, consumed bytes and a typed message, or a terminal protocol error. No allocation proportional to unchecked lengths. Transport owns partial writes and backpressure. Session owns transaction status I/T/E, statement and portal lifetimes, timeout and cancellation. Extended errors discard through Sync. Simple statements obey implicit transaction boundaries. Encode result metadata, NULLs, formats, tags and diagnostics at the edge.
2. Parser accepts UTF-8 bytes and reports byte spans. Diagnostics convert to one-based character positions. Resolve names and overloaded operators only during analysis. A column descriptor carries name, relation OID/attribute, type OID, length, typmod and format. Keep SQL NULL distinct from empty bytes. Typed values and SQLSTATE plus structured fields cross layers. Cache plans against catalog generation and parameter types. Bootstrap built-ins without recursively consulting SQL.
3. Start with one process and bounded workers, one owner per session, a shared page budget keyed by database/relation/fork/block, and bounded per-query memory. Hold pins during access, short latches for page mutations, transaction locks for conflicts. Never wait for I/O under a page latch. Use immutable copies for flush and recheck dirty generation. Bound queues, spill or fail explicitly, reclaim session allocations on cancellation. Compare alternative scheduling only after measuring contention.
4. Use monotonic internal transaction IDs and LSNs with checked exhaustion. Read committed takes statement snapshots, repeatable read retains a transaction snapshot. Track active IDs and own command ordering. Enforce unique conflicts against concurrent versions and recheck predicates after waits. Deadlock detection chooses a victim and releases resources. Serializable requires dependency tracking and abort tests before exposure. Version catalogs and user tuples together. Defer reuse until no snapshot, backup or redo can need the version.
5. Versioned checksummed pages and WAL use explicit byte order and bounds. Record page identity, page LSN, transaction, length and checksum as appropriate. WAL must be durable through page LSN before any data flush. Protect torn pages with full images on first change after checkpoint. Group commit may acknowledge only waiters covered by a successful flush. Durable metadata publication includes file and directory sync. Retain the previous recovery point until its replacement is durable.
6. On startup choose a valid checkpoint, verify contiguous WAL and replay idempotently by page LSN. Restore transaction outcomes, treat unfinished transactions as aborted, rebuild free space, then allow clients. Only discard a provably incomplete uncommitted tail. Fail closed on ambiguous corruption, missing required WAL or incompatible formats. Keep recovery independent of parser, network and live catalogs.

The harness talks to public protocol and test-only VFS/scheduler adapters. Benchmark clients depend on the protocol and verified semantics only. Metrics include active sessions, queue depth, allocation, pins, lock waits, deadlocks, WAL written/flushed, sync latency, checkpoint, vacuum and replay progress. Never log query data by default.

## M2 test transport

At `41ed0d4`, the extended step and the PostgreSQL 18.6 reference transcripts were
merged. The [private socket replay](../tests/int4/README.md) connects that step to the
same inherited descriptor used for simple queries. A single connection owns its input
buffer, startup stage, extended state and cumulative byte budget. The transport consumes
only the length returned by the active decoder. Sync clears the bounded session state.
This test policy does not preserve PostgreSQL unnamed statement lifetime across Sync.

The private libpq comparison uses the [same replay helper](../tests/oracle/libpq_live.py)
on separate connections to PostgreSQL and Blood. Each connection carries nine simple
queries followed by three extended queries. The driver requests one explicit text
format in Bind. Raw tests separately verify frame order with default text. Neither
path passes parameter values. The controller owns the connection and notice receiver
through the final result and closes it with `PQfinish`.
