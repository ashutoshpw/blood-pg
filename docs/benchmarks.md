# OLTP decision protocol

Compare BloodPG, stock PostgreSQL 18.6 and the pinned pgrust revision. Publish unsupported workloads and failed builds. No substitution of another revision or weaker semantics. No results yet.

## Predeclared primary experiment

Use one dedicated 4 vCPU, 8 GiB Linux host with local SSD and a separate fixed client CPU set or identical external load host. Run one engine at a time, one cluster with 16 equally populated databases, 8 persistent clients per database, pgbench 18.6 built-in tpcb-like, scale 1 per database, prepared mode, warm cache. Start clients together. The primary metric pair is total server process PSS and aggregate successful transactions per second. Also evaluate pooled transaction p99. Use the two correctness checks below before interpreting performance.

For each comparator require PSS at most 0.50 times its PSS and either TPS at least 1.30 times its TPS or p99 at most 0.70 times its p99. Require the same winning metric against both. Report paired ratios, all samples and paired bootstrap 95% intervals. Treat intervals crossing gates as inconclusive. Require zero acknowledged durable losses. If repeated representative tests miss the gates, publish the miss and reconsider scheduling, memory budget or target workload before investing further.

## Correctness checks

The [M1 manifest](../benchmarks/manifest.json) defines these requirements. M1 validates the contract and synthetic inputs. Execution adapters and independent ledgers are still pending.

1. **Timed runs.** Each engine may finish a different number of transactions during the same `-T` interval. Reconcile each engine independently from its own starting snapshot and client acknowledgment ledger. Check account, branch and teller balance deltas, history rows and transaction invariants against that engine's committed operations. Require equivalent semantics and durability, zero unexpected errors, zero timeouts and no lost acknowledged commits. Reject runs with unresolved outcomes or missing ledger evidence. Counts and final states may differ across engines.
2. **Semantic replay.** Restore equivalent starting snapshots and replay the same fixed number of operations with recorded inputs, controlled ordering and deterministic treatment of time and generated identifiers. Compare results and errors at each step and require exact canonical final state across engines. Record any normalization in advance. A common seed alone cannot establish equal scheduling or state.

## Controls and collection

- Record SHA, compiler, flags, linked libraries, kernel, CPU topology/governor, filesystem, mount options, device cache, cgroup limits, connection limits and settings. Fix fsync, synchronous commit and torn-page protection on, match isolation, checkpoint and memory budgets. Record physical differences and exclude unmatched runs from conclusions.
- Use the absolute, version-verified pgbench 18.6 path for both command arrays. Initialize fresh data with pgbench -i -s 1 for each database. Per database run pgbench -b tpcb-like -M prepared -c 8 -j 2 -T 300 -l with a distinct recorded seed and log path. Warm for 60 seconds first. Restore equivalent starting snapshots each trial. Rotate engine order across at least ten paired trials. Record latency from individual transaction logs, p50/p95/p99, failures, retries, CPU, I/O, WAL, syncs and checkpoint stalls. Add fixed arrival-rate runs to expose queueing.
- Secondary sweeps vary databases (1, 16, 64), aggregate clients (1, 8, 32, 128 where feasible), scales (1, 10, 100), select-only and simple-update. Separate cold starts on freshly booted dedicated hosts from warm trials. Never evict caches on shared hosts.
- Measure installed executable bytes with stat, stripped copies separately, and total runtime dependency closure deduplicated by inode. Sample /proc/PID/smaps_rollup once per second across the server process tree. Report median steady-state summed PSS, peak PSS, RSS per process and summed RSS (shared pages counted repeatedly), private bytes, cgroup memory.current/peak and page cache separately. Include idle, connected and loaded states. Exclude clients. Reject incomplete samples.

## Synthetic InstantDB workload

Model the [Blood backend](https://github.com/ashutoshpw/instant-db/tree/788e7963051a479fc72880b8f263156404ed6b63/blood-server) storage.blood lines 163-180 and 224-280. Generate deterministic UUIDs from seed 42, 16 apps per database, 20 attributes per app, 1,000 entities per app and 10 JSONB triples per entity. Include apps, transactions, attrs, idents and triples, matching app-scoped keys, deletion predicates, value_md5 uniqueness and indexes. Freeze and hash DDL and fixtures across engines.

Use parameterized extended queries, 70% ordered live triple pages with attribute existence checks, 10% attribute/ident reads, 15% snapshot transactions and 5% intentional rollbacks. Page at 500 rows with stable ordering and offset. Transactions ensure app, insert transaction returning id, retract one value and upsert five values from attribute flags with conflict handling. Verify tenant separation, cardinality, rollback and canonical final rows against an independent ledger. Measure full app reloads separately. This models storage behavior only. Exclude ephemeral rooms, WebSockets and backup jobs. Report simplified variants independently.
