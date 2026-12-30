# M1 benchmark baseline

This directory records the offline baseline contract for the benchmark slice. It does not contain engine adapters or measured performance results.

## Local checks

Run the package check from the repository root:

```sh
benchmarks/check
```

It validates the manifest against this directory's deterministic generators and runs the positive and negative unit cases. It does not connect to a database or start a benchmark. To verify an installed binary as well, pass it explicitly; the validator runs only `--version`:

```sh
python3 benchmarks/validate.py --pgbench /tmp/bpg-ref/pg/bin/pgbench
```

The repository-wide check includes this package:

```sh
BLOOD="$HOME/.blood/blood" scripts/check
```

## Manifest and synthetic inputs

`manifest.json` pins the primary pgbench 18.6 command, host profile, trial setup, seeds, log-prefix rule, workload mix, comparison gates, matched durability controls, index/deletion contracts, outcome requirements, and required observations. The comparator list records PostgreSQL 18.6 and the pgrust revision from the ADR; pgrust remains a comparison target only, with no imported code or fixtures. `render_pgbench_commands` in `model.py` requires an absolute `pgbench_binary` path, verifies that binary with `--version`, and embeds the verified absolute path in both initialization and run argv arrays for all 16 database names. This avoids accidentally rendering commands for a different `pgbench` earlier on `PATH`; returned argv arrays are data and are not executed by the renderer. Each database uses seed `42 + zero-based index`, kept stable across paired engines. The manifest's run array includes `-l` and a per-database log prefix.

`iter_synthetic_rows` yields deterministic app-scoped rows for apps, transactions, attrs, idents, and triples. IDs are UUIDv5 values in a BloodPG-specific namespace. JSON triple values are compact and key-sorted; `value_md5` is an identity fixture field and is not used for security. The full fixture has 16 apps, 16 transactions, 320 attrs, 320 idents, and 160,000 triples. Its SHA-256 covers the canonical JSON lines in generator order.

`iter_workload_events` emits a deterministic 100-event schedule with exact 70/10/15/5 percentages. Page events retain the 500-row stable ordering and attribute-existence flag; the other event types identify attribute/ident reads, and snapshot/rollback events carry deterministic parameters for app ensure, transaction insertion, one-value retraction, and five flag-selected upserts. The event schedule hash is also pinned in the manifest.

## Process footprint sampler

On Linux, point the sampler at the server's root PID. It samples once per second by default and writes JSON Lines. The output path must not already exist. Clients are excluded when they are outside the server process tree.

```sh
sample_dir=$(mktemp -d)
chmod 700 "$sample_dir"
python3 benchmarks/sampler.py --pid SERVER_PID --interval 1 --samples 300 --output "$sample_dir/server.jsonl"
python3 benchmarks/validate.py --samples "$sample_dir/server.jsonl"
```

Each sample sums PSS, RSS, and private clean/dirty/hugetlb bytes from `smaps_rollup` for the root process and all descendants. Every record persists `(PID, starttime_ticks)` identities. The sampler enumerates the process tree before and after reading memory counters, checks identities between samples, and schedules starts against absolute monotonic deadlines. It writes an incomplete marker and exits nonzero if a process disappears, permissions prevent a read, a counter is malformed, or the tree changes. The validator requires one stable root identity across the collection, rejects PID reuse, and requires positive wall-clock timestamps plus strictly increasing monotonic start/capture times. It also rejects incomplete, duplicated, inconsistent, out-of-order, or truncated sample sets. Capture cgroup `memory.current` and `memory.peak`, page cache, CPU, I/O, WAL, sync, and checkpoint observations separately as required by the manifest.

Timed `-T` pgbench runs do not require equal transaction counts or identical final states across engines. Each engine must reconcile its own acknowledged commits against its independent ledger, balances/history, and invariants under equivalent semantics and durability, with zero unexpected errors and timeouts. Exact canonical state equality across engines belongs only to a separate deterministic fixed-count/fixed-trace replay with controlled ordering.

## Provenance and limits

The local contract is `docs/benchmarks.md`; the PostgreSQL authority is the official 18.6 source release at <https://ftp.postgresql.org/pub/source/v18.6/>. The implementation is original Python 3.10+ standard-library code. It copies no PostgreSQL or pgrust code, fixtures, or translations. The only external executable check is an optional local `pgbench --version` call.

No database was initialized, no pgbench workload was run, and no PSS/TPS/latency claim is made by this slice. The fixture and operation schedule are independent inputs; a future adapter still has to execute them through parameterized extended queries, maintain an independent ledger, verify rollback and tenant isolation, and compare engines. The sampler's process-tree measurements do not replace separate cgroup and host-level observations. The owning parent must review this PR and current-base CI before integration.
