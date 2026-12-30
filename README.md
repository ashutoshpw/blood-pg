# BloodPG

An original database in Blood targeting PostgreSQL 18.6 behavior. The first question is whether many small OLTP databases can share affordable hardware with lower memory use and good tail latency while retaining durable commits.

**Research prototype.** A private test peer handles a bounded set of int4 reads and syntax errors. There is no standalone database yet. Durability, footprint and speed remain unverified. Use only disposable synthetic data.

On Linux x86-64 with Bash, Git, Python 3.10+, curl, tar, sha256sum and a native linker, run from a clean checkout

```sh
scripts/install-blood   # once per checkout
scripts/check
```

With the exact compiler already installed, use `BLOOD="$HOME/.blood/blood" scripts/check`. Each engine library builds its test binary via `blood test` in the package directory. The check runs the Blood packages, offline PostgreSQL fixtures, private Blood client and peer exchanges, and benchmark contract tests. Set `PG_BIN` to the absolute PostgreSQL 18.6 bin directory to include the live oracle and both driver comparisons. See [testing](docs/testing.md) for the separate source build and oracle configuration.

- [Architecture and dependencies](docs/architecture.md)
- [Milestones, owners and evidence](docs/plan.md)
- [Compatibility ledger](docs/compatibility.md)
- [Experiments and decision rules](docs/benchmarks.md)
- [Design decisions and provenance](docs/adr/0001-foundations.md)

No redistribution license has been selected for original work. See the [contribution rules](AGENTS.md).
