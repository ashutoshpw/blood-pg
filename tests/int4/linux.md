# Linux int4 process probe

`int4_probe.linux.main` is a test-only finite stdin process over the real Linux
file adapters. Build it by naming the entry explicitly; the package default
remains `int4_probe.main`.

```sh
cd tests/int4
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux.main \
  -o /tmp/bpg-linux-int4-probe
```

The caller supplies `fresh` or `reopen`, then an absolute private root. For
`fresh`, the root must already exist, be empty, and have mode `0700`; start the
process with umask `0000`. Its stdin is a bounded stream of simple-query `Q`
frames ending in one `X`, using the same frame shape and 8 KiB bound as
[`transaction.blood`](transaction.blood). The process writes only raw backend
responses to stdout. It writes no greeting or status line.

Fresh setup validates the root, creates the exact `database` directory, syncs
the root entry, creates distinct private files and locks the empty lock file
before it opens mutable files. It initializes through
`storage.linux_files.initialize_fresh_locked`. Reopen validates the same
layout and acquires the exclusive lock before opening control, WAL, or data.
Both paths read with `read_reopen_locked`, prepare redo from those exact
control and WAL bytes, apply the checked Linux repair, and restore the engine
from the repair adapter's verified readback before accepting queries.

For every response-producing query, the process snapshots the proposed
committed engine and reads current file bytes under the same lock. It calls
`storage.int4_delta.build` with those bytes. A changed result goes through
`storage.linux_publish.publish`; all receipt fields must match before the
engine advances. Only then is the response buffered. The process never uses
the publication simulator. `Terminate` must be the final input frame. Any
lifecycle, storage, receipt, incomplete-frame, or transaction protocol
rejection exits nonzero. Output is written only after the finite stream ends
cleanly and every descriptor's deferred close succeeds, so a fatal rejection
cannot leak a partial stdout response or process later frames.

## Local evidence

Environment: Linux 5.15.0-198-generic x86-64, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`), PostgreSQL 18.6 in
`/tmp/bpg-ref/pg/bin`.

| Check | Result |
|---|---|
| `BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" build int4_probe.linux.main -o /tmp/bpg-linux-int4-probe` from `tests/int4` | Built the real-file probe. |
| Explicit builds of `int4_probe.main`, `int4_probe.transaction.main`, `int4_probe.restart.main`, and `int4_probe.socket.main` | All four existing int4 entries still build. |
| Inline Python standard-library process harness using the existing transaction frame helper and `tests/process_ledger/ledger.py` | Real-file COMMIT and ROLLBACK each returned seven operation responses. Two separate `reopen` processes per outcome returned four actual SELECT responses; the independent ledger classified COMMIT as published and ROLLBACK as unpublished. |
| Same private harness, bad root mode, incomplete protocol frame after a valid CREATE, and a corrupt control header on reopen | All rejected with nonzero status and empty stdout; bytes following the incomplete frame produced no later response. |
| `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check` | Passed 222 Blood tests, 44 oracle checks, 13 transaction comparator checks, 15 simulated process-ledger checks, live PostgreSQL checks, existing Linux preflights, client checks, and 31 benchmark contract checks. This shared script does not invoke the new real-file entry. |
| `BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood test --release --show-output --slowest 10` | Passed 222/222 release tests. |

The inline process harness was temporary and was not added to the repository.
No crash hooks or injected publication/repair syscall failures were run. These
checks establish successful host syscall returns and fail-closed process
behavior on this Linux host. They do not establish crash or power-loss
durability. The separate Python controller owner can add the real-file process
schedule to the shared gate without requiring a controller from this branch.

## Provenance

The Linux entry is original BloodPG code and uses the merged session, int4
delta, redo, file lifecycle, publish, and repair APIs. Its SQL schedule and raw
response expectations come from the repository's existing
`tests/int4/transaction.blood` and `tests/process_ledger/check_simulated.py`;
the actual responses were checked with the existing local independent ledger.
The installed Blood 0.0.26 standard-library signatures were checked with
`blood guide std`, `blood map 'std.sys.Fs' --sig --all`, `blood show --sig`
for the used filesystem calls, and `blood map` for the local adapter APIs.
No pgrust code, foreign fixture, generated translation, production endpoint,
user data, or secret is used.
