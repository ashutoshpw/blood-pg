# Linux WAL publication runtime preflight

This standalone runner checks `storage.linux_publish.publish` with Blood 0.0.26
and synthetic files under a private temporary directory. Run it on Linux with:

```sh
BLOOD="$HOME/.blood/blood" python3 tests/linux_publish/check.py
```

The Python controller checks the exact pinned compiler, stages only local
storage Blood sources and the driver into a temporary package, builds offline
with an uncached private compiler database, creates mode-0600 files under
mode-0700 directories, starts the driver, and removes all temporary content.
It uses Python's standard library and no PostgreSQL endpoint or repository
scratch files. The Blood driver opens and holds the private exclusive writer
lock while it seeds, reads and publishes the two synthetic files.

The Blood driver starts from one committed synthetic transaction and appends a
longer complete but unpublished transaction as a stale WAL suffix. It then
checks a shorter commit and a shorter abort. For each, the driver rejects a
truncated candidate before mutation and compares exact final control and WAL
bytes and receipt fields with `storage.wal_publish.Simulator`. The preserved
tail remains beyond the certified WAL end. Before those cases, it proves that
with a fresh `BPGCTL01` control image and certified end zero, passing the same
descriptor twice and passing two opens of the same inode both return the typed
alias error without changing either file. A third case opens the WAL read-only,
verifies a real WAL-write failure phase, and compares bytes before and after.
The Python controller independently checks file kinds, modes, lengths,
publication markers and the certified end.

The check establishes behavior for these calls on the current Linux host. It
does not inject short writes, zero progress, stat or sync failures, process
crashes, power loss, corrupted metadata, lock conflicts, concurrent writers,
directory sync, recovery, data repair or SQL integration. A successful
`Stable` return is only the observed barrier event. The harness proves no
production durability or crash-recovery property.

The test driver and adapter are original BloodPG code. Their fixtures call the
local WAL, page, heap and catalog encoders; no pgrust source, external fixture,
generated translation or third-party implementation is copied. The only
external code dependency is the installed Blood standard library, whose
descriptor signatures are recorded in
[`linux_publish.md`](../../src/storage/linux_publish.md).
