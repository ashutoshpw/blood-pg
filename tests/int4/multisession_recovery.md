# Locked multi-session recovery result

## Scope

`int4_probe.multisession_linux_publisher.recover_verified_locked` performs the
existing locked recovery once and returns a `VerifiedRecovery` containing the
certified WAL end, catalog relation, and heap rows decoded from the verified
repair readback. The expected relation and rows remain validation inputs; the
returned values come from the decoded readback. The existing
`verify_recovery_locked` function remains an end-only wrapper for current
callers.

The repair-only staging path adds the temporary stop capability to the new
helper and patches its staged reopener to consume and check the typed fields
when recovery returns. The interruption run still stops during its first
repair write. Its completed post-kill reopens use the existing end-only wrapper,
which delegates to the same typed helper. The checked-out adapter and engine
repair implementation are unchanged by staging. This slice does not start
sessions or admit SQL work.

## Local checks

Run the Blood workspace check and focused repair-builder tests:

```sh
BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s tests/linux_multisession_interrupt -p 'test_repair_build.py' -v
```

Build the recovery-only staged probe in both modes. Use a new private output
directory:

```sh
build_dir="$(mktemp -d /tmp/bloodpg-msi-recovery.XXXXXXXX)"
BLOOD=/home/ashutosh/.blood/blood PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py "$build_dir/repair-probe"
BLOOD=/home/ashutosh/.blood/blood PYTHONDONTWRITEBYTECODE=1 \
  python3 tests/linux_multisession_interrupt/repair_build.py --release \
    "$build_dir/repair-probe-release"
```

Run the complete local gate with PostgreSQL reference checks disabled:

```sh
BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check
```

That command runs the four Linux publication interruption cases and local
process checks. It does not run the live PostgreSQL reference suite or a
performance workload.

## Evidence on 2027-01-02

Environment: Linux 5.15.0-198-generic, Python 3.14.5, Blood 0.0.26
(`#9278c48e`, store vintage `#33f2e756`).

- `BLOOD_NO_VERDICT_CACHE=1 /home/ashutosh/.blood/blood check` passed.
- `blood guide std` and `blood map --sig --all` for the Linux file, redo,
  repair, page, catalog, and heap modules confirmed the called APIs and row
  collection types.
- The focused `test_repair_build.py` suite passed 12/12.
- The staged normal and release repair probes both built successfully.
- `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 PG_BIN= scripts/check`
  exited 0 with 384/384 Blood checks. Its four live Linux publication cases
  passed at `before_marker_write`, `after_marker_write`, `after_marker_sync`,
  and `post_reply`.
- A compatibility check used a private archive of #170 head
  `49118b07ff1c4dec07c722c2adf1c1e5ffa7a504`, with only this slice's owned
  source and repair-builder files overlaid. Its interrupt package passed
  70/70 tests. The repair controller passed `after_marker_sync` and `post_reply`,
  each with recovered rows `(1,10), (2,201)` and certified end `12472`. The
  after-marker-sync commit reply remained unacknowledged; the post-reply case
  retained its acknowledged commit. The archive and staged outputs remained
  under `/tmp` and were not copied into this branch.

## Limits and provenance

This verifies the fixed int4 fixture and the test adapter's real Linux repair
readback. `VerifiedRecovery` is a test adapter result, not a general database
startup API. The caller must keep the database lock held across this call.
Process-stop tests retain the Linux kernel and page cache, so they do not prove
power-loss or device durability. No production listener, authentication path,
or SQL session admission is exercised here; a later slice can consume the
returned rows while preserving the existing clean-reopen checks.

The implementation is original BloodPG code using the pinned Blood 0.0.26
toolchain and merged BloodPG storage codecs. The repair and controller tooling
uses Python's standard library, private temporary directories, and local
Unix sockets. No foreign engine source, fixture, generated translation,
production endpoint, user data, real secret, paid service, or performance run
is used.
