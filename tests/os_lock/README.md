# Linux OS lock runtime preflight

This standalone preflight checks the pinned Blood 0.0.26 `std.sys.Fs.lock` whole-file, nonblocking exclusive lock on Linux. The shared `scripts/check` runs it on Linux using the same compiler as the workspace.

Run it from the repository root:

```sh
BLOOD="$HOME/.blood/blood" tests/os_lock/check
```

The runner verifies the exact Blood version, copies the single Blood source into a temporary package, and builds it with a temporary compiler database. It creates one mode-0600 file below a private temporary directory. A holder and each contender are separate Blood processes. Each process independently calls `std.sys.Fs.open` on that same file and performs all lock operations in Blood.

The controller waits for a bounded `READY` line before starting a contender. It requires `CONTENDED` while the holder is live. It then sends the one-byte release token; the holder returns from its wait, and its checked `Fs.close` finishes before Blood prints `RELEASED`. The holder waits for EOF while a fresh process acquires the lock. The controller checks that the holder is still alive before closing stdin. The controller repeats contention, terminates only the holder process it started with `Popen.terminate()` (SIGTERM), reaps it, and requires a fresh process to acquire. Every subprocess and handshake has a five-second timeout; the build has a 60-second timeout. Cleanup targets only the controller-owned holder PID.

Blood classifies only `std.sys.IoKind.WouldBlock` as contention. Other `IoError` values propagate as failures. A missing-path case checks that an unrelated open error cannot produce the `CONTENDED` result. The Python controller creates and cleans up the private test file and staging package; it does not call an OS locking API.

## Evidence and limits

Record the exact local command, Blood version, kernel/architecture, Python version, and output when the runner passes. This establishes only the tested host's advisory lock and descriptor-close behavior for this call pattern. It does not test power loss, durability, directory sync, other filesystems or operating systems, PostgreSQL behavior, or a storage contract.

### Local run on 2026-12-30

Environment: Linux 5.15.0-198-generic, x86_64, Python 3.14.5, Blood 0.0.26 (`#9278c48e`, store vintage `#33f2e756`), PostgreSQL 18.6 under `/tmp/bpg-ref/pg/bin`.

`BLOOD="$HOME/.blood/blood" tests/os_lock/check` passed:

```text
os_lock preflight passed with /home/ashutosh/.blood/blood: contention, checked close, SIGTERM release, and error separation
```

The requested uncached shared check also passed with `BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check`. It reported 210/210 Blood tests, 12 live simple fixtures, 3 live extended exchanges, 9 libpq simple cases, 3 libpq extended cases, 20 PostgreSQL transaction queries, 13 transaction comparator tests, and 31 benchmark contract checks. That initial run preceded shared gate integration and checked reacquisition after process exit.

The API review used `blood guide std`, `blood map 'std.sys.Fs' --sig --all --limit 500`, `blood map std/sys/fs/os.blood --sig --docs`, and the installed 0.0.26 `std.sig` signatures: `Fs.open(path, how) -> Fd`, `Fs.lock(fd, how) fails IoError`, `Fs.close(move fd) fails IoError`, linear `Fd`, and `IoKind.WouldBlock`. The test catches only that lock error as contention; the observed run passed all three lock phases and the unrelated-error case.

The Blood program and Python controller are original BloodPG test code. The only API dependency is the installed Blood 0.0.26 standard library (`Fs.open`, `Fs.lock`, `Fs.close`, `Stdio`, and the documented `IoKind`); no third-party source, fixtures, or generated translations are copied into this directory. The upstream Blood distribution's license and notices remain with that installation.

### Close before process exit

On the same host, the revised handshake passed both standalone and through
the shared live gate. In a temporary negative control, the holder announced
release and waited for EOF before closing its descriptor. The fresh contender
reported `CONTENDED` and the controller failed as expected.
