# Linux OS I/O runtime preflight

This standalone preflight runs a small Blood program against the host Linux
filesystem. The program under test creates a parent and experiment directory,
creates the payload exclusively, performs positional writes and reads, requests
a stable file sync, syncs the containing directories, closes and reopens the
file, and checks create-new collision and final-component no-follow behavior.
The Python controller independently checks exact payload bytes, file type and
permission modes, and removes the private temporary tree.

## Run

Use the pinned Blood 0.0.26 compiler and Python 3.10 or later:

```sh
BLOOD="$HOME/.blood/blood" python3 tests/os_io/check.py
```

The runner rejects non-Linux hosts and any Blood binary other than
`blood 0.0.26 (#9278c48e, store vintage #33f2e756)`. It stages the Blood source
and a minimal package manifest under a private `TemporaryDirectory`, verifies
that root has mode `0700`, compiles offline there, runs the probe child with
umask `0000`, verifies artifacts, and lets Python remove the temporary
directory. It does not use a PostgreSQL endpoint or the repository workspace as
scratch space.

## Covered behavior

- `std.sys.Fs.create_dir_mode_os` creates the parent and experiment directories
  with mode `0700`; `std.sys.Fs.open_mode_os(..., .CreateNew, 0o600)` creates the
  payload with mode `0600`. The runner verifies the private root is `0700`
  before launch and sets umask `0000` only for the Blood probe child. Python
  independently requires all three directories and the regular file to have
  their exact expected modes, so broader requested modes cannot be hidden by
  umask masking.
- A second `.CreateNew` open must fail with `IoKind.Exists` and leave the
  original content intact.
- Blood writes the tail at offset 3 before writing the head at offset 0 through
  `std.sys.Fs.write_at` and verifies both exact counts. This order makes
  sequential writes produce different bytes. It calls
  `std.sys.Fs.sync(fd, .Stable)` before closing.
- Blood checks `std.sys.Fs.read_at` full counts and bytes, a reproducible short
  read at physical EOF, and a zero-byte EOF read. It also checks that
  `std.sys.Fs.read_exact_at` reports `UnexpectedEof` for a short request and a
  request beginning at EOF.
- Blood creates a symlink to the payload and requires an
  `.ReadNonBlockNoFollow` open to fail with Linux
  `IoKind.Other { code: std.os.ELOOP }`.
- Blood syncs the private root, the parent directory and the experiment
  directory through `std.sys.Fs.sync_dir_os`, then closes and reopens the
  payload before checking its bytes again.
- After the Blood process exits, Python uses `lstat` and `read_bytes` to
  independently verify directory/file types, exact modes, symlink target and
  exact payload bytes.

## Evidence and limits

The probe establishes that these pinned Blood calls succeeded on the current
Linux host and that the resulting files and modes match the expected values.
The runner's mutation controls are exercised against temporary copies of the
fixture and runner: replacing both positional writes with sequential
`std.sys.Fs.write_all` calls and reporting the requested `u64` counts fails the
exact-byte check; requesting directory mode `0777` fails the independent
directory check; and requesting file mode `0666` fails the independent file
check.
The stable sync result is the operating system's successful return from the
requested `fsync` path. It does not establish behavior after a process kill,
kernel crash, power loss, device cache loss, torn metadata, filesystem-specific
failure, or storage-controller failure. Regular-file short reads are covered;
`std.sys.Fs.write_at` returns only after all requested bytes land, so the probe
checks its full counts but does not inject a partial-write failure. The probe
makes no database durability or performance claim and does not cover locks or
concurrency.

The API references were checked against Blood 0.0.26's `blood guide std`, the
installed `std.sig`, and `blood show --docs` for each filesystem operation.
`std.sys.Fs` calls keep their `IoError` surface; the probe does not call
`std.os.Libc` directly.

### Local run record

Recorded on 2026-12-30 on branch `test/os-io-runtime-preflight`, based on
`origin/main` `4eba2b7cb76ac20a48c00755cfb634b62f2b624c`. The host reported Linux
`5.15.0-198-generic x86_64`, Python `3.14.5`, and `ext2/ext3` for `/tmp`. Blood
reported the pinned 0.0.26 banner; the repository gate identified PostgreSQL
`18.6` from `/tmp/bpg-ref/pg/bin`.

```text
python3 tests/os_io/check.py
os_io runtime preflight passed: pinned Blood, file I/O, sync, modes, and cleanup

BLOOD="$HOME/.blood/blood" BLOOD_NO_VERDICT_CACHE=1 PG_BIN=/tmp/bpg-ref/pg/bin scripts/check
exit status: 0
Blood tests: 217/217
Oracle unit tests: 44 passed
Transaction comparator tests: 13 passed
Benchmark contract tests: 31 passed
Live PostgreSQL evidence: 12 fixtures, 20 transaction queries, 3 extended exchanges
```

After the negative controls were added, the focused runner and uncached full
gate were rerun successfully. Temporary-copy controls failed as expected for
sequential `write_all` substitutions, directory mode `0777`, and file mode
`0666`.

The focused runner is intentionally standalone and is not added to shared CI.
The remaining dependency is parent review and integration; process-crash,
concurrent-lock and power-loss gates remain separate.

The Blood fixture is original project test code. The runner uses only Python
standard-library modules. The only external executable is the required local
Blood 0.0.26 installation; no foreign database sources, fixtures or generated
translations are used.
