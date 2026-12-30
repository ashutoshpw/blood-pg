# QEMU guest restart feasibility

Status: blocked at BloodPG 826707ba8ccf820d1d288d5f8fca7120a2c01d21.

QEMU 6.2 TCG booted the disposable Ubuntu guest and mounted a private 64 MiB
ext4 image. The unmodified int4_probe.linux.main executable then failed while
validating its database root, before it returned any SQL response. Therefore
there is no acknowledged COMMIT to test across guests. No controller or
guest-restart prototype is retained in this directory. The separate stat
diagnostic below is retained for follow-up triage.

## Exact blocker

On the Linux host, the default build of the existing probe completed the
COMMIT schedule and two independent reopen processes. The existing
tests/process_ledger/check_linux.py helper classified that host run as
published.

The same default-built binary, when run in the guest under QEMU TCG with
the max CPU model, emitted:

~~~text
blood trap: bounds_check in std.stat_timespec_at at std/sys/fs/stat.blood:204: index 206158430224 out of bounds for len 18
blood crash: SIGILL (signal 4)
~~~

The guest init script confirmed the ext4 mount before starting the probe.
The query stream did not produce any backend response, and the controller
could not establish a COMMIT acknowledgment. A development build of the same
source avoided the bounds trap but exited with storage.linux_files.Error
during root validation. The default qemu64 CPU model exited with Illegal
instruction before a probe result. Using EPYC-v3 under TCG emitted warnings
for unsupported CPU features and did not avoid the stat failure.

The initial full-system guest diagnostic reported cpu=x86_64,
atime=8388608, mtime=19018633889, ctime=13 and lstat=ok. On the host, the
same diagnostic reported atime=9, mtime=11, ctime=13. The pinned std source
defines the x86-64 Linux offsets as 9, 11, and 13. These observations do not
identify whether the mismatch comes from Blood's compiler/runtime, emulated
stat ABI behavior, or guest setup.

## Bounded stat isolation

The small diagnostic in
[`stat_diag/guest_stat_diag.blood`](stat_diag/guest_stat_diag.blood) prints
`std.sys.stat_layout()` values, then calls `std.sys.Fs.lstat` on its second
argument. Its package manifest is
[`stat_diag/package.blood`](stat_diag/package.blood). The signatures were
checked with `blood guide std` and `blood map std.sys --sig --all`.

The diagnostic was built once with the pinned Blood compiler. Native and
qemu-user runs used that same binary, the same private input file, the same
`fresh <absolute-input-path>` arguments, the same working directory and
locale, no stdin, and a 10-second process timeout. Native execution returned:

~~~text
cpu=x86_64 atime=9 mtime=11 ctime=13
lstat=ok
~~~

An Ubuntu Jammy qemu-user package was downloaded to private scratch and
extracted only; it was not installed. Running
`qemu-x86_64 -cpu max <stat-diagnostic> fresh <same-input-path>` returned a
malformed stat view and trapped in `std.stat_timespec_at`:

~~~text
cpu=x86_64 atime=274903243760 mtime=274905103229 ctime=13
blood trap: bounds_check in std.stat_timespec_at at std/sys/fs/stat.blood:204: index 274905779328 out of bounds for len 18
blood crash: SIGILL (signal 4)
~~~

The qemu-user process exited from SIGILL before `lstat=ok`. This reproduces a
related failure without a guest kernel, block device, or ext4 guest mount, but
does not distinguish a Blood compiler/runtime issue from QEMU's user-mode stat
translation. The full-system TCG guest also fails, with different malformed
values. A separate `--target x86_64-unknown-linux-gnu` build was observed to
retain the default probe hash and YMM instructions; target selection alone
did not isolate ISA effects. No other CPU model was tried in this isolation
slice.

After downloading the package from the signed index above, set `QEMU_USER_DEB`
to that hash-verified `.deb` path and reproduce the diagnostic with:

~~~bash
set -eu
: "${QEMU_USER_DEB:?set this to the hash-verified qemu-user .deb}"
scratch=$(mktemp -d "${TMPDIR:-/tmp}/bpg-stat-diagnostic.XXXXXX")
trap 'rm -rf "$scratch"' EXIT HUP INT TERM
umask 077
dpkg-deb -x "$QEMU_USER_DEB" "$scratch/qemu-user"
printf 'private stat diagnostic input\n' > "$scratch/input"
cd tests/guest_restart/stat_diag
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" \
  build guest_stat_diag.main --offline -o "$scratch/stat_diag"
"$scratch/stat_diag" fresh "$scratch/input"
"$scratch/qemu-user/usr/bin/qemu-x86_64" -cpu max \
  "$scratch/stat_diag" fresh "$scratch/input"
~~~

## Environment and provenance

The host was Ubuntu 22.04.5, Linux 5.15.0-198-generic, x86-64, Python 3.14.5.
The host kernel image at /boot/vmlinuz-5.15.0-198-generic was mode 0600 and
unreadable to the regular test user. I downloaded and extracted the exact
Ubuntu packages in a mode-0700 /tmp directory. Nothing was installed.

The kernel packages came from the Ubuntu jammy-security main index. Its
InRelease file had SHA-256
9cb0d6e41567b7a4e8331dcb4e1f812c2adb011f0adac800a90e62950bbd13ff and
verified with gpgv as a good signature by Ubuntu Archive Automatic Signing
Key (2018), key F6ECB3762474EDA9D21B7022871920D1991BC93C. The local Packages
index had SHA-256
e7c2e5553217a7c7b718bf9ddb631b1252590c19563224f2f3e3afb2f524bda2.

| Input | Version | SHA-256 |
| --- | --- | --- |
| linux-image-5.15.0-198-generic | 5.15.0-198.208 | f92ba2f6e717891165a1288a0c0350d0791176b19c41c180b272b305c9704cb0 |
| linux-modules-5.15.0-198-generic | 5.15.0-198.208 | c56ec2803fb39d34365e2874cbebd2b9bcaaa1f9adb87f22c77e93277d494bef |
| QEMU `/usr/bin/qemu-system-x86_64` | 6.2.0, Debian 1:6.2+dfsg-2ubuntu6.31 | 55862c768c21fa7d3e72ca1b24797d8ab5b406eb5ef4c9ab9c2280f4e0b8f330 |
| qemu-user `.deb`, Jammy updates/universe | 1:6.2+dfsg-2ubuntu6.32 | 8d9c717bfc6e3151e6e12a8ecfd838d2876fd7bd43a2a74d5382e48508c70972 |
| Extracted `/usr/bin/qemu-x86_64` | QEMU 6.2.0, Debian 1:6.2+dfsg-2ubuntu6.32 | 96a4473cf076549900e99c54a8b32d644b88c0bf8fd9e12c1150f75adc23e7e1 |
| e2fsprogs `/usr/sbin/mkfs.ext4` | 1.46.5-2ubuntu1.2 | a7c9ea9ecd5c143f911ff4d52e5770fb18288e14e902480782ea30b6b2f99689 |
| GNU cpio `/usr/bin/cpio` | 2.13+dfsg-7ubuntu0.2 | bc7bb1dfe7a262acb015bb2da29f29d9899214717da7d5efa3f10daeffe9c0d1 |
| BusyBox `/usr/bin/busybox` | 1:1.30.1-7ubuntu3.1, statically linked | b3c1009e1b5c927e537487c80639cdf404f69e3eb49371d9be5d841672be3ff9 |
| Blood Linux probe, default build | Blood 0.0.26 (#9278c48e, store vintage #33f2e756) | 78f10a07d523805e6ed7660b3a25ed8a3ebceff505f935a6252d438bc0f5b024 |
| Blood CLI `/home/ashutosh/.blood/blood` | 0.0.26 (#9278c48e, store vintage #33f2e756) | f6f1c44da629d35f7fc79dfb3fe16bbc4ed8aaeaba0877659229b579e2413f40 |
| Diagnostic source `stat_diag/guest_stat_diag.blood` | Original Blood, built with 0.0.26 | 2c8eec668eb0f4d26f4f6ddff4d4dd3b1445594b9e14d7ee9240f663a8949256 |
| Blood stat diagnostic, default build | Blood 0.0.26 (#9278c48e, store vintage #33f2e756) | 7c6f83b6f01f515ca0b2322d50f5c7f7199a5685351ae1a8e35191482000110e |
| Probe runtime libc | Ubuntu GLIBC 2.35-0ubuntu3.20 | c7d1c3f3650a75cfca10e5dc4878552620ee1d7599b6d6b3746845a655769ac5 |
| Probe runtime loader | /lib64/ld-linux-x86-64.so.2 | 51ef4809d4bef7f5f3a521c2c5af682cd777554a52c3ddd7b1be3f492eca0ad1 |

The system QEMU, e2fsprogs, cpio, BusyBox and libc were installed Ubuntu 22.04
packages at the versions shown; executable hashes were recorded from the host
paths above. The qemu-user package was downloaded and extracted privately for
the user-mode comparison. The Blood CLI came from the already installed pinned
Blood toolchain. The probe was built from this repository's unmodified `tests/int4`
source. The libc, loader and BusyBox copied into the initramfs came from the
host packages. For the full guest, only the two kernel `.deb` files were
downloaded; all package extraction and guest construction took place under
the private temporary directory. License notices for the external software
were retained with its Ubuntu packages in their
`/usr/share/doc/<package>/copyright` files. No third-party source, generated
code, binary image or package artifact is committed here.

For qemu-user, the private Jammy updates/universe `InRelease` had SHA-256
fd00b8a9c03bf3a6536cdbd8381104df3f8f6d0c79b33ab3b557bdc5766a86ea and a
good signature from Ubuntu Archive Automatic Signing Key (2018), fingerprint
F6ECB3762474EDA9D21B7022871920D1991BC93C. Its local amd64 `Packages` index
had SHA-256 fb2334c64d3f5a8e1e7ce3bc418c0be5b46c982cb72803fefcccb68045716ffe.
The qemu-user package hash above matched the `SHA256` field in that signed
index. The package was fetched with `apt-get download` from
`archive.ubuntu.com jammy-updates/universe` and extracted with `dpkg-deb -x`.
Its runtime dependencies resolved against already installed host libraries;
no system package was installed.

The extracted kernel config had PROC_FS=y, SYSFS=y, DEVTMPFS=y,
VIRTIO_PCI=y, VIRTIO_BLK=m, and EXT4_FS=y. The private initramfs included
the unmodified probe, static BusyBox, its runtime loader and libc, and the
matching virtio_blk.ko from the hashed modules package. QEMU used
`-no-user-config -nodefaults -machine pc,accel=tcg -m 256M -smp 1 -cpu max`,
so it used TCG, 256 MiB RAM, and one vCPU. It also used `-nic none`, no
display or monitor, and one temporary raw virtio block image. The guest
mounted the image itself. The controller supervised only the direct QEMU
child, limited serial output to 2 MiB, imposed a 90-second guest timeout, and
used a five-second cleanup wait before sending SIGKILL to that child.
No KVM, host mount, host device, guest network, elevation, external service,
or host reset was used.

## Guest root and SQL schedule

The initramfs mounted proc, sysfs and devtmpfs, loaded the packaged
`virtio_pci` and `virtio_blk` modules, waited up to 10 seconds for `/dev/vda`,
and mounted the ext4 image with `noatime` at `/mnt/db`. It created
`/mnt/db/runtime` and set that directory to mode `0700`. The seed probe was
invoked as `/probe fresh /mnt/db/runtime`; its stdin was the seed stream below.

The guest harness used the existing
[`tests/process_ledger/check_linux.py`](../process_ledger/check_linux.py)
helpers to construct both streams. The seed used
`query_stream(QUERY_PREFIX + ("COMMIT",))`: CREATE `items`, INSERT `(7,70)`,
BEGIN, UPDATE amount to 80, CREATE `created`, INSERT `(9,90)`, COMMIT, then
Terminate. Each query is a simple-query `Q` frame with a big-endian length and
NUL-terminated SQL; Terminate is an `X` frame. The planned recovery guest used
`/probe reopen /mnt/db/runtime` twice, each with
`query_stream(RECOVERY_QUERIES)` for `SELECT * FROM items` and
`SELECT * FROM created`, then Terminate. Those guest recovery processes were
not reached because the seed probe failed during root validation.

## Reproduction inputs

Build the probe from the unmodified repository entry:

~~~bash
set -eu
scratch=$(mktemp -d "${TMPDIR:-/tmp}/bpg-guest-restart.XXXXXX")
trap 'rm -rf "$scratch"' EXIT HUP INT TERM
cd tests/int4
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" \
  build int4_probe.linux.main -o "$scratch/bpg-linux-probe"
~~~

The exact kernel packages were downloaded with apt-get download from
security.ubuntu.com, after apt-get update verified the signed jammy-security
index, then checked against the package hashes above. The full guest
initramfs was assembled only in private temporary storage for this trial.
The attempted QEMU invocation used these relevant arguments:

~~~text
-no-user-config -nodefaults
-machine pc,accel=tcg -m 256M -smp 1 -cpu max
-kernel <extracted-vmlinuz-5.15.0-198-generic>
-initrd <private-initramfs.cpio.gz>
-append "console=ttyS0,115200n8 rdinit=/init loglevel=0 panic=1 stage=seed"
-drive if=none,id=guestdisk,file=<private-64MiB-ext4-image>,format=raw,cache=writeback
-device virtio-blk-pci,drive=guestdisk
-nic none -display none -serial stdio -monitor none -no-reboot
~~~

The remaining dependency is a reviewed diagnosis of the stat-layout behavior
across native execution, qemu-user and full-system TCG. The user-mode result
shows that the ext4 guest mount is not required to reproduce a related
failure, but it does not identify a responsible component or rule out a guest
setup interaction. After that contract is resolved, rerun the unmodified
probe through the guest SQL schedule and verify the actual COMMIT response
before attempting the guest-to-guest recovery check.

## Checks run

- The unmodified host probe completed COMMIT and two separate recovery
  processes; the existing process ledger reported published.
- The uncached repository command
  `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  completed successfully. It reported 222/222 Blood tests, 44 process-ledger
  unit tests, all configured Linux process and interruption checks, and 31/31
  benchmark contract tests.
- The standalone stat diagnostic built with `--offline`. Its native run
  passed; the extracted qemu-user run produced the malformed stat values and
  `std.stat_timespec_at` trap recorded above.
- PG_BIN was unset, so live PostgreSQL reference checks were not run.
- The guest probe check did not reach a SQL response. No guest recovery or
  durability result is claimed.

The guest trial does not establish process-crash restart recovery, power-loss
durability, cache loss, device ordering, or storage-device behavior.
