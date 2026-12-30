# QEMU guest restart feasibility

Status: blocked at BloodPG 826707ba8ccf820d1d288d5f8fca7120a2c01d21.

QEMU 6.2 TCG booted the disposable Ubuntu guest and mounted a private 64 MiB
ext4 image. The unmodified int4_probe.linux.main executable then failed while
validating its database root, before it returned any SQL response. Therefore
there is no acknowledged COMMIT to test across guests. No controller or
prototype test code is retained in this directory.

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

A scratch diagnostic built with the pinned Blood compiler reported
cpu=x86_64 and stat layout values atime=8388608, mtime=19018633889,
ctime=13 inside the TCG guest. The corresponding host process reported
atime=9, mtime=11, ctime=13. The pinned std source says the x86-64 Linux
layout uses word offsets 9, 11, and 13, and std.sys.stat_layout calls
std.sys.linux_stat_layout(std.os.host_cpu()). This points to a Blood runtime
or compiler execution contract that needs investigation before this probe can
serve as a guest restart test.

## Environment and provenance

The host was Ubuntu 22.04.5, Linux 5.15.0-198-generic, x86-64, Python 3.14.5.
The host kernel image at /boot/vmlinuz-5.15.0-198-generic was mode 0600 and
unreadable to the regular test user. I downloaded and extracted the exact
Ubuntu packages in a mode-0700 /tmp directory. Nothing was installed.

APT used only the Ubuntu jammy-security main index. Its InRelease file had
SHA-256 9cb0d6e41567b7a4e8331dcb4e1f812c2adb011f0adac800a90e62950bbd13ff
and verified with gpgv as a good signature by Ubuntu Archive Automatic
Signing Key (2018), key F6ECB3762474EDA9D21B7022871920D1991BC93C. The local
Packages index had SHA-256
e7c2e5553217a7c7b718bf9ddb631b1252590c19563224f2f3e3afb2f524bda2.

| Input | Version | SHA-256 |
| --- | --- | --- |
| linux-image-5.15.0-198-generic | 5.15.0-198.208 | f92ba2f6e717891165a1288a0c0350d0791176b19c41c180b272b305c9704cb0 |
| linux-modules-5.15.0-198-generic | 5.15.0-198.208 | c56ec2803fb39d34365e2874cbebd2b9bcaaa1f9adb87f22c77e93277d494bef |
| QEMU `/usr/bin/qemu-system-x86_64` | 6.2.0, Debian 1:6.2+dfsg-2ubuntu6.31 | 55862c768c21fa7d3e72ca1b24797d8ab5b406eb5ef4c9ab9c2280f4e0b8f330 |
| e2fsprogs `/usr/sbin/mkfs.ext4` | 1.46.5-2ubuntu1.2 | a7c9ea9ecd5c143f911ff4d52e5770fb18288e14e902480782ea30b6b2f99689 |
| GNU cpio `/usr/bin/cpio` | 2.13+dfsg-7ubuntu0.2 | bc7bb1dfe7a262acb015bb2da29f29d9899214717da7d5efa3f10daeffe9c0d1 |
| BusyBox `/usr/bin/busybox` | 1:1.30.1-7ubuntu3.1, statically linked | b3c1009e1b5c927e537487c80639cdf404f69e3eb49371d9be5d841672be3ff9 |
| Blood Linux probe, default build | Blood 0.0.26 (#9278c48e, store vintage #33f2e756) | 78f10a07d523805e6ed7660b3a25ed8a3ebceff505f935a6252d438bc0f5b024 |
| Blood CLI `/home/ashutosh/.blood/blood` | 0.0.26 (#9278c48e, store vintage #33f2e756) | f6f1c44da629d35f7fc79dfb3fe16bbc4ed8aaeaba0877659229b579e2413f40 |
| Probe runtime libc | Ubuntu GLIBC 2.35-0ubuntu3.20 | c7d1c3f3650a75cfca10e5dc4878552620ee1d7599b6d6b3746845a655769ac5 |
| Probe runtime loader | /lib64/ld-linux-x86-64.so.2 | 51ef4809d4bef7f5f3a521c2c5af682cd777554a52c3ddd7b1be3f492eca0ad1 |

QEMU, e2fsprogs, cpio, BusyBox and libc were the installed Ubuntu 22.04
packages at the versions shown; executable hashes were recorded from the host
paths above. The Blood CLI came from the already installed pinned Blood
toolchain. The probe was built from this repository's unmodified `tests/int4`
source. The libc, loader and BusyBox copied into the initramfs came from the
host packages. Only the two kernel `.deb` files were downloaded for this
trial; all package extraction and guest construction took place under the
private temporary directory. License notices for the external software were
retained with its Ubuntu packages in their `/usr/share/doc/<package>/copyright`
files. No third-party source, generated code, binary image or package artifact
is committed here.

The extracted kernel config had PROC_FS=y, SYSFS=y, DEVTMPFS=y,
VIRTIO_PCI=y, VIRTIO_BLK=m, and EXT4_FS=y. The private initramfs included
the unmodified probe, static BusyBox, its runtime loader and libc, and the
matching virtio_blk.ko from the hashed modules package. QEMU used
pc,accel=tcg, -cpu max, a single 256 MiB vCPU, -nic none, -nodefaults, no
monitor, and one temporary raw virtio block image. The guest mounted the
image itself. No KVM, host mount, host device, network, elevation, external
service, or host reset was used.

## Reproduction inputs

Build the probe from the unmodified repository entry:

~~~bash
cd tests/int4
BLOOD_NO_VERDICT_CACHE=1 "$HOME/.blood/blood" \
  build int4_probe.linux.main -o /tmp/bpg-linux-probe
~~~

The exact kernel packages were downloaded with apt-get download from
security.ubuntu.com, after apt-get update verified the signed jammy-security
index, then checked against the package hashes above. The full guest
initramfs was assembled only in private temporary storage for this trial.
The attempted QEMU invocation used these relevant arguments:

~~~text
-machine pc,accel=tcg -m 256M -smp 1 -cpu max
-kernel <extracted-vmlinuz-5.15.0-198-generic>
-initrd <private-initramfs.cpio.gz>
-append "console=ttyS0,115200n8 rdinit=/init loglevel=0 panic=1 stage=seed"
-drive if=none,id=guestdisk,file=<private-64MiB-ext4-image>,format=raw,cache=writeback
-device virtio-blk-pci,drive=guestdisk
-nic none -display none -serial stdio -monitor none -no-reboot
~~~

The remaining dependency is a reviewed fix or diagnosis for the Blood
std.stat_layout/stat_timespec_at behavior under this TCG guest. After that
contract is resolved, rerun the unmodified probe through the guest SQL
schedule and verify the actual COMMIT response before attempting the
guest-to-guest recovery check.

## Checks run

- The unmodified host probe completed COMMIT and two separate recovery
  processes; the existing process ledger reported published.
- The uncached repository command
  `BLOOD=/home/ashutosh/.blood/blood BLOOD_NO_VERDICT_CACHE=1 scripts/check`
  completed successfully. It reported 222/222 Blood tests, 44 process-ledger
  unit tests, all configured Linux process and interruption checks, and 31/31
  benchmark contract tests.
- PG_BIN was unset, so live PostgreSQL reference checks were not run.
- The guest probe check did not reach a SQL response. No guest recovery or
  durability result is claimed.

This evidence does not establish process-crash recovery, power-loss
durability, cache loss, device ordering, or storage-device behavior.
