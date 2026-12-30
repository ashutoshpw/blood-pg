#!/bin/busybox sh
set -eu

fail() {
    printf 'BPG:FAIL:%s\n' "$1"
    while :; do /bin/busybox sleep 3600; done
}

/bin/busybox mount -t proc proc /proc || fail mount-proc
/bin/busybox mount -t sysfs sysfs /sys || fail mount-sysfs
/bin/busybox mount -t devtmpfs devtmpfs /dev || fail mount-devtmpfs
/bin/busybox stty -F /dev/ttyS0 raw -echo || fail serial-raw
/bin/busybox insmod /lib/modules/5.15.0-198-generic/kernel/drivers/block/virtio_blk.ko || fail insmod-virtio-blk

i=0
while [ ! -b /dev/vda ] && [ "$i" -lt 10 ]; do
    /bin/busybox sleep 1
    i=$((i + 1))
done
[ -b /dev/vda ] || fail missing-vda
/bin/busybox mount -t ext4 -o noatime /dev/vda /mnt/db || fail mount-ext4

stage=
schedule=
input_bytes=
for word in $(/bin/busybox cat /proc/cmdline); do
    case "$word" in
        guest_stage=*) stage=${word#guest_stage=} ;;
        guest_schedule=*) schedule=${word#guest_schedule=} ;;
        guest_input_bytes=*) input_bytes=${word#guest_input_bytes=} ;;
    esac
done
case "$input_bytes" in ''|*[!0-9]*) fail invalid-input-length ;; esac
[ "$input_bytes" -gt 0 ] && [ "$input_bytes" -le 8192 ] || fail invalid-input-length

run_probe() {
    name=$1
    mode=$2
    keep_input=${3:-no}
    printf 'BPG:SQL-BEGIN:%s\n' "$name"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail "serial-input-$name"
    if /probe "$mode" /mnt/db/runtime < /tmp/probe-input; then
        status=0
    else
        status=$?
    fi
    if [ "$keep_input" = no ]; then
        /bin/busybox rm -f /tmp/probe-input || fail remove-probe-input
    elif [ "$keep_input" != yes ]; then
        fail "invalid-input-retention-$name"
    fi
    printf 'BPG:SQL-END:%s:%s\n' "$name" "$status"
    [ "$status" -eq 0 ] || fail "probe-$name-exit-$status"
}

measure_data() {
    tag=$1
    data_hash=$(/bin/busybox sha256sum /mnt/db/runtime/database/data)
    data_hash=${data_hash%% *}
    data_size=$(/bin/busybox wc -c < /mnt/db/runtime/database/data)
    printf 'BPG:DATA:%s:%s:%s\n' "$tag" "$data_hash" "$data_size"
}

case "$stage:$schedule" in
    seed:synced-dirty-repair)
        [ ! -e /mnt/db/runtime ] || fail seed-root-exists
        /bin/busybox mkdir -m 0700 /mnt/db/runtime || fail make-root
        run_probe seed fresh
        /bin/busybox dd if=/dev/zero of=/mnt/db/runtime/database/data bs=65536 count=1 conv=notrunc || fail dirty-data
        /bin/busybox sync || fail sync-dirty-data
        measure_data dirty
        printf 'BPG:PHASE-COMPLETE:seed\n'
        ;;
    seed:commit-stop)
        [ ! -e /mnt/db/runtime ] || fail seed-root-exists
        /bin/busybox mkdir -m 0700 /mnt/db/runtime || fail make-root
        run_probe seed fresh yes
        ;;
    verify:synced-dirty-repair)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        run_probe reopen1 reopen
        measure_data after1
        run_probe reopen2 reopen
        measure_data after2
        printf 'BPG:PHASE-COMPLETE:verify\n'
        ;;
    verify:commit-stop)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        run_probe reopen1 reopen
        measure_data after1
        run_probe reopen2 reopen
        measure_data after2
        printf 'BPG:PHASE-COMPLETE:verify\n'
        ;;
    *)
        fail "unknown-stage-or-schedule-$stage-$schedule"
        ;;
esac

while :; do /bin/busybox sleep 3600; done
