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
event=
for word in $(/bin/busybox cat /proc/cmdline); do
    case "$word" in
        guest_stage=*) stage=${word#guest_stage=} ;;
        guest_schedule=*) schedule=${word#guest_schedule=} ;;
        guest_input_bytes=*) input_bytes=${word#guest_input_bytes=} ;;
        guest_event=*) event=${word#guest_event=} ;;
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

run_repair_interrupt() {
    name=$1
    printf 'BPG:INTERRUPT-BEGIN:%s\n' "$name"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail "serial-input-$name"
    : > /tmp/probe-output || fail interrupt-output-file
    : > /tmp/probe-stderr || fail interrupt-stderr-file
    /probe reopen /mnt/db/runtime after_repair_write \
        < /tmp/probe-input > /tmp/probe-output 2> /tmp/probe-stderr &
    probe_pid=$!
    attempt=0
    state=
    while [ "$attempt" -lt 30 ]; do
        [ -r "/proc/$probe_pid/status" ] || fail interrupt-probe-exited-before-stop
        state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail interrupt-probe-state
        [ "$state" = T ] && break
        /bin/busybox sleep 1 || fail interrupt-probe-wait
        attempt=$((attempt + 1))
    done
    [ "$state" = T ] || fail interrupt-probe-did-not-stop
    /bin/busybox kill -0 "$probe_pid" || fail interrupt-probe-not-live

    state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail interrupt-probe-final-state
    [ "$state" = T ] || fail interrupt-probe-resumed
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail interrupt-stdout-size
    [ "$stdout_bytes" = 0 ] || fail interrupt-probe-emitted-sql
    stderr_bytes=$(/bin/busybox wc -c < /tmp/probe-stderr | /bin/busybox tr -d '[:space:]') || fail interrupt-stderr-size
    [ "$stderr_bytes" = 24 ] || fail interrupt-stop-marker-size
    stop_text=$(/bin/busybox cat /tmp/probe-stderr) || fail interrupt-stop-marker-read
    [ "$stop_text" = 'STOP after_repair_write' ] || fail interrupt-stop-marker-mismatch
    printf 'BPG:INTERRUPT-STOPPED:after_repair_write:pid=%s:state=%s:stdout=%s:stderr=%s\n' \
        "$probe_pid" "$state" "$stdout_bytes" "$stderr_bytes"
}

run_commit_interrupt() {
    event=$1
    case "$event" in
        before_marker_write|after_marker_sync) ;;
        *) fail invalid-commit-event ;;
    esac
    printf 'BPG:COMMIT-INTERRUPT-BEGIN:%s\n' "$event"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail commit-serial-input
    : > /tmp/probe-output || fail commit-output-file
    : > /tmp/probe-stderr || fail commit-stderr-file
    /probe fresh /mnt/db/runtime "$event" \
        < /tmp/probe-input > /tmp/probe-output 2> /tmp/probe-stderr &
    probe_pid=$!
    attempt=0
    state=
    while [ "$attempt" -lt 30 ]; do
        [ -r "/proc/$probe_pid/status" ] || fail commit-probe-exited-before-stop
        state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail commit-probe-state
        [ "$state" = T ] && break
        /bin/busybox sleep 1 || fail commit-probe-wait
        attempt=$((attempt + 1))
    done
    [ "$state" = T ] || fail commit-probe-did-not-stop
    /bin/busybox kill -0 "$probe_pid" || fail commit-probe-not-live

    state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail commit-probe-final-state
    [ "$state" = T ] || fail commit-probe-resumed
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail commit-stdout-size
    [ "$stdout_bytes" -le 393216 ] || fail commit-output-exceeds-six-response-bound
    stderr_bytes=$(/bin/busybox wc -c < /tmp/probe-stderr | /bin/busybox tr -d '[:space:]') || fail commit-stderr-size
    expected_stop="STOP $event"
    stop_text=$(/bin/busybox cat /tmp/probe-stderr) || fail commit-stop-marker-read
    [ "$stop_text" = "$expected_stop" ] || fail commit-stop-marker-mismatch
    /bin/busybox cat /tmp/probe-output || fail commit-prefix-copy
    printf 'BPG:COMMIT-STOPPED:%s:pid=%s:state=%s:stdout=%s:stderr=%s\n' \
        "$event" "$probe_pid" "$state" "$stdout_bytes" "$stderr_bytes"
}

measure_data() {
    tag=$1
    data_hash=$(/bin/busybox sha256sum /mnt/db/runtime/database/data)
    data_hash=${data_hash%% *}
    data_size=$(/bin/busybox wc -c < /mnt/db/runtime/database/data)
    printf 'BPG:DATA:%s:%s:%s\n' "$tag" "$data_hash" "$data_size"
}

case "$stage:$schedule" in
    seed:synced-dirty-repair|seed:recovery-write-interrupt)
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
    seed:commit-interrupt)
        [ ! -e /mnt/db/runtime ] || fail seed-root-exists
        /bin/busybox mkdir -m 0700 /mnt/db/runtime || fail make-root
        run_commit_interrupt "$event"
        ;;
    verify:synced-dirty-repair|verify:recovery-write-interrupt)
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
    verify:commit-interrupt)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        run_probe reopen1 reopen
        measure_data after1
        run_probe reopen2 reopen
        measure_data after2
        printf 'BPG:PHASE-COMPLETE:verify\n'
        ;;
    interrupt:recovery-write-interrupt)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        run_repair_interrupt reopen1
        measure_data intermediate
        printf 'BPG:PHASE-COMPLETE:interrupt\n'
        ;;
    *)
        fail "unknown-stage-or-schedule-$stage-$schedule"
        ;;
esac

while :; do /bin/busybox sleep 3600; done
