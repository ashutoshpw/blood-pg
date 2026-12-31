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

confirm_stopped_probe() {
    probe_pid=$1
    probe_label=$2
    attempt=0
    state=
    while [ "$attempt" -lt 30 ]; do
        [ -r "/proc/$probe_pid/status" ] || fail "$probe_label-probe-exited-before-stop"
        state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail "$probe_label-probe-state"
        [ "$state" = T ] && break
        /bin/busybox sleep 1 || fail "$probe_label-probe-wait"
        attempt=$((attempt + 1))
    done
    [ "$state" = T ] || fail "$probe_label-probe-did-not-stop"
    /bin/busybox kill -0 "$probe_pid" || fail "$probe_label-probe-not-live"

    state=$(/bin/busybox awk '/^State:/ { print $2; exit }' "/proc/$probe_pid/status") || fail "$probe_label-probe-final-state"
    [ "$state" = T ] || fail "$probe_label-probe-resumed"
}

verify_stop_marker() {
    marker_label=$1
    expected_stop=$2
    marker_file=$3
    expected_file=/tmp/expected-stop-marker
    /bin/busybox printf '%s\n' "$expected_stop" > "$expected_file" || fail "$marker_label-expected-stop-marker-write"
    expected_bytes=$(/bin/busybox wc -c < "$expected_file" | /bin/busybox tr -d '[:space:]') || fail "$marker_label-expected-stop-marker-size"
    stderr_bytes=$(/bin/busybox wc -c < "$marker_file" | /bin/busybox tr -d '[:space:]') || fail "$marker_label-stop-marker-size"
    [ "$stderr_bytes" = "$expected_bytes" ] || fail "$marker_label-stop-marker-size"
    /bin/busybox cmp -s "$marker_file" "$expected_file" || fail "$marker_label-stop-marker-mismatch"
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
    confirm_stopped_probe "$probe_pid" interrupt
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail interrupt-stdout-size
    [ "$stdout_bytes" = 0 ] || fail interrupt-probe-emitted-sql
    verify_stop_marker interrupt 'STOP after_repair_write' /tmp/probe-stderr
    printf 'BPG:INTERRUPT-STOPPED:after_repair_write:pid=%s:state=%s:stdout=%s:stderr=%s\n' \
        "$probe_pid" "$state" "$stdout_bytes" "$stderr_bytes"
}

run_commit_interrupt() {
    event=$1
    case "$event" in
        before_marker_write|after_marker_write|after_marker_sync) ;;
        *) fail invalid-commit-event ;;
    esac
    printf 'BPG:COMMIT-INTERRUPT-BEGIN:%s\n' "$event"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail commit-serial-input
    : > /tmp/probe-output || fail commit-output-file
    : > /tmp/probe-stderr || fail commit-stderr-file
    /probe fresh /mnt/db/runtime "$event" \
        < /tmp/probe-input > /tmp/probe-output 2> /tmp/probe-stderr &
    probe_pid=$!
    confirm_stopped_probe "$probe_pid" commit
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail commit-stdout-size
    [ "$stdout_bytes" -le 393216 ] || fail commit-output-exceeds-six-response-bound
    expected_stop="STOP $event"
    verify_stop_marker commit "$expected_stop" /tmp/probe-stderr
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

emit_data_hex() {
    tag=$1
    emit_file_hex data "$tag" /mnt/db/runtime/database/data
}

emit_file_hex() {
    name=$1
    tag=$2
    file=$3
    printf 'BPG:FILE-HEX-BEGIN:%s:%s\n' "$name" "$tag"
    /bin/busybox xxd -p "$file" || fail "file-hex-$name-$tag"
    printf 'BPG:FILE-HEX-END:%s:%s\n' "$name" "$tag"
}

run_partial_repair_interrupt() {
    name=$1
    printf 'BPG:PARTIAL-REPAIR-BEGIN:%s\n' "$name"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail partial-repair-serial-input
    : > /tmp/probe-output || fail partial-repair-output-file
    : > /tmp/probe-stderr || fail partial-repair-stderr-file
    /probe reopen /mnt/db/runtime partial_repair_write \
        < /tmp/probe-input > /tmp/probe-output 2> /tmp/probe-stderr &
    probe_pid=$!
    confirm_stopped_probe "$probe_pid" partial-repair
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail partial-repair-stdout-size
    [ "$stdout_bytes" = 0 ] || fail partial-repair-probe-emitted-sql
    verify_stop_marker partial-repair 'STOP partial_repair_write' /tmp/probe-stderr
    printf 'BPG:PARTIAL-REPAIR-STOPPED:partial_repair_write:pid=%s:state=%s:stdout=%s:stderr=%s\n' \
        "$probe_pid" "$state" "$stdout_bytes" "$stderr_bytes"
}

run_partial_publication_interrupt() {
    event=$1
    sync_after_stop=$2
    case "$event" in
        partial_wal_write|partial_body_write) ;;
        *) fail invalid-partial-publication-event ;;
    esac
    printf 'BPG:PARTIAL-PUBLICATION-BEGIN:%s\n' "$event"
    /bin/busybox dd if=/dev/console of=/tmp/probe-input bs=1 count="$input_bytes" 2>/dev/null || fail partial-publication-serial-input
    input_hash=$(/bin/busybox sha256sum /tmp/probe-input) || fail partial-publication-input-hash
    input_hash=${input_hash%% *}
    printf 'BPG:PARTIAL-PUBLICATION-INPUT:%s:%s\n' "$input_bytes" "$input_hash"
    : > /tmp/probe-output || fail partial-publication-output-file
    : > /tmp/probe-stderr || fail partial-publication-stderr-file
    /probe fresh /mnt/db/runtime "$event" \
        < /tmp/probe-input > /tmp/probe-output 2> /tmp/probe-stderr &
    probe_pid=$!
    confirm_stopped_probe "$probe_pid" partial-publication
    verify_stop_marker partial-publication "STOP $event" /tmp/probe-stderr
    if [ "$sync_after_stop" = yes ]; then
        /bin/busybox sync || fail partial-publication-post-stop-sync
    elif [ "$sync_after_stop" != no ]; then
        fail invalid-partial-publication-sync-mode
    fi
    stdout_bytes=$(/bin/busybox wc -c < /tmp/probe-output | /bin/busybox tr -d '[:space:]') || fail partial-publication-stdout-size
    [ "$stdout_bytes" -le 393216 ] || fail partial-publication-output-exceeds-six-response-bound
    /bin/busybox cat /tmp/probe-output || fail partial-publication-prefix-copy
    printf 'BPG:PARTIAL-PUBLICATION-STOPPED:%s:pid=%s:state=%s:stdout=%s:stderr=%s\n' \
        "$event" "$probe_pid" "$state" "$stdout_bytes" "$stderr_bytes"
    if [ "$sync_after_stop" = yes ]; then
        printf 'BPG:PARTIAL-PUBLICATION-SYNC-COMPLETE:%s\n' "$event"
    fi
    printf 'BPG:PARTIAL-PUBLICATION-MARKER-BEGIN:%s\n' "$event"
    /bin/busybox cat /tmp/probe-stderr || fail partial-publication-marker-copy
    printf 'BPG:PARTIAL-PUBLICATION-MARKER-END:%s\n' "$event"
    emit_file_hex control stopped /mnt/db/runtime/database/control
    emit_file_hex wal stopped /mnt/db/runtime/database/wal
    emit_data_hex stopped
    printf 'BPG:PHASE-COMPLETE:seed\n'
}

case "$stage:$schedule" in
    seed:synced-dirty-repair|seed:recovery-write-interrupt|seed:recovery-partial-write)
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
    seed:partial-publication-interrupt|seed:partial-publication-sync-control)
        [ ! -e /mnt/db/runtime ] || fail seed-root-exists
        /bin/busybox mkdir -m 0700 /mnt/db/runtime || fail make-root
        if [ "$schedule" = partial-publication-sync-control ]; then
            run_partial_publication_interrupt "$event" yes
        else
            run_partial_publication_interrupt "$event" no
        fi
        ;;
    verify:synced-dirty-repair|verify:recovery-write-interrupt|verify:commit-interrupt)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        run_probe reopen1 reopen
        measure_data after1
        run_probe reopen2 reopen
        measure_data after2
        printf 'BPG:PHASE-COMPLETE:verify\n'
        ;;
    verify:recovery-partial-write)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data restart_input
        emit_data_hex restart_input
        run_probe reopen1 reopen
        measure_data after1
        emit_data_hex after1
        run_probe reopen2 reopen
        measure_data after2
        emit_data_hex after2
        printf 'BPG:PHASE-COMPLETE:verify\n'
        ;;
    verify:partial-publication-interrupt|verify:partial-publication-sync-control)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data restart_input
        emit_file_hex control restart_input /mnt/db/runtime/database/control
        emit_file_hex wal restart_input /mnt/db/runtime/database/wal
        emit_data_hex restart_input
        run_probe reopen1 reopen
        measure_data after1
        emit_data_hex after1
        run_probe reopen2 reopen
        measure_data after2
        emit_data_hex after2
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
    interrupt:recovery-write-interrupt)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        run_repair_interrupt reopen1
        measure_data intermediate
        printf 'BPG:PHASE-COMPLETE:interrupt\n'
        ;;
    interrupt:recovery-partial-write)
        [ -d /mnt/db/runtime/database ] || fail missing-recovery-root
        measure_data before
        emit_data_hex before
        run_partial_repair_interrupt reopen1
        measure_data intermediate
        emit_data_hex intermediate
        printf 'BPG:PHASE-COMPLETE:interrupt\n'
        ;;
    *)
        fail "unknown-stage-or-schedule-$stage-$schedule"
        ;;
esac

while :; do /bin/busybox sleep 3600; done
