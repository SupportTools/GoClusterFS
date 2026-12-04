# Runs in a node VM with an external target and keeps map gcfs-mpath to the storage rule in OPERATIONS.md: I/O fails,
# not queues, within 10 s once every path is gone. It reinstates a failed path whose SCSI device runs again, as
# multipathd would, and after FAIL_AFTER seconds with no path it fails queued and new I/O until a path is back. A relogin
# fault writes the time into /run/gcfs-relogin while it rebuilds the map, and for a minute after that nothing fails.
# Busybox sh. Lines in /var/log/gcfs-path-watch.log start with the Unix time.
FAIL_AFTER=8
LOG=/var/log/gcfs-path-watch.log
since=0
failing=0
note() { echo "$(date +%s) $(date +%T) $*" >> "$LOG"; }
while :; do
    sleep 1
    status=$(dmsetup status gcfs-mpath 2>/dev/null) || continue
    active=0
    for path in $(echo "$status" | grep -oE '[0-9]+:[0-9]+ [AF]' | tr ' ' '='); do
        dev=${path%=*}
        if [ "${path#*=}" = A ]; then
            active=$((active + 1))
        elif [ "$(cat "/sys/dev/block/$dev/device/state" 2>/dev/null)" = running ] &&
            dmsetup message gcfs-mpath 0 reinstate_path "$dev" 2>/dev/null; then
            note "reinstated path $dev"
            active=$((active + 1))
        fi
    done
    now=$(date +%s)
    if [ "$active" -gt 0 ]; then
        if [ "$failing" = 1 ] && dmsetup message gcfs-mpath 0 queue_if_no_path 2>/dev/null; then
            note "a path is back; queueing I/O again"
        fi
        since=0
        failing=0
        continue
    fi
    relogin=$(cat /run/gcfs-relogin 2>/dev/null)
    if [ -n "$relogin" ] && [ $((now - relogin)) -lt 60 ]; then
        since=0
        continue
    fi
    if [ "$since" = 0 ]; then
        since=$now
        note "every path failed"
    fi
    if [ "$failing" = 0 ] && [ $((now - since)) -ge "$FAIL_AFTER" ] && dmsetup message gcfs-mpath 0 fail_if_no_path; then
        failing=1
        note "every path failed for $((now - since))s; failing I/O"
    fi
done
