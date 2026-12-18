#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
test "$(id -u)" = 0
test -s /var/lib/algo-drive-snapshot/evidence.sqlite3
systemctl is-active --quiet algo-drive-snapshot.timer
for unit in algo-history-retention.timer algo-drive-retire.timer; do
    [[ $(systemctl show "$unit" -p ActiveState --value) == inactive ]]
    [[ $(systemctl show "$unit" -p UnitFileState --value) == disabled ]]
done
base=/usr/local/lib/algo-drive-retry-v1
unit=/etc/systemd/system/algo-drive-retry
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cat > "$tmp/service" <<EOF
[Unit]
Description=Read-only previous day Drive backup recovery
After=network-online.target
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -I -B $base/daily_retry.py
TimeoutStartSec=55min
TimeoutStopSec=15s
Nice=15
IOSchedulingClass=idle
CPUQuota=35%
MemoryMax=384M
TasksMax=48
UMask=0077
ProtectSystem=strict
ReadWritePaths=/var/lib/algo-drive-snapshot /var/lib/algo-drive-archive
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
NoNewPrivileges=yes
EOF
cat > "$tmp/timer" <<EOF
[Unit]
Description=Recover yesterday's Drive backup before market hours
[Timer]
OnCalendar=*-*-* 05:00:00 Asia/Kolkata
OnCalendar=*-*-* 06:00:00 Asia/Kolkata
AccuracySec=10s
Persistent=false
[Install]
WantedBy=timers.target
EOF
install -d -m 0755 "$base"
put() {
    if [[ -e "$2" || -L "$2" ]]; then
        [[ ! -L "$2" ]] && cmp "$1" "$2" || return 1
    else
        install -m 0644 "$1" "$2"
    fi
}
put daily_retry.py "$base/daily_retry.py"
put drive_snapshot.py "$base/drive_snapshot.py"
put "$tmp/service" "$unit.service"
put "$tmp/timer" "$unit.timer"
systemctl daemon-reload
systemctl enable --now algo-drive-retry.timer
systemctl list-timers --all 'algo-drive*' --no-pager
