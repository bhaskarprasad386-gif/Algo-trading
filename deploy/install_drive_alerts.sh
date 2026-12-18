#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
test "$(id -u)" = 0
py=/opt/Algo-Trading/.venv/bin/python
base=/usr/local/lib/algo-drive-alerts-v1
unit=/etc/systemd/system/algo-drive-alerts
install -d -m 0700 /var/lib/algo-drive-alerts "$base"
"$py" -I -B drive_alerts.py --init
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cat > "$tmp/service" <<EOF
[Unit]
Description=Telegram notifications for backup and retirement
After=network-online.target

[Service]
Type=oneshot
ExecStart=$py -I -B $base/drive_alerts.py
TimeoutStartSec=65s
Nice=19
IOSchedulingClass=idle
CPUQuota=15%
MemoryMax=128M
UMask=0077
ProtectSystem=strict
ReadWritePaths=/var/lib/algo-drive-alerts
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
NoNewPrivileges=yes
EOF
cat > "$tmp/timer" <<EOF
[Unit]
Description=Process queued Drive notifications
[Timer]
OnActiveSec=5s
OnUnitInactiveSec=60s
AccuracySec=5s
[Install]
WantedBy=timers.target
EOF
put() {
    if [[ -e "$2" || -L "$2" ]]; then
        [[ ! -L "$2" ]] && cmp "$1" "$2" || return 1
    else
        install -m 0644 "$1" "$2"
    fi
}
put drive_alerts.py "$base/drive_alerts.py"
put "$tmp/service" "$unit.service"
put "$tmp/timer" "$unit.timer"
systemctl daemon-reload
systemctl enable --now algo-drive-alerts.timer
systemctl is-active algo-drive-alerts.timer
