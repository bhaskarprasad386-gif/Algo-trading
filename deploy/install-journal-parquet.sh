#!/usr/bin/env bash
# First installation only. Run as root with all backup service names.
set -euo pipefail
umask 077
pin=e21dd81027c7f1ee19300ff524854938acbec388
repo=/opt/Algo-Trading
release=/opt/algo-journal-$pin
state=/var/lib/algo-journal-parquet
envfile=/etc/algo-journal-parquet.env
units=/etc/systemd/system
name=algo-journal-parquet
fail() { echo "$*" >&2; exit 1; }
apply=false
if [[ ${1:-} == --apply ]]; then apply=true; shift; fi
(( EUID == 0 && $# > 0 )) || fail "Run as root with [--apply] BACKUP.service ..."
for tool in git tar python3 rclone gzip zstd systemctl systemd-analyze flock; do
    command -v "$tool" >/dev/null || fail "Missing $tool"
done
python3 -c 'import sys, venv, ensurepip; sys.exit(sys.version_info < (3,11))'
git -C "$repo" merge-base --is-ancestor "$pin" refs/remotes/origin/main ||
    fail "Fetch origin main first"
[[ ! -L $state && ! -L $state/rclone.conf ]] || fail "Unsafe state path"
if [[ -e $state ]]; then
    [[ $(stat -c %u:%a "$state") == 0:700 ]] || fail "Require private root state directory"
fi
config=$state/rclone.conf
fallback=/var/lib/algo-drive-archive/rclone.conf
if [[ ! -e $config ]]; then config=$fallback; fi
if [[ $config == "$fallback" ]] && archive_uid=$(id -u algo-archive 2>/dev/null); then
    [[ -f $config && ! -L $config && ( $(stat -c %u:%a "$config") == 0:600 || $(stat -c %u:%a "$config") == "$archive_uid:600" ) ]] ||
        fail "Require root or algo-archive mode 0600 rclone.conf at $config"
else
    [[ -f $config && ! -L $config && $(stat -c %u:%a "$config") == 0:600 ]] ||
        fail "Require root-owned mode 0600 rclone.conf at $state or /var/lib/algo-drive-archive"
fi
grep -Fxq '[gdrive]' "$config" || fail "Missing gdrive remote"
for path in "$envfile" "$units/$name.service" "$units/$name.timer" "$release"; do
    [[ ! -e $path && ! -L $path ]] || fail "Existing installation or conflict at $path"
done
for kind in service timer; do
    [[ $(systemctl show -p LoadState --value "$name.$kind") == not-found ]] ||
        fail "Existing $name.$kind"
done
for path in /opt /var/lib; do
    free=$(df -B1 --output=avail "$path" | tail -1)
    (( free >= 6 * 1024**3 )) || fail "Insufficient install space on $path"
done
args=
for unit in "$@"; do
    [[ $unit =~ ^[a-zA-Z0-9][a-zA-Z0-9_.@-]{0,127}\.service$ ]] || fail "Invalid service"
    [[ $(systemctl show -p LoadState --value "$unit") == loaded ]] || fail "Unknown $unit"
    args+=" --backup-unit $unit"
done
echo "Install prerequisites checked. Runtime space and Drive readback still required."
$apply || exit 0
exec 9>/run/algo-journal-install.lock
flock -n 9 || fail "Another installer is active"
mkdir -m 700 "$release"
created=()
enabled=false
rollback() {
    if [[ -n ${tmpconfig:-} ]]; then rm -f "$tmpconfig"; fi
    if $enabled; then
        systemctl disable --now "$name.timer" || return 1
        if systemctl is-active --quiet "$name.service"; then
            echo "Service active. Preserving installation for inspection" >&2
            return 1
        fi
    fi
    for file in "${created[@]}"; do rm -f -- "$file"; done
    if (( ${#created[@]} )); then systemctl daemon-reload || true; fi
    rm -rf -- "$release"
}
trap rollback EXIT
git -C "$repo" archive "$pin" backend/app/backtesting backend/app/historical_data backend/app/notifications \
    backend/requirements-parquet.txt deploy/systemd/"$name".{service,timer} |
    tar -x -C "$release"
cd "$release/backend"
python3 -m venv ../venv
py=$release/venv/bin/python
"$py" -m pip install --no-cache-dir --only-binary=:all: -r requirements-parquet.txt
"$py" -m app.backtesting.journal_daily --help >/dev/null
"$py" -m app.historical_data.operations certify --help >/dev/null
"$py" - "$@" <<'PY'
import sys
import pyarrow.parquet
from app.historical_data import benchmark, recovery, certification, data_gateway
from app.backtesting.systemd_backup_guard import SystemdBackupIdleGuard
result = SystemdBackupIdleGuard(tuple(sys.argv[1:])).inspect()
if not result.safe:
    sys.exit(result.reason)
PY
source_dir=$release/deploy/systemd
sed -i "s|^WorkingDirectory=.*|WorkingDirectory=$release/backend|" "$source_dir/$name.service"
systemd-analyze verify "$source_dir/$name.service" "$source_dir/$name.timer"
install -d -m 0700 "$state"
if [[ $config != "$state/rclone.conf" ]]; then
    tmpconfig=$(mktemp "$state/.rclone.XXXXXXXX")
    cat "$config" > "$tmpconfig"
    chmod 0600 "$tmpconfig"
    ln "$tmpconfig" "$state/rclone.conf"
    rm -f "$tmpconfig"
    unset tmpconfig
fi
RCLONE_CONFIG="$state/rclone.conf" rclone lsf gdrive:AlgoTrading-Historical/physical-snapshots-v2/ \
    --dirs-only --retries 1 | grep 'shared_index_observations_' >/dev/null
create_file() {
    ( set -C; : > "$1" )
    created+=("$1")
    install -m "$2" "$3" "$1"
}
printf 'PATH=%s/venv/bin:/usr/local/bin:/usr/bin:/bin\nBACKUP_UNIT_ARGS="%s"\n' \
    "$release" "${args# }" > "$release/settings"
create_file "$envfile" 0600 "$release/settings"
for kind in service timer; do
    create_file "$units/$name.$kind" 0644 "$source_dir/$name.$kind"
done
systemctl daemon-reload
enabled=true
systemctl enable --now "$name.timer"
systemctl is-active --quiet "$name.timer"
trap - EXIT
systemctl list-timers "$name.timer"
echo "Installed. Queue historical dates separately from $release/backend using $py"
