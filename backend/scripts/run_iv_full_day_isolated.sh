#!/usr/bin/env bash
# Explicit operator tool. Never installed, timer-triggered or called by backend.
# util-linux column output is padded on some hosts. Accept only one numeric
# MAJ:MIN token surrounded by horizontal whitespace, never merged rows.
normalize_device_identity() {
  [[ $1 =~ ^[[:blank:]]*([0-9]+:[0-9]+)[[:blank:]]*$ ]] || return 1
  printf '%s\n' "${BASH_REMATCH[1]}"
}

verify_research_mount_device() {
  local dir=$1 expected=$2 raw mounted actual
  raw=$(findmnt -n -o MAJ:MIN -T "$dir") || return 1
  mounted=$(normalize_device_identity "$raw") || return 1
  # Independent filesystem st_dev check: never trust formatting normalization
  # or mount-table output alone to authorize the throttled worker.
  actual=$(stat -c '%Hd:%Ld' -- "$dir") || return 1
  [[ "$mounted" == "$expected" && "$actual" == "$expected" ]]
}

# Importing these pure/read-only helpers in regression tests never starts a
# unit or runs the operator launcher.
[[ "${BASH_SOURCE[0]}" == "$0" ]] || return 0
set -euo pipefail
[[ $# -gt 0 ]] || { echo 'Use --check-host-only, then --qualify-isolation --synthetic-load; later specify an explicit session and pinned evidence.' >&2; exit 2; }
check_only=false
if [[ $1 == --check-host-only ]]; then
  [[ $# == 1 ]] || { echo 'Host readiness check accepts no session or workload arguments.' >&2; exit 2; }
  check_only=true
elif [[ " $* " == *" --check-host-only "* ]]; then
  echo 'Host readiness check must be the sole argument.' >&2; exit 2
fi
: "${IV_REPLAY_EXPECTED_SHA:?Set the reviewed exact candidate code SHA}"
[[ "$IV_REPLAY_EXPECTED_SHA" =~ ^[a-f0-9]{40}$ ]] || { echo 'Expected full 40-hex candidate SHA.' >&2; exit 2; }
[[ $(id -u) == 0 ]] || { echo 'Run via authorized systemd operator (requires root).' >&2; exit 2; }
# Conservative off-market guard; no guessed holidays. Do not run during
# weekday cash-market hours, even if exchange holiday. Operator must additionally
# check special sessions and use a separate research host where possible.
day=$(TZ=Asia/Kolkata date +%u)
clock=$(TZ=Asia/Kolkata date +%H%M)
if (( day <= 5 && 10#$clock >= 900 && 10#$clock <= 1545 )); then
  echo 'Replay prohibited during normal weekday market window.' >&2; exit 2
fi
runtime=14400
if (( day <= 5 && 10#$clock < 900 )); then
  seconds=$(TZ=Asia/Kolkata date +%S)
  remaining=$(( (9*3600) - (10#${clock:0:2}*3600 + 10#${clock:2:2}*60 + 10#$seconds) ))
  (( remaining > 60 )) || exit 2
  (( runtime <= remaining )) || runtime=$remaining
fi
code=/srv/iv-replay/code
input=/srv/iv-replay/input
output=/var/lib/algo-iv-offline-replay
python=/srv/iv-replay/venv/bin/python
# Date-free checks use only system metadata and the dedicated research tree.
# They do not start a transient unit, read market files, install packages or
# create/chown directories. Never silently provision or repair on the live host.
[[ $(cat /proc/1/comm) == systemd && -d /run/systemd/system ]] || { echo 'Actual systemd host required.' >&2; exit 2; }
[[ -r /sys/fs/cgroup/cgroup.controllers ]] || { echo 'Unified cgroup-v2 required.' >&2; exit 2; }
controllers=" $(cat /sys/fs/cgroup/cgroup.controllers) "
for controller in cpu memory io pids; do
  [[ "$controllers" == *" $controller "* ]] || { echo "Missing cgroup controller: $controller" >&2; exit 2; }
done
for dir in "$input" "$output" "$code" /srv/iv-replay/venv; do
  [[ -d "$dir" && $(realpath -e -- "$dir") == "$dir" ]] || {
    echo "Research path missing or symlinked: $dir" >&2; exit 2;
  }
done
[[ -d "$code/.git" && ! -L "$code/.git" && -x "$python" ]] || { echo 'Provision separate immutable research checkout and venv first.' >&2; exit 2; }
# Optional locks disabled: a status check must not refresh the index on disk.
# Ignored files can also affect Python imports; require a pristine research tree.
revision=$(git --no-optional-locks -C "$code" rev-parse HEAD)
[[ "$revision" == "$IV_REPLAY_EXPECTED_SHA" ]] || { echo 'Research checkout differs from reviewed candidate SHA.' >&2; exit 2; }
dirty=$(git --no-optional-locks -C "$code" -c core.fsmonitor=false -c core.untrackedCache=false status --porcelain=v1 --untracked-files=all --ignored=matching)
[[ -z "$dirty" ]] || { echo 'Research checkout must be pristine, including ignored files.' >&2; exit 2; }
uid=$(id -u algo-iv-replay)
gid=$(getent group algo-iv-replay | cut -d: -f3)
[[ "$uid" =~ ^[1-9][0-9]*$ && "$gid" =~ ^[1-9][0-9]*$ ]] || { echo 'Dedicated non-root replay user and group required.' >&2; exit 2; }
# Hard throttle against the actual block device, not a guessed device name.
: "${IV_REPLAY_BLOCK_DEVICE:?Set the verified block device holding research inputs/outputs}"
[[ -b "$IV_REPLAY_BLOCK_DEVICE" && -d "$output" ]] || { echo 'Expected actual research block device and preprovisioned output.' >&2; exit 2; }
raw_device=$(lsblk -dn -o MAJ:MIN "$IV_REPLAY_BLOCK_DEVICE")
device=$(normalize_device_identity "$raw_device") || {
  echo 'Unambiguous block-device identity required.' >&2; exit 2;
}
for dir in "$input" "$output" "$code" /srv/iv-replay/venv; do
  verify_research_mount_device "$dir" "$device" || {
    echo "Research path not on verified filesystem device: $dir" >&2; exit 2;
  }
done
# Test discretionary access under the actual dedicated UID/GID without PAM
# or service startup; actual systemd namespace/cgroup qualification is separate.
as_worker=(setpriv --reuid "$uid" --regid "$gid" --clear-groups --no-new-privs --)
for dir in "$input" "$code" /srv/iv-replay/venv; do
  "${as_worker[@]}" test -r "$dir" && "${as_worker[@]}" test -x "$dir" && ! "${as_worker[@]}" test -w "$dir" || {
    echo "Research root must be readable/traversable and read-only to worker: $dir" >&2; exit 2;
  }
done
"${as_worker[@]}" test -r "$code/backend/app/backtesting/iv_full_day.py"
"${as_worker[@]}" test -x "$python"
# Resolve kernel parent independently of util-linux display names. The actual
# worker repeats this check in its own namespace before opening any archive.
raw_io_device=$("${as_worker[@]}" /usr/bin/env -i PATH=/usr/bin:/bin "$python" -I -B "$code/backend/app/backtesting/iv_replay_isolation.py" --resolve-io-device "$device")
io_device=$(normalize_device_identity "$raw_io_device") || {
  echo 'Unambiguous underlying I/O disk required.' >&2; exit 2;
}

# Require pre-provisioned private state, preventing systemd from recursively
# fixing a mismatched state-directory owner on the shared trading host.
[[ $(stat -c '%u:%g:%a' -- "$output") == "$uid:$gid:700" ]] || { echo 'Dedicated output must already have worker UID:GID and mode 0700.' >&2; exit 2; }
"${as_worker[@]}" test -w "$output" && "${as_worker[@]}" test -x "$output" || { echo 'Dedicated output not writable by worker.' >&2; exit 2; }
read -r free_blocks block_size < <(stat -f -c '%a %S' -- "$output")
(( free_blocks * block_size >= 3758096384 )) || { echo 'Insufficient replay filesystem free-space reserve.' >&2; exit 2; }
for envfile in "$output/.env" "$code/.env" "$code/backend/.env"; do
  [[ ! -e "$envfile" && ! -L "$envfile" ]] || { echo 'Unexpected dotenv file in research tree.' >&2; exit 2; }
done
if $check_only; then
  printf '{"status":"HOST_PREREQUISITES_OBSERVED","candidate_sha":"%s","device":"%s","io_device":"%s","dedicated_uid":%s,"dedicated_gid":%s,"actual_worker_qualified":false,"service_started":false,"replay_executed":false,"production_certified":false}\n' "$revision" "$device" "$io_device" "$uid" "$gid"
  exit 0
fi
# Same fixed unit name prevents concurrent jobs. No Restart=, no timer, no
# backend IPC, no credentials inherited, private database, read-only code/input.
systemd-run --unit=algo-iv-offline-replay --wait --collect --pipe --service-type=exec \
  -p User=algo-iv-replay -p Group=algo-iv-replay \
  -p StateDirectory=algo-iv-offline-replay -p StateDirectoryMode=0700 \
  -p WorkingDirectory="$output" -p UMask=0077 \
  -p CPUQuota=25% -p MemoryMax=768M -p MemorySwapMax=0 -p TasksMax=16 \
  -p IOWeight=10 -p IOSchedulingClass=idle -p Nice=15 \
  -p "IOReadBandwidthMax=$IV_REPLAY_BLOCK_DEVICE 4M" \
  -p "IOWriteBandwidthMax=$IV_REPLAY_BLOCK_DEVICE 1M" \
  -p "RuntimeMaxSec=${runtime}s" -p LimitFSIZE=268435456 -p LimitNOFILE=128 \
  -p NoNewPrivileges=yes -p PrivateNetwork=yes -p PrivateDevices=yes \
  -p PrivateTmp=yes -p ProtectSystem=strict -p ProtectHome=yes \
  -p ProtectKernelTunables=yes -p ProtectKernelModules=yes -p ProtectControlGroups=yes \
  -p RestrictAddressFamilies=AF_UNIX -p RestrictSUIDSGID=yes \
  -p 'InaccessiblePaths=-/opt -/var/lib/algo-trading' \
  -p RestrictNamespaces=yes -p CapabilityBoundingSet= -p MountFlags=private \
  -p 'NoExecPaths=/run/systemd/incoming' \
  -p 'TemporaryFileSystem=/run:ro,nosuid,nodev,noexec,mode=000,size=16M /tmp:size=128M' \
  -p "ReadOnlyPaths=$code $input /srv/iv-replay/venv" \
  /usr/bin/env -i PATH=/usr/bin:/bin PYTHONDONTWRITEBYTECODE=1 \
  "PYTHONPATH=$code/backend" DATABASE_URL=sqlite:///:memory: IV_REPLAY_ISOLATED=1 \
  TELEGRAM_ENABLED=false WHATSAPP_ENABLED=false EMAIL_ENABLED=false \
  BACKTESTING_ENABLED=false BACKTEST_CONTRACT_MASTER_AUTO_SYNC=false \
  LIVE_MARKET_DATA_PERSISTENCE_ENABLED=false SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED=false \
  SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE=false SHARED_INDEX_RECORDER_PROCESS_ENABLED=false \
  SHOONYA_MARKET_DATA_ENABLED=false VMI_ENABLED=false VMI_AUTO_ENABLED=false VMI_MANUAL_ENABLED=false \
  VMI_AI_SCANNER_INFLUENCE_ENABLED=false VMI_AUTO_TRADING_ENABLED=false \
  "IV_REPLAY_CODE_SHA=$revision" "IV_REPLAY_DEVICE=$device" "IV_REPLAY_IO_DEVICE=$io_device" "$python" -m app.backtesting.iv_full_day \
  "$@" --input-root "$input" --output "$output"
