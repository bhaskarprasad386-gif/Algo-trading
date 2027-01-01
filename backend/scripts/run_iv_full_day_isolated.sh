#!/usr/bin/env bash
# Explicit operator tool. Never installed, timer-triggered or called by backend.
set -euo pipefail
[[ $# -gt 0 ]] || { echo 'Use --qualify-isolation --synthetic-load first; then specify --session, pinned worker qualification and detached input SHA256 pins.' >&2; exit 2; }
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
[[ -d "$code/.git" && -d "$input" && -x "$python" ]] || { echo 'Provision separate immutable research checkout, input directory and venv first.' >&2; exit 2; }
[[ -z $(git -C "$code" status --porcelain --untracked-files=normal) ]] || { echo 'Research checkout must be clean.' >&2; exit 2; }
revision=$(git -C "$code" rev-parse HEAD)
uid=$(id -u algo-iv-replay)
[[ "$uid" != 0 ]] || exit 2
# Hard throttle against the actual block device, not a guessed device name.
: "${IV_REPLAY_BLOCK_DEVICE:?Set the verified block device holding research inputs/outputs}"
[[ -b "$IV_REPLAY_BLOCK_DEVICE" && -d "$output" ]] || { echo 'Expected actual research block device and preprovisioned output.' >&2; exit 2; }
device=$(lsblk -dn -o MAJ:MIN "$IV_REPLAY_BLOCK_DEVICE" | tr -d ' ')
for dir in "$input" "$output" "$code" /srv/iv-replay/venv; do
  [[ $(findmnt -n -o MAJ:MIN -T "$dir") == "$device" ]] || {
    echo "Research path not on throttled device: $dir" >&2; exit 2;
  }
done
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
  -p 'InaccessiblePaths=-/run -/opt -/var/lib/algo-trading' \
  -p 'TemporaryFileSystem=/tmp:size=128M' \
  -p "ReadOnlyPaths=$code $input /srv/iv-replay/venv" \
  /usr/bin/env -i PATH=/usr/bin:/bin PYTHONDONTWRITEBYTECODE=1 \
  "PYTHONPATH=$code/backend" DATABASE_URL=sqlite:///:memory: IV_REPLAY_ISOLATED=1 \
  "IV_REPLAY_CODE_SHA=$revision" "IV_REPLAY_DEVICE=$device" "$python" -m app.backtesting.iv_full_day \
  "$@" --input-root "$input" --output "$output"
