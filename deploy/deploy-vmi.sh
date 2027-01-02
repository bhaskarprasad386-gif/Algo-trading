#!/usr/bin/env bash
# Independent, idempotent deployment script for Visual Market Intelligence (VMI).
# NEVER restarts algo-trading.service, Angel One WebSockets, live scanners, or recorder.
set -Eeuo pipefail

APP_DIR="${ALGO_APP_DIR:-/opt/Algo-Trading}"
VENV_PY="${ALGO_VENV_PYTHON:-$APP_DIR/.venv/bin/python}"
VMI_BASE_DIR="/var/lib/algo-vmi"
VMI_ETC_DIR="/etc/algo-vmi"
VMI_ENV_FILE="$VMI_ETC_DIR/vmi.env"
VMI_DISABLE_FLAG="$VMI_ETC_DIR/disabled"
DEPLOYED_SHA_FILE="$VMI_BASE_DIR/deployed_sha"
EXPECTED_SHA=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sha)
      EXPECTED_SHA="${2:-}"
      shift 2
      ;;
    *)
      printf 'Unknown argument: %s\n' "$1" >&2
      exit 1
      ;;
  esac
done

if [[ ! -d "$APP_DIR/backend/app/vmi" ]]; then
  printf 'VMI_DEPLOY_ABORTED: missing %s/backend/app/vmi\n' "$APP_DIR" >&2
  exit 1
fi

# 1. Check disk headroom (>= 512 MB free on /var/lib)
AVAIL_MB="$(df -Pm /var/lib | awk 'NR==2 {print $4}')"
if [[ -n "$AVAIL_MB" && "$AVAIL_MB" -lt 512 ]]; then
  printf 'VMI_DEPLOY_ABORTED: insufficient disk space on /var/lib (%s MB < 512 MB)\n' "$AVAIL_MB" >&2
  exit 1
fi

# 2. Provision algo-vmi system user and group
install -d -m 0755 /etc/sysusers.d
cp -f "$APP_DIR/deploy/algo-vmi.sysusers.conf" /etc/sysusers.d/algo-vmi.conf
if command -v systemd-sysusers >/dev/null 2>&1; then
  systemd-sysusers /etc/sysusers.d/algo-vmi.conf
fi
if ! id -u algo-vmi >/dev/null 2>&1; then
  useradd --system --no-create-home --home-dir "$VMI_BASE_DIR" --shell /usr/sbin/nologin algo-vmi
fi

# 3. Create dedicated VMI directories while preserving existing data
install -d -o algo-vmi -g algo-vmi -m 0750 "$VMI_BASE_DIR"
for sub in db uploads charts snapshots leases; do
  install -d -o algo-vmi -g algo-vmi -m 0750 "$VMI_BASE_DIR/$sub"
done
# Ensure existing files remain owned by algo-vmi without deleting any DB/uploads/charts
chown -R algo-vmi:algo-vmi "$VMI_BASE_DIR"
install -d -o root -g algo-vmi -m 0750 "$VMI_ETC_DIR"

# 4. Provision environment file without overwriting existing credentials
if [[ ! -f "$VMI_ENV_FILE" ]]; then
  cp "$APP_DIR/deploy/algo-vmi.env.example" "$VMI_ENV_FILE"
  chown root:algo-vmi "$VMI_ENV_FILE"
  chmod 0640 "$VMI_ENV_FILE"
  printf 'VMI_ENV_PROVISIONED=%s\n' "$VMI_ENV_FILE"
else
  printf 'VMI_ENV_PRESERVED=%s\n' "$VMI_ENV_FILE"
fi

# Ensure absolute recorder DB path is set in vmi.env (WorkingDirectory=/var/lib/algo-vmi)
if ! grep -q '^SHARED_INDEX_OBSERVATION_JOURNAL_DB=' "$VMI_ENV_FILE" 2>/dev/null; then
  printf 'SHARED_INDEX_OBSERVATION_JOURNAL_DB=/opt/Algo-Trading/backend/shared_index_observations.sqlite3\n' >> "$VMI_ENV_FILE"
  printf 'VMI_ENV_ADDED_RECORDER_PATH=true\n'
fi

if grep -qE '^GEMINI_API_KEY=.+' "$VMI_ENV_FILE" 2>/dev/null; then
  printf 'VMI_GEMINI_API_KEY_STATUS=SET\n'
else
  printf 'VMI_GEMINI_API_KEY_STATUS=NOT_SET\n'
fi

# Grant algo-vmi strictly read-only access to existing recorder shards (if setfacl is available)
if command -v setfacl >/dev/null 2>&1; then
  setfacl -m u:algo-vmi:rx "$APP_DIR" "$APP_DIR/backend" 2>/dev/null || true
  for shard in "$APP_DIR"/backend/shared_index_observations*.sqlite3*; do
    [[ -e "$shard" ]] && setfacl -m u:algo-vmi:r "$shard" 2>/dev/null || true
  done
fi

# 5. Validate Python dependencies for VMI
if [[ ! -x "$VENV_PY" ]]; then
  printf 'VMI_DEPLOY_ABORTED: Python venv not found at %s\n' "$VENV_PY" >&2
  exit 1
fi
PYTHONPATH="$APP_DIR/backend" SECRET_KEY="vmi-preflight-check-placeholder-not-used" LIVE_MARKET_DATA_PERSISTENCE_ENABLED=false \
  "$VENV_PY" -c "import app.vmi.service, app.vmi.snapshot, app.vmi.options_intelligence, PIL, httpx, pydantic; print('VMI_PY_DEPS_OK')"

# 6. Install all VMI systemd units and block-device I/O bandwidth drop-ins
install -m 0644 "$APP_DIR/deploy/algo-vmi.service" /etc/systemd/system/algo-vmi.service
install -m 0644 "$APP_DIR/deploy/algo-vmi-snapshot.service" /etc/systemd/system/algo-vmi-snapshot.service
install -m 0644 "$APP_DIR/deploy/algo-vmi-snapshot.timer" /etc/systemd/system/algo-vmi-snapshot.timer

SRC_DEV_RAW="$(findmnt -T /var/lib/algo-vmi -no SOURCE 2>/dev/null || true)"
SRC_DEV="${SRC_DEV_RAW%%\[*}"
PARENT_DISK="$(lsblk -no PKNAME "$SRC_DEV" 2>/dev/null | head -n1 || true)"
BLOCK_DEV=""
if [[ -n "$PARENT_DISK" && -b "/dev/$PARENT_DISK" ]]; then
  BLOCK_DEV="/dev/$PARENT_DISK"
elif [[ -n "$SRC_DEV" && -b "$SRC_DEV" ]]; then
  BLOCK_DEV="$SRC_DEV"
fi
printf 'VMI_FINDMNT_SOURCE=%s VMI_BLOCK_DEVICE=%s\n' "${SRC_DEV_RAW:-NONE}" "${BLOCK_DEV:-NONE}"
if [[ -n "$BLOCK_DEV" ]]; then
  install -d -m 0755 /etc/systemd/system/algo-vmi.service.d /etc/systemd/system/algo-vmi-snapshot.service.d
  printf '[Service]\nIOReadBandwidthMax=%s 20M\nIOWriteBandwidthMax=%s 10M\n' "$BLOCK_DEV" "$BLOCK_DEV" > /etc/systemd/system/algo-vmi.service.d/10-io-limits.conf
  printf '[Service]\nIOReadBandwidthMax=%s 10M\nIOWriteBandwidthMax=%s 5M\n' "$BLOCK_DEV" "$BLOCK_DEV" > /etc/systemd/system/algo-vmi-snapshot.service.d/10-io-limits.conf
fi

# 7. Verify systemd unit syntax
if command -v systemd-analyze >/dev/null 2>&1; then
  systemd-analyze verify /etc/systemd/system/algo-vmi.service \
    /etc/systemd/system/algo-vmi-snapshot.service \
    /etc/systemd/system/algo-vmi-snapshot.timer || {
      printf 'VMI_DEPLOY_ABORTED: systemd-analyze verify failed\n' >&2
      exit 1
    }
fi

# 8. Reload systemd configuration (never restarts algo-trading.service)
systemctl daemon-reload

if [[ -f "$VMI_DISABLE_FLAG" ]]; then
  printf 'VMI_DISABLED_BY_FLAG=%s; skipping service start\n' "$VMI_DISABLE_FLAG"
  exit 0
fi

# 9. Enable and start/restart VMI independently
systemctl enable algo-vmi.service
systemctl restart algo-vmi.service

# 10. Enable and start snapshot timer independently
systemctl enable algo-vmi-snapshot.timer
systemctl start algo-vmi-snapshot.timer

# 11. Verify VMI health, readiness, and bounded snapshot execution
READY=false
for _ in $(seq 1 20); do
  if curl --fail --silent --max-time 2 http://127.0.0.1:8011/health/live >/dev/null 2>&1 && \
     curl --fail --silent --max-time 2 http://127.0.0.1:8011/health/ready >/dev/null 2>&1; then
    READY=true
    break
  fi
  sleep 1
done

if [[ "$READY" != "true" ]]; then
  printf 'VMI_DEPLOY_FAILED: algo-vmi.service failed /health/ready\n' >&2
  systemctl status algo-vmi.service --no-pager -l >&2 || true
  journalctl -u algo-vmi.service -n 40 --no-pager >&2 || true
  exit 1
fi

printf 'VMI_RECORDER_SHARDS=\n'
ls -lh "$APP_DIR"/backend/shared_index_observations*.sqlite3 2>/dev/null || printf 'NO_RECORDER_SHARDS_FOUND\n'

# Trigger one bounded snapshot run and print status
systemctl start algo-vmi-snapshot.service || true

printf 'VMI_CGROUP_LIMITS=\n'
CGRP="/sys/fs/cgroup/system.slice/algo-vmi.service"
for f in cpu.max cpu.weight memory.high memory.max memory.swap.max pids.max io.weight io.max; do
  if [[ -r "$CGRP/$f" ]]; then
    printf '%s=%s\n' "$f" "$(tr '\n' ' ' < "$CGRP/$f")"
  fi
done

# 12. Record effective deployed commit SHA
if [[ -z "$EXPECTED_SHA" && -d "$APP_DIR/.git" ]]; then
  EXPECTED_SHA="$(git -C "$APP_DIR" rev-parse HEAD 2>/dev/null || true)"
fi
if [[ -n "$EXPECTED_SHA" ]]; then
  printf '%s\n' "$EXPECTED_SHA" > "$DEPLOYED_SHA_FILE"
  chown algo-vmi:algo-vmi "$DEPLOYED_SHA_FILE"
  chmod 0644 "$DEPLOYED_SHA_FILE"
fi

printf 'VMI_DEPLOY_OK sha=%s\n' "${EXPECTED_SHA:-unknown}"
curl --fail --silent --max-time 2 http://127.0.0.1:8011/status || true
printf '\n'
