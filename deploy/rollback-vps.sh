#!/usr/bin/env bash
set -Eeuo pipefail

APP_DIR="${ALGO_TRADING_APP_DIR:-/opt/Algo-Trading}"
VENV_DIR="${ALGO_TRADING_VENV_DIR:-$APP_DIR/.venv}"
SYSTEMD_DIR="${ALGO_TRADING_SYSTEMD_DIR:-/etc/systemd/system}"
SERVICE_NAME="${ALGO_TRADING_SERVICE_NAME:-algo-trading.service}"
DEPLOYED_SHA_FILE="${ALGO_TRADING_DEPLOYED_SHA_FILE:-/opt/algo-trading-runtime-deployed.sha}"
HEALTH_GATE="${ALGO_TRADING_HEALTH_GATE:-$APP_DIR/deploy/vps-health-gate.sh}"
ROLLBACK_SHA="${1:-}"

if [[ ! "$ROLLBACK_SHA" =~ ^[0-9a-f]{40}$ ]]; then
  printf 'ROLLBACK_ABORTED: expected a full 40-character commit SHA\n' >&2
  exit 2
fi
if [[ ! -d "$APP_DIR/.git" ]]; then
  printf 'ROLLBACK_ABORTED: app directory is not a Git repository\n' >&2
  exit 2
fi
if [[ ! -x "$VENV_DIR/bin/pip" ]]; then
  printf 'ROLLBACK_ABORTED: existing virtualenv pip is unavailable at %s\n' "$VENV_DIR/bin/pip" >&2
  exit 2
fi
if ! git -C "$APP_DIR" cat-file -e "$ROLLBACK_SHA^{commit}" 2>/dev/null; then
  printf 'ROLLBACK_ABORTED: target commit is not present locally: %s\n' "$ROLLBACK_SHA" >&2
  exit 2
fi
for required_path in deploy/algo-trading.service deploy/vps-health-gate.sh backend/requirements.txt; do
  if ! git -C "$APP_DIR" cat-file -e "$ROLLBACK_SHA:$required_path" 2>/dev/null; then
    printf 'ROLLBACK_ABORTED: target commit lacks required file %s\n' "$required_path" >&2
    exit 2
  fi
done

CURRENT_SHA="$(git -C "$APP_DIR" rev-parse HEAD)"
printf 'ROLLBACK_START current=%s target=%s\n' "$CURRENT_SHA" "$ROLLBACK_SHA"
printf 'ROLLBACK_PRESERVE=backend/.env,SQLite databases,market-data journals,logs,untracked files\n'

# Never run git clean: application secrets and market-data state live outside
# tracked source files. Reset only tracked code to the last known deployed SHA.
# Stop the optional notification sender before restoring incompatible code.
if [[ -f "$SYSTEMD_DIR/algo-vptx-telegram.service" ]]; then
  systemctl stop algo-vptx-telegram.service || true
fi
if [[ -f "$SYSTEMD_DIR/algo-positioning-telegram.service" ]]; then
  systemctl stop algo-positioning-telegram.service || true
fi
if [[ -f "$SYSTEMD_DIR/algo-positioning.service" ]]; then
  systemctl stop algo-positioning.service || true
fi
if [[ -f "$SYSTEMD_DIR/algo-vmi.service" ]]; then
  systemctl stop algo-vmi.service || true
fi
git -C "$APP_DIR" reset --hard "$ROLLBACK_SHA"
"$VENV_DIR/bin/pip" install --no-cache-dir -r "$APP_DIR/backend/requirements.txt"
install -D -m 0644 "$APP_DIR/deploy/algo-trading.service" "$SYSTEMD_DIR/$SERVICE_NAME"
# An optional worker must never keep running an incompatible release.
if [[ -f "$APP_DIR/deploy/algo-vptx.service" ]]; then
  install -m 0644 "$APP_DIR/deploy/algo-vptx.service" "$SYSTEMD_DIR/algo-vptx.service"
elif [[ -f "$SYSTEMD_DIR/algo-vptx.service" ]]; then
  systemctl disable --now algo-vptx.service || true
  rm -f "$SYSTEMD_DIR/algo-vptx.service"
fi
if [[ -f "$APP_DIR/deploy/algo-vptx-telegram.service" ]]; then
  install -m 0644 "$APP_DIR/deploy/algo-vptx-telegram.service" "$SYSTEMD_DIR/algo-vptx-telegram.service"
elif [[ -f "$SYSTEMD_DIR/algo-vptx-telegram.service" ]]; then
  systemctl disable --now algo-vptx-telegram.service || true
  rm -f "$SYSTEMD_DIR/algo-vptx-telegram.service"
fi
if [[ -f "$APP_DIR/deploy/algo-positioning.service" ]]; then
  install -m 0644 "$APP_DIR/deploy/algo-positioning.service" "$SYSTEMD_DIR/algo-positioning.service"
elif [[ -f "$SYSTEMD_DIR/algo-positioning.service" ]]; then
  systemctl disable --now algo-positioning.service || true
  rm -f "$SYSTEMD_DIR/algo-positioning.service"
fi
if [[ -f "$APP_DIR/deploy/algo-positioning-telegram.service" ]]; then
  install -m 0644 "$APP_DIR/deploy/algo-positioning-telegram.service" "$SYSTEMD_DIR/algo-positioning-telegram.service"
elif [[ -f "$SYSTEMD_DIR/algo-positioning-telegram.service" ]]; then
  systemctl disable --now algo-positioning-telegram.service || true
  rm -f "$SYSTEMD_DIR/algo-positioning-telegram.service"
fi
if [[ -f "$APP_DIR/deploy/algo-vmi.service" ]]; then
  install -m 0644 "$APP_DIR/deploy/algo-vmi.service" "$SYSTEMD_DIR/algo-vmi.service"
elif [[ -f "$SYSTEMD_DIR/algo-vmi.service" ]]; then
  systemctl disable --now algo-vmi.service || true
  rm -f "$SYSTEMD_DIR/algo-vmi.service"
fi
systemctl daemon-reload
systemctl restart "$SERVICE_NAME"
if [[ -f "$APP_DIR/deploy/algo-vmi.service" ]]; then
  systemctl restart --no-block algo-vmi.service || true
fi
if [[ -f "$APP_DIR/deploy/algo-positioning.service" ]]; then
  systemctl restart --no-block algo-positioning.service || true
fi
if [[ -f "$APP_DIR/deploy/algo-vptx.service" ]]; then
  systemctl restart --no-block algo-vptx.service || true
fi

if [[ -f "$APP_DIR/deploy/algo-vptx-telegram.service" ]]; then
  systemctl restart --no-block algo-vptx-telegram.service || true
fi

if [[ -f "$APP_DIR/deploy/algo-positioning-telegram.service" ]]; then
  systemctl restart --no-block algo-positioning-telegram.service || true
fi

if [[ ! -f "$HEALTH_GATE" ]]; then
  printf 'ROLLBACK_HEALTH_GATE_MISSING: %s\n' "$HEALTH_GATE" >&2
  exit 1
fi
# Cold startup after rollback may replay durable market state for minutes.
# Bound retries, but do not declare failure after the previous ~24s refusal window.
bash "$HEALTH_GATE" "http://127.0.0.1:8000/health" "ROLLBACK_HEALTH" 24 8 10
bash "$HEALTH_GATE" "http://127.0.0.1:8000/api/v1/market-data/live-health" "ROLLBACK_LIVE_DATA_HEALTH" 12 8 2
printf '%s\n' "$ROLLBACK_SHA" > "$DEPLOYED_SHA_FILE"
printf 'ROLLBACK_SUCCESS sha=%s service=%s\n' "$ROLLBACK_SHA" "$(systemctl is-active "$SERVICE_NAME")"
