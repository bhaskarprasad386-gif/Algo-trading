#!/usr/bin/env bash
set -Eeuo pipefail

# Safe, repeatable VPS bootstrap for Algo Trading.
# - Preserves backend/.env and the existing SQLite database.
# - Does not enable live trading.
# - Does not change firewall or SSH configuration.
# - Intended for Ubuntu 24.04+ with systemd.

APP_DIR="/opt/Algo-Trading"
BACKEND_DIR="$APP_DIR/backend"
VENV_DIR="$APP_DIR/.venv"
SERVICE_NAME="algo-trading.service"
SERVICE_SRC="$APP_DIR/deploy/$SERVICE_NAME"
SERVICE_DST="/etc/systemd/system/$SERVICE_NAME"

log() { printf '\n[algo-vps] %s\n' "$*"; }
die() { printf '\n[algo-vps] ERROR: %s\n' "$*" >&2; exit 1; }

[[ "$(id -u)" -eq 0 ]] || die "Run this script as root."
[[ -d "$APP_DIR/.git" ]] || die "$APP_DIR is not a Git repository. Clone the repository there first."
[[ -f "$BACKEND_DIR/requirements.txt" ]] || die "backend/requirements.txt not found."
[[ -f "$SERVICE_SRC" ]] || die "$SERVICE_SRC not found."

cd "$APP_DIR"

# BEGIN BOOTSTRAP_RELEASE_GATE
# The workflow already fetched and approved an exact main commit. In that
# mode, never contact GitHub again or advance HEAD to a different revision.
# No-argument standalone bootstrap retains the original fast-forward behavior.
prepare_checkout() {
  local expected="" checkout remote dirty
  if (( $# != 0 )); then
    if (( $# != 2 )) || [[ "$1" != "--expected-sha" || ! "$2" =~ ^[0-9a-f]{40}$ ]]; then
      die "BOOTSTRAP_ABORTED_INVALID_APPROVAL: use --expected-sha FULL_SHA"
    fi
    expected="$2"
  fi

  log "Checking repository state"
  dirty="$(git status --porcelain --untracked-files=no)" || die "Cannot verify tracked repository state."
  [[ -z "$dirty" ]] || die "Working tree or index has uncommitted changes; refusing to continue."

  if [[ -n "$expected" ]]; then
    checkout="$(git rev-parse --verify 'HEAD^{commit}')" || die "BOOTSTRAP_ABORTED_CHECKOUT_UNVERIFIED"
    remote="$(git rev-parse --verify 'refs/remotes/origin/main^{commit}')" || die "BOOTSTRAP_ABORTED_FETCHED_REF_UNVERIFIED"
    if [[ "$checkout" != "$expected" || "$remote" != "$expected" ]]; then
      die "BOOTSTRAP_ABORTED_SHA_MISMATCH expected=$expected checkout=$checkout fetched_main=$remote"
    fi
    log "BOOTSTRAP_VERIFIED_LOCAL_SHA=$expected (no second Git fetch or merge)"
  else
    log "Syncing main from GitHub (standalone bootstrap)"
    git fetch origin main
    git merge --ff-only origin/main
  fi
}
# END BOOTSTRAP_RELEASE_GATE

# Validate approval and checkout BEFORE any systemd, package or file mutation.
prepare_checkout "$@"

log "Removing retired independent IV master recovery timer and credential"
systemctl disable --now algo-trading-master-recovery.timer 2>/dev/null || true
systemctl stop algo-trading-master-recovery.service 2>/dev/null || true
rm -f /etc/systemd/system/algo-trading-master-recovery.service
rm -f /etc/systemd/system/algo-trading-master-recovery.timer
rm -f /etc/algo-trading/master-recovery.env
rmdir /etc/algo-trading 2>/dev/null || true
systemctl daemon-reload
systemctl reset-failed algo-trading-master-recovery.service 2>/dev/null || true

log "Installing OS prerequisites"
export DEBIAN_FRONTEND=noninteractive
# Another unattended-upgrades or apt process may temporarily own the package locks.
# Wait boundedly; never kill the lock owner or delete lock files.
wait_for_apt_locks() {
  local timeout_seconds="${1:-300}" elapsed=0 lock
  local locks=(/var/lib/dpkg/lock-frontend /var/lib/dpkg/lock /var/lib/apt/lists/lock /var/cache/apt/archives/lock)
  while :; do
    local busy=false
    for lock in "${locks[@]}"; do
      if command -v fuser >/dev/null 2>&1 && fuser "$lock" >/dev/null 2>&1; then
        busy=true
        break
      fi
    done
    [[ "$busy" == false ]] && return 0
    if (( elapsed >= timeout_seconds )); then
      die "APT/DPKG locks remained busy after ${timeout_seconds}s; no package process was killed."
    fi
    sleep 5
    elapsed=$((elapsed + 5))
  done
}

apt_with_lock_retry() {
  local attempt
  for attempt in 1 2 3; do
    wait_for_apt_locks 300
    if "$@"; then
      return 0
    fi
    log "APT command failed (attempt ${attempt}/3); waiting before safe retry"
    sleep $((attempt * 10))
  done
  die "APT command failed after 3 attempts: $*"
}

apt_with_lock_retry apt-get update -y
apt_with_lock_retry apt-get install -y git python3 python3-venv python3-pip curl sqlite3 ca-certificates

log "Configuring VPS virtual memory"
bash "$APP_DIR/deploy/configure-vps-swap.sh"

log "Creating/updating Python virtual environment"
python3 -m venv "$VENV_DIR"
"$VENV_DIR/bin/python" -m pip install --upgrade pip wheel
"$VENV_DIR/bin/pip" install -r "$BACKEND_DIR/requirements.txt"

# Never create, replace, print, or modify backend/.env here.
if [[ -f "$BACKEND_DIR/.env" ]]; then
  log "Existing backend/.env preserved"
else
  log "No backend/.env found. Service will start only if the application configuration permits it."
fi

log "Installing systemd service"
install -m 0644 "$SERVICE_SRC" "$SERVICE_DST"
systemctl daemon-reload
systemctl enable "$SERVICE_NAME"
# Fail before restart if an operator drop-in overrides recorder-safe shutdown.
if [[ "$(systemctl show "$SERVICE_NAME" -p KillMode --value)" != mixed ]]; then
  log "RECORDER_SHUTDOWN_POLICY_INVALID: effective KillMode must be mixed"
  exit 1
fi
# Model IV is an optional isolated calculation lane; an existing explicitly
# provisioned service must use this host's actual UID, not a baked-in value.
# Never block native broker-IV or the Shared Runner on model service health.
if ! "$VENV_DIR/bin/python" "$APP_DIR/deploy/reconcile-model-iv-service.py"; then
  log "MODEL_IV_DEPLOY_DEGRADED: native scanner/feed remain independent"
fi
JOURNAL_DB=""
if [[ -f "$BACKEND_DIR/.env" ]]; then
  JOURNAL_DB="$(grep -E '^SHARED_INDEX_OBSERVATION_JOURNAL_DB=' "$BACKEND_DIR/.env" | tail -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'" || true)"
fi
if [[ -z "$JOURNAL_DB" ]]; then
  JOURNAL_DB="$BACKEND_DIR/shared_index_observations.sqlite3"
elif [[ "$JOURNAL_DB" != /* ]]; then
  JOURNAL_DB="$BACKEND_DIR/$JOURNAL_DB"
fi
# Never migrate against an owner that failed to stop, and do not kill an
# unrelated maintenance process by matching its command line. Normal v2
# redeploys perform metadata-only validation, not historical MAX queries.
systemctl stop "$SERVICE_NAME"
if [[ -f "$APP_DIR/backend/scripts/migrate_recorder_checkpoints.py" ]]; then
  log "Validating/offline-upgrading recorder checkpoints (--no-indexes) on $JOURNAL_DB"
  if ! timeout --kill-after=5s 60s "$VENV_DIR/bin/python" "$APP_DIR/backend/scripts/migrate_recorder_checkpoints.py" --no-indexes "$JOURNAL_DB"; then
    # Do not leave the shared market-data service stopped on a migration fault.
    # The isolated recorder must still prove readiness using its normal safety
    # checks; the outer deployment gate will reject an unready recorder.
    log "RECORDER_CHECKPOINT_MIGRATION_DEFERRED: starting shared feed; offline repair may be required"
  fi
fi
systemctl restart "$SERVICE_NAME"

# Optional VMI uses only its own cgroup, local state and existing read-only
# atomic tape. Service failure never blocks/restarts the live feed.
log "Installing independent AI Visual Market Intelligence"
if "$VENV_DIR/bin/python" "$APP_DIR/deploy/configure-vmi-service.py" "$BACKEND_DIR/.env" /etc/algo-vmi/config.json &&
   install -m 0644 "$APP_DIR/deploy/algo-vmi.service" /etc/systemd/system/algo-vmi.service &&
   systemctl daemon-reload && systemctl enable algo-vmi.service &&
   systemctl restart --no-block algo-vmi.service; then
  log "VMI worker scheduled independently; verify /api/v1/vmi/status"
else
  systemctl stop algo-vmi.service 2>/dev/null || true
  log "VMI unavailable; live feed, scanners and recorder remain independent"
fi

# Optional VPT-X is independently supervised; a failed start must not
# roll back or restart the healthy market-data backend.
log "Installing isolated VPT-X scanner"
if install -m 0644 "$APP_DIR/deploy/algo-vptx.service" /etc/systemd/system/algo-vptx.service &&
   systemctl daemon-reload && systemctl enable algo-vptx.service &&
   systemctl restart --no-block algo-vptx.service; then
  log "VPT-X worker scheduled; its own heartbeat reports readiness"
else
  log "VPT-X worker unavailable; Shared Runner remains independent"
fi

# Positioning consumes the existing Shared Runner tape. No new exporter,
# broker session, or start dependency for the market-data backend.
log "Installing isolated positioning scanner"
if install -m 0644 "$APP_DIR/deploy/algo-positioning.service" /etc/systemd/system/algo-positioning.service &&
   systemctl daemon-reload && systemctl enable algo-positioning.service &&
   systemctl restart --no-block algo-positioning.service; then
  log "Positioning worker scheduled"
else
  log "Positioning worker unavailable; Shared Runner remains independent"
fi

# Optional sender receives only allowlisted Telegram credentials. Its own
# SQLite outbox and network timeouts cannot block the scanner or feed.
log "Installing isolated VPT-X Telegram sender"
if "$VENV_DIR/bin/python" "$APP_DIR/deploy/configure-vptx-telegram.py" "$BACKEND_DIR/.env" /etc/algo-trading/vptx-telegram.json &&
   install -m 0644 "$APP_DIR/deploy/algo-vptx-telegram.service" /etc/systemd/system/algo-vptx-telegram.service &&
   systemctl daemon-reload && systemctl enable algo-vptx-telegram.service &&
   systemctl restart --no-block algo-vptx-telegram.service; then
  log "VPT-X Telegram sender scheduled; configuration and delivery status are independent"
else
  systemctl stop algo-vptx-telegram.service 2>/dev/null || true
  log "VPT-X Telegram sender unavailable; scanner and Shared Runner remain independent"
fi

# Positioning delivery is independent of both scanner workers and VPT-X.
log "Installing isolated positioning Telegram sender"
if "$VENV_DIR/bin/python" "$APP_DIR/deploy/configure-positioning-telegram.py" "$BACKEND_DIR/.env" /etc/algo-trading/positioning-telegram.json &&
   install -m 0644 "$APP_DIR/deploy/algo-positioning-telegram.service" /etc/systemd/system/algo-positioning-telegram.service &&
   systemctl daemon-reload && systemctl enable algo-positioning-telegram.service &&
   systemctl restart --no-block algo-positioning-telegram.service; then
  log "Positioning Telegram sender scheduled; independent outbox"
else
  systemctl stop algo-positioning-telegram.service 2>/dev/null || true
  log "Positioning Telegram sender unavailable; scanner and feed remain independent"
fi

log "Installing independent VPS diagnostics collector"
DIAGNOSTICS_SERVICE_SRC="$APP_DIR/deploy/algo-diagnostics.service"
DIAGNOSTICS_SERVICE_DST="/etc/systemd/system/algo-diagnostics.service"
DIAGNOSTICS_AGENT="$APP_DIR/deploy/server_diagnostics_agent.py"
[[ -f "$DIAGNOSTICS_SERVICE_SRC" ]] || die "$DIAGNOSTICS_SERVICE_SRC not found."
[[ -f "$DIAGNOSTICS_AGENT" ]] || die "$DIAGNOSTICS_AGENT not found."
install -m 0644 "$DIAGNOSTICS_SERVICE_SRC" "$DIAGNOSTICS_SERVICE_DST"
chmod 0644 "$DIAGNOSTICS_AGENT"
systemctl daemon-reload
systemctl enable algo-diagnostics.service
systemctl restart algo-diagnostics.service

diagnostics_healthy=0
for attempt in {1..15}; do
  if curl --fail --silent --show-error --connect-timeout 1 --max-time 2 http://127.0.0.1:8765/health >/tmp/algo-diagnostics-health.json 2>/dev/null; then
    diagnostics_healthy=1
    break
  fi
  sleep 1
done
if [[ "$diagnostics_healthy" -ne 1 ]]; then
  log "Independent diagnostics collector failed health verification:"
  systemctl --no-pager --full status algo-diagnostics.service || true
  journalctl -u algo-diagnostics.service -n 40 --no-pager || true
  rm -f /tmp/algo-diagnostics-health.json
  die "Independent VPS diagnostics collector did not become healthy."
fi
rm -f /tmp/algo-diagnostics-health.json

# Optional Telegram control bot: install/start only when credentials are already configured.
TELEGRAM_INSTALLER="$APP_DIR/deploy/install-telegram-control-bot.sh"
if [[ -x "$TELEGRAM_INSTALLER" && -f "$BACKEND_DIR/.env" ]] && grep -q '^TELEGRAM_BOT_TOKEN=.' "$BACKEND_DIR/.env" && grep -q '^TELEGRAM_ADMIN_CHAT_IDS=.' "$BACKEND_DIR/.env"; then
  bash "$TELEGRAM_INSTALLER"
else
  log "Telegram control bot not configured; leaving it disabled"
fi

log "Waiting for local API health"
healthy=0
for attempt in {1..180}; do
  if curl --fail --silent --show-error --connect-timeout 2 --max-time 10 http://127.0.0.1:8000/health >/tmp/algo-health.json 2>/tmp/algo-health-error; then
    healthy=1
    break
  fi
  if (( attempt % 15 == 0 )); then
    log "Health check still waiting (attempt $attempt/180)"
    systemctl is-active "$SERVICE_NAME" || true
    tail -5 /tmp/algo-health-error 2>/dev/null || true
  fi
  sleep 1
done

if [[ "$healthy" -ne 1 ]]; then
  log "Service did not become healthy. Recent service status:"
  systemctl --no-pager --full status "$SERVICE_NAME" || true
  log "Recent logs:"
  journalctl -u "$SERVICE_NAME" -n 60 --no-pager || true
  rm -f /tmp/algo-health.json
  exit 1
fi

# Distinguish optional VMI readiness from the mandatory feed release gates.
# No retry/restart/rollback of the feed for a VMI-only fault.
if ! "$VENV_DIR/bin/python" "$APP_DIR/deploy/verify-vmi-isolation.py"; then
  log "VMI_ISOLATION_NOT_VERIFIED: leave feed running; VMI release qualification pending"
fi

log "Deployment verification"
if ! "$VENV_DIR/bin/python" "$APP_DIR/deploy/reconcile-model-iv-service.py" --verify-backend; then
  log "MODEL_IV_POST_RESTART_DEGRADED: check isolated service IPC identity"
fi
printf 'commit: '
git rev-parse --short HEAD
printf 'service: '
systemctl is-active "$SERVICE_NAME"
printf 'health: '
cat /tmp/algo-health.json
rm -f /tmp/algo-health.json

log "VPS backend deployment complete. Live trading remains OFF."
