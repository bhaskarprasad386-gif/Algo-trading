#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "$(realpath -- "${BASH_SOURCE[0]}")")/frontend-runtime-swap.sh"

APP_DIR="/opt/Algo-Trading"
SERVICE="algo-frontend.service"
TARGET_SHA="${1:?usage: deploy-frontend-vps.sh <commit-sha>}"
[[ "$TARGET_SHA" =~ ^[0-9a-f]{40}$ ]] || { echo "Invalid target SHA" >&2; exit 2; }
[[ -d "$APP_DIR/.git" ]] || { echo "VPS app checkout missing" >&2; exit 1; }
[[ "$(git -C "$APP_DIR" rev-parse HEAD)" == "$TARGET_SHA" ]] || { echo "Checkout SHA does not match requested deploy SHA" >&2; exit 1; }
[[ "$(systemctl show "$SERVICE" -p LoadState --value)" == "loaded" ]] || { echo "$SERVICE is not installed; refusing to invent a service" >&2; exit 1; }
WORKING_DIR="$(systemctl show "$SERVICE" -p WorkingDirectory --value)"
[[ -n "$WORKING_DIR" && -d "$WORKING_DIR" ]] || { echo "Frontend WorkingDirectory missing" >&2; exit 1; }
LIVE_DIR="$(realpath -e -- "$WORKING_DIR")"
# Accept the installed release directory, not a stale hardcoded version.
# Refuse arbitrary service directories or a source checkout as a runtime.
[[ "$LIVE_DIR" == /opt/algo-frontend/*/frontend && "$LIVE_DIR" != "$APP_DIR/frontend" ]] || {
  echo "Unsafe frontend WorkingDirectory: $LIVE_DIR" >&2; exit 1;
}
[[ -f "$LIVE_DIR/package.json" ]] || { echo "Frontend runtime package.json missing" >&2; exit 1; }
command -v node >/dev/null && command -v npm >/dev/null
command -v curl >/dev/null && command -v flock >/dev/null

MARKER_FILE="/opt/algo-frontend-deployed.sha"
# NSE/FAOP/77356: non-expiring F&O trades until 15:45 IST from 2026-12-07.
IST_HHMM="$(TZ=Asia/Kolkata date +%H%M)"
IST_HHMM_NUM=$((10#$IST_HHMM))
IST_DOW="$(TZ=Asia/Kolkata date +%u)"
if [[ "$IST_DOW" -le 5 && "$IST_HHMM_NUM" -ge 915 && "$IST_HHMM_NUM" -lt 1545 ]]; then
  echo "FRONTEND_DEPLOY_DEFERRED_MARKET_HOURS=IST_$IST_HHMM"
  exit 0
fi

exec 9>/run/lock/algo-frontend-deploy.lock
flock -n 9 || { echo "Another frontend deployment is running" >&2; exit 1; }

# Scheduled retries must not restart Next.js on every weekday. Rebuild only
# when frontend sources or this deployment workflow/script changed since the
# last successful frontend rollout. Backend-only commits are ignored.
if [[ -s "$MARKER_FILE" ]]; then
  PREVIOUS_SHA="$(cat "$MARKER_FILE" 2>/dev/null || true)"
  if [[ "$PREVIOUS_SHA" == "$TARGET_SHA" ]]; then
    echo "FRONTEND_DEPLOY_STATUS=UNCHANGED"
    exit 0
  fi
  if [[ "$PREVIOUS_SHA" =~ ^[0-9a-f]{40}$ ]] && git -C "$APP_DIR" cat-file -e "$PREVIOUS_SHA^{commit}" 2>/dev/null; then
    if git -C "$APP_DIR" diff --quiet "$PREVIOUS_SHA" "$TARGET_SHA" -- frontend deploy/deploy-frontend-vps.sh deploy/frontend-runtime-swap.sh .github/workflows/vps-frontend-deploy.yml; then
      echo "FRONTEND_DEPLOY_STATUS=NO_FRONTEND_CHANGES"
      exit 0
    fi
  fi
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RELEASE_DIR="/opt/algo-frontend-build-$TARGET_SHA-$$"
BACKUP_DIR=""
STAGE_DIR=""
MARKER_TMP=""
STOPPED=0
COMMITTED=0
WORKTREE_CREATED=0

cleanup() {
  local status=$? rollback_ok=1
  trap - EXIT
  if [[ "$status" -ne 0 && "$STOPPED" -eq 1 && "$COMMITTED" -eq 0 ]]; then
    echo "Frontend deploy failed; restoring complete previous runtime"
    if systemctl stop "$SERVICE" && frontend_rollback_runtime "$LIVE_DIR" "$STAGE_DIR" "$BACKUP_DIR"; then
      systemctl start "$SERVICE" || rollback_ok=0
    else
      rollback_ok=0
    fi
    if [[ "$rollback_ok" -ne 1 ]]; then
      echo "FRONTEND_ROLLBACK_FAILED; preserving staging and rollback artifacts" >&2
    fi
  fi
  if [[ "$rollback_ok" -eq 1 && -n "$STAGE_DIR" ]]; then rm -rf -- "$STAGE_DIR" || true; fi
  if [[ -n "$MARKER_TMP" ]]; then rm -f -- "$MARKER_TMP" || true; fi
  if [[ "$WORKTREE_CREATED" -eq 1 ]]; then
    cd "$APP_DIR"
    git worktree remove --force "$RELEASE_DIR" >/dev/null 2>&1 || echo "Temporary worktree cleanup pending" >&2
  fi
  if [[ "$status" -eq 0 && "$COMMITTED" -eq 1 ]]; then
    # Retain the last three complete rollback directories; never prune a failed partial rollback.
    find /opt -maxdepth 1 -type d -name 'algo-frontend-rollback-*' -printf '%T@ %p\n' | while IFS= read -r line; do
      old="${line#* }"
      if [[ -d "$old/node_modules" && ( -d "$old/next" || ( -d "$old/.next" && -f "$old/.rollback-complete" ) ) ]]; then
        printf '%s\n' "$line"
      fi
    done | sort -nr | tail -n +4 | cut -d' ' -f2- | while IFS= read -r old; do rm -rf -- "$old"; done || true
  fi
  exit "$status"
}
trap cleanup EXIT

echo "FRONTEND_DEPLOY_TARGET=$TARGET_SHA"
echo "FRONTEND_SERVICE_WORKDIR=$WORKING_DIR"
BACKUP_DIR="$(mktemp -d "/opt/algo-frontend-rollback-$STAMP-XXXXXX")"
STAGE_DIR="$(mktemp -d "$LIVE_DIR/.deploy-stage.XXXXXX")"
[[ "$(stat -c %d "$LIVE_DIR")" == "$(stat -c %d "$BACKUP_DIR")" ]] || {
  echo "Frontend rollback directory is on another filesystem" >&2; exit 1;
}
git -C "$APP_DIR" worktree add --detach "$RELEASE_DIR" "$TARGET_SHA"
WORKTREE_CREATED=1

# Reuse only runtime frontend environment files; never print their contents.
for env_name in .env .env.local .env.production .env.production.local; do
  if [[ -f "$LIVE_DIR/$env_name" ]]; then cp -p "$LIVE_DIR/$env_name" "$RELEASE_DIR/frontend/$env_name"; fi
done

cd "$RELEASE_DIR/frontend"
npm install --no-audit --no-fund
npm run build

# Stage the complete runtime surface before stopping Next.js. Missing optional
# files in the new revision retire stale old files; environment stays in place.
frontend_prepare_runtime "$RELEASE_DIR/frontend" "$STAGE_DIR" || {
  echo "Frontend runtime staging failed" >&2; exit 1;
}
systemctl stop "$SERVICE"
STOPPED=1
frontend_swap_runtime "$LIVE_DIR" "$STAGE_DIR" "$BACKUP_DIR"
# Verify exact staged build identity before service startup.
cmp -s "$LIVE_DIR/.next/BUILD_ID" "$RELEASE_DIR/frontend/.next/BUILD_ID"
cmp -s "$LIVE_DIR/package.json" "$RELEASE_DIR/frontend/package.json"
systemctl start "$SERVICE"

healthy=0
for attempt in $(seq 1 30); do
  if curl --fail --silent --show-error --connect-timeout 2 --max-time 5 http://127.0.0.1:3000/ >/dev/null \
    && curl --fail --silent --show-error --connect-timeout 2 --max-time 5 http://127.0.0.1:3000/errors >/dev/null; then
    healthy=1
    break
  fi
  sleep 2
done
if [[ "$healthy" -ne 1 ]]; then
  systemctl show "$SERVICE" -p ActiveState -p SubState -p MainPID -p NRestarts || true
  echo "Frontend HTTP health gate failed" >&2
  exit 1
fi

touch "$BACKUP_DIR/.rollback-complete"
MARKER_TMP="$(mktemp "${MARKER_FILE}.tmp.XXXXXX")"
printf '%s\n' "$TARGET_SHA" > "$MARKER_TMP"
chmod 0644 "$MARKER_TMP"
mv -f -- "$MARKER_TMP" "$MARKER_FILE"
COMMITTED=1
echo "FRONTEND_DEPLOY_STATUS=SUCCEEDED"
echo "FRONTEND_DEPLOY_SHA=$TARGET_SHA"
echo "FRONTEND_ROOT_HTTP=200"
echo "FRONTEND_ERRORS_HTTP=200"
systemctl show "$SERVICE" -p ActiveState -p SubState -p MainPID -p NRestarts || true
