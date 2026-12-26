#!/usr/bin/env bash
set -Eeuo pipefail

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
    if git -C "$APP_DIR" diff --quiet "$PREVIOUS_SHA" "$TARGET_SHA" -- frontend deploy/deploy-frontend-vps.sh .github/workflows/vps-frontend-deploy.yml; then
      echo "FRONTEND_DEPLOY_STATUS=NO_FRONTEND_CHANGES"
      exit 0
    fi
  fi
fi

exec 9>/run/lock/algo-frontend-deploy.lock
flock -n 9 || { echo "Another frontend deployment is running" >&2; exit 1; }

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RELEASE_DIR="/opt/algo-frontend-build-$TARGET_SHA"
BACKUP_DIR="/opt/algo-frontend-rollback-$STAMP"
NEW_DIST="$LIVE_DIR/.next.new-$TARGET_SHA"
NEW_MODULES="$LIVE_DIR/node_modules.new-$TARGET_SHA"
OLD_DIST="$LIVE_DIR/.next"
OLD_MODULES="$LIVE_DIR/node_modules"
DIST_BACKED_UP=0
MODULES_BACKED_UP=0
SWAPPED=0
STOPPED=0

cleanup() {
  local status=$?
  if [[ "$status" -ne 0 && "$SWAPPED" -eq 1 ]]; then
    echo "Frontend health gate failed; rolling back previous frontend runtime"
    systemctl stop "$SERVICE" || true
    if [[ "$DIST_BACKED_UP" -eq 1 ]]; then
      rm -rf "$LIVE_DIR/.next"
      if [[ -d "$BACKUP_DIR/next" ]]; then mv "$BACKUP_DIR/next" "$OLD_DIST"; fi
    fi
    if [[ "$MODULES_BACKED_UP" -eq 1 ]]; then
      rm -rf "$LIVE_DIR/node_modules"
      if [[ -d "$BACKUP_DIR/node_modules" ]]; then mv "$BACKUP_DIR/node_modules" "$OLD_MODULES"; fi
    fi
    if [[ "$STOPPED" -eq 1 ]]; then systemctl start "$SERVICE" || true; fi
  fi
  rm -rf "$NEW_DIST" "$NEW_MODULES"
  if [[ -d "$RELEASE_DIR" ]]; then cd "$APP_DIR"; git worktree remove --force "$RELEASE_DIR" >/dev/null 2>&1 || rm -rf "$RELEASE_DIR"; git worktree prune; fi
  if [[ "$status" -eq 0 ]]; then
    # Keep the previous build and dependency tree as a manual rollback point.
    find /opt -maxdepth 1 -type d -name 'algo-frontend-rollback-*' -printf '%T@ %p\n' | sort -nr | tail -n +4 | cut -d' ' -f2- | while IFS= read -r old; do rm -rf "$old"; done
  fi
  exit "$status"
}
trap cleanup EXIT

echo "FRONTEND_DEPLOY_TARGET=$TARGET_SHA"
echo "FRONTEND_SERVICE_WORKDIR=$WORKING_DIR"
mkdir -p "$BACKUP_DIR"
git -C "$APP_DIR" worktree add --detach "$RELEASE_DIR" "$TARGET_SHA"

# Reuse only runtime frontend environment files; never print their contents.
for env_name in .env .env.local .env.production .env.production.local; do
  if [[ -f "$LIVE_DIR/$env_name" ]]; then cp -p "$LIVE_DIR/$env_name" "$RELEASE_DIR/frontend/$env_name"; fi
done

cd "$RELEASE_DIR/frontend"
npm install --no-audit --no-fund
npm run build

[[ -d "$RELEASE_DIR/frontend/.next" ]] || { echo "Next.js build output missing" >&2; exit 1; }
[[ -d "$RELEASE_DIR/frontend/node_modules" ]] || { echo "Frontend node_modules missing after install" >&2; exit 1; }

# Prepare same-filesystem replacements before stopping the currently serving frontend.
rm -rf "$NEW_DIST" "$NEW_MODULES"
cp -a "$RELEASE_DIR/frontend/.next" "$NEW_DIST"
cp -a "$RELEASE_DIR/frontend/node_modules" "$NEW_MODULES"

systemctl stop "$SERVICE"
STOPPED=1
SWAPPED=1
if [[ -d "$OLD_DIST" ]]; then mv "$OLD_DIST" "$BACKUP_DIR/next"; DIST_BACKED_UP=1; fi
if [[ -d "$OLD_MODULES" ]]; then mv "$OLD_MODULES" "$BACKUP_DIR/node_modules"; MODULES_BACKED_UP=1; fi
mv "$NEW_DIST" "$OLD_DIST"
mv "$NEW_MODULES" "$OLD_MODULES"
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
  systemctl --no-pager --full status "$SERVICE" || true
  journalctl -u "$SERVICE" -n 80 --no-pager || true
  echo "Frontend HTTP health gate failed" >&2
  exit 1
fi

MARKER_TMP="$(mktemp "${MARKER_FILE}.tmp.XXXXXX")"
printf '%s\n' "$TARGET_SHA" > "$MARKER_TMP"
chmod 0644 "$MARKER_TMP"
mv -f -- "$MARKER_TMP" "$MARKER_FILE"
echo "FRONTEND_DEPLOY_STATUS=SUCCEEDED"
echo "FRONTEND_DEPLOY_SHA=$TARGET_SHA"
echo "FRONTEND_ROOT_HTTP=200"
echo "FRONTEND_ERRORS_HTTP=200"
systemctl show "$SERVICE" -p ActiveState -p SubState -p MainPID -p NRestarts
