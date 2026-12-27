#!/usr/bin/env bash
# Streamed from the approved GitHub checkout; never fetched again on the VPS.
set -Eeuo pipefail
FORCE_RESTART="${1:-false}"
EXPECTED_SHA="${2:-}"
RUN_ID="${3:-}"
if [[ ! "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ || ! "$FORCE_RESTART" =~ ^(true|false)$ || ! "$RUN_ID" =~ ^[0-9]+$ ]]; then
  printf 'DEPLOY_ABORTED_REMOTE_APPROVAL_INVALID\n' >&2
  exit 1
fi
printf 'REMOTE_DEPLOY_SCRIPT_STARTED\n'; touch "/tmp/algo-trading-deploy-${RUN_ID}.started"
APP_DIR="/opt/Algo-Trading"; if [[ ! -d "$APP_DIR/.git" ]]; then printf "DEPLOY_ABORTED: existing app directory is not a Git repository; refusing to delete or replace it\\n" >&2; exit 1; fi; cd "$APP_DIR"; printf "PRE_FETCH_DISK=\n"; df -h / /opt || true; printf "PRE_FETCH_DISK_USAGE_TOP_LEVEL=\n"; du -xhd1 / 2>/dev/null | sort -h || true; printf "PRE_FETCH_DISK_USAGE_APP=\n"; du -xhd2 /opt/Algo-Trading/backend 2>/dev/null | sort -h | tail -80 || true; printf "PRE_FETCH_LARGEST_FILES=\n"; find /opt/Algo-Trading/backend /var/log /var/lib /tmp -xdev -type f -printf "%s %p\\n" 2>/dev/null | sort -nr | head -80 || true; printf "PRE_FETCH_LIVE_DB_FILES=\n"; ls -lhS /opt/Algo-Trading/backend/backtest_market_data* 2>/dev/null || true; printf "PRE_FETCH_GIT=\n"; du -sh /opt/Algo-Trading/.git 2>/dev/null || true; printf "PRE_FETCH_JOURNAL=\n"; journalctl --disk-usage 2>/dev/null || true; printf "PRESERVE_MARKET_DATA=enabled; destructive cleanup skipped\n"; df -h / /opt;
# BEGIN GIT_FETCH_RETRY_HELPER
git_fetch_with_retry() {
  local attempt status output lower_output
  for attempt in 1 2 3; do
    printf "GIT_FETCH_ATTEMPT=%s/3 timeout=300s\\n" "$attempt"
    if output="$(timeout 300s git fetch origin main 2>&1)"; then
      printf "GIT_FETCH_SUCCESS attempt=%s\\n" "$attempt"
      return 0
    else
      status=$?
    fi
    lower_output="${output,,}"
    if [[ "$lower_output" == *"could not resolve host"* || "$lower_output" == *"could not resolve proxy"* || "$lower_output" == *"temporary failure in name resolution"* ]]; then
      printf "GIT_FETCH_FAILED attempt=%s status=%s reason=transient_dns\\n" "$attempt" "$status" >&2
    elif [[ "$status" -eq 124 || "$lower_output" == *"rpc failed"* || "$lower_output" == *"curl 56"* || "$lower_output" == *"early eof"* || "$lower_output" == *"connection reset"* || "$lower_output" == *"timed out"* || "$lower_output" == *"remote end hung up"* ]]; then
      printf "GIT_FETCH_FAILED attempt=%s status=%s reason=transient_transport\\n" "$attempt" "$status" >&2
    else
      printf "GIT_FETCH_FAILED attempt=%s status=%s reason=non_retryable\\n" "$attempt" "$status" >&2
      return "$status"
    fi
    if [[ "$attempt" -lt 3 ]]; then sleep "$((attempt * 10))"; fi
  done
  printf "DEPLOY_ABORTED_GIT_FETCH_FAILED: merge not attempted\\n" >&2
  return 1
}
# END GIT_FETCH_RETRY_HELPER
git_fetch_with_retry || exit 1
# NSE/FAOP/77356: protect the full regular derivatives window through 15:45 IST.
# BEGIN EXACT_RELEASE_GUARD
verify_approved_target() {
  local expected="$1" remote checkout dirty
  [[ "$expected" =~ ^[0-9a-f]{40}$ ]] || { printf 'DEPLOY_ABORTED_APPROVAL_SHA_INVALID\n' >&2; return 1; }
  remote="$(git rev-parse --verify 'refs/remotes/origin/main^{commit}')" || return 1
  if [[ "$remote" != "$expected" ]]; then
    printf 'DEPLOY_ABORTED_MAIN_MOVED expected=%s actual=%s\n' "$expected" "$remote" >&2
    return 1
  fi
  checkout="$(git rev-parse --verify HEAD)" || return 1
  dirty="$(git status --porcelain --untracked-files=no)" || return 1
  if [[ -n "$dirty" ]] || ! git merge-base --is-ancestor "$checkout" "$expected"; then
    printf 'DEPLOY_ABORTED_DIRTY_OR_DIVERGED_WORKTREE\n' >&2
    return 1
  fi
}
read_rollback_target() {
  local marker="$1" expected="$2" previous
  if [[ ! -f "$marker" || -L "$marker" ]]; then
    printf 'DEPLOY_ABORTED_ROLLBACK_MARKER_UNAVAILABLE\n' >&2
    return 1
  fi
  previous="$(cat "$marker")" || return 1
  if [[ ! "$previous" =~ ^[0-9a-f]{40}$ ]] || ! git cat-file -e "$previous^{commit}" 2>/dev/null ||
     ! git merge-base --is-ancestor "$previous" "$expected"; then
    printf 'DEPLOY_ABORTED_ROLLBACK_TARGET_INVALID\n' >&2
    return 1
  fi
  printf '%s\n' "$previous"
}
verify_orders_off() {
  # Order safety is independent of data readiness. A closed-session
  # absent IV runtime may be healthy-cold OR demonstrably disconnected.
  # Never infer OFF from HTTP status, market closure or a missing worker alone.
  local iv_status common_status live_status classification
  if ! iv_status="$(curl --fail --silent --show-error --connect-timeout 2 --max-time 15 http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/status)"; then
    printf 'DEPLOY_ABORTED_ORDERS_OFF_UNVERIFIED reason=IV_STATUS_HTTP\n' >&2
    return 1
  fi
  if ! classification="$(printf '%s' "$iv_status" | python3 -c '
import json, sys
d = json.load(sys.stdin)
if not (isinstance(d, dict) and d.get("status") == "ok" and d.get("orders_enabled") is False and "runtime" in d):
    sys.exit(1)
runtime, health, state = d["runtime"], d.get("runner_health"), d.get("runner_status")
if isinstance(runtime, dict) and runtime.get("orders_enabled") is False:
    print("ACTIVE_RUNTIME")
elif (runtime is None and d.get("market_open") is False
      and isinstance(health, dict) and health.get("status") == state
      and health.get("worker_alive") is False):
    if state in ("STARTING_SHARED_RUNNER", "WAITING_FOR_OPTION_BOOTSTRAP", "SHARED_RUNNER_CONNECTING", "STARTING_IV_RUNTIME") and health.get("degraded") is False:
        print("CLOSED_RUNTIME_ABSENT")
    elif state == "SHARED_RUNNER_DISCONNECTED" and health.get("degraded") is True and health.get("shared_runner_ready") is False:
        print("CLOSED_RUNTIME_DISCONNECTED")
    else:
        sys.exit(1)
else:
    sys.exit(1)
' 2>/dev/null)"; then
    printf 'DEPLOY_ABORTED_ORDERS_OFF_UNVERIFIED reason=IV_STATUS_CONTRACT\n' >&2
    return 1
  fi
  if ! common_status="$(curl --fail --silent --show-error --connect-timeout 2 --max-time 15 http://127.0.0.1:8000/api/v1/market-data/common-feed-health)" ||
     ! printf '%s' "$common_status" | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if isinstance(d,dict) and d.get("status")=="success" and d.get("owner")=="SharedIndexMarketDataRunner" and d.get("live_orders")=="OFF" else 1)' 2>/dev/null; then
    printf 'DEPLOY_ABORTED_ORDERS_OFF_UNVERIFIED reason=COMMON_FEED_OFF_CONTRACT\n' >&2
    return 1
  fi
  if [[ "$classification" == "CLOSED_RUNTIME_DISCONNECTED" ]]; then
    # Require live-health to independently confirm market closure,
    # OFF and matching socket evidence. A stale/error snapshot or
    # unknown startup failure MUST NOT qualify for this mode.
    if ! live_status="$(curl --fail --silent --show-error --connect-timeout 2 --max-time 15 http://127.0.0.1:8000/api/v1/market-data/live-health)" ||
       ! printf '%s\0%s\0%s' "$iv_status" "$common_status" "$live_status" | python3 -c '
import json, math, sys

def require(value):
    if not value:
        sys.exit(1)

def fresh(payload):
    meta = payload.get("_snapshot_cache")
    if not isinstance(meta, dict) or meta.get("stale") is not False:
        return False
    age = meta.get("age_seconds")
    return type(age) in (int, float) and math.isfinite(age) and 0 <= age <= 5

def groups(payload, key):
    values = payload.get(key)
    require(isinstance(values, list) and all(isinstance(x, str) and x for x in values))
    require(len(set(values)) == len(values))
    return set(values)

iv, common, live = map(json.loads, sys.stdin.buffer.read().split(b"\0"))
require(isinstance(live, dict) and live.get("status") == "success"
        and live.get("market_session") == "CLOSED" and live.get("feed_status") == "CLOSED"
        and live.get("live_orders") == "OFF" and fresh(live) and fresh(common))
shared = iv.get("shared_runner")
require(isinstance(shared, dict) and shared.get("enabled") is True
        and "last_error" in shared and shared["last_error"] is None
        and shared.get("initial_option_bootstrap_done") is False
        and iv.get("shared_runner_connected") is False and iv.get("shared_runner_ready") is False)
ws = shared.get("lifecycle", {}).get("shared_websocket")
cf = common.get("feed")
lf = live.get("runtime_feed")
require(all(isinstance(x, dict) for x in (ws, cf, lf))
        and common.get("initialized") is True and lf.get("initialized") is True
        and lf.get("status") == "CLOSED")
required = groups(ws, "required_socket_groups")
require(bool(required) and required == groups(cf, "required_socket_groups"))
connected = groups(ws, "connected_groups")
disconnected = groups(ws, "disconnected_groups")
missing = required - connected
require(bool(missing) and missing <= disconnected and not (connected & disconnected))
for feed in (cf, lf):
    require(groups(feed, "connected_groups") == connected
            and groups(feed, "disconnected_groups") == disconnected)
    failures = feed.get("connect_failures")
    require(type(failures) is int and failures > 0)
' 2>/dev/null; then
      printf 'DEPLOY_ABORTED_ORDERS_OFF_UNVERIFIED reason=CLOSED_DISCONNECT_EVIDENCE\n' >&2
      return 1
    fi
    printf 'DEPLOY_FEED_READINESS=DEGRADED_CLOSED_SESSION; orders OFF independently verified\n'
  fi
  printf 'ORDERS_OFF_VERIFIED=true mode=%s\n' "$classification"
}
read_service_identity() {
  local raw active="" pid="" start="" key value
  raw="$(systemctl show algo-trading.service -p ActiveState -p MainPID -p ExecMainStartTimestampMonotonic)" || return 1
  while IFS='=' read -r key value; do
    case "$key" in
      ActiveState) active="$value";;
      MainPID) pid="$value";;
      ExecMainStartTimestampMonotonic) start="$value";;
    esac
  done <<< "$raw"
  if [[ "$active" != "active" || ! "$pid" =~ ^[1-9][0-9]{0,9}$ || ! "$start" =~ ^[1-9][0-9]{0,17}$ ]]; then
    printf 'DEPLOY_ABORTED_SERVICE_IDENTITY_INVALID\n' >&2
    return 1
  fi
  printf '%s %s\n' "$pid" "$start"
}
publish_runtime_marker() {
  local marker="$1" expected="$2" before="$3" after="$4" before_pid before_start after_pid after_start tmp dirty
  [[ "$expected" =~ ^[0-9a-f]{40}$ && "$before" =~ ^[1-9][0-9]{0,9}\ [1-9][0-9]{0,17}$ && "$after" =~ ^[1-9][0-9]{0,9}\ [1-9][0-9]{0,17}$ ]] || return 1
  read -r before_pid before_start <<< "$before"
  read -r after_pid after_start <<< "$after"
  dirty="$(git status --porcelain --untracked-files=no)" || return 1
  if [[ -n "$dirty" || "$(git rev-parse --verify HEAD)" != "$expected" ]] || (( 10#$after_start <= 10#$before_start )); then
    printf 'DEPLOY_ABORTED_RUNTIME_RESTART_OR_CHECKOUT_UNVERIFIED\n' >&2
    return 1
  fi
  # The marker is only advanced after post-restart health and orders
  # OFF checks, and a strictly newer systemd service start identity.
  tmp="$(mktemp "${marker}.tmp.XXXXXX")" || return 1
  if ! printf '%s\n' "$expected" > "$tmp" || ! chmod 0644 "$tmp" || ! mv -f -- "$tmp" "$marker"; then
    rm -f -- "$tmp"
    printf 'DEPLOY_ABORTED_RUNTIME_MARKER_WRITE_FAILED\n' >&2
    return 1
  fi
  printf 'RUNTIME_DEPLOYED_SHA=%s\n' "$expected"
}
# END EXACT_RELEASE_GUARD
DEPLOYED_SHA_FILE="/opt/algo-trading-runtime-deployed.sha"
verify_approved_target "$EXPECTED_SHA" || exit 1
PREVIOUS_DEPLOYED_SHA="$(read_rollback_target "$DEPLOYED_SHA_FILE" "$EXPECTED_SHA")" || exit 1
verify_orders_off || exit 1
PRE_RESTART_IDENTITY="$(read_service_identity)" || exit 1
IST_HHMM="$(TZ=Asia/Kolkata date +%H%M)"
IST_HHMM_NUM=$((10#$IST_HHMM))
IST_DOW="$(TZ=Asia/Kolkata date +%u)"
if [[ "$FORCE_RESTART" != "true" && "$IST_DOW" -le 5 && "$IST_HHMM_NUM" -ge 915 && "$IST_HHMM_NUM" -lt 1545 ]]; then
  printf 'DEPLOY_DEFERRED_MARKET_HOURS=IST_%s; checkout unchanged\n' "$IST_HHMM"
  printf 'RUNTIME_DEPLOY_PENDING_SHA=%s\n' "$EXPECTED_SHA"
  exit 0
fi
if ! git merge --ff-only "$EXPECTED_SHA"; then
  printf 'DEPLOY_ABORTED_DIRTY_OR_DIVERGED_WORKTREE\n' >&2
  exit 1
fi
TARGET_DEPLOY_COMMIT="$(git rev-parse HEAD)"
if [[ "$TARGET_DEPLOY_COMMIT" != "$EXPECTED_SHA" ]]; then
  printf 'DEPLOY_ABORTED_CHECKOUT_SHA_MISMATCH\n' >&2
  exit 1
fi
printf 'CHECKOUT_SHA=%s\n' "$TARGET_DEPLOY_COMMIT"
CHANGED_FILES="$(git diff --name-only "$PREVIOUS_DEPLOYED_SHA" "$TARGET_DEPLOY_COMMIT")" || exit 1; printf "CHANGED_FILES_SINCE_LAST_RUNTIME_DEPLOY=\\n%s\\n" "$CHANGED_FILES"; RUNTIME_CHANGE=false; DEPLOY_DEFERRED=false; while IFS= read -r changed; do case "$changed" in backend/*|deploy/algo-trading.service|deploy/bootstrap-vps.sh) RUNTIME_CHANGE=true; break;; esac; done <<< "$CHANGED_FILES"; printf "RUNTIME_CHANGE=%s\\n" "$RUNTIME_CHANGE"; ROLLBACK_ARMED=false; rollback_on_failure() { local exit_status=$?; trap - EXIT; if [[ "$exit_status" -ne 0 && "$ROLLBACK_ARMED" == "true" && "$DEPLOY_DEFERRED" != "true" ]]; then printf "DEPLOY_FAILED_ROLLBACK_START previous=%s\\n" "$PREVIOUS_DEPLOYED_SHA" >&2; if bash "$APP_DIR/deploy/rollback-vps.sh" "$PREVIOUS_DEPLOYED_SHA"; then printf "DEPLOY_ROLLBACK_OK\\n" >&2; else printf "DEPLOY_ROLLBACK_FAILED: VPS requires manual recovery\\n" >&2; fi; fi; exit "$exit_status"; }; trap rollback_on_failure EXIT; RUNTIME_RESTARTED=false; if [[ "$FORCE_RESTART" == "true" ]]; then printf "FORCE_RESTART=true\n"; printf "RUNTIME_BEFORE_RESTART=\n"; curl --fail --silent --show-error --connect-timeout 2 --max-time 8 http://127.0.0.1:8000/api/v1/market-data/runtime/health || true; printf "SERVICE_MEMORY_BEFORE_RESTART=\n"; systemctl show algo-trading.service -p MainPID -p MemoryCurrent -p MemoryPeak -p NRestarts -p ActiveState -p SubState || true; ROLLBACK_ARMED=true; bash deploy/bootstrap-vps.sh --expected-sha "$EXPECTED_SHA"; RUNTIME_RESTARTED=true; elif [[ "$RUNTIME_CHANGE" != "true" ]]; then printf "DEPLOY_NO_RUNTIME_CHANGE_NO_RESTART=true\n"; else printf "RUNTIME_BEFORE_RESTART=\n"; curl --fail --silent --show-error --connect-timeout 2 --max-time 8 http://127.0.0.1:8000/api/v1/market-data/runtime/health || true; printf "SERVICE_MEMORY_BEFORE_RESTART=\n"; systemctl show algo-trading.service -p MainPID -p MemoryCurrent -p MemoryPeak -p NRestarts -p ActiveState -p SubState || true; ROLLBACK_ARMED=true; bash deploy/bootstrap-vps.sh --expected-sha "$EXPECTED_SHA"; RUNTIME_RESTARTED=true; fi; printf "DEPLOY_COMMIT="; git rev-parse --short HEAD; printf "SERVICE="; systemctl is-active algo-trading.service; printf "SMTP_CONFIG_STATUS=\n"; cd "$APP_DIR/backend"; for key in EMAIL_ENABLED EMAIL_SMTP_HOST EMAIL_SMTP_PORT EMAIL_SMTP_USERNAME EMAIL_SMTP_PASSWORD EMAIL_FROM_ADDRESS EMAIL_SMTP_STARTTLS EMAIL_SMTP_SSL; do if grep -q "^${key}=" .env 2>/dev/null; then printf "%s=SET\n" "$key"; else printf "%s=NOT_SET\n" "$key"; fi; done; printf "HEALTH_RETRY=\n"; if ! bash "$APP_DIR/deploy/vps-health-gate.sh" "http://127.0.0.1:8000/health" "HEALTH" 12 8 2; then printf "VPS_HEALTH_GATE_FAILED\n" >&2; systemctl show algo-trading.service -p ActiveState -p SubState -p MainPID -p NRestarts -p MemoryCurrent -p MemoryPeak >&2 || true; printf "API_LISTENERS\\n" >&2; ss -ltnp "( sport = :8000 )" >&2 || true; printf "SERVICE_STATUS\\n" >&2; systemctl status algo-trading.service --no-pager -l >&2 | python3 "$APP_DIR/deploy/redact-sensitive-logs.py" || true; printf "RECENT_SERVICE_LOGS\\n" >&2; journalctl -u algo-trading.service --since "30 minutes ago" --no-pager -n 160 >&2 | python3 "$APP_DIR/deploy/redact-sensitive-logs.py" || true; printf "PROCESS_PRESSURE\\n" >&2; uptime >&2; free -h >&2; ps -eo pid,ppid,stat,etime,%cpu,%mem,rss,cmd --sort=-rss | head -30 | python3 "$APP_DIR/deploy/redact-sensitive-logs.py" >&2 || true; exit 1; fi; printf "POST_RESTART_WARMUP_WAIT=30s\\n"; sleep 30; printf "LIVE_DATA_HEALTH_RETRY=\n"; if ! bash "$APP_DIR/deploy/vps-health-gate.sh" "http://127.0.0.1:8000/api/v1/market-data/live-health" "LIVE_DATA_HEALTH" 12 8 2; then printf "VPS_LIVE_DATA_HEALTH_GATE_FAILED\n" >&2; systemctl show algo-trading.service -p ActiveState -p SubState -p MainPID -p NRestarts >&2 || true; exit 1; fi; verify_orders_off || exit 1; if [[ "$RUNTIME_RESTARTED" == "true" ]]; then POST_RESTART_IDENTITY="$(read_service_identity)" || exit 1; publish_runtime_marker "$DEPLOYED_SHA_FILE" "$EXPECTED_SHA" "$PRE_RESTART_IDENTITY" "$POST_RESTART_IDENTITY" || exit 1; elif [[ "$TARGET_DEPLOY_COMMIT" == "$PREVIOUS_DEPLOYED_SHA" ]]; then printf "RUNTIME_ALREADY_DEPLOYED_SHA=%s\n" "$PREVIOUS_DEPLOYED_SHA"; else printf "RUNTIME_DEPLOY_PENDING_SHA=%s\n" "$TARGET_DEPLOY_COMMIT"; fi; printf "\n"; printf "COMMON_FEED_HEALTH=\n"; curl --fail --silent --show-error --connect-timeout 2 --max-time 8 http://127.0.0.1:8000/api/v1/market-data/common-feed-health || true; printf "\nRUNTIME_HEALTH_DIAGNOSTICS=\n"; curl --fail --silent --show-error --connect-timeout 2 --max-time 12 http://127.0.0.1:8000/api/v1/market-data/runtime/health || true; printf "\nSERVER_DIAGNOSTICS=\\n"; uptime; printf "MEMORY=\\n"; free -h; printf "SWAP=\\n"; swapon --show --bytes || true; printf "DISK=\\n"; df -h / /opt; printf "DISK_USAGE_TOP_LEVEL=\\n"; du -xhd1 / 2>/dev/null | sort -h || true; printf "DISK_USAGE_APP=\\n"; du -xhd2 /opt/Algo-Trading/backend 2>/dev/null | sort -h | tail -80 || true; printf "DISK_LARGEST_FILES=\\n"; find /opt/Algo-Trading/backend /var/log /var/lib /tmp -xdev -type f -printf "%s %p\\\\n" 2>/dev/null | sort -nr | head -80 || true; printf "LIVE_DB_FILES=\\n"; ls -lhS /opt/Algo-Trading/backend/backtest_market_data* 2>/dev/null || true; printf "DISK_GIT=\\n"; du -sh /opt/Algo-Trading/.git 2>/dev/null || true; printf "DISK_JOURNAL=\\n"; journalctl --disk-usage 2>/dev/null || true; printf "VMSTAT=\\n"; vmstat 1 2; printf "LOAD=\\n"; cat /proc/loadavg; printf "SERVICE_MEMORY=\\n"; systemctl show algo-trading.service -p MemoryCurrent -p MemoryPeak -p NRestarts -p ActiveState -p SubState -p OOMPolicy -p MemoryHigh -p MemoryMax; printf "KERNEL_MEMORY_EVENTS=\\n"; journalctl -k --no-pager -b | grep -Ei "oom|out of memory|killed process|memory cgroup|systemd-oomd" | tail -80 || true; printf "SYSTEMD_FAILURES=\\n"; systemctl --failed --no-pager || true; printf "PROCESS_TREE=\\n"; ps -eo pid,ppid,stat,etime,%cpu,%mem,rss,vsz,cmd --sort=-rss | head -40 || true; printf "SERVICE_CGROUP_PROCS=\\n"; systemctl status algo-trading.service --no-pager -l | python3 "$APP_DIR/deploy/redact-sensitive-logs.py" || true; printf "SERVICE_RECENT=\\n"; journalctl -u algo-trading.service --since "2 hours ago" --no-pager -n 160 | python3 "$APP_DIR/deploy/redact-sensitive-logs.py" || true
