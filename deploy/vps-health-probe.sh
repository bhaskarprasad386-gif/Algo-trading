#!/usr/bin/env bash
# Runner-side read-only health probe, streamed to the verified VPS.
set -euo pipefail
printf '%s' "$VPS_KEY" | base64 --decode > /tmp/vps_key
chmod 600 /tmp/vps_key
mkdir -p ~/.ssh
: "${VPS_KNOWN_HOSTS:?Verified host key required}"
chmod 700 ~/.ssh
printf '%s\n' "$VPS_KNOWN_HOSTS" > ~/.ssh/known_hosts || exit 1
chmod 600 ~/.ssh/known_hosts || exit 1
ssh-keygen -F "$VPS_HOST" -f ~/.ssh/known_hosts >/dev/null || exit 1
printf '%s\n' "Host *" "  StrictHostKeyChecking yes" "  GlobalKnownHostsFile /dev/null" "  UpdateHostKeys no" > ~/.ssh/config || exit 1
chmod 600 ~/.ssh/config || exit 1
echo "SSH_PINNED_HOST_KEY_READY"

set +e
ssh -i /tmp/vps_key -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10 "$VPS_USER@$VPS_HOST" 'bash -s' <<'REMOTE' 2> >(python3 deploy/redact-sensitive-logs.py | tee /tmp/vps-ssh-stderr.txt >&2) | python3 deploy/redact-sensitive-logs.py | tee /tmp/vps-health-probe.txt
set -u
echo "=== HOST ==="
echo "HOST=$(hostname)"
echo "USER=$(id -un)"

echo "=== APP DIR ==="
if [ -d /opt/Algo-Trading/.git ]; then
  echo "APP_DIR_OK"
  echo "COMMIT=$(git -C /opt/Algo-Trading rev-parse --short HEAD 2>/dev/null || true)"
  checkout_sha=$(git -C /opt/Algo-Trading rev-parse HEAD 2>/dev/null || true)
  runtime_sha=$(cat /opt/algo-trading-runtime-deployed.sha 2>/dev/null || true)
  [[ "$checkout_sha" =~ ^[0-9a-f]{40}$ ]] || checkout_sha=UNKNOWN
  [[ "$runtime_sha" =~ ^[0-9a-f]{40}$ ]] || runtime_sha=UNKNOWN
  echo "CHECKOUT_SHA=$checkout_sha"
  echo "RUNTIME_DEPLOYED_SHA=$runtime_sha"
  git -C /opt/Algo-Trading status --short --branch 2>/dev/null || true
else
  echo "APP_DIR_MISSING"
fi

echo "=== ENV ==="
if [ -f /opt/Algo-Trading/backend/.env ]; then
  echo "ENV_OK"
else
  echo "ENV_MISSING"
fi

echo "=== RUNTIME SNAPSHOT ==="
common_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/common_body -w "%{http_code}" http://127.0.0.1:8000/api/v1/market-data/common-feed-health 2>/dev/null || true)
echo "COMMON_FEED_HEALTH_HTTP=$common_code"
if [ "$common_code" != "000" ]; then
  cat /tmp/common_body || true
  echo
fi

runtime_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/runtime_body -w "%{http_code}" http://127.0.0.1:8000/api/v1/market-data/runtime/health 2>/dev/null || true)
echo "RUNTIME_HEALTH_HTTP=$runtime_code"
if [ "$runtime_code" != "000" ]; then
  cat /tmp/runtime_body || true
  echo
fi

live_health_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/live_health_body -w "%{http_code}" http://127.0.0.1:8000/api/v1/market-data/live-health 2>/dev/null || true)
echo "LIVE_HEALTH_HTTP=$live_health_code"
if [ "$live_health_code" != "000" ]; then
  cat /tmp/live_health_body || true
  echo
fi

echo "=== IV SCANNER DURABLE DATA ==="
iv_status_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/iv_status_body -w "%{http_code}" http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/status 2>/dev/null || true)
echo "IV_STATUS_HTTP=$iv_status_code"
if [ "$iv_status_code" != "000" ]; then
  IV_STATUS_HTTP="$iv_status_code" python3 - <<'PY'
import json
import os
from pathlib import Path
try:
    payload = json.loads(Path("/tmp/iv_status_body").read_text())
except Exception as exc:
    print(f"IV_STATUS_PARSE_ERROR={type(exc).__name__}")
    payload = {}
if not isinstance(payload, dict):
    payload = {}
runtime = payload.get("runtime") if isinstance(payload.get("runtime"), dict) else {}
print(f"IV_DESIRED_STATE={payload.get('desired_state', 'UNKNOWN')}")
print(f"IV_RUNNER_STATUS={payload.get('runner_status', 'UNKNOWN')}")
print(f"IV_ORDERS_ENABLED={payload.get('orders_enabled', 'UNKNOWN')}")
# Keep the evidence allowlisted: no raw broker message, token, or payload.
def iv_broker_evidence(payload, observed_ns, http_status):
    import re
    from datetime import datetime, date, time
    from zoneinfo import ZoneInfo

    def obj(value):
        return value if isinstance(value, dict) else {}

    def integer(value):
        return value if type(value) is int and value >= 0 else None

    def enum(value, allowed):
        return value if isinstance(value, str) and value in allowed else None

    def iso_expiry(value):
        if not isinstance(value, str):
            return None
        try:
            parsed = date.fromisoformat(value)
        except ValueError:
            return None
        return value if parsed.isoformat() == value else None

    rt = obj(payload.get("runtime"))
    worker = obj(rt.get("broker_iv"))
    chains = obj(worker.get("chains"))
    option_chains = obj(rt.get("option_chains"))
    websocket = obj(obj(obj(payload.get("shared_runner")).get("lifecycle")).get("shared_websocket"))
    groups = {"3:0", "3:1", "3:2"}
    def exact_groups(value):
        return isinstance(value, (list, tuple)) and len(value) == 3 and all(isinstance(v, str) for v in value) and set(value) == groups

    cadence = worker.get("cadence_seconds")
    max_age = worker.get("max_age_seconds")
    valid_cadence = (
        type(cadence) in (int, float) and 15 <= cadence <= 120
        and type(max_age) in (int, float) and cadence <= max_age <= 180
    )
    ist = datetime.fromtimestamp(observed_ns / 1_000_000_000, ZoneInfo("Asia/Kolkata"))
    # Clock-window check only, not an exchange holiday/session calendar.
    regular_window = ist.weekday() < 5 and time(9, 15) <= ist.time() <= time(15, 30)
    global_checks = {
        "status_ok": http_status == "200" and payload.get("status") == "ok",
        "market_open": payload.get("market_open") is True,
        "orders_off": payload.get("orders_enabled") is False,
        "scanner_on": payload.get("desired_state") == "ON",
        "runtime_running": rt.get("status") == "RUNNING",
        "shared_ready": payload.get("shared_runner_ready") is True and payload.get("shared_runner_connected") is True,
        "three_socket_groups": exact_groups(websocket.get("required_socket_groups")) and exact_groups(websocket.get("connected_groups")),
        "broker_worker_running": worker.get("status") == "RUNNING" and worker.get("source") == "ANGEL_ONE_OPTION_GREEKS",
        "no_callback_rest": integer(worker.get("rest_calls_from_websocket_callback")) == 0,
        "valid_cadence": valid_cadence,
    }
    result = {"observed_at_ns": observed_ns, "observed_ist": ist.isoformat(),
              "regular_weekday_window": regular_window,
              "cadence_seconds": cadence if valid_cadence else None,
              "max_age_seconds": max_age if valid_cadence else None,
              "checks": global_checks, "chains": {}}
    for stream, underlying, expected in (("NIFTY_WEEKLY", "NIFTY", 26), ("BANKNIFTY_MONTHLY", "BANKNIFTY", 22)):
        chain = obj(chains.get(stream))
        universe = obj(option_chains.get(stream))
        selected = iso_expiry(obj(universe.get("expiry_selection")).get("selected_expiry"))
        expiry = iso_expiry(chain.get("expiry"))
        capture = integer(chain.get("captured_at_ns"))
        last_success = integer(chain.get("last_success_at_ns"))
        last_attempt = integer(chain.get("last_attempt_at_ns"))
        counts = {field: integer(chain.get(field)) for field in (
            "expected_contracts", "fresh_contracts", "available_contracts", "missing_contracts",
            "response_rows", "consecutive_failures")}
        status = enum(chain.get("status"), {"LIVE", "PARTIAL", "PARTIAL_LAST_KNOWN", "LAST_KNOWN", "WAITING", "ERROR", "DEGRADED"})
        category = enum(chain.get("error_category"), {"BROKER_NO_DATA", "NETWORK_ERROR", "AUTH_ERROR", "BROKER_OR_PARSER_ERROR", "INCOMPLETE_BROKER_CHAIN"})
        code = chain.get("broker_error_code")
        code = code if isinstance(code, str) and re.fullmatch(r"AB[0-9]{4}", code) else None
        checks = {
            "identity": chain.get("underlying") == underlying and expiry is not None and expiry == selected and date.fromisoformat(expiry) >= ist.date(),
            "roster": integer(universe.get("universe_tokens")) == expected and counts["expected_contracts"] == expected,
            "complete_fresh_coverage": counts["fresh_contracts"] == counts["available_contracts"] == expected and counts["missing_contracts"] == 0,
            "live": status == "LIVE" and chain.get("source") == "ANGEL_ONE",
            "capture_fresh": bool(valid_cadence and capture is not None and 0 < capture <= observed_ns and observed_ns - capture <= max_age * 1_000_000_000),
            "completed_success": capture is not None and capture == last_success and last_attempt is not None and 0 < last_attempt <= capture and chain.get("request_in_flight") is False,
            "no_failure": counts["consecutive_failures"] == 0 and chain.get("error_category") is None and chain.get("error") is None and chain.get("broker_error_code") in (None, ""),
            "response_rows": counts["response_rows"] is not None and counts["response_rows"] >= expected,
        }
        result["chains"][stream] = {
            "status": status, "expiry": expiry, "selected_expiry": selected,
            "error_category": category, "broker_error_code": code,
            "request_in_flight": chain.get("request_in_flight") if type(chain.get("request_in_flight")) is bool else None,
            "captured_at_ns": capture, "last_success_at_ns": last_success, "last_attempt_at_ns": last_attempt,
            **counts, "checks": checks,
        }
    coverage_pass = all(global_checks.values()) and all(
        all(c["checks"].values()) for c in result["chains"].values()
    )
    # The status API uses the exchange-session calendar. A weekday
    # clock window alone cannot prove an exchange holiday is open.
    result["sample_status"] = "OFF_MARKET_WINDOW" if not regular_window or payload.get("market_open") is False else ("PASS" if coverage_pass else "NOT_READY")
    return result

import time
print("IV_BROKER_EVIDENCE=" + json.dumps(iv_broker_evidence(payload, time.time_ns(), os.environ.get("IV_STATUS_HTTP")), sort_keys=True))
def iv_telegram_evidence(payload, http_status):
    def obj(value):
        return value if isinstance(value, dict) else {}

    def flag(value):
        return value if type(value) is bool else None

    def state(value):
        allowed = {"STARTING", "DISABLED", "WAITING_CONFIG", "READY", "SENT", "RETRY",
                   "FAILED", "UNCERTAIN", "LEASE_LOST", "SKIPPED", "ERROR"}
        return value if isinstance(value, str) and value in allowed else "UNKNOWN"

    rt = obj(payload.get("runtime"))
    config = obj(rt.get("telegram_configuration"))
    delivery = obj(rt.get("telegram_delivery"))
    by_underlying = obj(delivery.get("by_underlying"))
    supported = delivery.get("supported_underlyings")
    configured = flag(config.get("configured"))
    enabled = flag(config.get("enabled"))
    alive = flag(delivery.get("worker_alive"))
    global_state = state(delivery.get("status"))
    scope_ok = isinstance(supported, list) and all(isinstance(v, str) for v in supported) and sorted(supported) == ["BANKNIFTY", "NIFTY"]
    usable = http_status == "200" and payload.get("status") == "ok"
    if not usable or configured is None or enabled is None or alive is None:
        readiness = "UNKNOWN"
    elif not configured:
        readiness = "CONFIG_REQUIRED"
    elif not (enabled and alive and scope_ok):
        readiness = "NOT_READY"
    elif global_state in {"READY", "SENT"}:
        readiness = "READY"
    else:
        readiness = "DEGRADED"
    indexes = {}
    for symbol in ("NIFTY", "BANKNIFTY"):
        record = obj(by_underlying.get(symbol))
        attempt = record.get("last_attempt_ns")
        status = state(record.get("status"))
        indexes[symbol] = {
            "last_delivery_status": status,
            "last_attempt_ns": attempt if type(attempt) is int and attempt > 0 else None,
            "delivery_evidence": "SENT_RECORDED" if usable and status == "SENT" and type(attempt) is int and attempt > 0 else "NOT_CONFIRMED",
        }
    return {"readiness": readiness, "configured": configured, "enabled": enabled,
            "worker_alive": alive, "dual_index_scope": scope_ok, "state": global_state,
            "by_underlying": indexes}

print("IV_TELEGRAM_EVIDENCE=" + json.dumps(iv_telegram_evidence(payload, os.environ.get("IV_STATUS_HTTP")), sort_keys=True))
def iv_projection_evidence(payload, http_status):
    # The authoritative runtime shape is option_chains[stream].sampler
    # and option_chains[stream].option_feed.durable_consumer.
    # Keep numeric diagnostics and bounded state labels only.
    import math
    def obj(value):
        return value if isinstance(value, dict) else {}
    def integer(value):
        return value if type(value) is int and value >= 0 else None
    def number(value):
        if type(value) is int:
            return value if 0 <= value <= 2**63 - 1 else None
        return value if type(value) is float and math.isfinite(value) and value >= 0 else None
    def enum(value, allowed):
        return value if isinstance(value, str) and value in allowed else None
    rt = obj(payload.get("runtime"))
    health = obj(rt.get("health"))
    chains = obj(rt.get("option_chains"))
    result = {"status_http_ok": http_status == "200" and payload.get("status") == "ok",
              "market_open": payload.get("market_open") if type(payload.get("market_open")) is bool else None,
              "refresh": {key: number(health.get(key)) for key in
                  ("last_refresh_age_ms", "active_refresh_cycle_age_ms", "last_refresh_cycle_duration_ms")},
              "chains": {}}
    for stream in ("NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"):
        chain = obj(chains.get(stream))
        sampler = obj(chain.get("sampler"))
        timing = obj(sampler.get("sample_timing"))
        feed = obj(chain.get("option_feed"))
        durable = obj(feed.get("durable_consumer"))
        result["chains"][stream] = {
            "universe_tokens": integer(chain.get("universe_tokens")),
            "fresh_contracts": integer(feed.get("fresh_contracts")),
            "sampler_status": enum(sampler.get("status"), {"LIVE", "WAITING", "STOPPED"}),
            "sampler_sampled_at_ns": integer(sampler.get("sampled_at_ns")),
            "history_persistence": enum(sampler.get("history_persistence"), {"ENABLED", "DISABLED"}),
            "history_persistence_error_present": (sampler.get("history_persistence_error") is not None
                if "history_persistence_error" in sampler else None),
            **{key: integer(sampler.get(key)) for key in
                ("history_persisted_count", "history_persistence_pending_count",
                 "history_persistence_batch_size", "history_persistence_dropped_count")},
            "sample_deadline_misses": integer(timing.get("deadline_misses")),
            "last_sample_duration_ms": number(timing.get("last_duration_ms")),
            "max_sample_duration_ms": number(timing.get("max_duration_ms")),
            "projection_status": enum(durable.get("status"), {"RUNNING", "FAILED", "STOPPED"}),
            "checkpoint_mode": enum(durable.get("checkpoint_mode"), {"DURABLE_PROJECTION", "DELIVERY"}),
            "phase": enum(durable.get("phase"), {"IDLE", "RESERVATION_HINT", "WAITING_FOR_COMMIT",
                "REPLAY_SCAN", "PROJECTION_FILTER", "PROJECTION_MATERIALIZATION", "CHECKPOINT_COMMIT",
                "DELIVERY_CALLBACK", "FAILED", "STOPPED"}),
            **{key: integer(durable.get(key)) for key in
                ("checkpoint_sequence", "latest_local_committed_sequence", "reserved_sequence_lag",
                 "projection_pending_records", "projection_scan_pages", "projection_record_limit",
                 "last_projection_global_rows", "last_projection_record_count",
                 "last_projection_replay_pages", "projection_checkpoint_batches", "phase_age_ns")},
        }
    return result

print("IV_PROJECTION_EVIDENCE=" + json.dumps(iv_projection_evidence(payload, os.environ.get("IV_STATUS_HTTP")), sort_keys=True))

def iv_model_session_evidence(payload, http_status, now_ns):
    from datetime import datetime, timezone, timedelta
    def obj(value):
        return value if isinstance(value, dict) else {}
    def integer(value):
        return value if type(value) is int and 0 <= value <= 2**63 - 1 else None
    def flag(value):
        return value if type(value) is bool else None
    def enum(value, allowed):
        return value if isinstance(value, str) and value in allowed else "UNKNOWN"
    def clock(value):
        return value if type(value) is int and 0 < value <= now_ns else None
    rt = obj(payload.get("runtime"))
    model = obj(rt.get("model_iv"))
    notices = obj(rt.get("session_live_notice"))
    chains = obj(model.get("chains"))
    records = obj(notices.get("by_stream"))
    completions = obj(model.get("completion_evidence"))
    day = datetime.fromtimestamp(now_ns / 1e9, timezone(timedelta(hours=5, minutes=30))).date().isoformat()
    usable = http_status == "200" and payload.get("status") == "ok"
    market_open = flag(payload.get("market_open"))
    lane = enum(model.get("status"), {"RUNNING", "STOPPED", "CONFIG_REQUIRED", "DISABLED"})
    circuit = enum(model.get("circuit_state"), {"AVAILABLE", "BACKOFF", "NOT_CONFIGURED"})
    result = {"observed_at_ns": now_ns, "status_http_ok": usable, "market_open": market_open,
              "lane_status": lane, "circuit_state": circuit, "configured": flag(model.get("configured")),
              "authorizes_alerts": flag(model.get("authorizes_alerts")), "orders_enabled": flag(model.get("orders_enabled")),
              "counters": {k: integer(model.get(k)) for k in
                ("submitted", "completed", "superseded", "failures", "refresh_contention_deferrals", "transport_backoffs")},
              "chains": {}}
    for stream, expected in (("NIFTY_WEEKLY", 26), ("BANKNIFTY_MONTHLY", 22)):
        chain = obj(chains.get(stream))
        notice = obj(records.get(stream))
        completion = obj(completions.get(stream))
        last_full = obj(completion.get("last_full_result"))
        full_frame = clock(last_full.get("source_frame_ns"))
        full_spot = clock(last_full.get("spot_timestamp_ns"))
        full_count = integer(completion.get("full_completed"))
        completed_count = integer(completion.get("completed"))
        full_same_day = all(stamp is not None and datetime.fromtimestamp(
            stamp / 1e9, timezone(timedelta(hours=5, minutes=30))).date().isoformat() == day
            for stamp in (full_frame, full_spot))
        historical_full = (usable and market_open is True and model.get("configured") is True
            and model.get("completion_evidence_scope") == "PROCESS_LIFETIME_HISTORICAL_NOT_CURRENT_READINESS"
            and full_count is not None and completed_count is not None and 0 < full_count <= completed_count
            and last_full.get("valid_contracts") == expected and last_full.get("expected_contracts") == expected
            and full_same_day)
        state = enum(chain.get("status"), {"WAITING", "CALCULATING", "LIVE", "PARTIAL",
            "NO_VALID_MARKS", "UNAVAILABLE", "BACKOFF"})
        captured = clock(chain.get("source_frame_ns"))
        spot = clock(chain.get("spot_timestamp_ns"))
        current_session = all(
            stamp is not None and datetime.fromtimestamp(stamp / 1e9, timezone(timedelta(hours=5, minutes=30))).date().isoformat() == day
            for stamp in (captured, spot))
        count = integer(chain.get("valid_contracts"))
        ready = flag(chain.get("model_signal_ready"))
        coverage = ("NOT_OBSERVED" if not usable or market_open is not True or not model else
            "PASS" if lane == "RUNNING" and circuit == "AVAILABLE" and state == "LIVE"
            and model.get("configured") is True and count == expected and chain.get("expected_contracts") == expected
            and ready is True and current_session and model.get("authorizes_alerts") is False
            and model.get("orders_enabled") is False else "NOT_READY")
        notice_state = enum(notice.get("status"), {"PENDING", "IN_FLIGHT", "WAITING_CONFIG",
            "SENT", "RETRY", "FAILED", "UNCERTAIN", "LEASE_LOST", "SKIPPED", "ERROR"})
        result["chains"][stream] = {"status": state, "expected_contracts": expected,
            "valid_contracts": count, "model_signal_ready": ready, "source_frame_ns": captured,
            "spot_timestamp_ns": spot, "same_session_date": current_session,
            "coverage_evidence": coverage, "notice_status": notice_state,
            "historical_full_coverage_evidence": "OBSERVED_THIS_SESSION_NOT_CURRENT_READINESS" if historical_full else "NOT_OBSERVED",
            "completed_jobs_process_lifetime": completed_count,
            "full_completed_jobs_process_lifetime": full_count,
            "last_full_source_frame_ns": full_frame, "last_full_spot_timestamp_ns": full_spot,
            "notice_attempts": integer(notice.get("attempts")),
            "notice_delivery_evidence": "SENT_RECORDED" if usable and notices.get("session_date") == day
                and notice_state == "SENT" else "NOT_CONFIRMED"}
    return result

print("IV_MODEL_SESSION_EVIDENCE=" + json.dumps(iv_model_session_evidence(payload, os.environ.get("IV_STATUS_HTTP"), time.time_ns()), sort_keys=True))

def admission_mode_evidence(payload, http_status):
    def obj(value):
        return value if isinstance(value, dict) else {}
    def integer(value):
        return value if type(value) is int and 0 <= value <= 2**63 - 1 else None
    lane_names = ("spot", "futures", "options")
    runner = obj(payload.get("shared_runner"))
    transport = obj(runner.get("event_transport"))
    lanes = obj(transport.get("lanes"))
    def exact_limits(value):
        return (isinstance(value, dict) and set(value) == set(lane_names)
                and all(type(v) is int and v > 0 for v in value.values()))
    continuation = transport.get("continuation_limits")
    microbatch = transport.get("microbatch_limits")
    usable = http_status == "200" and payload.get("status") == "ok"
    mode = "UNKNOWN"
    if usable and transport.get("enabled") is True and set(lanes) == set(lane_names):
        if exact_limits(continuation) and exact_limits(microbatch):
            mode = "NONBLOCKING_MICROBATCH"
        elif exact_limits(continuation) and "microbatch_limits" in transport and microbatch is None:
            mode = "NONBLOCKING_SINGLE"
        elif ("continuation_limits" in transport and continuation is None
              and "microbatch_limits" in transport and microbatch is None):
            mode = "SYNCHRONOUS"
    result = {"mode": mode, "lanes": {}, "status_http_ok": usable,
              "market_open": payload.get("market_open") if type(payload.get("market_open")) is bool else None,
              "qualification": "MODE_ONLY_NOT_PRODUCTION_CERTIFICATION"}
    for name in lane_names:
        row = obj(lanes.get(name))
        status = row.get("status")
        result["lanes"][name] = {
            "status": status if status in ("RUNNING", "STOPPED", "DEGRADED_OVERFLOW",
                "DEGRADED_HANDLER", "RECOVERING", "FAILED") else "UNKNOWN",
            **{key: integer(row.get(key)) for key in (
                "accepted", "processed", "queue_depth", "queue_capacity", "queue_high_watermark",
                "overflow_events", "overflow_rejected", "overflow_discarded",
                "local_delivery_loss_events", "max_queue_lag_ns", "deferred_in_flight",
                "deferred_resumed", "microbatch_events", "microbatch_max_size")},
        }
    return result

print("SHARED_ADMISSION_MODE_EVIDENCE=" + json.dumps(admission_mode_evidence(payload, os.environ.get("IV_STATUS_HTTP")), sort_keys=True))
PY
fi

iv_history_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/iv_history_body -w "%{http_code}" "http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/history?underlying=NIFTY&limit=2000" 2>/dev/null || true)
echo "IV_HISTORY_HTTP=$iv_history_code"
if [ "$iv_history_code" != "000" ]; then
  python3 - <<'PY'
import json
from pathlib import Path
try:
    payload = json.loads(Path("/tmp/iv_history_body").read_text())
except Exception as exc:
    print(f"IV_HISTORY_PARSE_ERROR={type(exc).__name__}")
    payload = {}
rows = payload.get("metrics") if isinstance(payload.get("metrics"), list) else []
iv_rows = [row for row in rows if row.get("iv") is not None]
oi_rows = [row for row in rows if row.get("oi") is not None]
volume_rows = [row for row in rows if row.get("volume") is not None]
latest = max((row.get("source_timestamp_ns") or 0 for row in rows), default=0)
print(f"IV_HISTORY_STATUS={payload.get('data_status', 'UNKNOWN')}")
print(f"IV_HISTORY_EXPIRY={payload.get('expiry', 'UNKNOWN')}")
print(f"IV_HISTORY_CONTRACTS={len(rows)}")
print(f"IV_HISTORY_WITH_IV={len(iv_rows)}")
print(f"IV_HISTORY_WITH_OI={len(oi_rows)}")
print(f"IV_HISTORY_WITH_VOLUME={len(volume_rows)}")
print(f"IV_HISTORY_LATEST_SOURCE_TIMESTAMP_NS={latest}")
PY
fi

bank_history_code=$(curl -sS --connect-timeout 2 --max-time 8 -o /tmp/bank_history_body -w "%{http_code}" "http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/history?underlying=BANKNIFTY&limit=2000" 2>/dev/null || true)
echo "BANKNIFTY_IV_HISTORY_HTTP=$bank_history_code"
if [ "$bank_history_code" != "000" ]; then
  python3 - <<'PY'
import json
from pathlib import Path
try:
    payload = json.loads(Path("/tmp/bank_history_body").read_text())
except Exception as exc:
    print(f"BANKNIFTY_IV_HISTORY_PARSE_ERROR={type(exc).__name__}")
    payload = {}
rows = payload.get("metrics") if isinstance(payload.get("metrics"), list) else []
iv_rows = [row for row in rows if row.get("iv") is not None]
oi_rows = [row for row in rows if row.get("oi") is not None]
volume_rows = [row for row in rows if row.get("volume") is not None]
latest = max((row.get("source_timestamp_ns") or 0 for row in rows), default=0)
print(f"BANKNIFTY_IV_HISTORY_STATUS={payload.get('data_status', 'UNKNOWN')}")
print(f"BANKNIFTY_IV_HISTORY_EXPIRY={payload.get('expiry', 'UNKNOWN')}")
print(f"BANKNIFTY_IV_HISTORY_CONTRACTS={len(rows)}")
print(f"BANKNIFTY_IV_HISTORY_WITH_IV={len(iv_rows)}")
print(f"BANKNIFTY_IV_HISTORY_WITH_OI={len(oi_rows)}")
print(f"BANKNIFTY_IV_HISTORY_WITH_VOLUME={len(volume_rows)}")
print(f"BANKNIFTY_IV_HISTORY_LATEST_SOURCE_TIMESTAMP_NS={latest}")
PY
fi

echo "=== RETIRED SCANNERS ==="
acceptance_status=0

echo "=== ISOLATED MODEL ANALYTICS RESOURCE EVIDENCE ==="
systemctl show algo-analytics.service --no-pager \
  -p LoadState -p ActiveState -p SubState -p Result -p NRestarts \
  -p CPUAccounting -p CPUUsageNSec -p CPUQuotaPerSecUSec -p CPUWeight \
  -p MemoryAccounting -p MemoryCurrent -p MemoryMax -p TasksCurrent -p TasksMax || true

echo "=== SERVICE MEMORY / PROCESS ==="
systemctl show algo-trading.service --no-pager \
  -p ActiveState -p SubState -p Result -p NRestarts \
  -p ExecMainPID -p ExecMainStatus -p ActiveEnterTimestamp \
  -p InactiveEnterTimestamp -p MemoryCurrent -p MemoryPeak \
  -p OOMPolicy -p MemoryHigh -p MemoryMax || true
pid=$(systemctl show -p MainPID --value algo-trading.service 2>/dev/null || true)
if [ -n "$pid" ] && [ "$pid" != "0" ] && [ -r "/proc/$pid/status" ]; then
  echo "MAIN_PID=$pid"
  grep -E '^(VmRSS|VmHWM|VmSize|Threads):' "/proc/$pid/status" || true
fi
free -h || true
echo "=== PASSIVE HOST CPU PRESSURE ==="
if [ -r /proc/pressure/cpu ]; then
  # Numeric PSI fields only. No active stress, service changes or credentials.
  awk '$1 == "some" {for (i=2; i<=NF; i++) if ($i ~ /^avg10=[0-9]+[.][0-9]+$/) {sub(/^avg10=/,"",$i); print "HOST_CPU_PRESSURE_SOME_AVG10=" $i; found=1}} END {if (!found) print "HOST_CPU_PRESSURE_SOME_AVG10=UNAVAILABLE"}' /proc/pressure/cpu
else
  echo "HOST_CPU_PRESSURE_SOME_AVG10=UNAVAILABLE"
fi
echo "=== PASSIVE SERVICE RESOURCE COUNTERS ==="
for unit in algo-trading.service algo-market-data.service algo-analytics.service algo-vptx.service algo-positioning.service algo-market-data-api.service algo-diagnostics.service algo-telegram-control.service algo-vptx-telegram.service algo-positioning-telegram.service; do
  echo "RESOURCE_UNIT=$unit"
  systemctl show "$unit" --no-pager -p LoadState -p ActiveState -p NRestarts \
    -p CPUUsageNSec -p CPUQuotaPerSecUSec -p CPUWeight -p TasksCurrent -p TasksMax \
    -p MemoryCurrent -p MemoryPeak -p MemoryMax -p MemoryHigh \
    -p IOAccounting -p IOWeight -p IOReadBytes -p IOWriteBytes -p OOMPolicy -p OOMScoreAdjust || true
  group=$(systemctl show "$unit" --no-pager -p ControlGroup --value 2>/dev/null || true)
  # Fixed cgroup resource files, never paths supplied by user/environment.
  # Refuse root, path traversal, and service names with unexpected characters.
  if [[ "$group" =~ ^/[A-Za-z0-9_.@/-]+$ && "$group" != "/" && "$group" != *".."* ]]; then
    for counter in cpu.stat memory.events io.stat cpu.pressure memory.pressure io.pressure; do
      if [ -r "/sys/fs/cgroup$group/$counter" ]; then
        echo "RESOURCE_COUNTER=$unit/$counter"
        head -c 4096 "/sys/fs/cgroup$group/$counter" || true
        echo
      fi
    done
  fi
done
echo "=== PASSIVE HOST MEMORY / IO PRESSURE ==="
for resource in memory io; do
  if [ -r "/proc/pressure/$resource" ]; then
    echo "HOST_PRESSURE_RESOURCE=$resource"
    head -c 1024 "/proc/pressure/$resource" || true
  fi
done
echo "=== KERNEL OOM EVENTS ==="
journalctl -k --no-pager -b 2>/dev/null |
  grep -Ei 'oom|out of memory|killed process|memory cgroup|systemd-oomd' |
  tail -40 || true

echo "=== SERVICE TRANSACTIONS ==="
journalctl -u algo-trading.service --since "20 minutes ago" --no-pager 2>/dev/null |
  grep -E 'Stopping|Stopped|Started|Starting|timeout|Failed|Main process exited|Killing|signal' |
  tail -80 || true

# BEGIN FAILED_STARTUP_EVIDENCE
report_failed_startup() {
  local state invocation
  state="$(systemctl show algo-trading.service --value -p ActiveState 2>/dev/null)" || return 0
  [[ "$state" == "failed" ]] || return 0
  echo "=== FAILED BACKEND STARTUP EVIDENCE ==="
  invocation="$(systemctl show algo-trading.service --value -p InvocationID 2>/dev/null)" || invocation=""
  # The last failed invocation may be hours old. Do not use a sliding
  # 20-minute window or read the full journal on a live feed owner.
  local evidence=""
  if [[ "$invocation" =~ ^[0-9a-f]{32}$ && "$invocation" != "00000000000000000000000000000000" ]]; then
    evidence="$(timeout 5s journalctl -u algo-trading.service "_SYSTEMD_INVOCATION_ID=$invocation" --no-pager -o cat -n 160 2>/dev/null)" || evidence=""
  fi
  if [[ -z "$evidence" || "$evidence" == "-- No entries --" ]]; then
    echo "STARTUP_EVIDENCE_SCOPE=RECENT_UNIT_JOURNAL"
    evidence="$(timeout 5s journalctl -u algo-trading.service --no-pager -o cat -n 160 2>/dev/null)" || {
      echo "STARTUP_EVIDENCE_UNAVAILABLE"
      return 0
    }
  else
    echo "STARTUP_EVIDENCE_SCOPE=LAST_INVOCATION"
  fi
  printf '%s\n' "$evidence" | python3 -c '
import re, sys
count = 0
for line in sys.stdin:
    # Do not emit raw exception messages, source lines, SQL or broker data.
    # Only traceback source paths under app/ and exception class identifiers.
    frame = re.search(r"""File "/opt/Algo-Trading/backend/(app/[A-Za-z0-9_./-]+\.py)", line ([0-9]+), in ([A-Za-z0-9_<>]+)""", line)
    if frame:
        print("STARTUP_FRAME=" + ":".join(frame.groups()))
        count += 1
    exc = re.match(r"^\s*(?:[A-Za-z_][A-Za-z0-9_]*\.)*([A-Za-z_][A-Za-z0-9_]*(?:Error|Exception|Timeout)):", line)
    if exc:
        print("STARTUP_EXCEPTION=" + exc.group(1))
        count += 1
    for pattern, label in (
        (r"recorder.*startup.*(timed out|timeout|deadline)", "RECORDER_STARTUP_TIMEOUT"),
        (r"database is locked", "SQLITE_LOCKED"),
        (r"disk I/O error", "SQLITE_IO_ERROR"),
        (r"database or disk is full|no space left on device", "DISK_FULL"),
        (r"application startup failed", "ASGI_STARTUP_FAILED"),
        (r"start request repeated too quickly", "SYSTEMD_START_LIMIT"),
    ):
        if re.search(pattern, line, re.I):
            print("STARTUP_SIGNATURE=" + label)
            count += 1
print("STARTUP_EVIDENCE_COUNT=" + str(count))
' || echo "STARTUP_EVIDENCE_UNAVAILABLE"
}
# END FAILED_STARTUP_EVIDENCE
report_failed_startup

echo "=== SERVICE ==="
echo "ACTIVE=$(systemctl is-active algo-trading.service 2>/dev/null || true)"
echo "ENABLED=$(systemctl is-enabled algo-trading.service 2>/dev/null || true)"
systemctl cat algo-trading.service 2>/dev/null | grep -E '^(WorkingDirectory|ExecStart)=' || true

echo "=== LOCAL HEALTH ==="
code=$(curl -sS --connect-timeout 2 --max-time 5 -o /tmp/health_body -w "%{http_code}" http://127.0.0.1:8000/health 2>/dev/null || true)
echo "HEALTH_HTTP=$code"
if [ "$code" != "000" ]; then
  head -c 500 /tmp/health_body || true
  echo
fi

echo "=== FRONTEND ORIGIN (NOT PUBLIC BROWSER VERIFICATION) ==="
echo "FRONTEND_ACTIVE=$(systemctl is-active algo-frontend.service 2>/dev/null || true)"
frontend_code=$(curl -q -sS --connect-timeout 2 --max-time 5 -o /dev/null -w '%{http_code} type=%{content_type} seconds=%{time_total}' http://127.0.0.1:3000/strategies/iv-skew-flip 2>/dev/null || true)
echo "IV_FRONTEND_ORIGIN_HTTP=$frontend_code"

echo "=== LOCAL CERTIFICATE METADATA (READ ONLY) ==="
cert_dir=/etc/letsencrypt/live/109.122.43.73
if [ -r "$cert_dir/cert.pem" ]; then
  openssl x509 -in "$cert_dir/cert.pem" -noout -dates -issuer -ext subjectAltName 2>/dev/null || true
  if openssl x509 -in "$cert_dir/cert.pem" -noout -checkip 109.122.43.73 >/dev/null 2>&1; then
    echo "LOCAL_CERT_IP_SAN=PASS"
  else
    echo "LOCAL_CERT_IP_SAN=FAIL"
  fi
  if openssl verify -verify_ip 109.122.43.73 -CApath /etc/ssl/certs -untrusted "$cert_dir/chain.pem" "$cert_dir/cert.pem" >/dev/null 2>&1; then
    echo "LOCAL_CERT_TRUST=PASS"
  else
    echo "LOCAL_CERT_TRUST=FAIL"
  fi
else
  echo "LOCAL_CERT_TRUST=UNKNOWN_OR_MISSING"
fi
echo "CERT_RENEW_TIMER=$(systemctl is-active certbot-ip-renew.timer 2>/dev/null || true)"
for timer in algo-ip-cert-renew.timer certbot-ip-renew.timer certbot-renew.timer certbot.timer snap.certbot.renew.timer; do
  if systemctl is-active --quiet "$timer" 2>/dev/null; then
    echo "CERTBOT_TIMER_ACTIVE=$timer"
    systemctl show "$timer" --no-pager -p LastTriggerUSec -p NextElapseUSecRealtime 2>/dev/null || true
  fi
done
echo "CERTBOT_EXISTING_TIMER=$(systemctl is-active certbot-renew.timer 2>/dev/null || true)"
echo "CERTBOT_EXISTING_TIMER_ENABLED=$(systemctl is-enabled certbot-renew.timer 2>/dev/null || true)"
echo "CERTBOT_EXISTING_SERVICE_RESULT=$(systemctl show certbot-renew.service --value -p Result 2>/dev/null || true)"
echo "CERTBOT_ALGO_TIMER=$(systemctl is-active algo-ip-cert-renew.timer 2>/dev/null || true)"
echo "CERTBOT_STANDARD_TIMER=$(systemctl is-active certbot.timer 2>/dev/null || true)"
echo "CERTBOT_SNAP_TIMER=$(systemctl is-active snap.certbot.renew.timer 2>/dev/null || true)"
if [ -f /etc/cron.d/certbot ]; then echo "CERTBOT_CRON_PRESENT=yes"; else echo "CERTBOT_CRON_PRESENT=no"; fi
echo "NGINX_ACTIVE=$(systemctl is-active nginx.service 2>/dev/null || true)"

echo "=== LISTENING ==="
ss -ltn 2>/dev/null | grep -E ':(80|443|8000|8080)([[:space:]]|$)' || true
exit "$acceptance_status"
REMOTE
ssh_status=${PIPESTATUS[0]}
set -e
echo "VPS_SSH_EXIT_CODE=$ssh_status"
if [ "$ssh_status" -ne 0 ]; then
  echo "VPS_SSH_ERROR=$(tr '\n' ' ' < /tmp/vps-ssh-stderr.txt 2>/dev/null | cut -c1-500)"
  exit "$ssh_status"
fi

