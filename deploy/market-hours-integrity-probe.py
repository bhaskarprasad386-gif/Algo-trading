#!/usr/bin/env python3
"""Read-only, bounded, same-revision IV/Shared Runner market-hours evidence.

Run on the VPS, not against an Internet URL. One existing status GET per
interval; no broker calls, order actions, restart, pressure generation or DB
queries issued by this collector. This is sampled diagnostics, not a packet
capture or automatic production certification.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

URL = "http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/status"
REPO = Path("/opt/Algo-Trading")
MARKER = Path("/opt/algo-trading-runtime-deployed.sha")
SERVICE = "algo-trading.service"
STREAMS = {"NIFTY_WEEKLY": 26, "BANKNIFTY_MONTHLY": 22}
LANES = ("spot", "options", "futures")
GROUPS = {"3:0", "3:1", "3:2"}
FEED_GROUPS = tuple(f"{symbol}:{kind}" for symbol in ("NIFTY", "BANKNIFTY") for kind in ("index", "future", "option"))
SHA = re.compile(r"[0-9a-f]{40}")
PHASES = ("baseline", "pressure", "recovery")
SCHEMA_VERSION = 3


def load_resource_evidence():
    path = Path(__file__).with_name("market_resource_evidence.py")
    spec = importlib.util.spec_from_file_location("market_resource_evidence", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Process-lifetime counters survive lane-local recovery. Queue snapshots alone
# can look healthy after a retirement even though delivery errors accumulated.
FEED_COUNTERS = (
    "ticks_received", "delivery_errors", "normalized_delivery_errors",
    "normalizer_errors", "missing_callback_routes", "missing_descriptor_records",
    "connect_failures", "socket_failure_events", "recovery_attempts",
    "failure_recovery_admission_rejections", "socket_operation_worker_failures",
    "socket_operation_worker_timeouts", "recovery_backoff_errors",
)
CALLBACK_COUNTERS = (
    "accepted_batches", "processed_batches", "stale_batches", "overflow_batches",
    "discarded_batches", "payload_copy_errors", "callback_errors",
)
CALLBACK_GAUGES = (
    "generation", "queue_depth", "queue_capacity", "queue_high_watermark",
    "queue_wait_max_ns", "callback_duration_max_ns",
)

LANE_COUNTERS = (
    "accepted", "processed", "handler_errors", "handler_declined", "overflow_events",
    "overflow_rejected", "overflow_discarded", "shutdown_discarded",
    "handler_failure_rejected", "handler_failure_discarded", "stale_epoch_rejected",
    "provider_sequence_exact_duplicate_rejected", "provider_sequence_unverified_duplicate_rejected",
    "provider_sequence_out_of_order_rejected", "provider_sequence_callback_errors",
    "worker_service_completed", "recovery_discarded", "recovery_rejected",
    "orphaned_claims_discarded", "recovery_attempts", "recovery_completed",
    "recovery_waits", "recovery_start_errors",
)
LANE_GAUGES = (
    "queue_depth", "queue_capacity", "in_flight", "oldest_queued_age_ns",
    "oldest_in_flight_age_ns", "max_queue_lag_ns", "worker_service_last_ns",
    "worker_service_max_ns", "lane_generation",
)
RECORDER_COUNTERS = (
    "spool_appended", "append_ack_count", "sqlite_committed", "sqlite_duplicates",
    "spool_capacity_rejections", "replay_frames_read", "replay_pages_read",
    "recorder_errors", "append_queue_overflows", "checkpoint_writes",
    "append_ack_timeout_count", "append_late_durable_count",
    "append_cancelled_before_write_count", "spool_compaction_pressure_deferrals",
    "batches", "append_fsync_count", "append_ack_total_ns", "append_fsync_total_ns",
    "sqlite_commit_total_ns", "sqlite_commit_cpu_total_ns", "checkpoint_sync_total_ns",
    "checkpoint_sync_cpu_total_ns", "replay_read_total_ns",
)
RECORDER_TIMING_GAUGES = (
    "append_ack_max_ns", "append_fsync_max_ns", "append_queue_wait_max_ns",
    "sqlite_commit_max_ns", "sqlite_commit_cpu_max_ns", "checkpoint_sync_max_ns",
    "replay_read_max_ns", "identity_reservation_max_ns",
)
SPOOL_PHASES = ("encode", "append_lock_wait", "file_lock_wait", "write", "fsync")
CHECKPOINT_METRICS = ("loads", "saves", "save_writes", "save_noops", "errors",
                      "lock_wait_total_ns", "operation_total_ns")
RECORDER_GAUGES = (
    "pending_bytes", "append_queue_depth", "append_in_flight",
    "append_queue_capacity", "append_oldest_pending_age_ns", "append_oldest_in_flight_age_ns",
    "sqlite_pending_bytes", "checkpoint_lag_bytes", "checkpoint_dirty_frames",
    "checkpoint_dirty_age_ns",
) + RECORDER_TIMING_GAUGES
IPC_COUNTERS = (
    "ipc_admitted", "ipc_acked", "ipc_rejected", "ipc_cancelled_before_send",
    "ipc_uncertain", "ipc_ack_timeouts", "ipc_fault_wakeup_callbacks",
    "ipc_fault_wakeup_errors", "ipc_watchdog_wakes", "ipc_recovery_attempts",
    "ipc_recovery_successes", "ipc_recovery_failures",
)
IPC_GAUGES = (
    "process_generation", "ipc_pending", "ipc_in_flight", "ipc_capacity",
    "ipc_fault_notifications_in_flight", "ipc_watchdog_max_lateness_ns",
    "ipc_recovery_max_ns",
)
STATE_COUNTERS = (
    "accepted_ticks", "durable_admitted_ticks", "durable_admission_errors",
    "durable_admission_rejected", "journaled_not_live_published_ticks",
)
CONSUMER_COUNTERS = ("processed", "errors", "recoveries", "filtered", "projection_checkpoint_batches")
CONSUMER_GAUGES = (
    "checkpoint_sequence", "reserved_sequence_lag", "projection_pending_records",
    "projection_scan_pages", "projection_record_limit", "last_projection_global_rows",
    "last_projection_record_count", "last_projection_replay_pages", "phase_age_ns",
    "last_projection_duration_ns", "max_projection_duration_ns",
    "latest_local_committed_sequence",
)
SAMPLER_COUNTERS = ("history_persisted_count", "history_persistence_dropped_count")
SAMPLER_GAUGES = (
    "sampled_at_ns", "sample_count", "oi_live_count", "iv_live_count",
    "history_persistence_pending_count", "history_persistence_batch_size",
)
STATUS_VALUES = frozenset((
    "RUNNING", "STOPPED", "STOPPING", "STARTING", "LIVE", "WAITING", "DEGRADED",
    "FAILED", "ERROR", "CONNECTED", "DISCONNECTED", "UNAVAILABLE",
    "DEGRADED_OVERFLOW", "DEGRADED_HANDLER", "DEGRADED_WORKER_EXIT",
    "PARTIAL", "PARTIAL_LAST_KNOWN", "LAST_KNOWN", "DISABLED_BY_SCOPE",
))
CONSUMER_PHASES = frozenset((
    "IDLE", "RESERVATION_HINT", "WAITING_FOR_COMMIT", "REPLAY_SCAN",
    "PROJECTION_FILTER", "PROJECTION_MATERIALIZATION", "CHECKPOINT_COMMIT",
    "DELIVERY_CALLBACK", "FAILED", "STOPPED",
))


def obj(value):
    return value if isinstance(value, dict) else {}


def count(value):
    return value if type(value) is int and 0 <= value <= 2**63 - 1 else None


def number(value):
    if type(value) is int:
        return value if 0 <= value <= 2**63 - 1 else None
    return value if type(value) is float and math.isfinite(value) and value >= 0 else None


def flag(value):
    return value if type(value) is bool else None


def enum(value, permitted):
    return value if isinstance(value, str) and value in permitted else None


def exact_members(value, expected):
    return isinstance(value, list) and len(value) == len(expected) and all(
        isinstance(item, str) for item in value
    ) and set(value) == set(expected)


def counters(source, names):
    return {key: count(source.get(key)) for key in names}


def metrics(source, names):
    return {key: number(source.get(key)) for key in names}


def safe_expiry(value):
    try:
        parsed = date.fromisoformat(value)
        return value if parsed.isoformat() == value else None
    except (ValueError, TypeError):
        return None


def roster_digest(value, expected):
    if not isinstance(value, list) or len(value) != expected or not all(
        isinstance(token, str) and 0 < len(token) <= 64 for token in value
    ) or len(set(value)) != expected:
        return None
    return hashlib.sha256(json.dumps(sorted(value), separators=(",", ":")).encode()).hexdigest()


TELEGRAM_SYMBOLS = ("NIFTY", "BANKNIFTY")
TELEGRAM_STATES = frozenset(("STARTING", "READY", "DISABLED", "WAITING_CONFIG",
    "SENT", "FAILED", "RETRY", "UNCERTAIN", "SKIPPED", "LEASE_LOST", "ERROR", "UNKNOWN"))


def extract_telegram(runtime):
    """Expose only delivery readiness and outcome metadata, not alert content."""
    delivery = obj(runtime.get("telegram_delivery"))
    def item(value):
        value = obj(value)
        return {"status": enum(value.get("status"), TELEGRAM_STATES),
                "last_attempt_ns": count(value.get("last_attempt_ns"))}
    return {
        "enabled": flag(runtime.get("telegram_alerts_enabled")),
        "configured": flag(runtime.get("telegram_configured")),
        "worker_alive": flag(delivery.get("worker_alive")),
        "supported_underlyings_complete": exact_members(delivery.get("supported_underlyings"), TELEGRAM_SYMBOLS),
        "provider_pause_until_ns": count(delivery.get("provider_pause_until_ns")),
        "aggregate": item(delivery),
        "by_underlying": {symbol: item(obj(delivery.get("by_underlying")).get(symbol))
                          for symbol in TELEGRAM_SYMBOLS},
    }


def summarize_telegram(samples):
    """Sampled last-outcome evidence, not a complete outbox audit."""
    snapshots = [obj(obj(row.get("snapshot")).get("telegram")) for row in samples]
    ready = sum(all(t.get(k) is True for k in
                    ("enabled", "configured", "worker_alive", "supported_underlyings_complete"))
                for t in snapshots)
    begin_ns = samples[0]["wall_start_ms"] * 1_000_000 if samples else 0
    results = {}
    for symbol in TELEGRAM_SYMBOLS:
        observed = {}
        conflicts = set()
        for row, snap in zip(samples, snapshots):
            item = obj(obj(snap.get("by_underlying")).get(symbol))
            attempt = count(item.get("last_attempt_ns"))
            status = enum(item.get("status"), TELEGRAM_STATES)
            if (attempt is None or status is None or
                    not begin_ns <= attempt <= row["wall_end_ms"] * 1_000_000):
                continue
            if attempt in observed and observed[attempt] != status:
                conflicts.add(attempt)
            observed[attempt] = status
        outcomes = {}
        for attempt, status in observed.items():
            if attempt not in conflicts:
                outcomes[status] = outcomes.get(status, 0) + 1
        results[symbol] = {
            "sampled_distinct_attempts": len(observed),
            "conflicting_attempts": len(conflicts),
            "sampled_outcomes": outcomes,
            "delivery_evidence": ("SENT_OBSERVED" if outcomes.get("SENT") else
                                  "ATTEMPT_OBSERVED" if observed else "NO_NEW_ATTEMPT_OBSERVED"),
        }
    return {"ready_samples": ready, "total_samples": len(samples),
            "readiness_complete": bool(samples) and ready == len(samples),
            "by_underlying": results,
            "note": "Last outcomes can be overwritten between samples. SENT means provider-reported send, not recipient read. No new attempt is not a delivery failure. Other scanners are not covered."}


def extract(payload):
    """Allowlist diagnostics. Never include quotes, tokens, prices or error text."""
    payload = obj(payload)
    runner = obj(payload.get("shared_runner"))
    runtime = obj(payload.get("runtime"))
    life = obj(runner.get("lifecycle"))
    ws = obj(life.get("shared_websocket"))
    health = obj(runtime.get("health"))
    state = obj(runner.get("state"))
    scope = obj(runtime.get("market_data_connection"))
    journal = obj(runner.get("observation_journal"))
    recorder = obj(journal.get("recorder"))
    adm = obj(journal.get("admission"))
    notifications = obj(journal.get("commit_notifications"))
    coverage = obj(runner.get("option_quote_coverage"))
    readiness = obj(runner.get("readiness"))
    transport = obj(runner.get("event_transport"))
    lanes = obj(transport.get("lanes"))
    callbacks = obj(ws.get("callback_dispatch_by_group"))
    broker = obj(runtime.get("broker_iv"))
    checks = {
        "status_ok": payload.get("status") == "ok",
        "market_open": payload.get("market_open") is True,
        "orders_off": payload.get("orders_enabled") is False and runtime.get("orders_enabled") is False,
        "scanner_on": payload.get("desired_state") == "ON",
        "shared_ready": payload.get("shared_runner_ready") is True and payload.get("shared_runner_connected") is True,
        "runner_running": runner.get("enabled") is True and runner.get("initial_option_bootstrap_done") is True,
        "three_groups": exact_members(ws.get("required_socket_groups"), GROUPS) and exact_members(ws.get("connected_groups"), GROUPS),
        "universe": count(ws.get("active_instruments")) == 52 and life.get("spot_instruments") == 2
                    and life.get("futures_instruments") == 2 and life.get("options_instruments") == 48
                    and readiness.get("subscription_universe_complete") is True,
        "iv_shared_only": scope.get("isolation") == "SHARED_INDEX_MARKET_DATA_RUNNER"
                    and scope.get("iv_owns_subscriptions") is False
                    and scope.get("iv_owns_shared_runner") is False,
        "two_iv_streams": exact_members(runtime.get("enabled_streams"), STREAMS),
        "refresh_worker_running": health.get("status") == "RUNNING" and health.get("worker_alive") is True,
        "journal_running": journal.get("enabled") is True and recorder.get("running") is True and recorder.get("failed") is False,
        "broker_angel_only": broker.get("source") == "ANGEL_ONE_OPTION_GREEKS"
                    and count(broker.get("rest_calls_from_websocket_callback")) == 0,
    }
    sampled_at_ms = count(payload.get("sampled_at_ms"))
    try:
        from zoneinfo import ZoneInfo
        observed_day = datetime.fromtimestamp(sampled_at_ms / 1000, ZoneInfo("Asia/Kolkata")).date()
    except (TypeError, ValueError, OverflowError, OSError):
        observed_day = None
    result = {
        "sampled_at_ms": sampled_at_ms,
        "checks": checks,
        "feed": {
            "active_instruments": count(ws.get("active_instruments")),
            "option_fresh": count(coverage.get("fresh")),
            "option_total": count(coverage.get("total")),
            "core_fresh": flag(readiness.get("core_market_data_fresh")),
            **counters(ws, FEED_COUNTERS),
        },
        "feed_groups": {name: {
            **counters(obj(obj(runner.get("feed_health_by_group")).get(name)), ("count", "fresh_count", "ce_fresh_count", "pe_fresh_count")),
            "max_age_seconds": number(obj(obj(runner.get("feed_health_by_group")).get(name)).get("max_age_seconds")),
        } for name in FEED_GROUPS},
        "state_counters": counters(state, STATE_COUNTERS),
        "lanes": {},
        "callbacks": {},
        "journal": {
            "counters": counters(recorder, RECORDER_COUNTERS),
            "gauges": counters(recorder, RECORDER_GAUGES),
            "admission_outstanding": count(adm.get("outstanding_depth")),
            "local_committed_sequence": count(notifications.get("local_committed_sequence")),
            "isolated_recorder": flag(recorder.get("process_isolated")),
            # A cached spool snapshot is intentionally returned rather than
            # blocking a health request behind append I/O. Never present that
            # cached view as a current physical phase sample.
            "spool_snapshot_consistent": flag(recorder.get("spool_snapshot_consistent")),
            "spool_phases": {
                phase: counters(obj(recorder.get("spool")), tuple(
                    f"{phase}_{suffix}" for suffix in ("count", "total_ns", "max_ns")))
                for phase in SPOOL_PHASES
            } if recorder.get("spool_snapshot_consistent") is True else {},
            "checkpoint_metrics": counters(
                obj(obj(journal.get("consumer_checkpoints")).get("metrics")), CHECKPOINT_METRICS),
        },
        "refresh": {
            "status": enum(health.get("status"), STATUS_VALUES),
            "last_refresh_age_ms": number(health.get("last_refresh_age_ms")),
            "active_refresh_cycle_age_ms": number(health.get("active_refresh_cycle_age_ms")),
            "last_refresh_cycle_duration_ms": number(health.get("last_refresh_cycle_duration_ms")),
            "last_refresh_cycle_failed": flag(health.get("last_refresh_cycle_failed")),
        },
        "chains": {},
        "telegram": extract_telegram(runtime),
        "last_evaluation_ns": count(runtime.get("last_evaluation_ns")),
    }
    checks["option_denominator"] = result["feed"]["option_total"] == 48 and result["feed"]["option_fresh"] is not None and result["feed"]["option_fresh"] <= 48
    checks["feed_counter_present"] = all(result["feed"][key] is not None for key in FEED_COUNTERS)
    checks["feed_group_metrics"] = all(all(v is not None for v in group.values()) and group["fresh_count"] <= group["count"] for group in result["feed_groups"].values())
    for name in LANES:
        lane = obj(lanes.get(name))
        item = {"status": enum(lane.get("status"), STATUS_VALUES),
                "counters": counters(lane, LANE_COUNTERS), "gauges": counters(lane, LANE_GAUGES)}
        result["lanes"][name] = item
        checks["lane_" + name] = (
            item["status"] == "RUNNING" and all(v is not None for v in item["counters"].values())
            and all(v is not None for v in item["gauges"].values())
            and 0 < item["gauges"]["queue_capacity"] >= item["gauges"]["queue_depth"]
            and item["gauges"]["lane_generation"] > 0
        )
    for group in sorted(GROUPS):
        callback = obj(callbacks.get(group))
        item = {"counters": counters(callback, CALLBACK_COUNTERS),
                "gauges": counters(callback, CALLBACK_GAUGES)}
        result["callbacks"][group] = item
        checks["callback_" + group] = (
            callback.get("running") is True and callback.get("closed") is False
            and callback.get("integrity_fault") is False
            and callback.get("delivery_status") == "HEALTHY"
            and all(v is not None for v in item["counters"].values())
            and all(v is not None for v in item["gauges"].values())
            and item["gauges"]["generation"] > 0
            and 0 < item["gauges"]["queue_capacity"] >= item["gauges"]["queue_depth"]
        )
    checks["journal_metrics"] = all(v is not None for v in result["journal"]["counters"].values()) and all(
        v is not None for v in result["journal"]["gauges"].values()
    ) and result["journal"]["admission_outstanding"] is not None and result["journal"]["local_committed_sequence"] is not None
    # The embedded writer has no IPC owner; do not imply that its process
    # recovery was measured. If isolation is enabled, require explicit IPC evidence.
    if result["journal"]["isolated_recorder"] is True:
        ipc = {
            "counters": counters(recorder, IPC_COUNTERS),
            "gauges": {**counters(recorder, IPC_GAUGES),
                       **metrics(recorder, ("status_age_seconds", "ipc_last_reply_age_seconds"))},
            "ipc_worker_alive": flag(recorder.get("ipc_worker_alive")),
            "ipc_deadline_watchdog_alive": flag(recorder.get("ipc_deadline_watchdog_alive")),
        }
        result["journal"]["ipc"] = ipc
        g = ipc["gauges"]
        checks["isolated_recorder_ipc"] = (
            ipc["ipc_worker_alive"] is True and ipc["ipc_deadline_watchdog_alive"] is True
            and all(v is not None for v in ipc["counters"].values())
            and all(v is not None for v in g.values())
            and g["process_generation"] > 0
            and 0 < g["ipc_capacity"] >= g["ipc_pending"] + g["ipc_in_flight"]
            and g["ipc_fault_notifications_in_flight"] == 0
        )
    checks["state_metrics"] = all(v is not None for v in result["state_counters"].values())
    checks["refresh_metrics"] = result["refresh"]["last_refresh_age_ms"] is not None and result["refresh"]["last_refresh_cycle_duration_ms"] is not None and result["refresh"]["last_refresh_cycle_failed"] is False
    chains = obj(runtime.get("option_chains"))
    broker_chains = obj(broker.get("chains"))
    for name, expected in STREAMS.items():
        chain = obj(chains.get(name))
        feed = obj(chain.get("option_feed"))
        sampler = obj(chain.get("sampler"))
        consumer = obj(feed.get("durable_consumer"))
        timing = obj(sampler.get("sample_timing"))
        iv = obj(broker_chains.get(name))
        expiry = safe_expiry(feed.get("expiry"))
        selected = safe_expiry(obj(chain.get("expiry_selection")).get("selected_expiry"))
        item = {
            "expiry": expiry, "selected_expiry": selected,
            "roster_sha256": roster_digest(feed.get("tokens"), expected),
            "universe_tokens": count(chain.get("universe_tokens")),
            "option_feed": {"status": enum(feed.get("status"), STATUS_VALUES),
                **counters(feed, ("expected_contracts", "fresh_contracts", "available_contracts", "missing_contracts", "two_sided_quote_contracts"))},
            "sampler": {"status": enum(sampler.get("status"), STATUS_VALUES),
                "cadence_seconds": number(sampler.get("cadence_seconds")),
                "persistence_error_present": ("history_persistence_error" in sampler and sampler["history_persistence_error"] is not None),
                "counters": {**counters(sampler, SAMPLER_COUNTERS), "deadline_misses": count(timing.get("deadline_misses"))},
                "gauges": {**counters(sampler, SAMPLER_GAUGES), **metrics(timing, ("last_duration_ms", "max_duration_ms"))}},
            "consumer": {"status": enum(consumer.get("status"), STATUS_VALUES),
                "phase": enum(consumer.get("phase"), CONSUMER_PHASES),
                "counters": counters(consumer, CONSUMER_COUNTERS),
                "gauges": counters(consumer, CONSUMER_GAUGES)},
            "broker_iv": {"status": enum(iv.get("status"), STATUS_VALUES),
                **counters(iv, ("expected_contracts", "fresh_contracts", "available_contracts",
                               "missing_contracts", "captured_at_ns", "last_success_at_ns", "consecutive_failures"))},
        }
        option = item["option_feed"]
        underlying, expiry_type = name.split("_", 1)
        checks[name + "_scope"] = (chain.get("enabled") is True and item["universe_tokens"] == expected
            and chain.get("symbol") == underlying and chain.get("expiry_type") in ({"WEEKLY", "MONTHLY"} if underlying == "NIFTY" else {"MONTHLY"})
            and feed.get("underlying") == underlying
            and option["expected_contracts"] == expected and expiry is not None and expiry == selected
            and item["roster_sha256"] is not None and observed_day is not None
            and date.fromisoformat(expiry) >= observed_day
            and feed.get("owns_subscriptions") is False and all(
                option[k] is not None and option[k] <= expected for k in ("fresh_contracts", "available_contracts", "missing_contracts", "two_sided_quote_contracts"))
            and option["fresh_contracts"] + option["missing_contracts"] == expected
            and option["two_sided_quote_contracts"] <= option["fresh_contracts"] <= option["available_contracts"])
        checks[name + "_sampler"] = (item["sampler"]["status"] == "LIVE" and item["sampler"]["cadence_seconds"] == 1
            and sampler.get("history_persistence") == "ENABLED" and "history_persistence_error" in sampler
            and not item["sampler"]["persistence_error_present"]
            and all(v is not None for v in item["sampler"]["counters"].values())
            and all(v is not None for v in item["sampler"]["gauges"].values())
            and item["sampler"]["gauges"]["history_persistence_batch_size"] <= 2048)
        checks[name + "_projection"] = (consumer.get("checkpoint_mode") == "DURABLE_PROJECTION"
            and consumer.get("registered") is True and consumer.get("worker_alive") is True
            and consumer.get("durable_replay") is True and item["consumer"]["status"] == "RUNNING"
            and all(v is not None for v in item["consumer"]["counters"].values())
            and all(v is not None for v in item["consumer"]["gauges"].values())
            and item["consumer"]["gauges"]["projection_scan_pages"] == 4
            and item["consumer"]["gauges"]["projection_record_limit"] == 1536
            and item["consumer"]["gauges"]["projection_pending_records"] <= 1536
            and item["consumer"]["gauges"]["last_projection_record_count"] <= 1536
            and item["consumer"]["gauges"]["last_projection_global_rows"] <= 4096
            and item["consumer"]["gauges"]["last_projection_replay_pages"] <= 4)
        checks[name + "_broker_metrics"] = (iv.get("source") == "ANGEL_ONE" and item["broker_iv"]["expected_contracts"] == expected
            and iv.get("underlying") == underlying and safe_expiry(iv.get("expiry")) == expiry
            and item["broker_iv"]["status"] in {"LIVE", "PARTIAL", "PARTIAL_LAST_KNOWN", "LAST_KNOWN"}
            and item["broker_iv"]["captured_at_ns"] is not None
            and item["broker_iv"]["captured_at_ns"] > 0
            and all(item["broker_iv"][k] is not None and item["broker_iv"][k] <= expected for k in ("fresh_contracts", "available_contracts", "missing_contracts")))
        result["chains"][name] = item
    return result


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def fetch_status(timeout=5.0, *, url=None):
    # Resolve the default at call time; scanner paths are fixed loopback
    # endpoints. Preserve the isolated HTTP contract test override.
    try:
        request = Request(URL if url is None else url, headers={"Accept": "application/json", "User-Agent": "algo-integrity-evidence/1"}, method="GET")
        with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=timeout) as response:
            if response.status != 200:
                return None, "HTTP_ERROR"
            raw = response.read(4_000_001)
        if len(raw) > 4_000_000:
            return None, "RESPONSE_TOO_LARGE"
        payload = json.loads(raw)
        return (payload, None) if isinstance(payload, dict) else (None, "INVALID_JSON")
    except HTTPError:
        return None, "HTTP_ERROR"
    except (URLError, TimeoutError, OSError):
        return None, "NETWORK_ERROR"
    except (ValueError, UnicodeError):
        return None, "INVALID_JSON"


def command(*args):
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=5).stdout.strip()


def read_identity(expected_sha):
    """Verify the actual runtime deployment marker, not merely the checkout."""
    deployed = MARKER.read_text(encoding="ascii").strip()
    checkout = command("git", "-C", str(REPO), "rev-parse", "HEAD")
    if not SHA.fullmatch(expected_sha) or deployed != expected_sha or checkout != expected_sha:
        raise ValueError("DEPLOYED_REVISION_MISMATCH")
    if command("git", "-C", str(REPO), "status", "--porcelain", "--untracked-files=no", "--",
               "backend", "deploy/algo-trading.service", "deploy/bootstrap-vps.sh"):
        raise ValueError("TRACKED_RUNTIME_DIRTY")
    fields = {}
    raw = command("systemctl", "show", SERVICE, "-p", "ActiveState", "-p", "MainPID",
                  "-p", "ExecMainStartTimestampMonotonic", "-p", "NRestarts")
    for line in raw.splitlines():
        key, _, value = line.partition("=")
        fields[key] = value
    if fields.get("ActiveState") != "active":
        raise ValueError("SERVICE_NOT_ACTIVE")
    pid, start, restarts = (int(fields[key]) for key in ("MainPID", "ExecMainStartTimestampMonotonic", "NRestarts"))
    if pid <= 0 or start <= 0 or restarts < 0:
        raise ValueError("SERVICE_IDENTITY_INVALID")
    machine = Path("/etc/machine-id").read_bytes().strip()
    boot = Path("/proc/sys/kernel/random/boot_id").read_bytes().strip()
    if not machine or not boot:
        raise ValueError("HOST_IDENTITY_INVALID")
    return {"deployed_sha": deployed, "checkout_sha": checkout, "host_id_sha256": hashlib.sha256(machine).hexdigest(),
            "boot_id_sha256": hashlib.sha256(boot).hexdigest(), "kernel": os.uname().release,
            "main_pid": pid, "start_monotonic_us": start, "restarts": restarts}


RESOURCE_SERVICES = (SERVICE, "algo-analytics.service", "algo-diagnostics.service")
RESOURCE_FIELDS = ("cpu_usage_usec", "cpu_throttled_usec", "memory_bytes",
                   "oom_kills", "io_read_bytes", "io_write_bytes")


def _numeric_fields(path):
    fields = {}
    for line in path.read_text(encoding="ascii").splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1].isdigit():
            fields[parts[0].rstrip(":")] = int(parts[1])
    return fields


def read_resources(pid, *, proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup/system.slice"),
                   filesystem=REPO):
    """Fixed-size read-only Linux counters; never export process names or paths."""
    stat = (proc / str(pid) / "stat").read_text(encoding="ascii")
    # comm can contain spaces and parentheses; fields following its final
    # closing parenthesis use the fixed Linux /proc/<pid>/stat layout.
    tail = stat[stat.rindex(")") + 1:].split()
    memory = _numeric_fields(proc / "meminfo")
    space = os.statvfs(filesystem)
    result = {
        "process_start_ticks": int(tail[19]),
        "process_cpu_ticks": int(tail[11]) + int(tail[12]),
        "clock_ticks_per_second": int(os.sysconf("SC_CLK_TCK")),
        "process_threads": int(tail[17]),
        "process_rss_bytes": int(tail[21]) * int(os.sysconf("SC_PAGE_SIZE")),
        "host_memory_total_bytes": memory["MemTotal"] * 1024,
        "host_memory_available_bytes": memory["MemAvailable"] * 1024,
        "host_swap_total_bytes": memory["SwapTotal"] * 1024,
        "host_swap_free_bytes": memory["SwapFree"] * 1024,
        "disk_total_bytes": space.f_blocks * space.f_frsize,
        "disk_available_bytes": space.f_bavail * space.f_frsize,
        "services": {},
    }
    for service in RESOURCE_SERVICES:
        root = cgroups / service
        try:
            cpu = _numeric_fields(root / "cpu.stat")
            events = _numeric_fields(root / "memory.events")
            io = {"rbytes": 0, "wbytes": 0}
            for line in (root / "io.stat").read_text(encoding="ascii").splitlines():
                for item in line.split()[1:]:
                    key, _, value = item.partition("=")
                    if key in io:
                        io[key] += int(value)
            result["services"][service] = {
                "cpu_usage_usec": cpu["usage_usec"],
                "cpu_throttled_usec": cpu.get("throttled_usec", 0),
                "memory_bytes": int((root / "memory.current").read_text(encoding="ascii")),
                "oom_kills": events["oom_kill"],
                "io_read_bytes": io["rbytes"], "io_write_bytes": io["wbytes"],
            }
        except (OSError, ValueError, KeyError):
            result["services"][service] = None
    return result


def summarize_resources(samples):
    """Sampled resource ranges, not event-level latency or a capacity SLA."""
    if not any("resources" in row for row in samples):
        return None
    scalar = ("process_start_ticks", "process_cpu_ticks", "clock_ticks_per_second",
              "process_threads", "process_rss_bytes", "host_memory_total_bytes",
              "host_memory_available_bytes", "host_swap_total_bytes", "host_swap_free_bytes",
              "disk_total_bytes", "disk_available_bytes")
    rows = [(row, obj(row.get("resources"))) for row in samples]
    valid = [(row, data) for row, data in rows if all(count(data.get(k)) is not None for k in scalar)
             and data["clock_ticks_per_second"] > 0 and data["process_start_ticks"] > 0]
    cpu_percent = []
    identity_changed = False
    for (before, a), (after, b) in zip(valid, valid[1:]):
        elapsed = after["offset_seconds"] - before["offset_seconds"]
        delta = b["process_cpu_ticks"] - a["process_cpu_ticks"]
        if (a["process_start_ticks"] != b["process_start_ticks"]
                or a["clock_ticks_per_second"] != b["clock_ticks_per_second"] or delta < 0):
            identity_changed = True
        elif elapsed > 0:
            cpu_percent.append(round(100 * delta / b["clock_ticks_per_second"] / elapsed, 3))
    def bounds(values):
        return {"min": min(values), "max": max(values)} if values else None
    services = {}
    for service in RESOURCE_SERVICES:
        observed = [obj(obj(data.get("services")).get(service)) for _, data in valid]
        present = [v for v in observed if all(count(v.get(k)) is not None for k in RESOURCE_FIELDS)]
        deltas = {}
        for k in RESOURCE_FIELDS:
            if k == "memory_bytes":
                continue
            seq = [v[k] for v in present]
            deltas[k] = (seq[-1] - seq[0] if len(seq) == len(samples) and seq
                         and all(b >= a for a, b in zip(seq, seq[1:])) else None)
        services[service] = {"samples": len(present), "counter_deltas": deltas,
                             "memory_bytes": bounds([v["memory_bytes"] for v in present])}
    latency = [number(row.get("api_duration_ms")) for row in samples]
    return {"complete": len(valid) == len(samples) and not identity_changed
                        and all(v is not None for v in latency),
            "samples": len(valid), "process_identity_changed": identity_changed,
            "process_cpu_percent_one_core": bounds(cpu_percent),
            "api_duration_ms": bounds([v for v in latency if v is not None]),
            "gauges": {k: bounds([data[k] for _, data in valid])
                       for k in scalar if k not in ("process_start_ticks", "process_cpu_ticks", "clock_ticks_per_second")},
            "services": services,
            "note": "CPU percent is interval-average relative to one core; service counters may be unavailable. No resource threshold certification."}


SCANNER_PATHS = {
    "EARLY_IMPULSE_PRO": "/api/v1/early-impulse/status",
    "POSITIONING": "/api/v1/scanner/positioning/live",
    "VPT_X": "/api/v1/scanner/vpt-x/live",
}
SCANNER_COUNTERS = ("evaluations", "aligned_evaluations", "generated_signals", "observer_errors",
                    "input_faults", "publication_failures", "publication_faults",
                    "over_budget_cycles", "background_faults", "cycles")
SCANNER_TELEGRAM_COUNTERS = ("sent", "unknown", "rejected", "missed", "overflow", "rate_limited",
                             "stream_restarts")
SCANNER_STATUS = frozenset(("AUTO ON", "CHECK HEARTBEAT", "UNAVAILABLE", "TRACKING",
    "PARTIAL_FRAME", "FEED_OBSERVED", "WAITING_FOR_FEED", "NO_DATA", "NO_LIVE_TICKS",
    "CALCULATED", "DEGRADED", "CALCULATION_ERROR", "PUBLICATION_ERROR", "OK", "LIVE",
    "READY", "WAITING_CONFIG", "DISABLED", "WAITING", "MARKET_CLOSED"))


def scanner_identity(value):
    if type(value) is int and value >= 0:
        value = str(value)
    if not isinstance(value, str) or not 0 < len(value) <= 128:
        return None
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def extract_scanner(name, payload):
    """Strict numeric/enum allowlist for independent read-only scanner views."""
    data = obj(payload)
    runner = obj(data.get("runner"))
    perf = obj(data.get("performance"))
    health = obj(data.get("runtime_health"))
    telegram = obj(data.get("telegram"))
    early = name == "EARLY_IMPULSE_PRO"
    symbols = {}
    for symbol in TELEGRAM_SYMBOLS:
        matches = [row for row in data.get("symbols", []) if isinstance(row, dict)
                   and row.get("underlying") == symbol] if isinstance(data.get("symbols"), list) else []
        row = matches[0] if len(matches) == 1 else {}
        symbols[symbol] = {"evaluations": count(row.get("evaluations")),
                           "faults": count(row.get("faults")),
                           "status": enum(row.get("status"), SCANNER_STATUS)}
    return {
        "status": enum(data.get("status") if early else data.get("runner_status"), SCANNER_STATUS),
        "active": flag(data.get("scanner_active")),
        "orders_off": data.get("order_routing_enabled") is False,
        "owns_broker_websocket": flag(data.get("owns_broker_websocket")),
        "time_freshness_gate": flag(data.get("time_freshness_gate")),
        "worker_heartbeat_ok": flag(data.get("worker_heartbeat_ok")),
        "source_heartbeat_ok": flag(data.get("source_heartbeat_ok")),
        "generation_hash": scanner_identity(data.get("feed_epoch") if early else data.get("generation")),
        "worker_instance_hash": scanner_identity(data.get("worker_instance")),
        "published_at_ms": count(data.get("published_at_ms")),
        "source_published_at_ms": count(data.get("source_published_at_ms")),
        "counters": counters({**runner, **perf, **health,
                             "observer_errors": data.get("observer_errors")}, SCANNER_COUNTERS),
        "timing_ms": metrics({**perf, "processing_ms": data.get("processing_ms")},
                             ("processing_ms", "cycle_cpu_ms", "previous_wall_ms",
                              "previous_publish_ms", "previous_background_ms")),
        "symbols": symbols,
        "telegram": {"status": enum(telegram.get("status"), SCANNER_STATUS),
                     "configured": flag(telegram.get("configured")),
                     "stream_attached": flag(telegram.get("stream_attached")),
                     "status_age_ms": count(telegram.get("status_age_ms")),
                     "pending": count(telegram.get("pending")),
                     "counters": counters(telegram, SCANNER_TELEGRAM_COUNTERS)},
    }


def fetch_scanner(name):
    if name not in SCANNER_PATHS:
        raise ValueError("UNKNOWN_SCANNER")
    return fetch_status(timeout=1.0, url="http://127.0.0.1:8000" + SCANNER_PATHS[name])


def summarize_scanners(samples):
    """Separate observational evidence; do not change primary IV integrity gates."""
    result = {}
    for name in SCANNER_PATHS:
        attempts = [obj(row.get("scanner_observation")) for row in samples
                    if obj(row.get("scanner_observation")).get("name") == name]
        snapshots = [obj(row.get("snapshot")) for row in attempts if row.get("error") is None]
        def delta(values):
            if (len(values) != len(attempts) or len(values) < 2 or any(v is None for v in values)
                    or any(b < a for a, b in zip(values, values[1:]))):
                return None
            return values[-1] - values[0]
        identities = [(v.get("generation_hash"), v.get("worker_instance_hash")) for v in snapshots]
        stable = bool(identities) and all(v[0] is not None for v in identities) and len(set(identities)) == 1
        counts = {key: delta([count(obj(v.get("counters")).get(key)) for v in snapshots])
                  if stable else None for key in SCANNER_COUNTERS}
        symbols = {symbol: delta([count(obj(obj(v.get("symbols")).get(symbol)).get("evaluations"))
                                  for v in snapshots]) if stable else None for symbol in TELEGRAM_SYMBOLS}
        # Delivery counters are process/outbox-specific, not per-underlying.
        # A reset or a failed sample invalidates a whole-window delta.
        telegram = {key: delta([count(obj(obj(v.get("telegram")).get("counters")).get(key))
                                for v in snapshots]) if stable else None for key in SCANNER_TELEGRAM_COUNTERS}
        timing = {}
        for key in ("processing_ms", "cycle_cpu_ms", "previous_wall_ms", "previous_publish_ms", "previous_background_ms"):
            values = [number(obj(v.get("timing_ms")).get(key)) for v in snapshots]
            valid = [v for v in values if v is not None]
            timing[key] = {"samples": len(valid), "max": max(valid) if valid else None}
        result[name] = {"attempts": len(attempts), "successful_samples": len(snapshots),
                        "active_samples": sum(v.get("active") is True for v in snapshots),
                        "orders_off_samples": sum(v.get("orders_off") is True for v in snapshots),
                        "no_owned_socket_samples": sum(v.get("owns_broker_websocket") is False for v in snapshots),
                        "stable_observed_identity": stable, "counter_deltas": counts,
                        "evaluation_deltas_by_symbol": symbols, "sampled_timing_ms": timing,
                        "telegram_ready_samples": sum(obj(v.get("telegram")).get("configured") is True
                            and obj(v.get("telegram")).get("status") == "READY" for v in snapshots),
                        "telegram_counter_deltas": telegram,
                        "note": "Sampled evidence only; missing/reset counters are null. No signal or send is required in a quiet window."}
    return result


def series(snapshot):
    """Flatten known counters/gauges without conflating sequence distance with row count."""
    counter = {"feed." + key: count(snapshot["feed"].get(key)) for key in FEED_COUNTERS}
    gauge = {"feed.option_fresh": snapshot["feed"]["option_fresh"],
             "journal.admission_outstanding": snapshot["journal"]["admission_outstanding"],
             "journal.local_committed_sequence": snapshot["journal"]["local_committed_sequence"],
             **{"refresh." + k: v for k, v in snapshot["refresh"].items() if k.endswith("_ms")}}
    def add(target, prefix, values):
        target.update({prefix + "." + k: v for k, v in values.items()})
    for name, group in snapshot["feed_groups"].items():
        add(gauge, "feed_group." + name, group)
    add(counter, "state", snapshot["state_counters"])
    add(counter, "journal", snapshot["journal"]["counters"])
    add(gauge, "journal", snapshot["journal"]["gauges"])
    if snapshot["journal"].get("isolated_recorder") is True:
        ipc = obj(snapshot["journal"].get("ipc"))
        add(counter, "journal.ipc", counters(obj(ipc.get("counters")), IPC_COUNTERS))
        add(gauge, "journal.ipc", obj(ipc.get("gauges")))
    for name, lane in snapshot["lanes"].items():
        add(counter, "lane." + name, counters(lane["counters"], LANE_COUNTERS))
        add(gauge, "lane." + name, lane["gauges"])
    for group in sorted(GROUPS):
        callback = obj(obj(snapshot.get("callbacks")).get(group))
        add(counter, "callback." + group, counters(obj(callback.get("counters")), CALLBACK_COUNTERS))
        add(gauge, "callback." + group, counters(obj(callback.get("gauges")), CALLBACK_GAUGES))
    for name, chain in snapshot["chains"].items():
        for kind in ("sampler", "consumer"):
            add(counter, name + "." + kind, chain[kind]["counters"])
            add(gauge, name + "." + kind, chain[kind]["gauges"])
        add(gauge, name + ".option", {k: v for k, v in chain["option_feed"].items() if k != "status"})
        add(gauge, name + ".broker_iv", {k: v for k, v in chain["broker_iv"].items() if k != "status"})
    return counter, gauge


def summarize_storage(samples, deltas):
    """Window means from counter deltas; sampled maxima are lifetime maxima."""
    def mean_ms(total, count_key):
        elapsed, operations = deltas.get(total), deltas.get(count_key)
        if elapsed is None or operations is None or operations <= 0:
            return None
        return round(elapsed / operations / 1e6, 6)

    def observed_delta(values):
        # Optional metrics may be unavailable in external recorder mode.
        # Do not bridge missing endpoints or a reset.
        if len(values) != len(samples) or not values or any(v is None for v in values):
            return None
        if any(b < a for a, b in zip(values, values[1:])):
            return None
        return values[-1] - values[0]

    journals = [obj(obj(row.get("snapshot")).get("journal")) for row in samples]
    consistent = sum(j.get("spool_snapshot_consistent") is True for j in journals)
    phases = {}
    for phase in SPOOL_PHASES:
        rows = [obj(obj(j.get("spool_phases")).get(phase)) for j in journals]
        counts = [count(row.get(phase + "_count")) for row in rows]
        totals = [count(row.get(phase + "_total_ns")) for row in rows]
        maxima = [count(row.get(phase + "_max_ns")) for row in rows]
        n, elapsed = observed_delta(counts), observed_delta(totals)
        phases[phase] = {
            "samples_present": sum(a is not None and b is not None and c is not None
                                   for a, b, c in zip(counts, totals, maxima)),
            "window_count": n, "window_total_ns": elapsed,
            "window_mean_ms": round(elapsed / n / 1e6, 6) if n and elapsed is not None else None,
            "sampled_lifetime_max_ns": max((v for v in maxima if v is not None), default=None),
        }
    checkpoints = {
        key: observed_delta([count(obj(j.get("checkpoint_metrics")).get(key)) for j in journals])
        for key in CHECKPOINT_METRICS
    }
    return {
        "recorder_window_mean_ms": {
            "append_ack_per_record": mean_ms("journal.append_ack_total_ns", "journal.append_ack_count"),
            "append_batch_elapsed": mean_ms("journal.append_fsync_total_ns", "journal.append_fsync_count"),
            "sqlite_commit_per_batch": mean_ms("journal.sqlite_commit_total_ns", "journal.batches"),
            "checkpoint_sync_per_write": mean_ms("journal.checkpoint_sync_total_ns", "journal.checkpoint_writes"),
            "replay_read_per_page": mean_ms("journal.replay_read_total_ns", "journal.replay_pages_read"),
        },
        "spool_consistent_samples": consistent,
        "spool_phase_evidence": phases,
        "checkpoint_store_counter_deltas": checkpoints,
        "note": "Append batch elapsed includes more than fsync. Physical spool phase means require complete consistent samples. Missing optional metrics are null, not zero. Lock wait is not proof of SQLite WAL contention. No event-level p99 is inferred.",
    }


def summarize(samples, *, duration, interval, identity_start, identity_end, interrupted=False):
    failures = {}
    counters_by_key, gauges_by_key = {}, {}
    previous_server = None
    previous_sampler_stamps = {}
    sampler_not_advanced = {name: 0 for name in STREAMS}
    previous_expiries = {}
    previous_rosters = {}
    rotations = 0
    roster_changes = 0
    previous_generations = {}
    generation_changes = {}
    timing_offsets = []
    for row in samples:
        if row["error"]:
            failures[row["error"]] = failures.get(row["error"], 0) + 1
            continue
        snap = row["snapshot"]
        stamp = snap["sampled_at_ms"]
        if (stamp is None or (previous_server is not None and stamp <= previous_server)
                or not row["wall_start_ms"] - 1000 <= stamp <= row["wall_end_ms"] + 1000):
            failures["INVALID_SERVER_TIMELINE"] = failures.get("INVALID_SERVER_TIMELINE", 0) + 1
        else:
            previous_server = stamp
        timing_offsets.append(row["offset_seconds"])
        for key, good in snap["checks"].items():
            if not good:
                failures[key] = failures.get(key, 0) + 1
        for name, chain in snap["chains"].items():
            expiry = chain["expiry"]
            if name in previous_expiries and expiry != previous_expiries[name]:
                rotations += 1
            previous_expiries[name] = expiry
            roster = chain["roster_sha256"]
            if name in previous_rosters and roster != previous_rosters[name]:
                roster_changes += 1
            previous_rosters[name] = roster
            sampled = chain["sampler"]["gauges"]["sampled_at_ns"]
            if sampled is not None and name in previous_sampler_stamps and sampled <= previous_sampler_stamps[name]:
                sampler_not_advanced[name] += 1
            if sampled is not None:
                previous_sampler_stamps[name] = sampled
        counter, gauge = series(snap)
        # Reconnect/retirement can replace process-local counters between two
        # successful samples. Without continuous generation ownership, their
        # difference would not be an unsegmented clean-loss observation.
        generation_keys = [*(f"lane.{name}.lane_generation" for name in LANES),
                           *(f"callback.{group}.generation" for group in sorted(GROUPS))]
        if snap["journal"].get("isolated_recorder") is True:
            generation_keys.append("journal.ipc.process_generation")
        for key in generation_keys:
            generation = count(gauge.get(key))
            if generation is None or generation == 0:
                failures["MISSING_GENERATION"] = failures.get("MISSING_GENERATION", 0) + 1
            elif key in previous_generations and generation != previous_generations[key]:
                generation_changes[key] = generation_changes.get(key, 0) + 1
            if generation is not None:
                previous_generations[key] = generation
        for key, value in counter.items():
            counters_by_key.setdefault(key, []).append(value)
        for key, value in gauge.items():
            gauges_by_key.setdefault(key, []).append(value)
    resets = []
    missing_counter_samples = []
    deltas = {}
    for key, values in counters_by_key.items():
        if len(values) != len(samples) or any(v is None for v in values):
            missing_counter_samples.append(key)
            deltas[key] = None
        elif any(b < a for a, b in zip(values, values[1:])):
            resets.append(key)
            deltas[key] = None
        else:
            deltas[key] = values[-1] - values[0]
    maxima = {key: max((v for v in values if v is not None), default=None) for key, values in gauges_by_key.items()}
    minima = {key: min((v for v in values if v is not None), default=None) for key, values in gauges_by_key.items()}
    # Require real coverage of the whole window, not a burst of samples.
    timeline_ok = (len(timing_offsets) >= math.floor(duration / interval)
        and bool(timing_offsets) and timing_offsets[0] <= interval
        and timing_offsets[-1] >= duration - interval
        and all(0 < b - a <= interval * 1.5 for a, b in zip(timing_offsets, timing_offsets[1:])))
    if not timeline_ok:
        failures["INCOMPLETE_TIMELINE"] = 1
    if not identity_start or identity_start != identity_end:
        failures["RUNTIME_IDENTITY_CHANGED"] = 1
    if resets:
        failures["COUNTER_RESET"] = len(resets)
    if missing_counter_samples:
        failures["MISSING_COUNTER_SAMPLES"] = len(missing_counter_samples)
    if generation_changes:
        failures["UNSEGMENTED_GENERATION_CHANGE"] = sum(generation_changes.values())
    if rotations:
        # A rotation can be normal, but its sampler/consumer counters must not
        # be combined across an unverified epoch. Preserve samples and rerun.
        failures["EXPIRY_ROTATION"] = rotations
    if interrupted:
        failures["INTERRUPTED"] = 1
    # A verified exact duplicate is expected rejection, not a delivery fault.
    # Explicit discarded/failed/admission-drop counters are separately gated;
    # this is not a proof of exchange-level loss or adjacent-stage equality.
    critical = {"state.durable_admission_errors", "state.durable_admission_rejected",
                "journal.recorder_errors", "journal.spool_capacity_rejections", "journal.append_queue_overflows",
                "journal.append_ack_timeout_count", "journal.append_late_durable_count"}
    critical.update("journal.ipc." + field for field in (
        "ipc_rejected", "ipc_cancelled_before_send", "ipc_uncertain", "ipc_ack_timeouts",
        "ipc_fault_wakeup_errors", "ipc_recovery_failures",
    ))
    critical.update("feed." + field for field in (
        "delivery_errors", "normalized_delivery_errors", "normalizer_errors",
        "missing_callback_routes", "missing_descriptor_records",
        "failure_recovery_admission_rejections", "socket_operation_worker_failures",
        "socket_operation_worker_timeouts",
    ))
    for group in GROUPS:
        critical.update("callback." + group + "." + field for field in (
            "overflow_batches", "discarded_batches", "payload_copy_errors", "callback_errors",
        ))
    for lane in LANES:
        critical.update("lane." + lane + "." + field for field in (
            "overflow_events", "overflow_rejected", "overflow_discarded", "shutdown_discarded",
            "handler_errors", "handler_failure_discarded", "handler_failure_rejected",
            "provider_sequence_callback_errors", "recovery_discarded", "recovery_rejected",
            "orphaned_claims_discarded", "recovery_start_errors"))
    for name in STREAMS:
        critical.update({name + ".sampler.history_persistence_dropped_count", name + ".consumer.errors"})
    increases = {key: deltas[key] for key in sorted(critical) if (deltas.get(key) or 0) > 0}
    if increases:
        failures["INTEGRITY_COUNTER_INCREASE"] = len(increases)
    # No moving counters means no live evidence even when a health flag is true.
    if not (deltas.get("feed.ticks_received") or 0) > 0:
        failures["NO_FEED_PROGRESS"] = 1
    # Aggregate ingress can hide a stalled sibling. Require independent
    # progress over the full observation window; do not reject individual
    # ticks by age, demand identical adjacent-stage counts, or assume every
    # instrument trades during every sample.
    required_progress = ["state.durable_admitted_ticks", "journal.append_ack_count",
                         "journal.sqlite_committed"]
    required_progress.extend(f"lane.{lane}.{counter}"
                             for lane in LANES for counter in ("accepted", "processed"))
    required_progress.extend(f"callback.{group}.{counter}"
                             for group in sorted(GROUPS)
                             for counter in ("accepted_batches", "processed_batches"))
    progress_missing = [key for key in required_progress if not (deltas.get(key) or 0) > 0]
    if progress_missing:
        failures["INDEPENDENT_PIPELINE_NO_PROGRESS"] = len(progress_missing)
    for name in STREAMS:
        if sampler_not_advanced[name]:
            failures[name + "_SAMPLER_NOT_ADVANCING"] = sampler_not_advanced[name]
        if not (deltas.get(name + ".consumer.projection_checkpoint_batches") or 0) > 0:
            failures[name + "_NO_PROJECTION_PROGRESS"] = 1
    storage_summary = summarize_storage(samples, deltas)
    telegram_summary = summarize_telegram(samples)
    evaluations = [count(obj(row.get("snapshot")).get("last_evaluation_ns")) for row in samples]
    valid_evaluations = [v for v in evaluations if v is not None]
    resource_summary = summarize_resources(samples)
    if resource_summary is not None and not resource_summary["complete"]:
        failures["RESOURCE_EVIDENCE_INCOMPLETE"] = 1
    extended = None
    if any("extended_resources" in row for row in samples):
        extended = load_resource_evidence().summarize_resource_samples(
            [{"resources": row.get("extended_resources")} for row in samples],
            duration=duration, interval=interval, identity=identity_start)
        if not extended["complete"]:
            failures["EXTENDED_RESOURCE_EVIDENCE_INCOMPLETE"] = 1
    return {"observation_complete": not failures, "failed_checks": failures,
            "extended_resource_evidence": extended,
            "resource_evidence": resource_summary,
            "storage_evidence": storage_summary,
            "iv_telegram_evidence": telegram_summary,
            "independent_scanner_evidence": summarize_scanners(samples),
            "iv_evaluation_evidence": {"samples_present": len(valid_evaluations),
                "distinct_sampled_evaluation_timestamps": len(set(valid_evaluations)),
                "note": "Sampled IV evaluation timestamps, not complete strategy execution counts or latency."},
            "sample_count": len(samples), "counter_resets": sorted(resets), "counter_deltas": deltas,
            "missing_counter_samples": sorted(missing_counter_samples), "generation_changes": generation_changes,
            "expiry_rotations": rotations, "roster_changes": roster_changes,
            "sampler_nonadvancing_samples": sampler_not_advanced,
            "integrity_counter_increases": increases,
            "independent_progress_deltas": {key: deltas.get(key) for key in required_progress},
            "independent_progress_missing": progress_missing,
            "sampled_gauge_min": minima, "sampled_gauge_max": maxima,
            "production_certified": False,
            "notes": ["Observed gauges are sampled values, not event-level percentiles.",
                      "Reserved and committed sequence distances are not row backlog counts.",
                      "No automatic tolerance, strategy accuracy, pressure or production certification is inferred."]}


def capture(expected_sha, phase, duration=900, interval=15, *, identity_reader=read_identity,
            fetcher=fetch_status, monotonic=time.monotonic, wall_ns=time.time_ns, sleep=time.sleep,
            resource_reader=None, scanner_reader=None, extended_resource_reader=None):
    if not SHA.fullmatch(expected_sha) or phase not in PHASES or type(duration) is not int or not 900 <= duration <= 3600 or type(interval) is not int or not 10 <= interval <= 60:
        raise ValueError("INVALID_CAPTURE_CONFIGURATION")
    identity_start = identity_reader(expected_sha)
    start_wall = wall_ns()
    start = monotonic()
    end = start + duration
    samples = []
    interrupted = False
    next_at = start
    try:
        while True:
            now = monotonic()
            if now < next_at:
                sleep(next_at - now)
            offset = monotonic() - start
            wall_start = wall_ns() // 1_000_000
            api_start = monotonic()
            payload, error = fetcher()
            api_duration_ms = round((monotonic() - api_start) * 1000, 3)
            wall_end = wall_ns() // 1_000_000
            row = {"offset_seconds": round(offset, 6), "wall_start_ms": wall_start,
                   "wall_end_ms": wall_end, "error": error,
                   "snapshot": None if error else extract(payload)}
            if resource_reader is not None:
                row["api_duration_ms"] = api_duration_ms
                try:
                    row["resources"] = resource_reader(identity_start["main_pid"])
                except (OSError, ValueError, KeyError, IndexError):
                    row["resources"] = None
            if extended_resource_reader is not None:
                try:
                    row["extended_resources"] = extended_resource_reader()
                except (OSError, ValueError, subprocess.SubprocessError):
                    row["extended_resources"] = None
            if scanner_reader is not None and not error and isinstance(payload, dict) and payload.get("market_open") is True and payload.get("orders_enabled") is False:
                name = tuple(SCANNER_PATHS)[len(samples) % len(SCANNER_PATHS)]
                try:
                    scanner_data, scanner_error = scanner_reader(name)
                    row["scanner_observation"] = {"name": name, "error": scanner_error,
                        "snapshot": None if scanner_error else extract_scanner(name, scanner_data)}
                except (OSError, ValueError, TypeError, KeyError, RecursionError):
                    row["scanner_observation"] = {"name": name, "error": "SCANNER_READ_ERROR", "snapshot": None}
            samples.append(row)
            if monotonic() >= end:
                break
            if len(samples) == 1 and isinstance(payload, dict) and (payload.get("market_open") is False or payload.get("orders_enabled") is True):
                # A closed session or active orders cannot supply this phase.
                # Preserve the failed observation without wasting 15 minutes.
                break
            # Never burst catch-up requests if the previous sample ran late.
            planned = next_at + interval
            next_at = min(end, planned if planned > monotonic() else monotonic() + interval)
    except KeyboardInterrupt:
        interrupted = True
    try:
        identity_end = identity_reader(expected_sha)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        identity_end = None
    report = summarize(samples, duration=duration, interval=interval,
                       identity_start=identity_start, identity_end=identity_end, interrupted=interrupted)
    elapsed = monotonic() - start
    if elapsed < duration:
        report["failed_checks"]["PHASE_TOO_SHORT"] = 1
        report["observation_complete"] = False
    return {"schema_version": SCHEMA_VERSION, "evidence_kind": "market_hours_integrity_observation",
            "collector_sha256": collector_sha256(),
            "phase": phase, "expected_sha": expected_sha, "identity_start": identity_start,
            "identity_end": identity_end, "started_at": datetime.fromtimestamp(start_wall / 1e9, timezone.utc).isoformat(),
            "ended_at": datetime.fromtimestamp(wall_ns() / 1e9, timezone.utc).isoformat(),
            "duration_seconds": elapsed, "requested_duration_seconds": duration, "interval_seconds": interval,
            "samples": samples, "summary": report}


def aware_datetime(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None or stamp.utcoffset() is None:
        raise ValueError("NAIVE_PHASE_TIMESTAMP")
    return stamp


def collector_sha256():
    """Bind the evidence contract to the actual standalone collector bytes."""
    script = Path(__file__)
    return hashlib.sha256(script.read_bytes() + script.with_name("market_resource_evidence.py").read_bytes()).hexdigest()


def valid_identity(identity, expected_sha):
    return (identity.get("deployed_sha") == identity.get("checkout_sha") == expected_sha
            and all(isinstance(identity.get(key), str) and re.fullmatch(r"[0-9a-f]{64}", identity[key])
                    for key in ("host_id_sha256", "boot_id_sha256"))
            and isinstance(identity.get("kernel"), str) and bool(identity["kernel"])
            and all(count(identity.get(key)) is not None for key in ("main_pid", "start_monotonic_us", "restarts"))
            and identity["main_pid"] > 0 and identity["start_monotonic_us"] > 0)


def compare_captures(paths, expected_sha):
    """Re-evaluate three observations and bind hashes to the same runtime.

    This checks consistency only. Local files are not a signed attestation,
    and no workload, statistical tolerance or independent oracle is verified.
    """
    from zoneinfo import ZoneInfo
    if not SHA.fullmatch(expected_sha) or len(paths) != len(PHASES):
        raise ValueError("INVALID_COMPARISON_CONFIGURATION")
    seen = set()
    identity = None
    session_day = None
    prior_end = None
    failures = []
    phases = {}
    extended_modes = set()
    ipc_modes = set()
    ipc_generations = set()
    for name, path in zip(PHASES, paths):
        with Path(path).open("rb") as stream:
            raw = stream.read(32_000_001)
        if not raw or len(raw) > 32_000_000:
            raise ValueError("MISSING_OR_OVERSIZE_EVIDENCE")
        digest = hashlib.sha256(raw).hexdigest()
        if digest in seen:
            raise ValueError("DUPLICATE_EVIDENCE")
        seen.add(digest)
        doc = json.loads(raw)
        if (not isinstance(doc, dict) or doc.get("schema_version") != SCHEMA_VERSION
                or doc.get("evidence_kind") != "market_hours_integrity_observation"
                or doc.get("phase") != name or doc.get("expected_sha") != expected_sha
                or doc.get("collector_sha256") != collector_sha256()):
            raise ValueError("PHASE_OR_REVISION_MISMATCH")
        current = obj(doc.get("identity_start"))
        if (not valid_identity(current, expected_sha) or current != doc.get("identity_end")):
            failures.append(name + "_RUNTIME_IDENTITY")
        if identity is None:
            identity = current
        elif current != identity:
            failures.append(name + "_CROSS_PHASE_IDENTITY")
        started, ended = aware_datetime(doc["started_at"]), aware_datetime(doc["ended_at"])
        duration, interval = doc["requested_duration_seconds"], doc["interval_seconds"]
        elapsed = number(doc.get("duration_seconds"))
        if (type(duration) is not int or not 900 <= duration <= 3600
                or type(interval) is not int or not 10 <= interval <= 60
                or elapsed is None or elapsed < duration
                or (ended - started).total_seconds() < duration
                or (prior_end is not None and started < prior_end)):
            failures.append(name + "_PHASE_WINDOW")
        prior_end = ended
        day = started.astimezone(ZoneInfo("Asia/Kolkata")).date()
        if session_day is None:
            session_day = day
        if day != session_day or ended.astimezone(ZoneInfo("Asia/Kolkata")).date() != session_day:
            failures.append(name + "_SESSION_DATE")
        rows = doc["samples"]
        if not isinstance(rows, list) or not 1 <= len(rows) <= 362:
            raise ValueError("INVALID_SAMPLE_LIST")
        extended_modes.add(any("extended_resources" in row for row in rows))
        for row in rows:
            journal = obj(obj(row.get("snapshot")).get("journal"))
            if not journal:
                continue
            isolated = journal.get("isolated_recorder") is True
            ipc_modes.add(isolated)
            if isolated:
                generation = count(obj(obj(journal.get("ipc")).get("gauges")).get("process_generation"))
                if generation is not None:
                    ipc_generations.add(generation)
        start_ms, end_ms = started.timestamp() * 1000, ended.timestamp() * 1000
        for row in rows:
            offset = number(row.get("offset_seconds"))
            before, after = count(row.get("wall_start_ms")), count(row.get("wall_end_ms"))
            if (offset is None or before is None or after is None
                    or not start_ms - 1 <= before <= after <= end_ms + 1
                    or abs(before - start_ms - offset * 1000) > 2000):
                failures.append(name + "_WALL_TIMELINE")
                break
        computed = summarize(rows, duration=duration, interval=interval, identity_start=current,
                             identity_end=doc.get("identity_end"))
        if not computed["observation_complete"] or doc.get("summary") != computed:
            failures.append(name + "_OBSERVATION_INCOMPLETE_OR_MISMATCH")
        phases[name] = {"sha256": digest, "bytes": len(raw), "sample_count": len(rows),
                        "recomputed_observation_complete": computed["observation_complete"]}
    if len(extended_modes) != 1:
        failures.append("CROSS_PHASE_RESOURCE_EVIDENCE_MODE")
    if len(ipc_modes) > 1:
        failures.append("CROSS_PHASE_IPC_MODE")
    if len(ipc_generations) > 1:
        failures.append("CROSS_PHASE_IPC_GENERATION")
    return {"evidence_kind": "market_hours_integrity_comparison", "expected_sha": expected_sha,
            "schema_version": SCHEMA_VERSION, "collector_sha256": collector_sha256(),
            "phase_artifacts": phases, "failed_checks": sorted(set(failures)),
            "observation_complete": not failures, "production_certified": False,
            "note": "Consistency and hash binding only; independent raw evidence, approved tolerances and workload review remain required."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-sha", required=True, help="full deployed runtime SHA (not the PR head unless actually deployed)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--phase", choices=PHASES)
    mode.add_argument("--compare", nargs=3, type=Path, metavar=("BASELINE", "PRESSURE", "RECOVERY"),
                      help="offline comparison of captured phase JSON files")
    parser.add_argument("--duration-seconds", type=int, default=900)
    parser.add_argument("--interval-seconds", type=int, default=15)
    parser.add_argument("--output", type=Path, required=True, help="new local JSON evidence file; no overwrite")
    args = parser.parse_args()
    try:
        # Reserve output before observing; do not overwrite prior evidence.
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            try:
                report = (compare_captures(args.compare, args.expected_sha) if args.compare else
                          capture(args.expected_sha, args.phase, args.duration_seconds, args.interval_seconds,
                                  resource_reader=read_resources, scanner_reader=fetch_scanner,
                                  extended_resource_reader=load_resource_evidence().collect_resource_sample))
            except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
                json.dump({"evidence_kind": "market_hours_integrity_observation", "status": "PRECONDITION_FAILED",
                           "production_certified": False}, stream)
                stream.write("\n")
                print("PRECONDITION_FAILED: verify runtime marker, checkout, service and configuration")
                return 2
            json.dump(report, stream, indent=2, sort_keys=True, allow_nan=False)
            stream.write("\n")
        summary = report if args.compare else report["summary"]
        print(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False))
        return 0 if summary["observation_complete"] else 1
    except OSError:
        print("OUTPUT_NOT_AVAILABLE")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

