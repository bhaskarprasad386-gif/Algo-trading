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
)
RECORDER_GAUGES = (
    "pending_bytes", "append_queue_depth", "append_in_flight",
    "append_queue_capacity", "append_oldest_pending_age_ns", "append_oldest_in_flight_age_ns",
)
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
        },
        "refresh": {
            "status": enum(health.get("status"), STATUS_VALUES),
            "last_refresh_age_ms": number(health.get("last_refresh_age_ms")),
            "active_refresh_cycle_age_ms": number(health.get("active_refresh_cycle_age_ms")),
            "last_refresh_cycle_duration_ms": number(health.get("last_refresh_cycle_duration_ms")),
            "last_refresh_cycle_failed": flag(health.get("last_refresh_cycle_failed")),
        },
        "chains": {},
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
            and chain.get("symbol") == underlying and chain.get("expiry_type") == expiry_type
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


def fetch_status(timeout=5.0):
    # Fixed loopback address, no credentials and no redirect following.
    try:
        request = Request(URL, headers={"Accept": "application/json", "User-Agent": "algo-integrity-evidence/1"}, method="GET")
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
                "journal.recorder_errors", "journal.spool_capacity_rejections", "journal.append_queue_overflows"}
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
    for name in STREAMS:
        if sampler_not_advanced[name]:
            failures[name + "_SAMPLER_NOT_ADVANCING"] = sampler_not_advanced[name]
        if not (deltas.get(name + ".consumer.projection_checkpoint_batches") or 0) > 0:
            failures[name + "_NO_PROJECTION_PROGRESS"] = 1
    return {"observation_complete": not failures, "failed_checks": failures,
            "sample_count": len(samples), "counter_resets": sorted(resets), "counter_deltas": deltas,
            "missing_counter_samples": sorted(missing_counter_samples), "generation_changes": generation_changes,
            "expiry_rotations": rotations, "roster_changes": roster_changes,
            "sampler_nonadvancing_samples": sampler_not_advanced,
            "integrity_counter_increases": increases,
            "sampled_gauge_min": minima, "sampled_gauge_max": maxima,
            "production_certified": False,
            "notes": ["Observed gauges are sampled values, not event-level percentiles.",
                      "Reserved and committed sequence distances are not row backlog counts.",
                      "No automatic tolerance, strategy accuracy, pressure or production certification is inferred."]}


# Fixed allowlist: never read process command lines, environments, broker
# payloads or arbitrary filesystem paths. Inactive shadow roles are explicit.
RESOURCE_UNITS = (
    "algo-trading.service", "algo-analytics.service", "algo-vptx.service",
    "algo-positioning.service", "algo-market-data.service",
    "algo-market-data-api.service", "algo-cpu-coordinator.service",
    "algo-diagnostics.service", "algo-frontend.service", "algo-background.slice",
    "algo-external-replay@replay-a.service", "algo-external-replay@replay-b.service",
)
RESOURCE_PROPS = ("Id", "LoadState", "ActiveState", "MainPID", "ControlGroup",
                  "ExecMainStartTimestampMonotonic", "NRestarts")
CPU_FIELDS = ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec")
MEM_FIELDS = ("anon", "file", "kernel", "slab", "shmem", "sock")
MEM_EVENTS = ("low", "high", "max", "oom", "oom_kill")
HOST_MEM = ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree")
RESOURCE_READ_LIMIT = 65_536


def bounded_text(path, limit=RESOURCE_READ_LIMIT):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("resource file exceeds bound")
    return raw.decode("ascii")


def unsigned(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        return count(int(value))
    return None


def parse_numeric_fields(raw, names):
    fields = {}
    for line in raw.splitlines():
        parts = line.split()
        if parts and parts[0] in names:
            key = parts[0]
            fields[key] = unsigned(parts[1]) if len(parts) == 2 and key not in fields else None
    return {key: fields.get(key) for key in names}


def parse_pressure(raw):
    results = {}
    for line in raw.splitlines():
        parts = line.split()
        if not parts or parts[0] not in ("some", "full"):
            continue
        kind = parts[0]
        if kind in results:
            raise ValueError("duplicate PSI row")
        fields = {}
        for part in parts[1:]:
            key, sep, value = part.partition("=")
            if not sep or key in fields:
                raise ValueError("invalid PSI row")
            fields[key] = value
        avg = float(fields.get("avg10", "nan"))
        total = unsigned(fields.get("total"))
        if not math.isfinite(avg) or not 0 <= avg <= 100 or total is None:
            raise ValueError("invalid PSI sample")
        results[kind] = {"avg10_pct": avg, "total_usec": total}
    if "some" not in results:
        raise ValueError("missing PSI row")
    return results


def read_optional(path, parser):
    try:
        return parser(bounded_text(path))
    except (OSError, ValueError, UnicodeError):
        return None


def read_limit(raw):
    value = raw.strip()
    if value == "max":
        return "max"
    parsed = unsigned(value)
    if parsed is None:
        raise ValueError("invalid cgroup limit")
    return parsed


def cpu_limit(raw):
    parts = raw.split()
    if len(parts) != 2:
        raise ValueError("invalid cpu.max")
    limit, period = read_limit(parts[0]), unsigned(parts[1])
    if not period or limit == 0:
        raise ValueError("invalid CPU quota")
    return {"quota_usec": limit, "period_usec": period}


def read_systemd_units():
    # One bounded call per interval, including unloaded optional services.
    result = subprocess.run(["systemctl", "show", "--no-pager", "--all",
                             *("--property=" + key for key in RESOURCE_PROPS), *RESOURCE_UNITS],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            timeout=4, check=False)
    if len(result.stdout) > RESOURCE_READ_LIMIT:
        raise ValueError("systemd response exceeds bound")
    rows = {}
    for block in result.stdout.decode("ascii").split("\n\n"):
        fields = {}
        for line in block.splitlines():
            key, sep, val = line.partition("=")
            if sep and key in RESOURCE_PROPS:
                if key in fields:
                    raise ValueError("duplicate systemd property")
                fields[key] = val
        unit = fields.get("Id")
        if unit in RESOURCE_UNITS:
            if unit in rows:
                raise ValueError("duplicate systemd unit")
            rows[unit] = fields
    return rows


def cgroup_path(root, raw, unit):
    # systemd ControlGroup is used only after strict confinement and exact
    # unit-name validation. No arbitrary proc or cgroup paths are emitted.
    if not isinstance(raw, str) or not raw.startswith("/") or len(raw) > 512:
        raise ValueError("invalid cgroup path")
    parts = raw[1:].split("/")
    if not parts or parts[-1] != unit or any(
            not re.fullmatch(r"[A-Za-z0-9_.@-]{1,160}", p) or p in (".", "..") for p in parts):
        raise ValueError("invalid cgroup path")
    resolved = (root / Path(*parts)).resolve(strict=True)
    if root not in resolved.parents or resolved.name != unit or not resolved.is_dir():
        raise ValueError("cgroup path escaped root")
    return resolved


def read_service_resources(unit, fields, root):
    fields = obj(fields)
    state = enum(fields.get("ActiveState"), {"active", "inactive", "failed", "activating", "deactivating", "reloading"})
    loaded = enum(fields.get("LoadState"), {"loaded", "not-found", "masked", "error", "bad-setting", "stub"})
    row = {"state": state, "load_state": loaded, "metrics": None, "identity": None}
    if state != "active" or loaded != "loaded":
        return row
    try:
        group = cgroup_path(root, fields.get("ControlGroup"), unit)
        before = group.stat().st_ino
        identity = {"inode": before}
        if unit.endswith(".service"):
            identity.update({
                "main_pid": unsigned(fields.get("MainPID")),
                "start_monotonic_us": unsigned(fields.get("ExecMainStartTimestampMonotonic")),
                "restarts": unsigned(fields.get("NRestarts")),
            })
        # These are cgroup totals; memory.stat categories can overlap
        # (shmem is included in file). Do not sum selected categories.
        data = {
            "cpu": read_optional(group / "cpu.stat", lambda raw: parse_numeric_fields(raw, CPU_FIELDS)),
            "cpu_max": read_optional(group / "cpu.max", cpu_limit),
            "memory": read_optional(group / "memory.stat", lambda raw: parse_numeric_fields(raw, MEM_FIELDS)),
            "memory_events": read_optional(group / "memory.events", lambda raw: parse_numeric_fields(raw, MEM_EVENTS)),
            **{key.replace(".", "_"): read_optional(group / key, read_limit)
               for key in ("memory.current", "memory.peak", "memory.high", "memory.max",
                           "memory.swap.current", "pids.current", "pids.max")},
            "pressure": {kind: read_optional(group / (kind + ".pressure"), parse_pressure)
                         for kind in ("cpu", "memory", "io")},
        }
        if before != group.stat().st_ino:
            raise ValueError("cgroup identity changed while sampling")
        row.update({"identity": identity, "metrics": data})
    except (OSError, ValueError, UnicodeError):
        pass
    return row


def read_host_resources(proc):
    def mem(raw):
        values = {}
        for line in raw.splitlines():
            words = line.split()
            if words and words[0].rstrip(":") in HOST_MEM:
                key = words[0].rstrip(":")
                parsed = unsigned(words[1]) if len(words) == 3 and words[2] == "kB" else None
                values[key] = parsed * 1024 if parsed is not None and key not in values else None
        return {key: values.get(key) for key in HOST_MEM}
    def cpu(raw):
        lines = raw.splitlines()
        row = lines[0].split() if lines else []
        if len(row) < 9 or row[0] != "cpu":
            raise ValueError("missing aggregate CPU time")
        # Linux guest time already included in user/nice; don't count twice.
        values = [unsigned(v) for v in row[1:9]]
        if any(v is None for v in values):
            raise ValueError("invalid aggregate CPU time")
        return {"total_ticks": sum(values), "idle_ticks": values[3], "iowait_ticks": values[4],
                "steal_ticks": values[7]}
    return {
        "logical_cpus": os.cpu_count(),
        "memory": read_optional(proc / "meminfo", mem),
        "cpu": read_optional(proc / "stat", cpu),
        "pressure": {kind: read_optional(proc / "pressure" / kind, parse_pressure)
                     for kind in ("cpu", "memory", "io")},
        "vm": read_optional(proc / "vmstat", lambda raw: parse_numeric_fields(raw, ("pswpin", "pswpout", "oom_kill"))),
    }


def collect_resource_sample(*, cgroup_root=Path("/sys/fs/cgroup"), proc=Path("/proc"),
                            unit_reader=read_systemd_units, clock=time.monotonic_ns):
    started = clock()
    try:
        root = cgroup_root.resolve(strict=True)
        units = unit_reader()
        host = read_host_resources(proc)
        services = {unit: read_service_resources(unit, units.get(unit), root) for unit in RESOURCE_UNITS}
        return {"sample_monotonic_ns": started, "collection_ns": max(0, clock()-started),
                "host": host, "units": services}
    except (OSError, ValueError, UnicodeError, subprocess.SubprocessError):
        return {"sample_monotonic_ns": started, "collection_ns": max(0, clock()-started),
                "host": None, "units": {}}


def summarize_resource_samples(rows, *, duration=None, interval=None, identity=None):
    """Rate from counter deltas, never from one ps snapshot or lifetime average."""
    failures = {}
    def fail(key):
        failures[key] = failures.get(key, 0) + 1
    resource = [obj(row.get("resources")) for row in rows]
    stamps = [count(sample.get("sample_monotonic_ns")) for sample in resource]
    if len(stamps) < 2 or any(stamp is None for stamp in stamps) or any(
            b <= a for a, b in zip(stamps, stamps[1:])):
        fail("RESOURCE_TIMELINE")
    window_ns = stamps[-1]-stamps[0] if "RESOURCE_TIMELINE" not in failures else 0
    if interval is not None and ("RESOURCE_TIMELINE" in failures or
            window_ns < (duration-interval*1.5)*1e9 or
            any(b-a > interval*2*1e9 for a,b in zip(stamps, stamps[1:]))):
        fail("RESOURCE_WINDOW_INCOMPLETE")
    if any(count(x.get("collection_ns")) is None or x["collection_ns"] > 8_000_000_000 for x in resource):
        fail("RESOURCE_COLLECTION_DEADLINE")
    def delta(values, key):
        values = [count(v) for v in values]
        if len(values) < 2 or any(v is None for v in values):
            fail(key + ".missing")
            return None
        if any(b < a for a, b in zip(values, values[1:])):
            fail(key + ".reset")
            return None
        return values[-1]-values[0]
    def maximum(values):
        return max((v for v in (number(x) for x in values) if v is not None), default=None)
    host_rows = [obj(x.get("host")) for x in resource]
    mem = [obj(x.get("memory")) for x in host_rows]
    if any(not count(x.get("logical_cpus")) or any(count(m.get(k)) is None for k in HOST_MEM)
           for x, m in zip(host_rows, mem)):
        fail("HOST_MEMORY_OR_CPU_COUNT_MISSING")
    host_cpu = [obj(x.get("cpu")) for x in host_rows]
    totals = {key: delta([x.get(key) for x in host_cpu], "host."+key)
              for key in ("total_ticks", "idle_ticks", "iowait_ticks", "steal_ticks")}
    host_busy = None
    if all(v is not None for v in totals.values()) and totals["total_ticks"] > 0:
        host_busy = round(100 * (totals["total_ticks"]-totals["idle_ticks"]-totals["iowait_ticks"]) / totals["total_ticks"], 3)
        if not 0 <= host_busy <= 100:
            fail("HOST_CPU_DELTA_INCONSISTENT")
            host_busy = None
    vm = [obj(x.get("vm")) for x in host_rows]
    vm_delta = {key: delta([x.get(key) for x in vm], "host."+key) for key in ("pswpin", "pswpout", "oom_kill")}
    if (vm_delta.get("oom_kill") or 0) > 0:
        fail("HOST_OOM_KILL_INCREASE")
    def pressure_max(pressure_rows):
        return {kind: {mode: maximum([obj(obj(p.get(kind)).get(mode)).get("avg10_pct")
                                      for p in pressure_rows]) for mode in ("some", "full")}
                for kind in ("cpu", "memory", "io")}
    def missing_pressure(pressure_rows):
        def valid_some(p, kind):
            some = obj(obj(p.get(kind)).get("some"))
            avg = number(some.get("avg10_pct"))
            return avg is not None and 0 <= avg <= 100 and count(some.get("total_usec")) is not None
        return {kind: sum(not valid_some(p, kind) for p in pressure_rows)
                for kind in ("cpu", "memory", "io")}
    host_pressure = [obj(x.get("pressure")) for x in host_rows]
    host_missing_psi = missing_pressure(host_pressure)
    if any(host_missing_psi.values()):
        fail("HOST_PSI_MISSING")
    available_mem = [count(x.get("MemAvailable")) for x in mem]
    host_summary = {"cpu_busy_pct": host_busy, "cpu_tick_deltas": totals,
                    "min_available_bytes": min((v for v in available_mem if v is not None), default=None),
                    "swap_and_oom_deltas": vm_delta,
                    "pressure_avg10_max_pct": pressure_max(host_pressure),
                    "missing_psi_samples": host_missing_psi}
    units = {}
    for unit in RESOURCE_UNITS:
        samples = [obj(obj(x.get("units")).get(unit)) for x in resource]
        states = [x.get("state") for x in samples]
        loads = [x.get("load_state") for x in samples]
        if any(s not in ("active", "inactive", "failed", "activating", "deactivating", "reloading")
               for s in states) or any(l not in ("loaded", "not-found", "masked", "error", "bad-setting", "stub") for l in loads):
            fail(unit + ".missing_state")
        if "failed" in states:
            fail(unit + ".failed")
        if unit == SERVICE and any(s != "active" for s in states):
            fail(unit + ".required_active")
        if "active" not in states:
            units[unit] = {"state": states[-1] if states else None, "observed_active": False}
            continue
        if any(s != "active" or l != "loaded" for s, l in zip(states, loads)):
            fail(unit + ".active_state_changed")
        identities = [obj(x.get("identity")) for x in samples]
        keys = ("inode", "main_pid", "start_monotonic_us", "restarts") if unit.endswith(".service") else ("inode",)
        if any(any(count(i.get(k)) is None for k in keys)
               or not count(i.get("inode"))
               or (unit.endswith(".service") and (not count(i.get("main_pid")) or not count(i.get("start_monotonic_us"))))
               for i in identities) or any(i != identities[0] for i in identities[1:]):
            fail(unit + ".identity_changed_or_missing")
        if unit == SERVICE and identity is not None:
            expected = {k: identity.get(k) for k in ("main_pid", "start_monotonic_us", "restarts")}
            if any(any(row.get(k) != v for k, v in expected.items()) for row in identities):
                fail(unit + ".capture_identity_mismatch")
        metrics_rows = [obj(x.get("metrics")) for x in samples]
        cpu = [obj(x.get("cpu")) for x in metrics_rows]
        events = [obj(x.get("memory_events")) for x in metrics_rows]
        counters_delta = {key: delta([x.get(key) for x in cpu], unit+".cpu."+key) for key in CPU_FIELDS}
        memory_delta = {key: delta([x.get(key) for x in events], unit+".memory."+key) for key in MEM_EVENTS}
        if (memory_delta.get("oom") or 0) > 0 or (memory_delta.get("oom_kill") or 0) > 0:
            fail(unit + ".oom_increase")
        # Some kernels may have no memory.peak/swap account; report optional
        # gauges honestly, but require current memory and anon/file attribution.
        memory = [obj(x.get("memory")) for x in metrics_rows]
        if any(any(count(x.get(k)) is None for k in ("anon", "file")) for x in memory):
            fail(unit + ".memory_attribution_missing")
        if any(any(count(x.get(k)) is None for k in ("memory_current", "pids_current")) for x in metrics_rows):
            fail(unit + ".resource_gauge_missing")
        limits = [{k: x.get(k) for k in ("cpu_max", "memory_high", "memory_max", "pids_max")} for x in metrics_rows]
        if any(any(v is None for v in x.values()) for x in limits) or any(x != limits[0] for x in limits[1:]):
            fail(unit + ".limits_changed_or_missing")
        usage = counters_delta.get("usage_usec")
        pressure = [obj(x.get("pressure")) for x in metrics_rows]
        missing_psi = missing_pressure(pressure)
        if any(missing_psi.values()):
            fail(unit + ".psi_missing")
        units[unit] = {"state": states[-1], "observed_active": True,
                       "cpu_cores_mean": round(usage*1000/window_ns, 4) if usage is not None and window_ns else None,
                       "cpu_deltas": counters_delta, "memory_event_deltas": memory_delta,
                       "memory_bytes_max": maximum([x.get("memory_current") for x in metrics_rows]),
                       "memory_anon_bytes_max": maximum([x.get("anon") for x in memory]),
                       "memory_file_bytes_max": maximum([x.get("file") for x in memory]),
                       "memory_kernel_bytes_max": maximum([x.get("kernel") for x in memory]),
                       "pids_max_observed": maximum([x.get("pids_current") for x in metrics_rows]),
                       "swap_bytes_max": maximum([x.get("memory_swap_current") for x in metrics_rows]),
                       "pressure_avg10_max_pct": pressure_max(pressure),
                       "missing_psi_samples": missing_psi,
                       "local_limits": limits[-1]}
    return {"complete": not failures, "failed_checks": failures, "sample_count": len(rows),
            "window_seconds": window_ns / 1e9, "host": host_summary, "units": units,
            "production_certified": False,
            "notes": ["Resource maxima are sampled, not event percentiles.",
                      "CPU cores mean uses cgroup usage/wall delta; parent and child cgroups overlap.",
                      "file, shmem, kernel and slab can overlap; cgroup memory includes page cache.",
                      "Missing PSI is unknown, not low pressure; no GIL or hard isolation inference."]}


def capture(expected_sha, phase, duration=900, interval=15, *, identity_reader=read_identity,
            fetcher=fetch_status, monotonic=time.monotonic, wall_ns=time.time_ns, sleep=time.sleep,
            resource_reader=None):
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
            payload, error = fetcher()
            wall_end = wall_ns() // 1_000_000
            samples.append({"offset_seconds": round(offset, 6), "wall_start_ms": wall_start,
                            "wall_end_ms": wall_end, "error": error,
                            "snapshot": None if error else extract(payload)})
            if resource_reader is not None:
                samples[-1]["resources"] = resource_reader()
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
    if resource_reader is not None:
        report["resources"] = summarize_resource_samples(samples, duration=duration, interval=interval, identity=identity_start)
        if not report["resources"]["complete"]:
            report["failed_checks"]["RESOURCE_EVIDENCE_INCOMPLETE"] = 1
            report["observation_complete"] = False
    elapsed = monotonic() - start
    if elapsed < duration:
        report["failed_checks"]["PHASE_TOO_SHORT"] = 1
        report["observation_complete"] = False
    return {"schema_version": SCHEMA_VERSION, "evidence_kind": "market_hours_integrity_observation",
            "resource_evidence_enabled": resource_reader is not None,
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
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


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
    resource_modes = []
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
        if type(doc.get("resource_evidence_enabled")) is not bool:
            failures.append(name + "_MISSING_RESOURCE_EVIDENCE_MODE")
        resource_modes.append(doc.get("resource_evidence_enabled") is True)
        if resource_modes[-1]:
            computed["resources"] = summarize_resource_samples(rows, duration=duration, interval=interval, identity=current)
            if not computed["resources"]["complete"]:
                computed["failed_checks"]["RESOURCE_EVIDENCE_INCOMPLETE"] = 1
                computed["observation_complete"] = False
        if not computed["observation_complete"] or doc.get("summary") != computed:
            failures.append(name + "_OBSERVATION_INCOMPLETE_OR_MISMATCH")
        phases[name] = {"sha256": digest, "bytes": len(raw), "sample_count": len(rows),
                        "recomputed_observation_complete": computed["observation_complete"]}
    if any(resource_modes) and not all(resource_modes):
        failures.append("CROSS_PHASE_RESOURCE_EVIDENCE_MODE")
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
    parser.add_argument("--resource-evidence", action="store_true", help="include passive host and fixed service cgroup evidence")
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
                                  resource_reader=collect_resource_sample if args.resource_evidence else None))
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

