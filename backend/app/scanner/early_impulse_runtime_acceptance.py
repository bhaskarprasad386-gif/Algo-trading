"""Bounded, stdout-only scanner acceptance probe for the deployed VPS.

No broker connection, POST request, service change, credentials or file
writes. Only loopback REST GET and existing browser WebSocket read channels.
A checkout SHA is not by itself proof of the revision loaded by a process.
"""
from __future__ import annotations

import argparse
import json
import math
import subprocess
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener, ProxyHandler

from app.scanner.early_impulse_clock import CLOCK_STATUSES, ROLE_CLOCK_COUNTERS, ROLES
from app.scanner.early_impulse_time_windows import HORIZONS

BASE = "http://127.0.0.1:8000"
CHANNEL = "early-impulse"
LANE = "early-impulse-pro:shared-runner"
GROUPS = {"3:0", "3:1", "3:2"}
PATHS = (
    "/health", "/api/v1/market-data/live-health",
    "/api/v1/market-data/common-feed-health",
    "/api/v1/early-impulse/status", "/api/v1/early-impulse/page",
)
MAX_JSON_BYTES = 2_000_000


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _integer(v, *, minimum=0):
    return type(v) is int and v >= minimum


def _number(v):
    return type(v) in (int, float) and math.isfinite(v)


def _object(v):
    return v if isinstance(v, dict) else {}


def _groups(v):
    return set(v) if isinstance(v, list) and all(isinstance(x, str) for x in v) else set()


def _loopback_url(value: str) -> str:
    parsed = urlsplit(value)
    _ = parsed.port  # validate explicit port
    if (parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
            or parsed.username is not None or parsed.password is not None
            or parsed.path not in {"", "/"} or parsed.query or parsed.fragment):
        raise ValueError("base URL must be a plain loopback HTTP origin")
    return value.rstrip("/")


def _origin(value: str) -> str:
    p = urlsplit(value)
    _ = p.port
    if (p.scheme not in {"http", "https"} or not p.hostname
            or p.username is not None or p.password is not None
            or p.path not in {"", "/"} or p.query or p.fragment):
        raise ValueError("origin must be a plain HTTP(S) origin")
    return value.rstrip("/")


def page_errors(payload, now_ms: int, mode: str) -> list[str]:
    """Validate the same bounded read model used by the browser, without trading."""
    if not isinstance(payload, dict) or payload.get("schema") != "early-impulse-page-v1":
        return ["PAGE_SCHEMA"]
    out = []
    status, history = _object(payload.get("status")), _object(payload.get("history"))
    active, connected = status.get("scanner_active"), status.get("feed_connected")
    stamp = payload.get("generated_at_ms")
    if not _integer(stamp, minimum=1) or not -3000 <= now_ms-stamp <= (4000 if active is True else 12000):
        out.append("PAGE_STALE_OR_FUTURE")
    if status.get("strategy") != "EARLY_IMPULSE_PRO" or type(active) is not bool or type(connected) is not bool:
        out.append("PAGE_STATE_SCHEMA")
    if status.get("order_routing_enabled") is not False or history.get("order_routing_enabled") is not False:
        out.append("PAGE_ORDER_SAFETY")
    if status.get("iv_scanner_dependency") is not False or history.get("scanner_only") is not True:
        out.append("PAGE_ISOLATION")
    indices = status.get("indices")
    if indices is not None:
        if not isinstance(indices, dict) or set(indices) != {"NIFTY", "BANKNIFTY"}:
            return sorted(set(out + ["PAGE_DUAL_INDEX_SCHEMA"]))
        if connected is not all(_object(row).get("feed_connected") is True for row in indices.values()):
            out.append("PAGE_DUAL_INDEX_READINESS")
        raw_signals = history.get("signals")
        if not isinstance(raw_signals, list):
            return sorted(set(out + ["PAGE_HISTORY_BOUNDS"]))
        for name, row in indices.items():
            if not isinstance(row, dict):
                out.append(name + ":PAGE_STATE_SCHEMA")
                continue
            subset = [item for item in raw_signals if isinstance(item, dict) and item.get("underlying") == name]
            local = {**payload, "status": row, "history": {
                **history, "signals": subset, "signal_count": len(subset),
                "capacity": row.get("signal_history_capacity"),
            }}
            out.extend(name + ":" + fault for fault in page_errors(local, now_ms, mode))
        if history.get("capacity") != 600 or history.get("signal_count") != status.get("signal_count"):
            out.append("PAGE_HISTORY_BOUNDS")
        signals = history.get("signals")
        if not isinstance(signals, list) or len(signals) != history.get("signal_count") or len(signals) > 600 or any(
            not isinstance(item, dict) or item.get("underlying") not in indices for item in signals
        ):
            out.append("PAGE_HISTORY_BOUNDS")
        return sorted(set(out))
    signals, capacity, count = history.get("signals"), history.get("capacity"), history.get("signal_count")
    if (not isinstance(signals, list) or not _integer(capacity, minimum=1)
            or capacity > 300 or not _integer(count) or len(signals) != count or count > capacity
            or status.get("signal_count") != count):
        out.append("PAGE_HISTORY_BOUNDS")
    elif any(not isinstance(s, dict) or s.get("scanner_only") is not True
             or not _integer(s.get("feed_epoch"))
             or not _integer(s.get("consumer_generation"), minimum=1)
             for s in signals):
        out.append("PAGE_SIGNAL_PROVENANCE")
    windows = _object(status.get("time_windows"))
    if set(windows) != {str(h) for h in HORIZONS} or status.get("age_policy") != "INFORMATION_ONLY" or status.get("calculation_window_kind") != "OBSERVATION_COUNT" or status.get("primary_window_seconds") is not None:
        out.append("PAGE_WINDOW_SCHEMA")
    else:
        for h in HORIZONS:
            w = _object(windows[str(h)])
            coverage = w.get("coverage_seconds")
            if (type(w.get("ready")) is not bool or not _number(coverage)
                    or not 0 <= coverage <= h or not _integer(w.get("samples"))):
                out.append("PAGE_WINDOW_SCHEMA")
            if w.get("ready") is True and (not _number(w.get("span_seconds"))
                    or not h <= w["span_seconds"] or coverage != h
                    or not _integer(w.get("samples"), minimum=2)):
                out.append("PAGE_WINDOW_SPAN")
    evaluation = status.get("current_evaluation")
    if evaluation is not None:
        e = _object(evaluation)
        candidate = status.get("confirmation_only_enabled") is True
        if candidate:
            from .early_impulse_confirmation import GATES, POLICY
            gates = e.get("confirmation_gates")
            invalid_decision = (e.get("decision_policy") != POLICY or e.get("score") is not None or not isinstance(gates, dict)
                or set(gates) != set(GATES) or any(type(v) is not bool for v in gates.values())
                or e.get("eligible") is not all(gates.values())
                or e.get("grade") != ("CONFIRMED" if e.get("eligible") else "WAIT"))
        else:
            invalid_decision = (not _integer(e.get("score")) or e["score"] > 100
                or e.get("grade") not in ("A", "B", "WATCH", "REJECT")
                or (e.get("eligible") is True and e["score"] < 75))
        if (connected is not True or status.get("available_quote_count") != 3
                or invalid_decision or e.get("direction") not in ("BUY", "SELL", "NEUTRAL")
                or type(e.get("eligible")) is not bool
                or (e.get("eligible") is True and e["direction"] == "NEUTRAL")):
            out.append("PAGE_EVALUATION_WITHOUT_VALID_DATA")
    if mode == "closed" and (connected is not False or status.get("current_evaluation") is not None
                             or any(_object(w).get("ready") is True for w in windows.values())):
        out.append("CLOSED_PAGE_NOT_RETIRED")
    if mode == "open" and (active is not True or connected is not True):
        out.append("OPEN_PAGE_NOT_LIVE")
    return sorted(set(out))


def sample_errors(payloads: dict, *, now_ms: int, mode: str, expected_lane: str = LANE) -> tuple[list[str], dict]:
    health, live, common, scanner, page = (_object(payloads.get(path)) for path in PATHS)
    out = page_errors(page, now_ms, mode)
    if health.get("status") != "ok":
        out.append("API_HEALTH")
    if live.get("market_session") != mode.upper():
        out.append("MARKET_SESSION_MISMATCH")
    if live.get("live_orders") != "OFF" or common.get("live_orders") != "OFF":
        out.append("LIVE_ORDER_SAFETY")
    feed = _object(common.get("feed"))
    if (common.get("initialized") is not True or common.get("owner") != "SharedIndexMarketDataRunner"
            or _groups(common.get("universe")) != {"NIFTY", "BANKNIFTY"}
            or not _integer(feed.get("socket_groups")) or feed["socket_groups"] > 3
            or feed.get("max_socket_sessions") != 3):
        out.append("SHARED_OWNER_OR_SOCKET_TOPOLOGY")
    accounting = _object(feed.get("broker_session_accounting"))
    occupied = accounting.get("occupied_upper_bound")
    if (not _integer(occupied) or occupied > 3
            or not _integer(feed.get("socket_groups")) or occupied < feed["socket_groups"]
            or accounting.get("capacity_guard") != "ACTIVE_PLUS_CONNECTING_PLUS_RETIRED_LE_MAX"):
        out.append("BROKER_SESSION_OCCUPANCY")
    if mode == "open" and (feed.get("socket_groups") != 3 or _groups(feed.get("connected_groups")) != GROUPS
                           or _groups(feed.get("required_socket_groups")) != GROUPS
                           or feed.get("disconnected_groups") != [] or feed.get("missing_socket_groups") != []
                           or feed.get("routing_assignments_current") is not True):
        out.append("OPEN_SOCKET_GROUPS")
    indices = scanner.get("indices")
    if indices is not None:
        if not isinstance(indices, dict) or set(indices) != {"NIFTY", "BANKNIFTY"}:
            return sorted(set(out + ["SCANNER_DUAL_INDEX_SCHEMA"])), {}
        summaries = {}
        page_status = _object(page.get("status"))
        page_history = _object(page.get("history"))
        raw_signals = page_history.get("signals")
        if not isinstance(raw_signals, list):
            return sorted(set(out + ["PAGE_HISTORY_BOUNDS"])), {}
        for name, row in indices.items():
            row = _object(row)
            expected_lane = LANE + ":" + name.lower()
            adapter = _object(row.get("adapter"))
            if adapter.get("consumer") != expected_lane:
                out.append(name + ":EARLY_IMPULSE_ISOLATION")
            subset = [item for item in raw_signals if isinstance(item, dict) and item.get("underlying") == name]
            local_status = _object(_object(page_status.get("indices")).get(name))
            local_page = {**page, "status": local_status, "history": {
                **page_history, "signals": subset, "signal_count": len(subset),
                "capacity": local_status.get("signal_history_capacity"),
            }}
            local = {**payloads, PATHS[3]: row, PATHS[4]: local_page}
            issues, summary = sample_errors(local, now_ms=now_ms, mode=mode, expected_lane=expected_lane)
            out.extend(name + ":" + fault for fault in issues)
            summaries[name] = summary
        return sorted(set(out)), {"indices": summaries}
    adapter = _object(scanner.get("adapter"))
    runner = _object(adapter.get("runner"))
    provider_fence = _object(adapter.get("provider_session_fence"))
    if not all(_integer(provider_fence.get(k)) for k in ("changes_total", "rejections_total", "exhaustions_total")):
        out.append("PROVIDER_SESSION_FENCE_SCHEMA")
    raw_roles = _object(adapter.get("role_clock_diagnostics"))
    role_clocks = {}
    for role in ROLES:
        row = _object(raw_roles.get(role))
        if (set(row) != set(ROLE_CLOCK_COUNTERS) or not all(_integer(v) for v in row.values())
                or row["records"] != sum(row[k] for k in (*CLOCK_STATUSES, "identity_rejected", "pre_floor", "owner_retired"))
                or row["session_changes_on_invalid_source"] > row["records"]
                or any(row[k]>row["records"] for k in ("source_lag_at_ingress", "source_future_at_ingress", "ingress_wall_missing"))):
            out.append("ROLE_CLOCK_DIAGNOSTICS_SCHEMA")
        else:
            role_clocks[role] = row
    if set(raw_roles) != set(ROLES):
        out.append("ROLE_CLOCK_DIAGNOSTICS_SCHEMA")
    lane = _object(_object(_object(adapter.get("local_feed")).get("consumers")).get(expected_lane))
    if (adapter.get("transport") != "SHARED_INDEX_CONSUMER_HUB" or adapter.get("consumer") != expected_lane
            or adapter.get("owns_broker_websocket") is not False or adapter.get("order_routing_enabled") is not False
            or scanner.get("order_routing_enabled") is not False or scanner.get("iv_scanner_dependency") is not False):
        out.append("EARLY_IMPULSE_ISOLATION")
    aligned_size = runner.get("aligned_history_size")
    if not _integer(aligned_size) or aligned_size > 120:
        out.append("SCANNER_HISTORY_BOUND")
    if (runner.get("age_policy") != "INFORMATION_ONLY"
            or runner.get("calculation_window_kind") != "OBSERVATION_COUNT"
            or runner.get("primary_window_seconds") is not None):
        out.append("SCANNER_CALCULATION_POLICY")
    processed, errors = lane.get("processed"), lane.get("errors")
    depth, capacity = lane.get("queue_depth"), lane.get("queue_capacity")
    if mode == "open" and (
        adapter.get("status") != "RUNNING" or lane.get("status") != "RUNNING" or lane.get("worker_alive") is not True
        or scanner.get("scanner_active") is not True or runner.get("core_frame_ready") is not True
        or runner.get("available_quote_count") != 3 or not _integer(processed) or not _integer(errors)
        or not _integer(depth) or not _integer(capacity, minimum=1) or depth >= capacity
    ):
        out.append("OPEN_SCANNER_OR_LANE_NOT_READY")
    if mode == "closed" and (scanner.get("feed_connected") is not False
                             or scanner.get("current_evaluation") is not None
                             or runner.get("core_frame_ready") is not False):
        out.append("CLOSED_SCANNER_NOT_RETIRED")
    windows = _object(runner.get("time_windows"))
    mature = (runner.get("core_frame_ready") is True
              and all(_object(windows.get(str(h))).get("ready") is True for h in HORIZONS))
    ticks = feed.get("ticks_received")
    if not _integer(ticks):
        out.append("FEED_COUNTER_SCHEMA")
    return sorted(set(out)), {
        "market_session": live.get("market_session") if live.get("market_session") in ("OPEN", "CLOSED") else None,
        "socket_count": feed.get("socket_groups") if _integer(feed.get("socket_groups")) else None,
        "occupied_broker_sessions": occupied if _integer(occupied) else None,
        "connected_groups": sorted(_groups(feed.get("connected_groups")) & GROUPS),
        "ticks_received": ticks if _integer(ticks) else None,
        **{key: value if _integer(value) else None for key, value in {
            "consumer_generation": runner.get("consumer_generation"), "feed_epoch": runner.get("feed_epoch"),
            "processed": processed, "errors": errors, "queue_depth": depth, "queue_capacity": capacity,
            "calculation_evaluations": runner.get("aligned_evaluations"),
            "lane_rejected": lane.get("rejected"), "lane_recoveries": lane.get("recoveries"),
            "feed_delivery_errors": feed.get("delivery_errors"),
            "provider_session_changes": provider_fence.get("changes_total"),
            "provider_session_rejections": provider_fence.get("rejections_total"),
            "provider_session_exhaustions": provider_fence.get("exhaustions_total"),
        }.items()},
        "all_windows_mature": mature,
        "calculation_ready": runner.get("core_frame_ready") is True and _integer(runner.get("aligned_evaluations"), minimum=1) and isinstance(runner.get("last_result"), dict) and "score" in runner["last_result"],
        "role_clock_diagnostics": role_clocks,
    }


def check_progress(samples: list[dict], mode: str) -> list[str]:
    if len(samples) < 2:
        return ["INSUFFICIENT_RUNTIME_SAMPLES"]
    if any("indices" in sample for sample in samples):
        if any(set(_object(sample.get("indices"))) != {"NIFTY", "BANKNIFTY"} for sample in samples):
            return ["SCANNER_DUAL_INDEX_SCHEMA"]
        return sorted({name + ":" + fault
                       for name in ("NIFTY", "BANKNIFTY")
                       for fault in check_progress([sample["indices"][name] for sample in samples], mode)})
    if mode == "closed":
        return []
    out = []
    first, last = samples[0], samples[-1]
    epoch = (first.get("feed_epoch"), first.get("consumer_generation"))
    if not (_integer(epoch[0]) and _integer(epoch[1], minimum=1)) or any(
        (s.get("feed_epoch"), s.get("consumer_generation")) != epoch for s in samples
    ):
        out.append("RUNNER_GENERATION_CHANGED")
    for key, strictly in (("ticks_received", True), ("processed", True), ("calculation_evaluations", True), ("errors", False),
                          ("lane_rejected", False), ("lane_recoveries", False), ("feed_delivery_errors", False),
                          ("provider_session_changes", False), ("provider_session_rejections", False),
                          ("provider_session_exhaustions", False)):
        values = [s.get(key) for s in samples]
        if not all(_integer(v) for v in values):
            out.append("COUNTER_UNAVAILABLE")
        elif not strictly and any(v != values[0] for v in values):
            out.append("NEW_CONSUMER_ERRORS_OR_RESET" if key == "errors" else
                       "COUNTER_CHANGED:" + key)
        elif strictly and (values[-1] <= values[0] or any(b < a for a, b in zip(values, values[1:]))):
            out.append("NO_CONTINUOUS_COUNTER_PROGRESS")
    if sum(s.get("calculation_ready") is True for s in samples) < 2:
        out.append("INSUFFICIENT_CALCULATED_OBSERVATIONS")
    return sorted(set(out))


def get_json(base: str, path: str, timeout: float = 4) -> dict:
    # Fixed loopback, no environment proxy, no redirects, no authorization.
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    with opener.open(Request(base+path, headers={"Accept": "application/json"}, method="GET"), timeout=timeout) as response:
        raw = response.read(MAX_JSON_BYTES+1)
        if len(raw) > MAX_JSON_BYTES:
            raise ValueError("response exceeds bound")
        obj = json.loads(raw)
        if not isinstance(obj, dict):
            raise ValueError("response must be an object")
        return obj


def verify_push(socket, mode: str, *, timeout_seconds: float = 12.0,
                mono=time.monotonic, now_ms=lambda: time.time_ns()//1_000_000) -> dict:
    """One subscription, one actual PATCH, one explicit authoritative resync."""
    def read(deadline):
        remaining = deadline-mono()
        if remaining <= 0:
            raise TimeoutError("page push deadline")
        socket.settimeout(remaining)
        raw = socket.recv()
        if not isinstance(raw, str) or len(raw) > MAX_JSON_BYTES:
            raise ValueError("invalid websocket frame")
        item = json.loads(raw)
        if not isinstance(item, dict):
            raise ValueError("invalid websocket frame")
        return item

    first = read(mono()+timeout_seconds)
    if first.get("type") != "connected" or CHANNEL not in _groups(first.get("available_pages")):
        raise ValueError("page channel unavailable")
    socket.send(json.dumps({"action": "subscribe", "page": CHANNEL}))

    cursor = None

    def await_frame(event):
        nonlocal cursor
        deadline = mono()+timeout_seconds
        for _ in range(128):
            frame = read(deadline)
            if frame.get("type") == "error":
                raise ValueError("page server rejected read-only request")
            if frame.get("type") != "page_update" or frame.get("page") != CHANNEL:
                continue
            seq = frame.get("sequence")
            if not _integer(seq):
                raise ValueError("invalid page sequence")
            actual = frame.get("event")
            if cursor is not None and seq < cursor:
                raise ValueError("page sequence rewound")
            if actual not in ("SNAPSHOT", "PATCH"):
                raise ValueError("unexpected page event")
            if actual == "PATCH" and (cursor is None or seq != cursor + 1):
                raise ValueError("noncontiguous page patch")
            faults = page_errors(frame.get("data"), now_ms(), mode)
            if faults:
                raise ValueError("page model failed: "+",".join(faults))
            cursor = seq
            if actual == event:
                return seq
        raise TimeoutError("page frame limit exhausted")

    initial = await_frame("SNAPSHOT")
    patch = await_frame("PATCH")
    socket.send(json.dumps({"action": "resync", "page": CHANNEL}))
    final = await_frame("SNAPSHOT")
    return {"initial_sequence": initial, "patch_sequence": patch, "resync_sequence": final}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("open", "closed"), required=True)
    parser.add_argument("--expected-checkout", required=True, help="full deployed checkout commit SHA")
    parser.add_argument("--repo", type=Path, default=Path("/opt/Algo-Trading"))
    parser.add_argument("--base-url", default=BASE)
    parser.add_argument("--browser-origin", required=True, help="actual deployed frontend origin for WebSocket handshake")
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--interval-seconds", type=float, default=5)
    args = parser.parse_args()
    sha = args.expected_checkout
    if len(sha) != 40 or any(c not in "0123456789abcdef" for c in sha):
        parser.error("full lowercase expected checkout SHA required")
    if not 3 <= args.samples <= 24 or not math.isfinite(args.interval_seconds) or not 5 <= args.interval_seconds <= 15:
        parser.error("3..24 samples, 5..15s interval required")
    base, origin = _loopback_url(args.base_url), _origin(args.browser_origin)
    faults = Counter()
    samples = []
    latencies = {path: [] for path in PATHS}
    push = None
    checkout = None
    try:
        checkout = subprocess.check_output(["git", "-C", str(args.repo), "rev-parse", "HEAD"],
                                           timeout=5, text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.SubprocessError):
        faults["CHECKOUT_UNAVAILABLE"] += 1
    if checkout != sha:
        faults["CHECKOUT_REVISION_MISMATCH"] += 1
    else:
        for i in range(args.samples):
            payloads = {}
            for path in PATHS:
                started = time.monotonic()
                try:
                    payloads[path] = get_json(base, path)
                except (OSError, ValueError):
                    faults["HTTP_UNAVAILABLE:"+path] += 1
                latencies[path].append(round((time.monotonic()-started)*1000, 3))
            failure, summary = sample_errors(payloads, now_ms=time.time_ns()//1_000_000, mode=args.mode)
            faults.update(failure)
            samples.append(summary)
            if i+1 < args.samples:
                time.sleep(args.interval_seconds)
        faults.update(check_progress(samples, args.mode))
        try:
            # Installed by the existing backend's Angel SDK. This is the
            # browser page transport, never a broker WebSocket.
            import websocket
            socket = websocket.create_connection("ws"+base[4:]+"/ws/page-updates",
                                                 origin=origin, timeout=5,
                                                 http_proxy_host=None, http_proxy_port=None,
                                                 http_no_proxy=["127.0.0.1", "localhost", "::1"])
            try:
                push = verify_push(socket, args.mode)
            finally:
                socket.close(timeout=1)
        except Exception:
            faults["PAGE_PUSH_OR_RESYNC_UNVERIFIED"] += 1
        try:
            after = subprocess.check_output(["git", "-C", str(args.repo), "rev-parse", "HEAD"],
                                            timeout=5, text=True, stderr=subprocess.DEVNULL).strip()
            if after != checkout:
                faults["CHECKOUT_CHANGED_DURING_PROBE"] += 1
        except (OSError, subprocess.SubprocessError):
            faults["CHECKOUT_UNAVAILABLE_AFTER_PROBE"] += 1
    report = {"probe": "early-impulse-runtime", "mode": args.mode, "checkout": checkout,
              "result": "PASS_READ_ONLY_PROBE" if not faults else "UNVERIFIED_OR_FAILED",
              "issues": dict(faults), "samples": samples, "page_push": push,
              "http_latency_ms": {path: {"samples": len(rows), "max": max(rows) if rows else None}
                                  for path, rows in latencies.items()},
              "limits": ["checkout match does not prove running process build identity",
                         "not a browser visual/render check or strategy accuracy assessment",
                         "no mutation, broker sockets, orders or service restart"]}
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))
    return 1 if faults else 0


if __name__ == "__main__":
    raise SystemExit(main())
