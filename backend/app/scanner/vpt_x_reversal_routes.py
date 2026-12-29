"""Isolated VPT-X reversal API. Snapshot-in/evaluate only; no live feed wiring."""
from __future__ import annotations
import threading
from math import isfinite
import time
from collections import OrderedDict
from typing import Any
from fastapi import APIRouter, HTTPException, WebSocket
from pydantic import BaseModel, Field
from app.scanner.vpt_x_reversal_engine import evaluate_vptx, SUPPORTED_UNDERLYINGS

router = APIRouter(prefix="/api/v1/scanner/vpt-x", tags=["vpt-x-reversal"])
_lock = threading.RLock()
_history: OrderedDict[str, dict[str, Any]] = OrderedDict()
_CAPACITY = 300
_TTL_SECONDS = 180
_DUPLICATE_WINDOW_SECONDS = 20
_SIGNAL_EXPIRE_SECONDS = 45
_live_generation_provider = lambda: None


def configure_live_generation(provider):
    global _live_generation_provider
    _live_generation_provider = provider

class SnapshotRequest(BaseModel):
    underlying: str
    ticks: list[dict[str, Any]] = Field(default_factory=list, max_length=500)
    cross_confirmation: float | None = Field(default=None, ge=0, le=1)

def _now_ms() -> int:
    return int(time.time() * 1000)

def _cleanup(now: int) -> None:
    cutoff = now - _TTL_SECONDS * 1000
    expire_before = now - _SIGNAL_EXPIRE_SECONDS * 1000
    for key, item in list(_history.items()):
        updated = int(item.get("_updated_ms", 0))
        state_started = int(item.get("_state_started_ms", updated))
        if updated < cutoff:
            _history.pop(key, None)
        elif state_started < expire_before and item.get("status") in {"WATCH", "TRIGGERED"}:
            item["status"] = "EXPIRED"
            item["_expired_ms"] = now
    while len(_history) > _CAPACITY:
        _history.popitem(last=False)

@router.get("/status")
def status():
    with _lock:
        _cleanup(_now_ms())
        count = len(_history)
    from app.scanner.common_daily_context import optional_status_context
    return {**optional_status_context(), "scanner": "VPT-X", "status": "ISOLATED", "underlyings": sorted(SUPPORTED_UNDERLYINGS),
            "patterns": ["SWING_EXHAUSTION", "COMPRESSION_REVERSAL", "V_REVERSAL"],
            "directions": ["BUY", "SELL"], "signal_count": count,
            "feed_connected": False, "scanner_active": False,
            "feed_integration": "NOT_CONNECTED", "scanner_only": True,
            "order_routing_enabled": False, "paper_execution_enabled": False}

@router.post("/evaluate")
def evaluate(payload: SnapshotRequest):
    symbol = payload.underlying.strip().upper()
    if symbol not in SUPPORTED_UNDERLYINGS:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    snapshot = payload.model_dump()
    snapshot["underlying"] = symbol
    result = evaluate_vptx(snapshot, now_ms=_now_ms())
    if result.get("status") != "EVALUATED":
        return result
    now = _now_ms()
    active_keys: set[str] = set()
    candidates = []
    with _lock:
        _cleanup(now)
        latest_price = float(result["features"]["price"])
        for candidate in result["candidates"]:
            key = f"{symbol}:{candidate['pattern']}:{candidate['direction']}"
            active_keys.add(key)
            prior = _history.get(key)
            state = "TRIGGERED" if candidate["trigger_ready"] else "WATCH"
            invalidation = candidate.get("invalidation_price")
            if prior and prior.get("status") in {"TRIGGERED", "WATCH", "INVALIDATED", "EXPIRED"}:
                prev_state = prior.get("status")
                if prev_state == "TRIGGERED":
                    # A trigger owns its invalidation level; do not let each new snapshot move the stop.
                    invalidation = prior.get("invalidation_price", invalidation)
                    invalid = (latest_price < invalidation) if candidate["direction"] == "BUY" else (latest_price > invalidation)
                    state = "INVALIDATED" if invalid else "TRIGGERED"
                elif prior.get("status") == "INVALIDATED":
                    # Keep invalidation sticky while trigger-ready; re-arm only on a
                    # fresh non-triggered WATCH observation.
                    state = "INVALIDATED" if candidate["trigger_ready"] else "WATCH"
                elif prior.get("status") == "EXPIRED":
                    # Expiry ends the old setup; require a fresh WATCH observation before any re-trigger.
                    state = "WATCH"
                elif state == "TRIGGERED":
                    state = "TRIGGERED"
            item = {**candidate, "underlying": symbol, "status": state,
                    "invalidation_price": invalidation,
                    "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now / 1000)),
                    "last_price": latest_price, "scanner_only": True,
                    "order_routing_enabled": False}
            # Preserve signal identity/time for an active TRIGGERED episode or within the duplicate window.
            if prior and prior.get("status") == state and (
                state == "TRIGGERED" or now - int(prior.get("_updated_ms", 0)) <= _DUPLICATE_WINDOW_SECONDS * 1000
            ):
                item["signal_id"] = prior.get("signal_id")
                item["created_at"] = prior.get("created_at")
            else:
                item["signal_id"] = f"{key}:{now}"
                item["created_at"] = item["updated_at"]
            item["_updated_ms"] = now
            item["_state_started_ms"] = (
                int(prior.get("_state_started_ms", prior.get("_updated_ms", now)))
                if prior and prior.get("status") == state else now)
            _history[key] = item
            _history.move_to_end(key)
            candidates.append({k: v for k, v in item.items() if not k.startswith("_")})
        _cleanup(now)
    # Manual ticks are not authenticated index spot. Attach only static
    # reference levels; do not compare an unverified futures/manual price.
    from app.scanner.common_daily_context import optional_status_context
    return {**result, **optional_status_context(now), "candidates": candidates}

@router.get("/signals")
def signals(underlying: str | None = None, limit: int = 100):
    limit = max(1, min(int(limit), 200))
    symbol = (underlying or "").strip().upper()
    if symbol and symbol not in SUPPORTED_UNDERLYINGS:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    with _lock:
        _cleanup(_now_ms())
        items = [dict(v) for v in reversed(_history.values()) if not symbol or v.get("underlying") == symbol]
    items = [{k: v for k, v in row.items() if not k.startswith("_")} for row in items[:limit]]
    return {"signals": items, "count": len(items), "capacity": _CAPACITY,
            "scanner_only": True, "order_routing_enabled": False}


def live_generation():
    return _live_generation_provider() if _live_generation_provider is not None else None


def unavailable_live(now: int | None = None):
    from app.scanner.vptx_live_mailbox import SOURCE
    return {"source": SOURCE, "served_at_ms": _now_ms() if now is None else now,
            "runner_status": "UNAVAILABLE", "scanner_active": False,
            "symbols": [{"underlying": symbol, "status": "NO_LIVE_TICKS", "reason": "WORKER_UNAVAILABLE",
                         "candidates": [], "recent_alerts": [], "feed_connected": False}
                        for symbol in sorted(SUPPORTED_UNDERLYINGS)],
            "scanner_only": True, "order_routing_enabled": False, "owns_broker_websocket": False}


@router.get("/live")
def live():
    """Only read the independent worker's bounded atomic publication.

    Manual /evaluate and /signals remain a separate snapshot-test namespace
    for the existing Bi-Directional page; their data can never enter here.
    """
    from app.scanner.vptx_live_mailbox import RESULT_PATH, SOURCE, fresh, read_snapshot

    try:
        result = read_snapshot(RESULT_PATH)
        if (result.get("version") != 1 or result.get("source") != SOURCE
                or type(result.get("published_at_ms")) is not int or not isinstance(result.get("symbols"), list)
                or len(result["symbols"]) != 2
                or not all(isinstance(item, dict) and isinstance(item.get("candidates"), list)
                           and len(item["candidates"]) <= 6
                           and all(isinstance(c, dict) for c in item["candidates"])
                           and isinstance(item.get("recent_alerts", []), list)
                           and len(item.get("recent_alerts", [])) <= 24
                           and all(isinstance(a, dict) for a in item.get("recent_alerts", []))
                           for item in result["symbols"])
                or {item.get("underlying") for item in result["symbols"]} != SUPPORTED_UNDERLYINGS
                or not (generation := live_generation())
                or generation != result.get("generation")):
            raise ValueError("expired or invalid worker heartbeat")
    except (OSError, ValueError, TypeError, KeyError):
        return unavailable_live()
    # Internal notification transport is not a browser payload. Expose only
    # allowlisted delivery counters; never credentials, recipients or messages.
    result.pop("notification_stream", None)
    from app.scanner.vptx_telegram import STATUS_PATH, ACTIONABLE_QUOTE_MAX_AGE_MS
    try:
        delivery = read_snapshot(STATUS_PATH, max_bytes=4096)
    except (OSError, ValueError, TypeError):
        delivery = None
    # Both atomic snapshots must be read before sampling the clock. A new
    # heartbeat published during the preceding read is not a future heartbeat.
    # Keep the strict freshness window and reject genuinely future timestamps.
    now = _now_ms()
    try:
        if delivery is None:
            raise ValueError("notification snapshot unreadable")
        status = delivery.get("status")
        if status not in {"READY", "WAITING_CONFIG", "DISABLED"} or not fresh(delivery, now):
            raise ValueError("notification snapshot invalid or stale")
        result["telegram"] = {"status": status, "configured": delivery.get("configured") is True,
                              "stream_attached": delivery.get("stream_attached") is True,
                              **{k: delivery[k] for k in ("pending","sent","unknown","rejected","missed","overflow","disabled","rate_limited","last_ordinal","baseline_skipped","stream_restarts","suppressed_prearm","cancelled_prearm","retired_entries","retired_stale_entries",
                                       "entry_delivery_max_age_ms","actionable_quote_max_age_ms")
                                 if type(delivery.get(k)) is int and delivery[k] >= 0}}
        timing = delivery.get("delivery_latency_ms")
        if isinstance(timing, dict):
            result["telegram"]["delivery_latency_ms"] = {
                k: timing[k] for field in ("source_to_ack_ms", "outbox_wait_ms", "attempt_to_ack_ms")
                for k in ("last_" + field, "max_" + field)
                if type(timing.get(k)) is int and timing[k] >= 0}
        if delivery.get("alert_policy") == "EARLY_ENTRY_ONLY":
            result["telegram"]["alert_policy"] = "EARLY_ENTRY_ONLY"
    except (OSError, ValueError, TypeError):
        result["telegram"] = {"status": "UNAVAILABLE", "configured": False,
                              "configuration_known": False,
                              "reason": "STATUS_UNREADABLE" if delivery is None else "STATUS_INVALID_OR_STALE"}
    # Age is telemetry, never a gate on accepted data or signal lifecycle.
    elapsed = max(0, now - result["published_at_ms"])
    for item in result["symbols"]:
        for key in ("quote_age_ms", "spot_age_ms"):
            age = item.get(key)
            item[key] = age + elapsed if type(age) in (int, float) and isfinite(age) else None
    from app.scanner.common_daily_context import optional_status_context
    result.update(optional_status_context(now))
    worker_ok = fresh(result, now)
    source_ok = fresh({"published_at_ms": result.get("source_published_at_ms")}, now)
    for item in result["symbols"]:
        age = item.get("quote_age_ms")
        item["entry_delivery_ready"] = bool(
            worker_ok and source_ok and result.get("market_open") is True
            and item.get("status") == "LIVE" and type(age) in (int,float)
            and isfinite(age) and 0 <= age <= ACTIONABLE_QUOTE_MAX_AGE_MS)
    return {**result, "served_at_ms": now, "runner_status": "AUTO ON" if worker_ok and source_ok else "CHECK HEARTBEAT",
            "scanner_active": True, "worker_heartbeat_ok": worker_ok, "source_heartbeat_ok": source_ok,
            "order_routing_enabled": False, "owns_broker_websocket": False}



@router.websocket("/live/ws")
async def live_websocket(websocket: WebSocket):
    from app.scanner.vptx_live_stream import serve_live
    await serve_live(websocket, live, live_generation, unavailable_live)
