"""Read-only Early Impulse routes backed by the Shared Runner local consumer."""
from __future__ import annotations

from threading import RLock
from time import time_ns
from typing import List

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from app.brokers.real_owner_auth import require_real_owner_access
from app.scanner.early_impulse_engine import evaluate_early_impulse, evaluate_market_features
from app.scanner.common_daily_context import optional_status_context
from app.scanner.early_impulse_hub_adapter import EarlyImpulseHubAdapter
from app.scanner.early_impulse_auto_runtime import EarlyImpulseAutoRuntime

router = APIRouter(prefix="/api/v1/early-impulse", tags=["early-impulse"])
_adapter: EarlyImpulseHubAdapter | EarlyImpulseAutoRuntime | None = None
_lock = RLock()


def configure_shared_runner_adapter(adapter: EarlyImpulseHubAdapter | EarlyImpulseAutoRuntime) -> None:
    global _adapter
    with _lock:
        _adapter = adapter


def _current_adapter() -> EarlyImpulseHubAdapter | EarlyImpulseAutoRuntime:
    with _lock:
        adapter = _adapter
    if adapter is None:
        raise HTTPException(status_code=503, detail="Early Impulse Shared Runner adapter is not configured")
    return adapter


class EngineScores(BaseModel):
    absorption: float = Field(default=0, ge=0, le=1)
    synthetic_spot: float = Field(default=0, ge=0, le=1)
    failed_auction: float = Field(default=0, ge=0, le=1)
    market_impact: float = Field(default=0, ge=0, le=1)
    cross_instrument: float = Field(default=0, ge=0, le=1)


class RunnerConfig(BaseModel):
    roles: dict[str, str] = Field(default_factory=dict, max_length=3)


class EvaluationRequest(BaseModel):
    direction: str = "NEUTRAL"
    engines: EngineScores = Field(default_factory=EngineScores)
    data_valid: bool = False
    spread_ok: bool = False
    entry_not_extended: bool = False
    invalidation_defined: bool = False
    no_strong_opposite: bool = False


class MarketFeatureRequest(BaseModel):
    prices: List[float] = Field(default_factory=list, max_length=120)
    volumes: List[float] = Field(default_factory=list, max_length=120)
    current_price: float | None = None
    bid: float | None = None
    ask: float | None = None
    bid_qty: float | None = None
    ask_qty: float | None = None
    quote_age_seconds: float | None = None
    feed_ready: bool = False
    feed_authenticated: bool = False
    future_prices: List[float] = Field(default_factory=list, max_length=120)
    spot_prices: List[float] = Field(default_factory=list, max_length=120)
    cross_prices: List[float] = Field(default_factory=list, max_length=120)
    reference_high: float | None = None
    reference_low: float | None = None


@router.get("/status")
def status() -> dict:
    adapter = _current_adapter()
    if isinstance(adapter, EarlyImpulseAutoRuntime):
        states = adapter.page_states()
        prior_ok = getattr(adapter, "_prior_structure_available", None)
        prior_status = getattr(adapter, "_prior_structure_status", None)
        prior_reason = getattr(adapter, "_prior_structure_reason", None)
        indices = {name: {**_status_from_snapshot(snap, history, daily_context=False),
                          "prior_structure_available": prior_ok,
                          "prior_structure_status": prior_status,
                          "prior_structure_reason": prior_reason}
                   for name, (snap, history) in states.items()}
        return _aggregate_status(indices, _aggregate_history(states), adapter.telegram_snapshot(), daily_context=True)
    snapshot = adapter.snapshot()
    history = adapter.signal_runner.store.snapshot()
    return _status_from_snapshot(snapshot, history)


def _status_from_snapshot(snapshot: dict, history: dict, *, daily_context: bool = True) -> dict:
    runner = snapshot["runner"]
    fresh_count = int(runner.get("fresh_quote_count", 0))
    available_count = int(runner.get("available_quote_count", fresh_count))
    stale_count = int(runner.get("stale_quote_count", len(runner.get("configured_roles", {}))))
    local_consumer = snapshot["local_feed"].get("consumers", {}).get(snapshot["consumer"], {})
    connected = runner.get("core_frame_ready") is True
    option_context = snapshot["option_context"]
    option_fresh = int(option_context.get("fresh_quote_count", 0))
    option_available = int(option_context.get("available_quote_count", option_fresh))
    option_invalid = int(option_context.get("invalid_quote_count", 0))
    last_result = runner.get("last_result") if isinstance(runner.get("last_result"), dict) else {}
    last_features = last_result.get("features") if isinstance(last_result.get("features"), dict) else {}
    option_refresh = runner.get("option_pair_refresh") if isinstance(runner.get("option_pair_refresh"), dict) else {}
    option_rejection_reasons = last_features.get("option_rejection_reasons") if isinstance(last_features.get("option_rejection_reasons"), dict) else {}
    option_invalidation_reasons = option_refresh.get("invalidation_reasons") if isinstance(option_refresh.get("invalidation_reasons"), dict) else {}
    engine_meta = (
        ("absorption", "Absorption Detection", 30),
        ("synthetic_spot", "Synthetic Future vs Spot", 20),
        ("failed_auction", "Failed Auction / Rejection", 15),
        ("market_impact", "Market Impact Efficiency", 20),
        ("cross_instrument", "Cross-Instrument Confirmation", 15),
    )
    components = last_result.get("components", {}) if connected and isinstance(last_result.get("components"), dict) else {}
    engine_status = [
        {
            "id": engine_id, "name": name, "weight": weight,
            "status": "LIVE" if engine_id in components else "WAITING",
            "score": components.get(engine_id),
        }
        for engine_id, name, weight in engine_meta
    ]
    return {
        **(optional_status_context() if daily_context else {}),
        "strategy": "EARLY_IMPULSE_PRO",
        "status": "FEED_SYNCHRONIZED" if connected else "FEED_PARTIAL" if available_count else "WAITING_FOR_FEED",
        "feed_connected": connected,
        "feed_observed": available_count > 0,
        "scanner_active": runner["enabled"],
        "evaluations": runner.get("evaluations", 0),
        "aligned_evaluations": runner.get("aligned_evaluations", 0),
        "impulse_lifecycle": runner.get("impulse_lifecycle"),
        "confirmation_only_enabled": runner.get("confirmation_only_enabled", False),
        "runner": runner,
        "feed_status": "LIVE" if connected else "PARTIAL" if available_count else "WAITING",
        "feed_epoch": runner.get("feed_epoch"),
        "fresh_quote_count": fresh_count,
        "available_quote_count": available_count,
        "age_policy": runner.get("age_policy"),
        "calculation_window_kind": runner.get("calculation_window_kind"),
        "calculation_window_samples": runner.get("calculation_window_samples"),
        "role_age_seconds": {role: {
            "receive": runner.get("quote_age_seconds_by_instrument", {}).get(key),
            "exchange": runner.get("exchange_age_seconds_by_instrument", {}).get(key),
        } for key, role in (runner.get("configured_roles") or {}).items()},
        "stale_quote_count": stale_count,
        "option_context": option_context,
        "option_pair_ready": bool(option_context.get("pair_ready", False)),
        "option_pair_frame_aligned": bool(option_context.get("frame_aligned", False)),
        "option_pair_frame_received_ns": option_context.get("frame_received_ns"),
        "option_pair_state": runner.get("option_pair_state", "UNKNOWN"),
        "option_pair_rejection_reason": runner.get("option_pair_rejection_reason"),
        "option_pair_evaluation_usable": bool(runner.get("option_pair_evaluation_usable", False)),
        "option_fresh_quote_count": option_fresh,
        "option_available_quote_count": option_available,
        "option_invalid_quote_count": option_invalid,
        "option_rejection_reasons": option_rejection_reasons,
        "option_invalidation_reasons": option_invalidation_reasons,
        "observer_errors": local_consumer.get("errors", local_consumer.get("callback_errors", 0)),
        "signal_count": history["signal_count"],
        "latest_signal": history["signals"][0] if history["signals"] else None,
        "market_regime": "UNKNOWN",
        "time_windows": runner.get("time_windows"),
        "primary_window_seconds": runner.get("primary_window_seconds"),
        "current_evaluation": (
            {"score": last_result["score"], "grade": last_result.get("grade"),
             "direction": last_result.get("direction"), "eligible": last_result.get("eligible") is True,
             **({"decision_policy": last_result["decision_policy"],
                 "setup_kind": last_result.get("setup_kind"),
                 "confirmation_gates": last_result.get("confirmation_gates", {}),
                 "noise_floor": last_result.get("noise_floor")} if "decision_policy" in last_result else {}),
             "publication_ready": last_result.get("publication_ready", last_result.get("eligible")) is True,
             "rejection_reasons": last_result.get("rejection_reasons", [])}
            if connected and "score" in last_result else None
        ),
        "order_routing_enabled": False,
        "iv_scanner_dependency": False,
        "signal_history_capacity": history["capacity"],
        "suppressed_duplicate_count": history["suppressed_duplicate_count"],
        "engines": engine_status,
        "adapter": snapshot,
        "notes": [
            "Consumes only active NIFTY/BANKNIFTY instruments already owned by Shared Runner.",
            "Local consumer queues are isolated; no Shoonya or additional broker WebSocket is used.",
            "ATM CE/PE pairs are observed locally from the already-active Shared Runner option universe.",
            "Latest matching ATM CE/PE depth and paired flow deltas are consumed as corroborating evidence; options never set direction alone.",
            "Market quote age, exchange timestamps and clock skew are information only. Arrival provenance, exact contract identity and valid prices/books are still required.",
        ],
    }

# Public browser read model: do not send the runner's raw quote cache or
# diagnostics internals to the page journal. REST and push use one projection.
_PAGE_STATUS_KEYS = (
    "strategy", "status", "feed_connected", "scanner_active", "signal_count", "evaluations", "aligned_evaluations",
    "feed_epoch", "market_regime", "order_routing_enabled", "iv_scanner_dependency",
    "engines", "signal_history_capacity", "suppressed_duplicate_count",
    "option_pair_ready", "option_pair_frame_aligned", "option_pair_frame_received_ns",
    "option_fresh_quote_count", "option_invalid_quote_count", "option_rejection_reasons",
    "option_invalidation_reasons", "time_windows", "primary_window_seconds",
    "prior_structure_available", "current_evaluation", "impulse_lifecycle", "confirmation_only_enabled", "age_policy", "calculation_window_kind", "calculation_window_samples",
    "available_quote_count", "fresh_quote_count", "stale_quote_count", "role_age_seconds",
    "option_available_quote_count",
)
_PAGE_SIGNAL_KEYS = (
    "underlying", "direction", "feed_epoch", "consumer_generation",
    "option_pair_selection", "option_pair_evaluation_usable", "option_pair_frame_received_ns",
    "score", "grade", "timestamp", "entry", "invalidation", "target_1", "scanner_only",
    "decision_policy", "confirmation_gates", "noise_floor",
    "primary_window_seconds", "age_policy", "calculation_window_kind",
)
_PAGE_HISTORY_KEYS = (
    "signal_count", "capacity", "suppressed_duplicate_count", "cooldown_seconds",
    "signal_ttl_seconds", "scanner_only", "order_routing_enabled",
)


def _aggregate_history(states: dict) -> dict:
    histories = [history for _, history in states.values()]
    items = sorted(
        (item for history in histories for item in history["signals"]),
        key=lambda item: item.get("published_at_monotonic", 0), reverse=True,
    )
    capacity = sum(history["capacity"] for history in histories)
    return {
        **histories[0], "signals": items[:capacity],
        "capacity": capacity, "signal_count": min(len(items), capacity),
        "suppressed_duplicate_count": sum(h["suppressed_duplicate_count"] for h in histories),
    }


def _aggregate_status(indices: dict, history: dict, telegram: dict, *, daily_context=False) -> dict:
    active = any(item["scanner_active"] for item in indices.values())
    connected = sum(item["feed_connected"] is True for item in indices.values())
    return {
        **indices["NIFTY"], **(optional_status_context() if daily_context else {}),
        "indices": indices, "scanner_active": active, "feed_connected": connected == len(indices),
        "status": "FEED_SYNCHRONIZED" if connected == len(indices) else "FEED_PARTIAL" if connected else "WAITING_FOR_FEED",
        "signal_count": history["signal_count"], "signal_history_capacity": history["capacity"],
        "latest_signal": history["signals"][0] if history["signals"] else None,
        "suppressed_duplicate_count": history["suppressed_duplicate_count"], "telegram": telegram,
    }


def _project_status(full: dict) -> dict:
    view = {key: full.get(key) for key in _PAGE_STATUS_KEYS}
    view["option_context"] = {"selection": full["option_context"].get("selection", {})}
    view["consumer_generation"] = full["runner"].get("consumer_generation")
    value = view.get("option_pair_frame_received_ns")
    view["option_pair_frame_received_ns"] = str(value) if value is not None else None
    return view


@router.get("/page")
def page_snapshot() -> dict:
    # Timestamp before capture: a delayed snapshot must not appear newer than
    # data actually read after it. Milliseconds are JS-safe integers.
    generated_at_ms = time_ns() // 1_000_000
    adapter = _current_adapter()
    if isinstance(adapter, EarlyImpulseAutoRuntime):
        states = adapter.page_states()
        prior_ok = getattr(adapter, "_prior_structure_available", None)
        prior_status = getattr(adapter, "_prior_structure_status", None)
        prior_reason = getattr(adapter, "_prior_structure_reason", None)
        indices = {name: {**_status_from_snapshot(snap, history, daily_context=False),
                          "prior_structure_available": prior_ok,
                          "prior_structure_status": prior_status,
                          "prior_structure_reason": prior_reason}
                   for name, (snap, history) in states.items()}
        history = _aggregate_history(states)
        full = _aggregate_status(indices, history, adapter.telegram_snapshot())
        status_view = _project_status(full)
        status_view["prior_structure_available"] = prior_ok
        status_view["prior_structure_status"] = prior_status
        status_view["prior_structure_reason"] = prior_reason
        status_view["indices"] = {name: _project_status(value) for name, value in indices.items()}
        status_view["telegram"] = full["telegram"]
    else:
        snapshot, history = adapter.page_state()
        status_view = _project_status(_status_from_snapshot(snapshot, history))
    history_view = {key: history.get(key) for key in _PAGE_HISTORY_KEYS}
    history_view["signals"] = [
        {key: signal.get(key) for key in _PAGE_SIGNAL_KEYS}
        for signal in history["signals"]
    ]
    for item in history_view["signals"]:
        value = item.get("option_pair_frame_received_ns")
        item["option_pair_frame_received_ns"] = str(value) if value is not None else None
    return {"schema": "early-impulse-page-v1", "generated_at_ms": generated_at_ms,
            "status": status_view, "history": history_view}


@router.post("/runner/config")
def configure_runner(request: RunnerConfig, _: int = Depends(require_real_owner_access)) -> dict:
    try:
        return _current_adapter().configure_roles(request.roles)
    except (TypeError, ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/runner/start")
def start_runner(_: int = Depends(require_real_owner_access)) -> dict:
    try:
        return _current_adapter().start()
    except (TypeError, ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/runner/recover")
def recover_runner(_: int = Depends(require_real_owner_access)) -> dict:
    try:
        return _current_adapter().recover(max_attempts=3)
    except (TypeError, ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/runner/stop")
def stop_runner(_: int = Depends(require_real_owner_access)) -> dict:
    return _current_adapter().stop()


@router.get("/runner")
def runner_status() -> dict:
    return _current_adapter().snapshot()


@router.get("/signals")
def signals() -> dict:
    """Return bounded scanner-only signal history."""
    adapter = _current_adapter()
    if isinstance(adapter, EarlyImpulseAutoRuntime):
        return _aggregate_history(adapter.page_states())
    return adapter.signal_runner.store.snapshot()


@router.post("/evaluate")
def evaluate(request: EvaluationRequest) -> dict:
    """Score caller-supplied normalized values; no feed or broker side effects."""
    return evaluate_early_impulse(request.model_dump())


@router.post("/evaluate-market")
def evaluate_market(request: MarketFeatureRequest) -> dict:
    """Calculate features from caller-supplied observations only."""
    return evaluate_market_features(request.model_dump(), latest_available=True)


