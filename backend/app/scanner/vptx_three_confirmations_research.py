"""Detached causal VPT-X confirmation research. Never routes orders or alerts.

Inputs are historical classified futures ticks in chronological source order.
RSI is optional, externally verified candle evidence, never synthesized here.
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def _flow(rows):
    buy = sum(max(0, t.get("buy_volume", 0)) for t in rows)
    sell = sum(max(0, t.get("sell_volume", 0)) for t in rows)
    total = sum(max(0, t.get("volume_delta", 0)) for t in rows)
    classified = buy + sell
    return {"buy": buy, "sell": sell, "net": buy - sell,
            "coverage": classified / total if total > 0 else 0.0,
            "qualified": total > 0 and classified > 0 and classified / total >= .6}


def _timestamp_ms(tick):
    value = tick.get("timestamp_ms")
    if type(value) is not int:
        raise ValueError("historical ticks require integer timestamp_ms")
    return value


def timeframe_flow(ticks, *, end_ms=None, windows_seconds=(45, 60, 300)):
    """Backward-looking elapsed windows; never use future ticks."""
    if not ticks:
        return {"status": "NO_DATA", "windows": {}}
    last = _timestamp_ms(ticks[-1]) if end_ms is None else end_ms
    if any(_timestamp_ms(t) > last for t in ticks):
        raise ValueError("future observation in causal replay")
    if any(_timestamp_ms(b) < _timestamp_ms(a) for a, b in zip(ticks, ticks[1:])):
        raise ValueError("unordered historical ticks")
    windows = {}
    for seconds in windows_seconds:
        if seconds <= 0:
            raise ValueError("window must be positive")
        rows = [t for t in ticks if last - seconds * 1000 < _timestamp_ms(t) <= last]
        flow = _flow(rows)
        windows[str(seconds) + "s"] = {**flow, "intervals": len(rows),
            "direction": "BUY" if flow["qualified"] and flow["net"] > 0 else
                         "SELL" if flow["qualified"] and flow["net"] < 0 else "UNCONFIRMED"}
    qualified = [v["direction"] for v in windows.values() if v["direction"] != "UNCONFIRMED"]
    return {"status": "ALIGNED" if len(qualified) == len(windows) and len(set(qualified)) == 1
            else "CONFLICT" if len(set(qualified)) > 1 else "INSUFFICIENT",
            "windows": windows}


def swing_comparison(previous, current, *, direction, previous_rsi=None, current_rsi=None):
    """Compare independently identified, strictly ordered swings.

    The caller must provide causal swing boundaries and verified 1m/5m RSI.
    This does not identify pivots using future bars.
    """
    if direction not in ("BUY", "SELL"):
        raise ValueError("direction must be BUY or SELL")
    if not previous or not current or _timestamp_ms(previous[-1]) >= _timestamp_ms(current[0]):
        raise ValueError("noncausal or empty swing")
    p, c = _flow(previous), _flow(current)
    side = 1 if direction == "BUY" else -1
    old_extreme = (min(t["price"] for t in previous) if side == 1 else
                   max(t["price"] for t in previous))
    new_extreme = (min(t["price"] for t in current) if side == 1 else
                   max(t["price"] for t in current))
    rsi = None
    if previous_rsi is not None and current_rsi is not None:
        if not all(isinstance(x, (int, float)) and 0 <= x <= 100 for x in (previous_rsi, current_rsi)):
            raise ValueError("invalid RSI evidence")
        rsi = {"previous": previous_rsi, "current": current_rsi,
               "bullish_divergence": side == 1 and new_extreme < old_extreme and current_rsi > previous_rsi,
               "bearish_divergence": side == -1 and new_extreme > old_extreme and current_rsi < previous_rsi}
    return {"previous_flow": p, "current_flow": c, "previous_extreme": old_extreme,
            "current_extreme": new_extreme, "rsi": rsi,
            "flow_weakening": p["qualified"] and c["qualified"] and
                (c["sell"] < p["sell"] if side == 1 else c["buy"] < p["buy"]),
            "rsi_status": "VERIFIED_INPUT" if rsi is not None else "UNAVAILABLE"}


def control_transfer_audit(candidate, *, lifecycle_status=None):
    """Observe, never alter, the existing VPT-X entry gates."""
    pressure = candidate.get("pressure") or {}
    shift = candidate.get("control_shift") is True and pressure.get("control_transfer") is True
    setup = candidate.get("setup_ready") is True
    triggered = lifecycle_status == "TRIGGERED"
    return {"setup_ready": setup, "control_transfer": shift,
            "direct_entry_ready": candidate.get("direct_entry_ready") is True,
            "lifecycle_status": lifecycle_status or "NOT_REPLAYED",
            "unconfirmed_trigger": triggered and not shift,
            "assessment": "REVIEW_TRIGGER_WITHOUT_CURRENT_TRANSFER" if triggered and not shift else
                          "TRANSFER_OBSERVED" if shift else
                          "PRE_ARM_ONLY" if setup else "NO_SETUP",
            "entry_certified": False}
