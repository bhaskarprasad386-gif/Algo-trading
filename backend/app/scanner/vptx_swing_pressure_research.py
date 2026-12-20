"""Read-only causal swing pressure research. No scanner decisions or orders.

Input: source-ordered VPT-X-style ticks with price, buy_volume, sell_volume,
and optional volume_delta. Classified flow is a proxy, NOT exchange-confirmed
aggressor-side execution. The last tick is the observation frontier.
"""
from __future__ import annotations

from math import isfinite
from collections import deque


def _valid(row):
    try:
        return (isfinite(float(row["price"])) and float(row["price"]) > 0
                and all(isfinite(float(row[k])) and float(row[k]) >= 0
                        for k in ("buy_volume", "sell_volume"))
                and ("volume_delta" not in row or
                     (isfinite(float(row["volume_delta"])) and
                      float(row["volume_delta"]) >= 0)))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _pivots(prices, radius):
    """Confirmed pivots only: require radius observations on both sides."""
    found = []
    for i in range(radius, len(prices) - radius):
        around = prices[i-radius:i+radius+1]
        if prices[i] == max(around) and around.count(prices[i]) == 1:
            found.append((i, "HIGH"))
        elif prices[i] == min(around) and around.count(prices[i]) == 1:
            found.append((i, "LOW"))
    return found


def _leg(rows, start, end, kind):
    segment = rows[start:end+1]
    buy = sum(float(r["buy_volume"]) for r in segment)
    sell = sum(float(r["sell_volume"]) for r in segment)
    classified = buy + sell
    observed = sum(float(r.get("volume_delta", r["buy_volume"] + r["sell_volume"]))
                   for r in segment)
    coverage = min(1.0, classified / observed) if observed > 0 else 0.0
    movement = abs(float(rows[end]["price"]) - float(rows[start]["price"]))
    effort = buy if kind == "HIGH" else sell
    return {"start_index": start, "end_index": end, "extreme": float(rows[end]["price"]),
            "price_displacement": movement, "buy_volume_proxy": buy,
            "sell_volume_proxy": sell, "directional_effort_proxy": effort,
            "classified_coverage": round(coverage, 4),
            "efficiency_points_per_unit": movement / effort if effort > 0 else None}


def analyze_previous_swing(ticks, *, kind="HIGH", pivot_radius=3,
                           max_observations=1200, min_coverage=0.6):
    """Compare last two *confirmed* same-kind swing legs, without lookahead.

    A leg begins at the preceding opposite-kind confirmed pivot. The most
    recent unconfirmed price extreme is intentionally excluded.
    Returns diagnostics, never an actionable reversal prediction.
    """
    if kind not in ("HIGH", "LOW"):
        raise ValueError("kind must be HIGH or LOW")
    if not isinstance(pivot_radius, int) or pivot_radius < 2:
        raise ValueError("pivot_radius must be >= 2")
    if not isinstance(max_observations, int) or max_observations < 2*pivot_radius+5:
        raise ValueError("max_observations too small")
    if not 0 <= min_coverage <= 1:
        raise ValueError("min_coverage must be within [0, 1]")
    # Bound memory even when the caller supplies a large replay iterator.
    rows = list(deque(ticks, maxlen=max_observations))
    base = {"status": "INSUFFICIENT_DATA", "kind": kind, "observations": len(rows),
            "flow_provenance": "CLASSIFIED_VOLUME_PROXY_NOT_EXECUTED_AGGRESSOR_FLOW",
            "actionable": False}
    if len(rows) < 2*pivot_radius+5 or not all(_valid(r) for r in rows):
        return {**base, "reason": "INVALID_OR_SHORT_TAPE"}
    pivots = _pivots([float(r["price"]) for r in rows], pivot_radius)
    legs = []
    for n, (end, pivot_kind) in enumerate(pivots):
        if pivot_kind != kind:
            continue
        preceding = next((index for index, other_kind in reversed(pivots[:n])
                          if other_kind != kind), None)
        if preceding is not None:
            legs.append(_leg(rows, preceding, end, kind))
    if len(legs) < 2:
        return {**base, "reason": "TWO_CONFIRMED_SWING_LEGS_REQUIRED"}
    previous, current = legs[-2:]
    # Distinct swing legs must not share volume observations; overlapping
    # intervals would double-count effort and corrupt the comparison.
    if current["start_index"] <= previous["end_index"]:
        return {**base, "reason": "OVERLAPPING_SWING_LEGS",
                "previous": previous, "current": current}
    if min(previous["classified_coverage"], current["classified_coverage"]) < min_coverage:
        return {**base, "reason": "INSUFFICIENT_CLASSIFIED_FLOW",
                "previous": previous, "current": current}
    a, b = previous["efficiency_points_per_unit"], current["efficiency_points_per_unit"]
    if a is None or b is None or a <= 0:
        return {**base, "reason": "ZERO_OR_UNUSABLE_DIRECTIONAL_EFFORT",
                "previous": previous, "current": current}
    return {**base, "status": "OBSERVED", "reason": None,
            "previous": previous, "current": current,
            "efficiency_ratio": round(b / a, 6),
            "efficiency_deteriorated": b < a,
            "interpretation": "RESEARCH_ONLY_NO_REVERSAL_INFERENCE"}


def analyze_swing_pair(ticks, *, pivot_radius=3, max_observations=1200,
                       min_coverage=0.6):
    """One bounded causal snapshot for both swing directions.

    Research-only; never emits trading signals. Both analyses see the same
    immutable source frontier, avoiding accidental HIGH/LOW time skew.
    """
    if not isinstance(pivot_radius, int) or pivot_radius < 2:
        raise ValueError("pivot_radius must be >= 2")
    if not isinstance(max_observations, int) or max_observations < 2*pivot_radius+5:
        raise ValueError("max_observations too small")
    snapshot = tuple(deque(ticks, maxlen=max_observations))
    high = analyze_previous_swing(snapshot, kind="HIGH",
                                  pivot_radius=pivot_radius,
                                  max_observations=max_observations,
                                  min_coverage=min_coverage)
    low = analyze_previous_swing(snapshot, kind="LOW",
                                 pivot_radius=pivot_radius,
                                 max_observations=max_observations,
                                 min_coverage=min_coverage)
    return {"status": "OBSERVED" if high["status"] == low["status"] == "OBSERVED"
            else "PARTIAL_OR_INSUFFICIENT",
            "observation_count": len(snapshot),
            "high": high, "low": low,
            "actionable": False, "source": "CAUSAL_READ_ONLY_RESEARCH"}
