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
    # Volume deltas arriving at the starting pivot belong to the incoming
    # leg. Attribute only edges ending AFTER the start to this leg.
    segment = rows[start+1:end+1]
    buy = sum(float(r["buy_volume"]) for r in segment)
    sell = sum(float(r["sell_volume"]) for r in segment)
    classified = buy + sell
    explicit_total = all("volume_delta" in r for r in segment)
    observed = sum(float(r["volume_delta"]) for r in segment) if explicit_total else None
    # Never clamp impossible classified flow to 100% coverage.
    inconsistent = explicit_total and any(
        float(r["buy_volume"]) + float(r["sell_volume"]) > float(r["volume_delta"]) + 1e-9
        for r in segment)
    coverage = classified / observed if explicit_total and observed > 0 and not inconsistent else 0.0
    movement = abs(float(rows[end]["price"]) - float(rows[start]["price"]))
    effort = buy if kind == "HIGH" else sell
    return {"start_index": start, "end_index": end, "extreme": float(rows[end]["price"]),
            "price_displacement": movement, "buy_volume_proxy": buy,
            "sell_volume_proxy": sell, "directional_effort_proxy": effort,
            "classified_coverage": round(coverage, 4),
            "explicit_observed_volume": observed, "classified_volume_inconsistent": inconsistent,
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
    if any(leg["classified_volume_inconsistent"] for leg in (previous, current)):
        return {**base, "reason": "CLASSIFIED_EXCEEDS_OBSERVED_VOLUME", "previous": previous, "current": current}
    if any(leg["explicit_observed_volume"] is None or leg["explicit_observed_volume"] <= 0 for leg in (previous, current)):
        return {**base, "reason": "OBSERVED_VOLUME_MISSING_OR_ZERO", "previous": previous, "current": current}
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



def analyze_swing_geometry(ticks, *, pivot_radius=3, max_observations=1200):
    """Price-only confirmed swing boundaries. Spot index has no traded volume.

    Futures/quote alignment may use these boundaries independently of any
    optional classified-volume proxy; no claim about buying/selling is made.
    """
    if type(pivot_radius) is not int or pivot_radius < 2 or type(max_observations) is not int or max_observations < 2*pivot_radius+5:
        raise ValueError("invalid geometry window")
    rows = tuple(deque(ticks, maxlen=max_observations))
    invalid = {"status": "INSUFFICIENT_DATA", "reason": "INVALID_OR_SHORT_PRICE_TAPE"}
    try:
        prices = [float(r["price"]) for r in rows]
        if len(prices) < 2*pivot_radius+5 or not all(isfinite(p) and p > 0 for p in prices):
            return {"high": dict(invalid), "low": dict(invalid), "actionable": False}
    except (KeyError, ValueError, TypeError, OverflowError):
        return {"high": dict(invalid), "low": dict(invalid), "actionable": False}
    pivots = _pivots(prices, pivot_radius)
    result = {"actionable": False}
    for kind in ("HIGH", "LOW"):
        legs = []
        for n, (end, side) in enumerate(pivots):
            if side != kind:
                continue
            start = next((i for i, k in reversed(pivots[:n]) if k != side), None)
            if start is not None:
                legs.append({"start_index": start, "end_index": end,
                             "confirmed_at_index": end+pivot_radius})
        if len(legs) < 2 or legs[-1]["start_index"] <= legs[-2]["end_index"]:
            result[kind.lower()] = {"status": "INSUFFICIENT_DATA", "reason": "TWO_DISTINCT_CONFIRMED_SWINGS_REQUIRED"}
        else:
            result[kind.lower()] = {"status": "OBSERVED", "previous": legs[-2], "current": legs[-1]}
    return result


def leg_time_coverage(times, start, end):
    """Report endpoint span AND largest uncovered interval including edges.

    This is timestamp coverage only, not evidence of every exchange event.
    Caller validates source ordering and identity first.
    """
    duration = end-start
    if duration <= 0 or len(times) < 2:
        return {"span_fraction": 0.0, "max_gap_fraction": 1.0, "samples": len(times)}
    gaps = [b-a for a, b in zip([start, *times], [*times, end])]
    return {"span_fraction": (times[-1]-times[0])/duration,
            "max_gap_fraction": max(gaps)/duration, "samples": len(times)}


def annotate_research_candidates(candidates, ticks, *, shadow_history_ticks=1200):
    """Explicit offline overlay on caller-provided candidate snapshots.

    Does not invoke or import the live detector, alter its signature, mutate
    supplied candidates, run a backtest or emit an alert. Descriptive only.
    """
    if type(shadow_history_ticks) is not int or not 11 <= shadow_history_ticks <= 1200:
        raise ValueError("shadow_history_ticks must be between 11 and 1200")
    shadow = analyze_swing_pair(ticks, max_observations=shadow_history_ticks)
    return [dict(candidate, previous_swing_pressure_shadow={
        "status": shadow["status"], "high": shadow["high"], "low": shadow["low"],
        "actionable": False,
    }) for candidate in candidates]
