"""Positioning-specific consumption of common futures pressure.

No OI imputation or extra correlated evidence group. The original OI
confirmation and frozen structural boundaries remain authoritative.
"""
from app.scanner.common_futures_pressure import Pressure


def apply_common_pressure(scores, pressure, *, quote_quality):
    """Mutate only the existing 20-point quote_flow group, never add a group.

    Current trade-backed persistent directional evidence can increase its
    existing contribution up to 0.8 (16 points total), not add 16 points.
    Spread quality remains mandatory for this new contribution. No future
    OI observation or optional data is manufactured. Research defaults.
    """
    if not isinstance(pressure, Pressure):
        return
    direction = {"BULLISH": 1, "BEARISH": -1}.get(pressure.direction)
    if pressure.status != "PERSISTENT" or pressure.persistence < 2 or direction is None:
        return
    if not quote_quality or pressure.spread_expansion is True:
        return
    selected = scores[direction]
    groups = selected["groups"]
    previous = groups.get("quote_flow")
    support = .8
    current = max(previous or 0., support)
    groups["quote_flow"] = current
    selected["score"] = round(min(100., selected["score"] + 20*(current-(previous or 0.))), 1)
    if previous is None:
        selected["coverage"] = min(1., selected["coverage"] + .20)
    if (previous is None or previous < .25) and current >= .25:
        selected["supporting_groups"] += 1
    selected["common_pressure_support"] = current
    selected["common_pressure_increment"] = round(20*(current-(previous or 0.)), 1)


def pressure_readiness(readiness, pressure, side):
    """Current persistent opposition blocks new arm, trigger and micro entry.

    Structural invalidation and existing active state updates are untouched.
    Missing common evidence is neutral, not a freshness veto.
    """
    if (not isinstance(pressure, Pressure) or pressure.status != "PERSISTENT"
            or pressure.persistence < 2 or pressure.direction not in ("BULLISH","BEARISH")
            or (pressure.direction == "BULLISH") == (side == 1)):
        return readiness
    for prefix in ("arm", "trigger"):
        readiness[prefix+"_ready"] = False
        readiness[prefix+"_reasons"] = [*readiness[prefix+"_reasons"], "COMMON_FUTURES_OPPOSITION"]
    if "direct_entry_ready" in readiness:
        readiness["direct_entry_ready"] = False
        readiness["direct_entry_blockers"] = [*readiness["direct_entry_blockers"], "COMMON_FUTURES_OPPOSITION"]
    return readiness


def pressure_view(pressure, oi):
    """Small bounded UI projection; existing OI proof remains sole authority."""
    if not isinstance(pressure, Pressure):
        return {"status": "UNAVAILABLE"}
    e = pressure.evidence
    return {"status": pressure.status, "source_ns": e.source_ns,
            "direction": pressure.direction, "persistence": pressure.persistence,
            "control_shift": pressure.control_shift,
            "volume_delta": e.volume_delta, "volume_rate_ratio": e.volume_rate_ratio,
            "spread_bps": e.spread_bps, "spread_expansion": pressure.spread_expansion,
            "book_imbalance": e.book_imbalance, "normalized_ofi": e.normalized_ofi,
            "absorption_proxy": pressure.absorption_proxy,
            "exhaustion_proxy": pressure.exhaustion_proxy,
            "liquidity_thinning_proxy": pressure.liquidity_thinning_proxy,
            "refill_support": pressure.refill_support,
            "common_oi_positioning": e.positioning,
            "confirmed_oi_observation": oi.get("classification"),
            "oi_classification_source": "EXISTING_OI_EVIDENCE_CONTRACT"}
