"""Causal, live-only VPT-X setup and initial control-transfer evidence.

Not a prediction of the next price. Arm near an adverse extreme as impact
weakens, then wait for the first local pivot break with opposite inferred
trade flow. Never require a completed reversal or use future observations.
"""
from __future__ import annotations

from statistics import median

from app.scanner.vpt_x_reversal_engine import PATTERNS

ARM_MAX_MS = 12_000
ENTRY_MAX_MS = 4_000
MAX_ENTRY_SOURCE_AGE_MS = 2_000


def _signed_flow(rows, side):
    favorable = sum(t["buy_volume" if side == 1 else "sell_volume"] for t in rows)
    adverse = sum(t["sell_volume" if side == 1 else "buy_volume"] for t in rows)
    return favorable, adverse


def early_candidates(ticks):
    """Six independent directional setups; O(n) capped to the upstream tape.

    All price geometry is oriented so the prior adverse trend points down.
    Thresholds scale with observed quote spread and price changes, and are
    deliberately uncalibrated pending live replay/shadow validation.
    """
    last = ticks[-1]
    stamp = last["timestamp_ms"]
    context = [t for t in ticks if stamp - t["timestamp_ms"] <= 45_000]
    slow = [t for t in context if 3_000 < stamp - t["timestamp_ms"] <= 18_000]
    fast = [t for t in context if stamp - t["timestamp_ms"] <= 3_000]
    micro = [t for t in fast if stamp - t["timestamp_ms"] <= 1_500]
    if len(slow) < 4 or len(fast) < 3 or len(micro) < 2:
        return []
    spreads = [max(0.0, t["ask"] - t["bid"]) for t in slow]
    moves = [abs(b["price"] - a["price"]) for a, b in zip(slow, slow[1:])]
    unit = max(.05, median(spreads), median(moves), last["price"] * .000005)
    result = []
    for direction, side in (("BUY", 1), ("SELL", -1)):
        sp = [side * t["price"] for t in slow]
        fp = [side * t["price"] for t in fast]
        current = side * last["price"]
        floor = min(fp)
        peak = max(sp)
        impulse = peak - floor
        old_fav, old_bad = _signed_flow(slow, side)
        new_fav, new_bad = _signed_flow(fast, side)
        micro_fav, micro_bad = _signed_flow(micro, side)
        old_net = (old_bad - old_fav) / max(1, old_bad + old_fav)
        old_move = max(0.0, sp[0] - sp[-1], peak - sp[-1])
        old_impact = old_move / old_bad if old_bad else 0.0
        new_move = max(0.0, fp[0] - fp[-1])
        new_impact = new_move / new_bad if new_bad else 0.0
        decay = max(0.0, min(1.0, 1 - new_impact / old_impact)) if old_impact > 0 else 0.0
        micro_share = (micro_fav - micro_bad) / max(1, micro_fav + micro_bad)
        # Require actual directional trade proxy evidence and a new favorable
        # price observation, rather than only a book imbalance or OI change.
        shift = (micro_fav > 0 and micro_share >= .25
                 and current > side * ticks[-2]["price"]
                 and decay >= .35)
        book = side * (last["bid_qty"] - last["ask_qty"]) / (last["bid_qty"] + last["ask_qty"])
        near = current - floor <= 1.5 * unit
        stalled = (decay >= .35 and (new_bad > 0 or new_fav > 0)
                   and (new_move <= 1.5 * unit or book >= .12))
        adverse = old_net >= .25 and impulse >= 5 * unit and old_move >= 3 * unit

        # Independent geometry. Swing requires a previous low and a bounce,
        # compression requires an impulse then a narrow terminal range, and
        # V requires an efficient sharp adverse impulse.
        earlier = [side * t["price"] for t in context if stamp - t["timestamp_ms"] > 3_000]
        low_index = min(range(len(earlier)), key=earlier.__getitem__) if earlier else 0
        prior_low = earlier[low_index] if earlier else floor
        bounced = len(earlier) - low_index >= 3 and max(earlier[low_index:]) - prior_low >= 2 * unit
        swing = bounced and abs(floor - prior_low) <= 2 * unit
        compression = (max(fp) - floor <= min(.45 * impulse, 3.0 * unit)
                       and floor <= sp[-1] + unit)
        path = sum(abs(b - a) for a, b in zip(sp, sp[1:]))
        v_shape = old_move >= 6 * unit and (sp[0] - sp[-1]) / max(unit, path) >= .60

        # Freeze the pivot and no-chase budget when PRE-ARM is observed.
        # No waiting for a major swing reclaim or full reversal confirmation.
        pivot = max(fp[-2:])
        limit = floor + min(4 * unit, .35 * impulse)
        invalidation = floor - unit
        for pattern, geometry in zip(PATTERNS, (swing, compression, v_shape)):
            setup = bool(geometry and adverse and stalled and near and limit > pivot + .25 * unit)
            # Score is evidence, never a bypass of a mandatory gate.
            components = {"pattern_geometry": 25 if geometry else 0,
                          "adverse_impulse": 20 if adverse else 0,
                          "impact_decay": 20 if stalled else 0,
                          "near_extreme": 15 if near else 0,
                          "opposing_flow": 15 if shift else 0,
                          "book_pressure": 5 if book >= .12 else 0}
            evidence = [name.upper() for name, score in components.items() if score]
            if not setup:
                evidence.append("NO_QUALIFIED_PRE_ARM")
            result.append({"pattern": pattern, "direction": direction, "score": sum(components.values()),
                           "components": components, "evidence": evidence,
                           "setup_ready": setup, "control_shift": shift, "trigger_ready": False,
                           "price": last["price"], "unit": unit, "impulse": impulse,
                           "extreme_price": side * floor, "micro_pivot": side * pivot,
                           "entry_limit": side * limit, "invalidation_price": side * invalidation,
                           "impact_decay": round(decay, 4), "opposing_flow_share": round(micro_share, 4),
                           "scanner_only": True, "order_routing_enabled": False})
    return result
