"""Causal, live-only VPT-X setup and initial control-transfer evidence.

Not a prediction of the next price. Arm near an adverse extreme as impact
weakens, then wait for the first local pivot break with opposite inferred
trade flow. Never require a completed reversal or use future observations.
"""
from __future__ import annotations

from app.scanner.vpt_x_reversal_engine import PATTERNS
from app.scanner.vptx_pressure import directional_pressure, paired_flow_windows
from app.scanner.vptx_adaptive_geometry import calibrate_geometry, recent_swing_reference

# Observation-count windows, never elapsed-time rejection. These correspond
# to the earlier nominal 500ms replay geometry, not time limits.
CONTEXT_TICKS = 91
SLOW_TICKS = 30
FAST_TICKS = 7
MICRO_TICKS = 4


def _signed_flow(rows, side):
    favorable = sum(t["buy_volume" if side == 1 else "sell_volume"] for t in rows)
    adverse = sum(t["sell_volume" if side == 1 else "buy_volume"] for t in rows)
    return favorable, adverse


def early_candidates(ticks, *, context_ticks=CONTEXT_TICKS, slow_ticks=SLOW_TICKS,
                     fast_ticks=FAST_TICKS, micro_ticks=MICRO_TICKS, swing_geometry=None,
                     calibrator=calibrate_geometry, patterns=None,
                     swing_pressure_shadow=False, shadow_history_ticks=1200):
    """Six independent directional setups; O(n) capped to the upstream tape.

    All price geometry is oriented so the prior adverse trend points down.
    Thresholds scale with observed quote spread and price changes, and are
    deliberately uncalibrated pending live replay/shadow validation.
    """
    if patterns is None:
        patterns = PATTERNS
    else:
        patterns = tuple(patterns)
        if not patterns or len(set(patterns))!=len(patterns) or any(p not in PATTERNS for p in patterns):
            raise ValueError("invalid VPT-X pattern selection")
    if len(ticks) < fast_ticks + 4:
        return []
    last = ticks[-1]
    context = ticks[-context_ticks:]
    slow = context[-fast_ticks-slow_ticks:-fast_ticks]
    fast = context[-fast_ticks:]
    micro = fast[-micro_ticks:]
    calibration = calibrator(slow, last["price"])
    unit, pivot_margin = calibration["unit"], calibration["pivot_margin"]
    result = []
    windows = paired_flow_windows(slow, fast, micro)
    for direction, side in (("BUY", 1), ("SELL", -1)):
        sp = [side * t["price"] for t in slow]
        fp = [side * t["price"] for t in fast]
        current = side * last["price"]
        floor = min(fp)
        peak = max(sp)
        impulse = peak - floor
        old_fav, old_bad = windows[side][0]["favorable"], windows[side][0]["adverse"]
        old_net = (old_bad - old_fav) / max(1, old_bad + old_fav)
        old_move = max(0.0, sp[0] - sp[-1], peak - sp[-1])
        pressure = directional_pressure(slow, fast, micro, side, unit, windows=windows[side])
        decay = pressure["adverse_impact_decay"]
        micro_share = pressure["micro_signed_share"]
        shift = pressure["control_transfer"]
        book = (side * (last["bid_qty"] - last["ask_qty"]) / (last["bid_qty"] + last["ask_qty"])
                if last["bid_qty"] > 0 and last["ask_qty"] > 0 and
                0 < last["bid"] <= last["ask"] and (last["ask"] - last["bid"]) / last["price"] <= .001
                else 0.0)
        near = current - floor <= 1.5 * unit
        # Genuine pre-arm needs measured repeated opposing force losing impact.
        # Mere lack of trades or a book imbalance cannot establish absorption.
        stalled = (pressure["absorption"] and
                   (pressure["failed_continuation"] or book >= .12))
        adverse = old_net >= .25 and impulse >= 5 * unit and old_move >= 3 * unit

        # Independent geometry. Swing requires a previous low and a bounce,
        # compression requires an impulse then a narrow terminal range, and
        # V requires an efficient sharp adverse impulse.
        prior_low = None
        geometry_by_pattern = {}
        if "SWING_EXHAUSTION" in patterns:
            earlier = [side * t["price"] for t in context[:-fast_ticks]]
            prior_low = recent_swing_reference(earlier, floor, unit)
            geometry_by_pattern["SWING_EXHAUSTION"] = prior_low is not None or (
                swing_geometry is not None and swing_geometry(slow, side, unit))
        if "COMPRESSION_REVERSAL" in patterns:
            geometry_by_pattern["COMPRESSION_REVERSAL"] = (
                max(fp) - floor <= min(.45 * impulse, 3.0 * unit) and floor <= sp[-1] + unit)
        if "V_REVERSAL" in patterns:
            path = sum(abs(b - a) for a, b in zip(sp, sp[1:]))
            geometry_by_pattern["V_REVERSAL"] = (
                old_move >= 6 * unit and (sp[0] - sp[-1]) / max(unit, path) >= .60)

        # Freeze the pivot and no-chase budget when PRE-ARM is observed.
        # No waiting for a major swing reclaim or full reversal confirmation.
        pivot = max(fp[-2:])
        limit = floor + min(4 * unit, .35 * impulse)
        invalidation = floor - calibration["invalidation_buffer"]
        prior_pivot = max(fp[-3:-1])
        budget_room = limit - (pivot + pivot_margin)
        for pattern in PATTERNS:
            if pattern not in geometry_by_pattern:
                continue
            geometry = geometry_by_pattern[pattern]
            setup = bool(geometry and adverse and stalled and near and budget_room > 0)
            # Pattern-specific causal geometry for research. Do not replace
            # the calibrated live anchor without comparative replay.
            if pattern == "SWING_EXHAUSTION":
                pattern_floor = min(floor, prior_low) if prior_low is not None else floor
                pattern_pivot = max(fp[-3:-1])
            elif pattern == "COMPRESSION_REVERSAL":
                pattern_floor = floor
                pattern_pivot = max(fp[:-1])
            else:
                pattern_floor = floor
                pattern_pivot = max(fp[-2:-1])
            pattern_invalid = pattern_floor - calibration["invalidation_buffer"]
            pattern_limit = pattern_floor + min(4*unit, .35*(peak-pattern_floor))
            pattern_break = current > pattern_pivot + pivot_margin
            pattern_budget = pattern_pivot + pivot_margin < pattern_limit and current <= pattern_limit
            pattern_ready = bool(geometry and adverse and shift and
                                 (stalled or pressure["withdrawal"]) and pattern_break and pattern_budget)
            # Direct transfer uses a strictly prior micro pivot, not a pivot
            # containing the current observation. Never backdate a pre-arm.
            # Shadow-only until replay validates direct entries independently.
            direct = bool(geometry and adverse and shift and
                          (stalled or pressure["withdrawal"]) and
                          current > prior_pivot + pivot_margin and
                          current <= limit and limit > prior_pivot + pivot_margin)
            blockers = [name for name, passed in (("PATTERN_GEOMETRY", geometry),
                        ("ADVERSE_IMPULSE", adverse), ("ABSORPTION", stalled),
                        ("EXTREME_PROXIMITY", near), ("ENTRY_BUDGET", budget_room > 0))
                        if not passed]
            # Score is evidence, never a bypass of a mandatory gate.
            components = {"pattern_geometry": 25 if geometry else 0,
                          "adverse_impulse": 20 if adverse else 0,
                          "impact_decay": 20 if stalled else 0,
                          "near_extreme": 15 if near else 0,
                          "opposing_flow": 15 if shift else 0,
                          "book_pressure": 5 if book >= .12 else 0}
            evidence = [name.upper() for name, score in components.items() if score]
            if pressure["absorption"]:
                evidence.append("MEASURED_ABSORPTION_PROXY")
            if pressure["failed_continuation"]:
                evidence.append("FAILED_CONTINUATION")
            if pressure["withdrawal"]:
                evidence.append("OPPOSING_FLOW_WITHDRAWAL")
            if not setup:
                evidence.append("NO_QUALIFIED_PRE_ARM")
            result.append({"pattern": pattern, "direction": direction, "score": sum(components.values()),
                           "components": components, "evidence": evidence,
                           "setup_ready": setup, "control_shift": shift, "trigger_ready": False,
                           "direct_entry_ready": direct, "direct_pivot": side * prior_pivot,
                           "arm_blockers": blockers,
                           "pattern_geometry_shadow": {"pivot":side*pattern_pivot,
                               "invalidation":side*pattern_invalid,"entry_limit":side*pattern_limit,
                               "direct_entry_ready":pattern_ready},
                           "price": last["price"], "unit": unit, "impulse": impulse,
                           "calibration": calibration, "pivot_margin": pivot_margin,
                           "entry_geometry": {"available_room_points": budget_room,
                               "trigger_boundary": side * (pivot + pivot_margin),
                               "no_chase_boundary": side * limit,
                               "minimum_impulse": 5 * unit, "minimum_v_move": 6 * unit,
                               "prior_adverse_move": old_move, "feasible": budget_room > 0},
                           "swing_reference": side * prior_low if pattern == "SWING_EXHAUSTION" and prior_low is not None else None,
                           "extreme_price": side * floor, "micro_pivot": side * pivot,
                           "entry_limit": side * limit, "invalidation_price": side * invalidation,
                           "impact_decay": decay, "opposing_flow_share": micro_share,
                           "pressure": pressure,
                           "scanner_only": True, "order_routing_enabled": False})
    # Disabled by default: research overlay never changes live decisions.
    if swing_pressure_shadow:
        if (not isinstance(shadow_history_ticks, int) or isinstance(shadow_history_ticks, bool)
                or not 11 <= shadow_history_ticks <= 1200):
            raise ValueError('shadow_history_ticks must be between 11 and 1200')
        from app.scanner.vptx_swing_pressure_research import analyze_swing_pair
        extended_context = ticks[-shadow_history_ticks:]
        shadow = analyze_swing_pair(extended_context, max_observations=shadow_history_ticks)
        for candidate in result:
            candidate["previous_swing_pressure_shadow"] = {
                "status": shadow["status"], "high": shadow["high"],
                "low": shadow["low"], "actionable": False}
    return result
