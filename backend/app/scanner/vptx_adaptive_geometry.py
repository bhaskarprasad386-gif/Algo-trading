"""Causal observation-count calibration for the independent VPT-X worker."""
from __future__ import annotations

from statistics import median


def calibrate_geometry(slow, price):
    # Nonzero steps represent movement size; unchanged quotes are still in
    # the price tape/flow and activity metric, but cannot deflate noise scale.
    moves = [abs(b["price"] - a["price"]) for a, b in zip(slow, slow[1:])]
    moving = sorted(m for m in moves if m > 1e-9)
    typical = median(moving) if moving else 0.0
    upper = moving[(3 * (len(moving) - 1)) // 4] if moving else 0.0
    spreads = [t["ask"] - t["bid"] for t in slow if
               0 < t["bid"] <= t["ask"] and (t["ask"] - t["bid"]) / t["price"] <= .001]
    spread = median(spreads) if spreads else 0.0
    # Structural price movement and execution friction are different evidence.
    # A valid but unusually wide book must not inflate every reversal threshold
    # without bound. Preserve the legacy unit in normal conditions; cap only
    # the spread contribution at twice the observed price noise. This is a
    # conservative engineering bound, not a market-calibrated optimum.
    price_unit = max(.05, typical, price * .000005)
    spread_cap = 2.0 * price_unit
    effective_spread = min(spread, spread_cap)
    unit = max(price_unit, effective_spread)
    path = sum(moves)
    efficiency = min(1.0, abs(slow[-1]["price"] - slow[0]["price"]) / path) if path else 0.0
    dispersion = max(1.0, min(3.0, upper / typical)) if typical else 1.0
    # Keep the earliest margin for smooth directional impulses, modestly
    # increase it in noisy/choppy prefixes; never expand no-chase risk.
    margin_units = .25 + .25 * (1 - efficiency) + .15 * (dispersion - 1) / 2
    regime = ("LOW_ACTIVITY" if len(moving) < 6 else "DIRECTIONAL" if efficiency >= .75
              else "CHOPPY" if efficiency <= .35 else "MIXED")
    # Protect against observed noisy excursions without moving the entry pivot
    # or widening its no-chase budget. Directional reference stays unchanged.
    invalidation_buffer = unit * (1 + .5 * (1-efficiency) * (dispersion-1))
    return {"regime": regime, "unit": unit, "pivot_margin": unit * margin_units,
            "invalidation_buffer": invalidation_buffer,
            "typical_move": typical, "upper_move": upper, "typical_spread": spread,
            "price_noise_unit": price_unit, "effective_geometry_spread": effective_spread,
            "spread_geometry_cap": spread_cap, "spread_geometry_capped": spread > spread_cap,
            "path_efficiency": round(efficiency, 4), "movement_intervals": len(moving),
            "reference_intervals": len(moves), "valid_spread_observations": len(spreads)}


def recent_swing_reference(prices, floor, unit):
    """Latest qualifying observed trough/rebound, not lifetime minimum.

    One reverse pass with suffix maximum; all points precede the fast
    window, so this never looks ahead of the current evaluation.
    """
    if len(prices) < 4:
        return None
    peak = prices[-1]
    for i in range(len(prices)-2, 0, -1):
        p = prices[i]
        if (len(prices)-i >= 3 and p <= prices[i-1] and p <= prices[i+1]
                and (p < prices[i-1] or p < prices[i+1])
                and peak-p >= 2*unit and abs(floor-p) <= 2*unit):
            return p
        peak = max(peak, p)
    return None
