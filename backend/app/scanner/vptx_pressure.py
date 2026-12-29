"""Directional trade-volume/price response proxies; no clocks or external data.

An interval can be price-only, known zero-volume, unclassified-volume, or
classified-volume. None is discarded. Never mistake absent opposing trades
for proof of absorption or carried-over opposing flow for a new trade.
"""
from __future__ import annotations


def flow_window(rows, side):
    fav_key, bad_key = ("buy_volume", "sell_volume") if side == 1 else ("sell_volume", "buy_volume")
    favorable = sum(t[fav_key] for t in rows)
    adverse = sum(t[bad_key] for t in rows)
    classified = favorable + adverse
    # Pure evaluator callers can provide signed volumes without full interval
    # metadata. Explicit unknown cumulative volume is never invented.
    observed = sum(t.get("volume_delta", t[fav_key] + t[bad_key]) for t in rows)
    known = sum(t.get("volume_known", True) for t in rows)
    coverage = classified / observed if observed > 0 else 0.0
    return {
        "favorable": favorable, "adverse": adverse,
        "favorable_bursts": sum(t[fav_key] > 0 for t in rows),
        "adverse_bursts": sum(t[bad_key] > 0 for t in rows),
        "coverage": coverage, "known_intervals": known,
        "share": (favorable - adverse) / classified if classified > 0 else 0.0,
        "qualified": classified > 0 and coverage >= .6,
    }


def adverse_path(rows, side):
    # Count gross adverse displacement rather than netting away a new attack
    # when an opposing bounce occurs in the same feature window.
    return sum(max(0.0, -side * t.get("price_change",
                   t["price"] - rows[i - 1]["price"] if i else 0.0))
               for i, t in enumerate(rows))


def paired_flow_windows(slow, fast, micro):
    """Reuse direction-neutral aggregates within this observation only.

    Preserve sum order, coverage and signed-share arithmetic. Never cache
    across source observations or share state with another scanner.
    """
    buy_windows = tuple(flow_window(rows, 1) for rows in (slow, fast, micro))
    sell_windows = tuple({**w, "favorable": w["adverse"], "adverse": w["favorable"],
                          "favorable_bursts": w["adverse_bursts"],
                          "adverse_bursts": w["favorable_bursts"],
                          "share": -w["share"] if w["share"] else 0.0}
                         for w in buy_windows)
    return {1: buy_windows, -1: sell_windows}


def directional_pressure(slow, fast, micro, side, unit, *, windows=None):
    old, new, local = windows if windows is not None else (flow_window(rows, side) for rows in (slow, fast, micro))
    old_path, new_path = adverse_path(slow, side), adverse_path(fast, side)
    old_impact = old_path / old["adverse"] if old["adverse"] > 0 else None
    new_impact = new_path / new["adverse"] if new["adverse"] > 0 else None
    measured = (old["qualified"] and new["qualified"] and old_impact is not None
                and old_impact > 0 and new_impact is not None)
    decay = max(0.0, min(1.0, 1 - new_impact / old_impact)) if measured else None
    # Repeated adverse volume with reduced price impact is absorption proxy;
    # a lack of adverse trades is withdrawal, not measured absorption.
    absorbed = bool(measured and decay >= .35 and new["adverse_bursts"] >= 2)
    latest = micro[-1]
    last_fav = latest["buy_volume" if side == 1 else "sell_volume"]
    last_bad = latest["sell_volume" if side == 1 else "buy_volume"]
    forward = side * (latest["price"] - micro[-2]["price"]) > 0
    # If adverse volume actually disappears, distinguish verified opposing
    # flow takeover from a quiet or unclassified book.
    takeover = bool(old["qualified"] and old_impact is not None and old_impact > 0
                    and new["qualified"] and new["adverse"] == 0
                    and new["favorable"] > 0 and new_path <= unit
                    and new["known_intervals"] == len(fast))
    shift = bool(local["qualified"] and local["share"] >= .25
                 and last_fav > last_bad and last_fav > 0 and forward
                 and (bool(measured and decay >= .35) or takeover))
    # An adverse attack has gained little new ground despite repeated trades.
    fp = [side * t["price"] for t in fast]
    # A bounce must not erase adverse ground reached inside the window.
    adverse_excursion = max(0.0, fp[0] - min(fp))
    slow_avg_adverse = old["adverse"] / max(1, len(slow))
    climax_absorbed = bool(
        new["qualified"] and new["adverse_bursts"] >= 2
        and slow_avg_adverse > 0 and new["adverse"] >= 1.25 * slow_avg_adverse * len(fast)
        and adverse_excursion <= 1.5 * unit and new_path <= 1.5 * unit
    )
    absorbed = absorbed or climax_absorbed
    failed_continuation = absorbed and adverse_excursion <= 1.5 * unit
    slow_avg_vol = (old["favorable"] + old["adverse"]) / max(1, len(slow))
    micro_avg_vol = (local["favorable"] + local["adverse"]) / max(1, len(micro))
    micro_volume_surge = bool(local["qualified"] and (slow_avg_vol <= 0 or micro_avg_vol >= 0.85 * slow_avg_vol))
    return {
        "state": "CONTROL_TRANSFER" if shift else "ABSORPTION" if absorbed
                 else "WITHDRAWAL" if takeover else "ADVERSE_PRESSURE" if measured else "PARTIAL",
        "absorption": absorbed, "climax_absorption": climax_absorbed,
        "failed_continuation": bool(failed_continuation),
        "control_transfer": shift, "withdrawal": takeover,
        "micro_volume_surge": micro_volume_surge,
        "adverse_impact_decay": round(decay, 4) if decay is not None else None,
        "prior_adverse_impact": round(old_impact, 8) if old_impact is not None else None,
        "recent_adverse_impact": round(new_impact, 8) if new_impact is not None else None,
        "slow_flow_coverage": round(old["coverage"], 4),
        "fast_flow_coverage": round(new["coverage"], 4),
        "micro_flow_coverage": round(local["coverage"], 4),
        "micro_signed_share": round(local["share"], 4),
        "micro_favorable_bursts": local["favorable_bursts"],
        "recent_adverse_bursts": new["adverse_bursts"],
        "latest_favorable_volume": last_fav,
        "latest_adverse_volume": last_bad,
        "local_known_intervals": local["known_intervals"],
        "recent_adverse_path": round(new_path, 4),
        "recent_adverse_excursion": round(adverse_excursion, 4),
    }
