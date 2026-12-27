"""Read-only quote pressure audit. Quotes are NOT aggressor-trade evidence.

No forward fill, inferred trade direction, live integration or signals.
"""
from __future__ import annotations
from math import isfinite


def _num(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if isfinite(number) else None
    except (ValueError, TypeError, OverflowError):
        return None


def analyze_quote_pressure(rows, *, max_observations=1200):
    if type(max_observations) is not int or not 2 <= max_observations <= 10000:
        raise ValueError("invalid maximum observations")
    if not isinstance(rows, (list, tuple)) or len(rows) > max_observations:
        raise ValueError("quote tape must be bounded")
    base = {"actionable": False, "signal": None, "backtest_executed": False,
            "aggressor_side_verified": False, "source": "OBSERVED_TOP_OF_BOOK"}
    if len(rows) < 2:
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "TWO_QUOTES_REQUIRED"}
    required = ("source_timestamp_ns", "underlying", "session_date",
                "bid", "ask", "bid_qty", "ask_qty")
    if any(not isinstance(r, dict) or any(k not in r for k in required) for r in rows):
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "REQUIRED_FIELDS_MISSING"}
    identity = (rows[0]["underlying"], rows[0]["session_date"])
    if not all(identity) or any((r["underlying"], r["session_date"]) != identity for r in rows):
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "MIXED_INSTRUMENT_OR_SESSION"}
    contract = rows[0].get("contract_id")
    if not isinstance(contract, str) or not contract.strip():
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "QUOTE_CONTRACT_ID_MISSING"}
    if any(r.get("contract_id") != contract for r in rows):
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "MIXED_QUOTE_CONTRACTS"}
    times = [r["source_timestamp_ns"] for r in rows]
    if any(type(t) is not int or t <= 0 for t in times) or any(b <= a for a, b in zip(times, times[1:])):
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "INVALID_SOURCE_TIMESTAMPS"}
    metrics = []
    for row in rows:
        bid, ask, bq, aq = (_num(row[k]) for k in ("bid", "ask", "bid_qty", "ask_qty"))
        if any(v is None for v in (bid, ask, bq, aq)) or not (0 < bid <= ask and bq >= 0 and aq >= 0):
            return {**base, "status": "INSUFFICIENT_DATA", "reason": "INVALID_BOOK_VALUES"}
        spread = ask - bid
        depth = bq + aq
        metrics.append((spread, (bq-aq)/depth if depth > 0 else None, depth))
    observed_imbalance = [x[1] for x in metrics if x[1] is not None]
    if not observed_imbalance:
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "ZERO_VISIBLE_DEPTH"}
    return {**base, "status": "OBSERVED", "underlying": identity[0],
            "session_date": identity[1], "contract_id": contract, "observations": len(rows),
            "start_timestamp_ns": times[0], "end_timestamp_ns": times[-1],
            "spread_first": metrics[0][0], "spread_last": metrics[-1][0],
            "spread_change": metrics[-1][0]-metrics[0][0],
            "visible_imbalance_first": metrics[0][1],
            "visible_imbalance_last": metrics[-1][1],
            "visible_imbalance_mean": sum(observed_imbalance)/len(observed_imbalance),
            "zero_depth_observations": sum(x[2] == 0 for x in metrics),
            "interpretation": "VISIBLE_QUOTES_ONLY_NOT_TRADE_AGGRESSION"}

