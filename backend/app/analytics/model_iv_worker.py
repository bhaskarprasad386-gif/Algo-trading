"""Spawned-worker entry point for isolated Model IV calculations."""
from __future__ import annotations

import math
from typing import Any

from app.analytics.model_iv import implied_volatility


def _number(row: dict[str, Any], field: str, *, positive: bool = True) -> float:
    value = row.get(field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be numeric")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"{field} must be finite and numeric") from exc
    if not math.isfinite(result):
        raise ValueError(f"{field} must be numeric and finite")
    if positive and result <= 0:
        raise ValueError(f"{field} must be finite and positive")
    return result


def run_model_iv(payload: dict[str, Any]) -> dict[str, Any]:
    """Calculate IV for a bounded immutable batch of caller-supplied option marks.

    Required top-level fields: contracts, risk_free_rate. Each contract requires
    option_type, spot, strike, years_to_expiry, and premium. No live data is read.
    The caller owns the expiry timestamp/timezone and day-count convention;
    years_to_expiry is accepted as an already-computed year fraction.
    """
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    contracts = payload.get("contracts")
    if not isinstance(contracts, list) or not 1 <= len(contracts) <= 256:
        raise ValueError("contracts must contain between 1 and 256 rows")
    rate = _number(payload, "risk_free_rate", positive=False)
    dividend_yield = _number(payload, "dividend_yield", positive=False)
    results = []
    succeeded = 0
    failed = 0
    for index, row in enumerate(contracts):
        try:
            if not isinstance(row, dict):
                raise ValueError("contract must be an object")
            option_type = row.get("option_type")
            if not isinstance(option_type, str) or option_type.strip().upper() not in {"CE", "PE"}:
                raise ValueError("option_type must be CE or PE")
            solved = implied_volatility(
                option_type.strip().upper(),
                _number(row, "spot"),
                _number(row, "strike"),
                _number(row, "years_to_expiry"),
                _number(row, "premium"),
                rate,
                dividend_yield,
            )
            results.append({
                "index": index,
                "status": "ok",
                "option_type": option_type.strip().upper(),
                "implied_volatility": solved.volatility,
                "model_price": solved.model_price,
                "absolute_price_error": solved.absolute_price_error,
                "iterations": solved.iterations,
            })
            succeeded += 1
        except (ArithmeticError, TypeError, ValueError, OverflowError) as exc:
            results.append({"index": index, "status": "invalid", "error": str(exc)[:160]})
            failed += 1
    return {
        "engine": "black-scholes-european-bisection-v1",
        "volatility_unit": "annualized_decimal",
        "rate_convention": "continuously_compounded",
        "dividend_yield_convention": "continuous_yield",
        "time_to_expiry_contract": {
            "input": "caller_supplied_year_fraction",
            "expiry_timestamp_timezone": "caller_owned_not_inferred",
            "day_count_convention": "caller_owned_not_inferred",
        },
        "accepted": len(contracts),
        "succeeded": succeeded,
        "failed": failed,
        "results": results,
    }
