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
    seen_contract_ids: set[str] = set()
    succeeded = 0
    failed = 0
    for index, row in enumerate(contracts):
        # Keep validated source identity on both successful and invalid rows.
        # This lets downstream accounting reconcile failed calculations to the
        # exact market-data snapshot without trusting malformed identity fields.
        contract_id: str | None = None
        source_timestamp_ns: int | None = None
        try:
            if not isinstance(row, dict):
                raise ValueError("contract must be an object")
            raw_contract_id = row.get("contract_id")
            if raw_contract_id is not None:
                if not isinstance(raw_contract_id, str) or not raw_contract_id.strip():
                    raise ValueError("contract_id must be a non-empty string")
                contract_id = raw_contract_id.strip()
            raw_source_timestamp_ns = row.get("source_timestamp_ns")
            if raw_source_timestamp_ns is not None and (
                isinstance(raw_source_timestamp_ns, bool)
                or not isinstance(raw_source_timestamp_ns, int)
                or raw_source_timestamp_ns <= 0
            ):
                raise ValueError("source_timestamp_ns must be a positive integer")
            source_timestamp_ns = raw_source_timestamp_ns
            if contract_id is not None:
                if contract_id in seen_contract_ids:
                    raise ValueError("duplicate contract_id in analytics batch")
                seen_contract_ids.add(contract_id)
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
            result = {
                "index": index,
                "status": "ok",
                "option_type": option_type.strip().upper(),
                "implied_volatility": solved.volatility,
                "model_price": solved.model_price,
                "absolute_price_error": solved.absolute_price_error,
                "iterations": solved.iterations,
            }
            if contract_id is not None:
                result["contract_id"] = contract_id
            if source_timestamp_ns is not None:
                result["source_timestamp_ns"] = source_timestamp_ns
            results.append(result)
            succeeded += 1
        except (ArithmeticError, TypeError, ValueError, OverflowError) as exc:
            invalid_result = {"index": index, "status": "invalid", "error": str(exc)[:160]}
            if contract_id is not None:
                invalid_result["contract_id"] = contract_id
            if source_timestamp_ns is not None:
                invalid_result["source_timestamp_ns"] = source_timestamp_ns
            results.append(invalid_result)
            failed += 1
    result = {
        "schema": "analytics-model-iv-result-v1",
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

    if "forward_research" in payload:
        # Optional advisory work must not poison the existing spot-model batch.
        from app.analytics.forward_iv_research import solve_forward_research, SCHEMA, AUTHORIZATION
        try:
            result["forward_research"] = solve_forward_research(payload)
        except (ArithmeticError, TypeError, ValueError, KeyError):
            result["forward_research"] = {"schema": SCHEMA, "authorization": AUTHORIZATION,
                                          "status": "RESEARCH_INPUT_INVALID"}
    return result
