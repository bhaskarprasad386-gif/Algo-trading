"""European Black-Scholes Greeks and deterministic volatility-surface assembly.

This analytics-only module accepts caller-owned snapshots and year fractions.
It has no broker, persistence, scanner, or order-routing dependencies.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from math import exp, isfinite, log, pi, sqrt
from typing import Any, Iterable

from app.analytics.model_iv import OptionType, _cdf, _finite_positive


def _finite_rate(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be finite")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"{name} must be finite") from exc
    if not isfinite(result):
        raise ValueError(f"{name} must be finite")
    return result


@dataclass(frozen=True)
class BlackScholesGreeks:
    delta: float
    gamma: float
    vega_per_volatility_unit: float
    theta_per_year: float
    rho_per_rate_unit: float
    vanna_per_volatility_unit: float
    vomma_per_volatility_unit: float


def black_scholes_greeks(
    option_type: OptionType,
    spot: float,
    strike: float,
    years: float,
    volatility: float,
    rate: float,
    dividend_yield: float,
) -> BlackScholesGreeks:
    """Return European Greeks; vega/rho are per 1.00 decimal change."""
    kind = str(option_type).strip().upper()
    if kind not in {"CE", "PE"}:
        raise ValueError("option_type must be CE or PE")
    spot = _finite_positive("spot", spot)
    strike = _finite_positive("strike", strike)
    years = _finite_positive("years", years)
    volatility = _finite_positive("volatility", volatility)
    rate = _finite_rate("rate", rate)
    dividend_yield = _finite_rate("dividend_yield", dividend_yield)
    root_t = sqrt(years)
    sigma_root_t = volatility * root_t
    variance_time = volatility * volatility * years
    carry_time = (rate - dividend_yield) * years
    if not all(isfinite(x) for x in (root_t, sigma_root_t, variance_time, carry_time)) or sigma_root_t <= 0:
        raise ValueError("Greek inputs exceed the finite numerical domain")
    d1 = (log(spot) - log(strike) + carry_time + 0.5 * variance_time) / sigma_root_t
    d2 = d1 - sigma_root_t
    if not isfinite(d1) or not isfinite(d2):
        raise ValueError("d1/d2 exceeds the finite numerical domain")
    dividend_time = dividend_yield * years
    rate_time = rate * years
    if not isfinite(dividend_time) or not isfinite(rate_time):
        raise ValueError("discount-factor inputs exceed the finite numerical domain")
    try:
        discount_q = exp(-dividend_time)
        discount_r = exp(-rate_time)
    except OverflowError as exc:
        raise ValueError("discount factors exceed the finite numerical domain") from exc
    if not isfinite(discount_q) or not isfinite(discount_r):
        raise ValueError("discount factors exceed the finite numerical domain")
    density = exp(-0.5 * d1 * d1) / sqrt(2.0 * pi)
    gamma = discount_q * density / (spot * sigma_root_t)
    vega = spot * discount_q * density * root_t
    common_theta = -(spot * discount_q * density * volatility) / (2.0 * root_t)
    if kind == "CE":
        delta = discount_q * _cdf(d1)
        theta = common_theta - rate * strike * discount_r * _cdf(d2) + dividend_yield * spot * discount_q * _cdf(d1)
        rho = strike * years * discount_r * _cdf(d2)
    else:
        delta = discount_q * (_cdf(d1) - 1.0)
        theta = common_theta + rate * strike * discount_r * _cdf(-d2) - dividend_yield * spot * discount_q * _cdf(-d1)
        rho = -strike * years * discount_r * _cdf(-d2)
    # Cross/second-order volatility sensitivities. Vanna is d(Delta)/d(sigma);
    # Vomma is d(Vega)/d(sigma), with volatility expressed as a decimal.
    vanna = -discount_q * density * d2 / volatility
    vomma = vega * d1 * d2 / volatility
    values = (delta, gamma, vega, theta, rho, vanna, vomma)
    if not all(isfinite(value) for value in values):
        raise ValueError("calculated Greeks exceed the finite numerical domain")
    return BlackScholesGreeks(*values)


def build_volatility_surface(
    observations: Iterable[dict[str, Any]],
    *,
    max_points: int = 4096,
) -> dict[str, Any]:
    """Validate and order caller-supplied IV marks by expiry and strike.

    This is a point surface, not an interpolation or arbitrage-repair engine.
    Duplicate expiry/strike/option keys are rejected to avoid silent overwrite.
    The explicit point cap bounds memory for generators and untrusted batches.
    """
    if isinstance(max_points, bool) or not isinstance(max_points, int) or not 1 <= max_points <= 4096:
        raise ValueError("max_points must be an integer between 1 and 4096")
    points = []
    seen = set()
    for index, row in enumerate(observations):
        if not isinstance(row, dict):
            raise ValueError(f"observation {index} must be an object")
        expiry = row.get("expiry")
        raw_option_type = row.get("option_type")
        if not isinstance(raw_option_type, str):
            raise ValueError(f"observation {index} option_type must be CE or PE")
        option_type = raw_option_type.strip().upper()
        if not isinstance(expiry, str) or not expiry.strip():
            raise ValueError(f"observation {index} requires expiry")
        try:
            parsed_expiry = date.fromisoformat(expiry.strip())
        except ValueError as exc:
            raise ValueError(f"observation {index} expiry must be an ISO calendar date") from exc
        if parsed_expiry.isoformat() != expiry.strip():
            raise ValueError(f"observation {index} expiry must use YYYY-MM-DD format")
        if option_type not in {"CE", "PE"}:
            raise ValueError(f"observation {index} option_type must be CE or PE")
        strike = _finite_positive("strike", row.get("strike"))
        iv = _finite_positive("implied_volatility", row.get("implied_volatility"))
        key = (parsed_expiry.isoformat(), strike, option_type)
        if key in seen:
            raise ValueError("duplicate expiry/strike/option_type surface point")
        seen.add(key)
        if len(points) >= max_points:
            raise ValueError(f"volatility surface exceeds max_points={max_points}")
        points.append({
            "expiry": parsed_expiry.isoformat(),
            "strike": strike,
            "option_type": option_type,
            "implied_volatility": iv,
        })
    points.sort(key=lambda point: (point["expiry"], point["strike"], point["option_type"]))
    expiries = sorted({point["expiry"] for point in points})
    return {
        "schema": "point-volatility-surface-v1",
        "interpolation": "none",
        "arbitrage_repair": "none",
        "point_count": len(points),
        "expiry_count": len(expiries),
        "expiries": expiries,
        "points": points,
    }



def run_model_greeks(payload: dict[str, Any]) -> dict[str, Any]:
    """Calculate a bounded batch of European Greeks from caller-owned snapshots.

    The worker contract is deliberately explicit: rates are continuously
    compounded, volatility is an annualized decimal, and time is a caller-
    computed year fraction. Per-row failures are isolated without dropping
    valid sibling contracts. No broker, clock, database, or scanner is read.
    """
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    contracts = payload.get("contracts")
    if not isinstance(contracts, list) or not 1 <= len(contracts) <= 256:
        raise ValueError("contracts must contain between 1 and 256 rows")
    rate = _finite_rate("risk_free_rate", payload.get("risk_free_rate"))
    dividend_yield = _finite_rate("dividend_yield", payload.get("dividend_yield"))
    results: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    succeeded = 0
    failed = 0
    for index, row in enumerate(contracts):
        # Preserve validated provenance even when a contract's numerical
        # inputs fail. Consumers can reconcile every row without guessing
        # which source snapshot produced an invalid result.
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
            if raw_source_timestamp_ns is not None:
                if (
                    isinstance(raw_source_timestamp_ns, bool)
                    or not isinstance(raw_source_timestamp_ns, int)
                    or raw_source_timestamp_ns <= 0
                ):
                    raise ValueError("source_timestamp_ns must be a positive integer")
                source_timestamp_ns = raw_source_timestamp_ns
            if contract_id is not None:
                if contract_id in seen_ids:
                    raise ValueError("duplicate contract_id in analytics batch")
                seen_ids.add(contract_id)
            option_type = row.get("option_type")
            if not isinstance(option_type, str) or option_type.strip().upper() not in {"CE", "PE"}:
                raise ValueError("option_type must be CE or PE")
            greeks = black_scholes_greeks(
                option_type.strip().upper(),
                _finite_positive("spot", row.get("spot")),
                _finite_positive("strike", row.get("strike")),
                _finite_positive("years_to_expiry", row.get("years_to_expiry")),
                _finite_positive("volatility", row.get("volatility")),
                rate,
                dividend_yield,
            )
            result = {
                "index": index,
                "status": "ok",
                "option_type": option_type.strip().upper(),
                "delta": greeks.delta,
                "gamma": greeks.gamma,
                "vega_per_volatility_unit": greeks.vega_per_volatility_unit,
                "theta_per_year": greeks.theta_per_year,
                "rho_per_rate_unit": greeks.rho_per_rate_unit,
                "vanna_per_volatility_unit": greeks.vanna_per_volatility_unit,
                "vomma_per_volatility_unit": greeks.vomma_per_volatility_unit,
            }
            if contract_id is not None:
                result["contract_id"] = contract_id
            if source_timestamp_ns is not None:
                result["source_timestamp_ns"] = source_timestamp_ns
            results.append(result)
            succeeded += 1
        except (ArithmeticError, TypeError, ValueError, OverflowError) as exc:
            invalid = {"index": index, "status": "invalid", "error": str(exc)[:160]}
            if contract_id is not None:
                invalid["contract_id"] = contract_id
            if source_timestamp_ns is not None:
                invalid["source_timestamp_ns"] = source_timestamp_ns
            results.append(invalid)
            failed += 1
    return {
        "schema": "analytics-greeks-result-v1",
        "engine": "black-scholes-european-greeks-v1",
        "rate_convention": "continuously_compounded",
        "volatility_unit": "annualized_decimal",
        "time_to_expiry_contract": "caller_supplied_year_fraction",
        "greek_units": {
            "vega": "price_per_1.00_volatility_change",
            "theta": "price_per_year_decay",
            "rho": "price_per_1.00_rate_change",
            "vanna": "delta_per_1.00_volatility_change",
            "vomma": "vega_per_1.00_volatility_change",
        },
        "accepted": len(contracts),
        "succeeded": succeeded,
        "failed": failed,
        "results": results,
    }
