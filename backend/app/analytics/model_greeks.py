"""European Black-Scholes Greeks and deterministic volatility-surface assembly.

This analytics-only module accepts caller-owned snapshots and year fractions.
It has no broker, persistence, scanner, or order-routing dependencies.
"""
from __future__ import annotations

from dataclasses import dataclass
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
    discount_q = exp(-dividend_yield * years)
    discount_r = exp(-rate * years)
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


def build_volatility_surface(observations: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Validate and order caller-supplied IV marks by expiry and strike.

    This is a point surface, not an interpolation or arbitrage-repair engine.
    Duplicate expiry/strike/option keys are rejected to avoid silent overwrite.
    """
    points = []
    seen = set()
    for index, row in enumerate(observations):
        if not isinstance(row, dict):
            raise ValueError(f"observation {index} must be an object")
        expiry = row.get("expiry")
        option_type = str(row.get("option_type", "")).strip().upper()
        if not isinstance(expiry, str) or not expiry.strip():
            raise ValueError(f"observation {index} requires expiry")
        if option_type not in {"CE", "PE"}:
            raise ValueError(f"observation {index} option_type must be CE or PE")
        strike = _finite_positive("strike", row.get("strike"))
        iv = _finite_positive("implied_volatility", row.get("implied_volatility"))
        key = (expiry, strike, option_type)
        if key in seen:
            raise ValueError("duplicate expiry/strike/option_type surface point")
        seen.add(key)
        points.append({
            "expiry": expiry,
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
