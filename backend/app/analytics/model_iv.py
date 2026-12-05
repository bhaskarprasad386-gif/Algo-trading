"""Standalone Black-Scholes implied-volatility analytics.

This module is deliberately separate from the live IV Skew Flip scanner.
It consumes caller-supplied snapshots only: it performs no broker I/O,
database access, persistence, scanner mutation, or order routing.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import erfc, exp, isfinite, log, sqrt
from typing import Literal

OptionType = Literal["CE", "PE"]


def _finite_positive(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite positive number")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"{name} must be a finite positive number") from exc
    if not isfinite(result) or result <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return result


def _cdf(value: float) -> float:
    return 0.5 * erfc(-value / sqrt(2.0))


def black_scholes_price(
    option_type: OptionType,
    spot: float,
    strike: float,
    years: float,
    volatility: float,
    rate: float,
    dividend_yield: float,
) -> float:
    """European option price with continuously compounded rates."""
    kind = str(option_type).strip().upper()
    if kind not in {"CE", "PE"}:
        raise ValueError("option_type must be CE or PE")
    spot = _finite_positive("spot", spot)
    strike = _finite_positive("strike", strike)
    years = _finite_positive("years", years)
    volatility = _finite_positive("volatility", volatility)
    converted_rates = []
    for name, value in (("rate", rate), ("dividend_yield", dividend_yield)):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be finite")
        try:
            converted = float(value)
        except (OverflowError, ValueError) as exc:
            raise ValueError(f"{name} must be finite") from exc
        if not isfinite(converted):
            raise ValueError(f"{name} must be finite")
        converted_rates.append(converted)
    rate, dividend_yield = converted_rates
    root_t = sqrt(years)
    sigma_root_t = volatility * root_t
    variance_time = volatility * volatility * years
    carry_time = (rate - dividend_yield) * years
    if (
        not isfinite(root_t)
        or not isfinite(sigma_root_t)
        or sigma_root_t <= 0
        or not isfinite(variance_time)
        or not isfinite(carry_time)
    ):
        raise ValueError("Black-Scholes inputs exceed the finite numerical domain")
    try:
        discounted_spot = spot * exp(-dividend_yield * years)
        discounted_strike = strike * exp(-rate * years)
    except OverflowError as exc:
        raise ValueError("discounted spot or strike exceeds the finite numerical domain") from exc
    if not isfinite(discounted_spot) or not isfinite(discounted_strike):
        raise ValueError("discounted spot or strike exceeds the finite numerical domain")

    # Subtract logarithms instead of taking log(spot / strike): the ratio can
    # overflow even when both positive inputs are individually finite.
    log_moneyness = log(spot) - log(strike)
    d1 = (log_moneyness + carry_time + 0.5 * variance_time) / sigma_root_t
    d2 = d1 - sigma_root_t
    if not isfinite(d1) or not isfinite(d2):
        raise ValueError("Black-Scholes d1/d2 exceeds the finite numerical domain")
    if kind == "CE":
        price = discounted_spot * _cdf(d1) - discounted_strike * _cdf(d2)
    else:
        price = discounted_strike * _cdf(-d2) - discounted_spot * _cdf(-d1)
    if not isfinite(price):
        raise ValueError("Black-Scholes price is not finite")
    # Round-off in a far-tail subtraction may produce a tiny negative value;
    # an option price cannot be negative.
    return max(0.0, price)


@dataclass(frozen=True)
class ImpliedVolatilityResult:
    volatility: float
    model_price: float
    absolute_price_error: float
    iterations: int
    lower_bound: float
    upper_bound: float


def implied_volatility(
    option_type: OptionType,
    spot: float,
    strike: float,
    years: float,
    premium: float,
    rate: float,
    dividend_yield: float,
    *,
    tolerance: float = 1e-8,
    max_iterations: int = 160,
    max_volatility: float = 5.0,
) -> ImpliedVolatilityResult:
    """Invert a European option premium using bounded bisection.

    Volatility is returned as an annualized decimal (0.20 == 20%).
    Invalid/no-arbitrage premiums and premiums outside the configured
    volatility bracket are rejected instead of returning fabricated values.
    """
    kind = str(option_type).strip().upper()
    if kind not in {"CE", "PE"}:
        raise ValueError("option_type must be CE or PE")
    spot = _finite_positive("spot", spot)
    strike = _finite_positive("strike", strike)
    years = _finite_positive("years", years)
    premium = _finite_positive("premium", premium)
    max_volatility = _finite_positive("max_volatility", max_volatility)
    if isinstance(tolerance, bool) or not isinstance(tolerance, (int, float)):
        raise ValueError("tolerance must be finite and positive")
    try:
        tolerance = float(tolerance)
    except (OverflowError, ValueError) as exc:
        raise ValueError("tolerance must be finite and positive") from exc
    if not isfinite(tolerance) or tolerance <= 0:
        raise ValueError("tolerance must be finite and positive")
    if isinstance(max_iterations, bool) or not isinstance(max_iterations, int) or max_iterations < 1:
        raise ValueError("max_iterations must be a positive integer")
    converted_rates = []
    for name, value in (("rate", rate), ("dividend_yield", dividend_yield)):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be finite")
        try:
            converted = float(value)
        except (OverflowError, ValueError) as exc:
            raise ValueError(f"{name} must be finite") from exc
        if not isfinite(converted):
            raise ValueError(f"{name} must be finite")
        converted_rates.append(converted)
    rate, dividend_yield = converted_rates
    try:
        discounted_spot = spot * exp(-dividend_yield * years)
        discounted_strike = strike * exp(-rate * years)
    except OverflowError as exc:
        raise ValueError("discounted spot or strike exceeds the finite numerical domain") from exc
    if not isfinite(discounted_spot) or not isfinite(discounted_strike):
        raise ValueError("discounted spot or strike exceeds the finite numerical domain")
    if kind == "CE":
        lower_bound = max(0.0, discounted_spot - discounted_strike)
        upper_bound = discounted_spot
    else:
        lower_bound = max(0.0, discounted_strike - discounted_spot)
        upper_bound = discounted_strike
    price_epsilon = max(float(tolerance), 1e-10)
    # The upper bound is a strict supremum for a finite-volatility European
    # option. Do not admit a premium at/above it merely because it falls inside
    # the solver's numerical price tolerance.
    if premium < lower_bound - price_epsilon or premium >= upper_bound:
        raise ValueError("premium violates European no-arbitrage bounds")
    if premium <= lower_bound + price_epsilon:
        raise ValueError("premium is at intrinsic value; finite implied volatility is undefined")

    low, high = 1e-8, max_volatility
    low_price = black_scholes_price(kind, spot, strike, years, low, rate, dividend_yield)
    high_price = black_scholes_price(kind, spot, strike, years, high, rate, dividend_yield)
    if premium < low_price - price_epsilon or premium > high_price + price_epsilon:
        raise ValueError("premium is outside the configured volatility search bracket")

    iterations = 0
    model_price = low_price
    while iterations < max_iterations:
        iterations += 1
        mid = (low + high) / 2.0
        model_price = black_scholes_price(kind, spot, strike, years, mid, rate, dividend_yield)
        error = model_price - premium
        if abs(error) <= tolerance:
            return ImpliedVolatilityResult(mid, model_price, abs(error), iterations, lower_bound, upper_bound)
        if error < 0:
            low = mid
        else:
            high = mid
    volatility = (low + high) / 2.0
    model_price = black_scholes_price(kind, spot, strike, years, volatility, rate, dividend_yield)
    if abs(model_price - premium) > max(float(tolerance) * 10.0, 1e-7):
        raise ArithmeticError("implied-volatility solver did not converge within tolerance")
    return ImpliedVolatilityResult(
        volatility, model_price, abs(model_price - premium), iterations, lower_bound, upper_bound
    )
