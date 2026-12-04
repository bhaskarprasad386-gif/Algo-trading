"""Independent Black-Scholes analytics for read-only option research.

This module is deliberately separate from scanner IV logic and live-feed
callbacks. Callers must provide an explicit risk-free rate and market price.
No quote freshness policy, broker access, persistence, or order logic lives here.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time
from math import erf, exp, isfinite, log, pi, sqrt
from typing import Iterable
from zoneinfo import ZoneInfo


IST = ZoneInfo("Asia/Kolkata")
_EXPIRY_CLOSE = time(15, 30)


@dataclass(frozen=True)
class OptionPricingInput:
    spot: float
    strike: float
    option_type: str
    expiry: date
    valuation_time: datetime
    option_price: float
    risk_free_rate: float
    dividend_yield: float = 0.0
    min_volatility: float = 1e-6
    max_volatility: float = 5.0
    solver_iterations: int = 120

    def __post_init__(self) -> None:
        for name in (
            "spot", "strike", "option_price", "risk_free_rate",
            "dividend_yield", "min_volatility", "max_volatility",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(float(value)):
                raise ValueError(f"{name} must be finite")
        if self.spot <= 0 or self.strike <= 0 or self.option_price < 0:
            raise ValueError("spot/strike must be positive and option_price cannot be negative")
        if str(self.option_type).upper() not in {"CE", "PE", "CALL", "PUT"}:
            raise ValueError("option_type must be CE/PE or CALL/PUT")
        if isinstance(self.expiry, datetime) or not isinstance(self.expiry, date):
            raise TypeError("expiry must be a date, not a datetime")
        if not isinstance(self.valuation_time, datetime) or self.valuation_time.tzinfo is None:
            raise ValueError("valuation_time must be timezone-aware")
        if self.min_volatility <= 0 or self.max_volatility <= self.min_volatility:
            raise ValueError("volatility bounds must satisfy 0 < min < max")
        if isinstance(self.solver_iterations, bool) or not isinstance(self.solver_iterations, int) or self.solver_iterations < 1:
            raise ValueError("solver_iterations must be a positive integer")


@dataclass(frozen=True)
class OptionAnalytics:
    option_type: str
    spot: float
    strike: float
    expiry: str
    time_to_expiry_years: float
    market_price: float
    model_price: float
    implied_volatility: float
    delta: float
    gamma: float
    theta_annual: float
    theta_per_day: float
    vega_per_vol_point: float
    rho_per_rate_point: float


@dataclass(frozen=True)
class SurfacePoint:
    expiry: str
    strike: float
    option_type: str
    implied_volatility: float
    market_price: float
    valuation_time: str


@dataclass(frozen=True)
class VolatilitySurface:
    points: tuple[SurfacePoint, ...]
    expiries: tuple[str, ...]
    strikes: tuple[float, ...]
    convention: str = "Black-Scholes; raw solved IV; no interpolation or extrapolation"


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + erf(value / sqrt(2.0)))


def _normal_pdf(value: float) -> float:
    return exp(-0.5 * value * value) / sqrt(2.0 * pi)


def _time_to_expiry_years(expiry: date, valuation_time: datetime) -> float:
    local_valuation = valuation_time.astimezone(IST)
    expiry_close = datetime.combine(expiry, _EXPIRY_CLOSE, tzinfo=IST)
    seconds = (expiry_close - local_valuation).total_seconds()
    return max(0.0, seconds) / (365.0 * 24.0 * 60.0 * 60.0)


def _price(spot: float, strike: float, years: float, rate: float,
           dividend: float, volatility: float, option_type: str) -> float:
    if years <= 0:
        return max(spot - strike, 0.0) if option_type == "CE" else max(strike - spot, 0.0)
    root_t = sqrt(years)
    d1 = (log(spot / strike) + (rate - dividend + 0.5 * volatility * volatility) * years) / (volatility * root_t)
    d2 = d1 - volatility * root_t
    discounted_spot = spot * exp(-dividend * years)
    discounted_strike = strike * exp(-rate * years)
    if option_type == "CE":
        return discounted_spot * _normal_cdf(d1) - discounted_strike * _normal_cdf(d2)
    return discounted_strike * _normal_cdf(-d2) - discounted_spot * _normal_cdf(-d1)


def calculate_option_analytics(inputs: OptionPricingInput) -> OptionAnalytics:
    """Solve IV by bounded bisection, then return BS price and standard Greeks.

    Rates/yields are annual decimal rates (e.g. 0.065 means 6.5%).
    Vega and rho are quoted per one percentage-point move; theta is also
    provided per calendar day. Greeks are model sensitivities, not broker Greeks.
    """
    side = "CE" if str(inputs.option_type).upper() in {"CE", "CALL"} else "PE"
    years = _time_to_expiry_years(inputs.expiry, inputs.valuation_time)
    if years <= 0:
        raise ValueError("option has expired at the configured 15:30 IST expiry close")

    discounted_spot = inputs.spot * exp(-inputs.dividend_yield * years)
    discounted_strike = inputs.strike * exp(-inputs.risk_free_rate * years)
    lower = max(discounted_spot - discounted_strike, 0.0) if side == "CE" else max(discounted_strike - discounted_spot, 0.0)
    upper = discounted_spot if side == "CE" else discounted_strike
    tolerance = max(1e-8, upper * 1e-10)
    if inputs.option_price < lower - tolerance or inputs.option_price >= upper + tolerance:
        raise ValueError("option price violates Black-Scholes no-arbitrage bounds")
    if inputs.option_price <= lower + tolerance:
        raise ValueError("implied volatility is not identifiable at intrinsic value")

    low_vol, high_vol = inputs.min_volatility, inputs.max_volatility
    low_price = _price(inputs.spot, inputs.strike, years, inputs.risk_free_rate, inputs.dividend_yield, low_vol, side)
    high_price = _price(inputs.spot, inputs.strike, years, inputs.risk_free_rate, inputs.dividend_yield, high_vol, side)
    if inputs.option_price < low_price - tolerance or inputs.option_price > high_price + tolerance:
        raise ValueError("market price is outside configured implied-volatility solver bounds")
    for _ in range(inputs.solver_iterations):
        mid_vol = (low_vol + high_vol) / 2.0
        mid_price = _price(inputs.spot, inputs.strike, years, inputs.risk_free_rate, inputs.dividend_yield, mid_vol, side)
        if abs(mid_price - inputs.option_price) <= tolerance:
            low_vol = high_vol = mid_vol
            break
        if mid_price < inputs.option_price:
            low_vol = mid_vol
        else:
            high_vol = mid_vol
    volatility = (low_vol + high_vol) / 2.0
    model_price = _price(inputs.spot, inputs.strike, years, inputs.risk_free_rate, inputs.dividend_yield, volatility, side)

    root_t = sqrt(years)
    d1 = (log(inputs.spot / inputs.strike) + (inputs.risk_free_rate - inputs.dividend_yield + 0.5 * volatility**2) * years) / (volatility * root_t)
    d2 = d1 - volatility * root_t
    pdf = _normal_pdf(d1)
    discount_q = exp(-inputs.dividend_yield * years)
    discount_r = exp(-inputs.risk_free_rate * years)
    gamma = discount_q * pdf / (inputs.spot * volatility * root_t)
    vega = inputs.spot * discount_q * pdf * root_t * 0.01
    if side == "CE":
        delta = discount_q * _normal_cdf(d1)
        theta = (
            -inputs.spot * discount_q * pdf * volatility / (2.0 * root_t)
            - inputs.risk_free_rate * inputs.strike * discount_r * _normal_cdf(d2)
            + inputs.dividend_yield * inputs.spot * discount_q * _normal_cdf(d1)
        )
        rho = inputs.strike * years * discount_r * _normal_cdf(d2) * 0.01
    else:
        delta = discount_q * (_normal_cdf(d1) - 1.0)
        theta = (
            -inputs.spot * discount_q * pdf * volatility / (2.0 * root_t)
            + inputs.risk_free_rate * inputs.strike * discount_r * _normal_cdf(-d2)
            - inputs.dividend_yield * inputs.spot * discount_q * _normal_cdf(-d1)
        )
        rho = -inputs.strike * years * discount_r * _normal_cdf(-d2) * 0.01

    return OptionAnalytics(
        option_type=side,
        spot=float(inputs.spot),
        strike=float(inputs.strike),
        expiry=inputs.expiry.isoformat(),
        time_to_expiry_years=years,
        market_price=float(inputs.option_price),
        model_price=model_price,
        implied_volatility=volatility,
        delta=delta,
        gamma=gamma,
        theta_annual=theta,
        theta_per_day=theta / 365.0,
        vega_per_vol_point=vega,
        rho_per_rate_point=rho,
    )


def build_volatility_surface(results: Iterable[OptionAnalytics], *, valuation_time: datetime) -> VolatilitySurface:
    """Build a deterministic raw IV grid; duplicate expiry/strike/side is rejected."""
    if not isinstance(valuation_time, datetime) or valuation_time.tzinfo is None:
        raise ValueError("valuation_time must be timezone-aware")
    points = []
    seen = set()
    for result in results:
        key = (result.expiry, result.strike, result.option_type)
        if key in seen:
            raise ValueError(f"duplicate volatility surface coordinate: {key}")
        seen.add(key)
        points.append(SurfacePoint(
            expiry=result.expiry,
            strike=result.strike,
            option_type=result.option_type,
            implied_volatility=result.implied_volatility,
            market_price=result.market_price,
            valuation_time=valuation_time.isoformat(),
        ))
    ordered = tuple(sorted(points, key=lambda p: (p.expiry, p.strike, p.option_type)))
    return VolatilitySurface(
        points=ordered,
        expiries=tuple(sorted({p.expiry for p in ordered})),
        strikes=tuple(sorted({p.strike for p in ordered})),
    )
