"""Pure, isolated analytics for the IV Skew / IV Flip / Gamma Blast scanner.

This module intentionally has no broker, order-routing, Box Spread, or Synthetic
Runner dependencies. Local IV derivation is disabled. IV Skew/Flip signals fail closed unless a
separate broker-native IV source is explicitly wired into the engine.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from math import erf, exp, isfinite, log, sqrt
from typing import Iterable, Mapping

from .iv_provenance import valid_native_iv


@dataclass(frozen=True)
class OptionQuote:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    timestamp_ns: int
    ltp: float | None
    bid: float | None = None
    ask: float | None = None
    oi: int | None = None
    volume: int | None = None
    token: str | None = None
    bid_qty: float | None = None
    ask_qty: float | None = None
    oi_timestamp_ns: int | None = None
    broker_iv: float | None = None
    iv_source: str | None = None
    iv_timestamp_ns: int | None = None
    broker_iv_change_points: float | None = None
    broker_iv_interval_seconds: float | None = None
    native_iv_capture_digest: str | None = None
    # Advisory proof only; never changes mark or native IV eligibility.
    depth_same_level_verified: bool = False
    day_volume_counter_verified: bool = False

    @property
    def mark(self) -> float | None:
        if self.bid is not None and self.ask is not None:
            # When both sides are supplied, the book must itself be valid.
            # Crossed, zero, non-finite or very wide books are rejected rather
            # than hidden by falling back to an LTP from the same tick.
            if not isfinite(self.bid) or not isfinite(self.ask) or not (0 < self.bid <= self.ask):
                return None
            midpoint = (self.bid + self.ask) / 2.0
            spread_pct = (self.ask - self.bid) * 100.0 / midpoint
            return midpoint if spread_pct <= 8.0 else None
        if self.ltp is not None and isfinite(self.ltp) and self.ltp > 0:
            return self.ltp
        return None


@dataclass(frozen=True)
class Signal:
    strategy: str
    direction: str | None
    value: float | None
    threshold: float | None
    status: str
    reason: str


@dataclass(frozen=True)
class ScannerConfig:
    symbol: str
    expiry_type: str
    bullish_skew_threshold: float
    bearish_skew_threshold: float
    max_quote_age_seconds: float = 5.0
    max_broker_iv_age_seconds: float = 90.0
    risk_free_rate: float = 0.065
    dividend_yield: float = 0.0
    min_flip_gap_iv_points: float = 0.15
    gamma_min_oi_drop_pct: float = 5.0
    gamma_min_premium_rise_pct: float = 8.0


DEFAULT_CONFIGS = (
    ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
    ScannerConfig("BANKNIFTY", "MONTHLY", 1.2, -1.5),
)


def _norm_cdf(value: float) -> float:
    return 0.5 * (1.0 + erf(value / sqrt(2.0)))


def black_scholes_price(
    option_type: str, spot: float, strike: float, years: float,
    volatility: float, rate: float = 0.065, dividend_yield: float = 0.0,
) -> float:
    if min(spot, strike, years, volatility) <= 0:
        raise ValueError("spot, strike, years and volatility must be positive")
    root_t = sqrt(years)
    d1 = (log(spot / strike) + (rate - dividend_yield + 0.5 * volatility**2) * years) / (volatility * root_t)
    d2 = d1 - volatility * root_t
    discounted_spot = spot * exp(-dividend_yield * years)
    discounted_strike = strike * exp(-rate * years)
    kind = option_type.strip().upper()
    if kind == "CE":
        return discounted_spot * _norm_cdf(d1) - discounted_strike * _norm_cdf(d2)
    if kind == "PE":
        return discounted_strike * _norm_cdf(-d2) - discounted_spot * _norm_cdf(-d1)
    raise ValueError("option_type must be CE or PE")


def implied_volatility(
    option_type: str, spot: float, strike: float, years: float, premium: float,
    rate: float = 0.065, dividend_yield: float = 0.0,
) -> float | None:
    """Local IV inversion is deliberately disabled; use broker-native IV only."""
    return None

def _expiry_years(expiry: str, now: datetime) -> float | None:
    """Expiry is valued to 15:30 IST; caller must supply an aware IST datetime."""
    from datetime import time
    from zoneinfo import ZoneInfo
    if now.tzinfo is None:
        return None
    try:
        date_value = None
        for date_format in ("%Y-%m-%d", "%d%b%Y", "%d%b%y", "%d-%b-%Y", "%d-%b-%y"):
            try:
                date_value = datetime.strptime(str(expiry).strip().upper(), date_format).date()
                break
            except ValueError:
                continue
        if date_value is None:
            return None
        close = datetime.combine(date_value, time(15, 30), tzinfo=ZoneInfo("Asia/Kolkata"))
        seconds = (close - now.astimezone(ZoneInfo("Asia/Kolkata"))).total_seconds()
        return seconds / (365.0 * 24 * 60 * 60) if seconds > 0 else None
    except (TypeError, ValueError):
        return None


def _valid_observation(quote: OptionQuote, now_ns: int, _max_age_seconds: float) -> bool:
    # bool is an int subclass in Python; never treat True/False as provider time.
    return (
        isinstance(now_ns, int)
        and not isinstance(now_ns, bool)
        and isinstance(quote.timestamp_ns, int)
        and not isinstance(quote.timestamp_ns, bool)
        and quote.timestamp_ns > 0
        and now_ns >= quote.timestamp_ns
    )


def _iv(quote: OptionQuote, spot: float, years: float, config: ScannerConfig, now_ns: int | None = None) -> float | None:
    """Accept only validated Angel One broker-native IV; local inversion is disabled."""
    value = quote.broker_iv
    if now_ns is None or not valid_native_iv(
        value, quote.iv_source, quote.iv_timestamp_ns, now_ns, maximum=5.0,
    ):
        return None
    return float(value)


def _select_atm_strike(strikes: Iterable[float], spot: float) -> float:
    """Use the upper listed strike when spot is exactly midway between strikes."""
    return min(strikes, key=lambda strike: (abs(float(strike) - float(spot)), -float(strike)))


def evaluate_skew(
    quotes: Iterable[OptionQuote], spot: float, now: datetime, now_ns: int,
    config: ScannerConfig,
) -> Signal:
    """Average CE-IV minus PE-IV at ATM and two matched OTM strike steps."""
    # Resolve ATM from the complete selected-expiry universe before validating
    # observations. Missing ATM data must never shift the reference strike.
    chain = [q for q in quotes if q.underlying.upper() == config.symbol]
    if len({q.expiry for q in chain}) > 1:
        return Signal("IV_SKEW", None, None, None, "WAITING", "multiple expiries supplied; isolate the configured expiry first")
    if (
        not chain or isinstance(spot, bool)
        or not isinstance(spot, (int, float))
        or not isfinite(float(spot)) or spot <= 0
    ):
        return Signal("IV_SKEW", None, None, None, "WAITING", "fresh option chain or valid spot unavailable")
    strikes = sorted({q.strike for q in chain})
    if len(strikes) < 3:
        return Signal("IV_SKEW", None, None, None, "WAITING", "selected-expiry strike ladder unavailable")
    strike_steps = [right - left for left, right in zip(strikes, strikes[1:])]
    if any(step <= 0 for step in strike_steps) or any(abs(step - strike_steps[0]) > 1e-8 for step in strike_steps):
        return Signal("IV_SKEW", None, None, None, "WAITING", "non-uniform strike ladder; equidistant IV skew pairs unavailable")
    atm_index = strikes.index(_select_atm_strike(strikes, spot))
    valid_rows = [q for q in chain if _valid_observation(q, now_ns, config.max_quote_age_seconds)]
    by_key: dict[tuple[float, str], OptionQuote] = {}
    for quote in valid_rows:
        key = (quote.strike, quote.option_type.upper())
        if key in by_key:
            return Signal("IV_SKEW", None, None, None, "WAITING", "duplicate option contract in selected expiry")
        by_key[key] = quote
    atm = strikes[atm_index]
    if (atm, "CE") not in by_key or (atm, "PE") not in by_key:
        return Signal("IV_SKEW", None, None, None, "WAITING", "valid ATM CE and PE observations are required; Angel One broker-native IV must have valid provider timestamps; ATM cannot shift on missing ticks")
    years = _expiry_years(chain[0].expiry, now)
    if years is None:
        return Signal("IV_SKEW", None, None, None, "WAITING", "expiry is expired or invalid")
    # Two neighboring pairs cannot substitute for invalid/missing ATM IV.
    if (_iv(by_key[(atm, "CE")], spot, years, config, now_ns) is None
            or _iv(by_key[(atm, "PE")], spot, years, config, now_ns) is None):
        return Signal("IV_SKEW", None, None, None, "WAITING", "valid Angel One broker-native IV required for exact ATM CE and PE")
    spreads = []
    for offset in (0, 1, 2):
        call_i, put_i = atm_index + offset, atm_index - offset
        if call_i >= len(strikes) or put_i < 0:
            continue
        call = by_key.get((strikes[call_i], "CE"))
        put = by_key.get((strikes[put_i], "PE"))
        if call is None or put is None:
            continue
        call_iv, put_iv = _iv(call, spot, years, config, now_ns), _iv(put, spot, years, config, now_ns)
        if call_iv is not None and put_iv is not None:
            spreads.append((call_iv - put_iv) * 100.0)
    if len(spreads) < 2:
        return Signal("IV_SKEW", None, None, None, "WAITING", "Angel One broker-native IV is required for at least two matched CE/PE strike pairs")
    value = sum(spreads) / len(spreads)
    direction = "BULLISH" if value >= config.bullish_skew_threshold else "BEARISH" if value <= config.bearish_skew_threshold else None
    return Signal("IV_SKEW", direction, round(value, 4), config.bullish_skew_threshold if direction == "BULLISH" else config.bearish_skew_threshold if direction == "BEARISH" else None, "SIGNAL" if direction else "NEUTRAL", f"mean matched CE-IV minus PE-IV across {len(spreads)} strike pairs")

def evaluate_flip(
    quotes: Iterable[OptionQuote], spot: float, now: datetime, now_ns: int,
    config: ScannerConfig, previous_atm_diff: float | None,
) -> Signal:
    chain = [q for q in quotes if q.underlying.upper() == config.symbol]
    if len({q.expiry for q in chain}) > 1:
        return Signal("IV_FLIP", None, None, None, "WAITING", "multiple expiries supplied; isolate the configured expiry first")
    if not chain or isinstance(spot, bool) or not isinstance(spot, (int, float)) or not isfinite(float(spot)) or spot <= 0:
        return Signal("IV_FLIP", None, None, None, "WAITING", "ATM option observations or valid spot unavailable")
    # Select ATM from the complete resolved chain, then require both sides at
    # that exact strike. Do not silently shift ATM when its ticks are missing.
    atm = _select_atm_strike({q.strike for q in chain}, spot)
    valid_rows = [q for q in chain if _valid_observation(q, now_ns, config.max_quote_age_seconds)]
    pair_rows = [q for q in valid_rows if q.strike == atm]
    pair: dict[str, OptionQuote] = {}
    for quote in pair_rows:
        side = quote.option_type.upper()
        if side in pair:
            return Signal("IV_FLIP", None, None, None, "WAITING", "duplicate ATM option contract")
        pair[side] = quote
    if "CE" not in pair or "PE" not in pair:
        return Signal("IV_FLIP", None, None, None, "WAITING", "ATM option quotes unavailable: CE and PE pair missing")
    years = _expiry_years(pair["CE"].expiry, now)
    if years is None:
        return Signal("IV_FLIP", None, None, None, "WAITING", "invalid or expired option expiry")
    call_iv = _iv(pair["CE"], spot, years, config, now_ns)
    put_iv = _iv(pair["PE"], spot, years, config, now_ns)
    if call_iv is None or put_iv is None:
        return Signal("IV_FLIP", None, None, None, "WAITING", "Angel One broker-native IV is required for the ATM CE/PE pair")
    diff = (call_iv - put_iv) * 100.0
    gap = config.min_flip_gap_iv_points
    crossed_up = previous_atm_diff is not None and previous_atm_diff <= -gap and diff >= gap
    crossed_down = previous_atm_diff is not None and previous_atm_diff >= gap and diff <= -gap
    direction = "BULLISH" if crossed_up else "BEARISH" if crossed_down else None
    return Signal("IV_FLIP", direction, round(diff, 4), gap, "SIGNAL" if direction else "NEUTRAL", "confirmed ATM IV crossover" if direction else "no confirmed crossover; hysteresis suppresses tick-noise flips")


def evaluate_gamma_blast(
    current: OptionQuote, prior: OptionQuote, *, min_oi_drop_pct: float = 5.0,
    min_premium_rise_pct: float = 8.0,
) -> Signal:
    """Detect writer-unwinding proxy: OI contracts while premium expands.

    Current and reference observations must describe the same option contract;
    otherwise a cross-strike/expiry comparison could manufacture a false signal.
    """
    same_contract = (
        current.underlying.strip().upper() == prior.underlying.strip().upper()
        and current.expiry.strip().upper() == prior.expiry.strip().upper()
        and current.strike == prior.strike
        and current.option_type.strip().upper() == prior.option_type.strip().upper()
        and bool(current.token)
        and current.token == prior.token
    )
    timestamps_ordered = (
        isinstance(current.timestamp_ns, int)
        and not isinstance(current.timestamp_ns, bool)
        and isinstance(prior.timestamp_ns, int)
        and not isinstance(prior.timestamp_ns, bool)
        and current.timestamp_ns > prior.timestamp_ns > 0
    )
    if not same_contract or not timestamps_ordered:
        return Signal(
            "GAMMA_BLAST", None, None, None, "WAITING",
            "current and reference samples must be ordered observations of the same option contract",
        )
    valid_oi = all(
        isinstance(value, int) and not isinstance(value, bool) and value >= 0
        for value in (current.oi, prior.oi)
    )
    if not valid_oi or prior.oi <= 0:
        return Signal("GAMMA_BLAST", None, None, None, "WAITING", "valid current and five-minute reference OI required")
    current_mark, prior_mark = current.mark, prior.mark
    if current_mark is None or prior_mark is None or prior_mark <= 0:
        return Signal("GAMMA_BLAST", None, None, None, "WAITING", "valid current and five-minute reference premium required")
    oi_drop = (prior.oi - current.oi) / prior.oi * 100.0
    premium_rise = (current_mark - prior_mark) / prior_mark * 100.0
    if oi_drop >= min_oi_drop_pct and premium_rise >= min_premium_rise_pct:
        direction = "BULLISH" if current.option_type.upper() == "CE" else "BEARISH" if current.option_type.upper() == "PE" else None
        return Signal("GAMMA_BLAST", direction, round(oi_drop, 3), min_oi_drop_pct, "SIGNAL" if direction else "NEUTRAL", f"OI down {oi_drop:.2f}% while premium up {premium_rise:.2f}%")
    return Signal("GAMMA_BLAST", None, round(oi_drop, 3), min_oi_drop_pct, "NEUTRAL", f"OI change {oi_drop:.2f}%; premium change {premium_rise:.2f}%")


def confluence(signals: Iterable[Signal], required: int = 2) -> Signal:
    """Require agreement across independent signal families, not duplicate metrics.

    IV_SKEW and IV_FLIP both derive from the same CE/PE implied-volatility
    surface, so they count as one IV_SURFACE family. GAMMA_BLAST adds a separate
    OI/premium-flow family. Repeated signals from one family cannot manufacture
    confluence.
    """
    if isinstance(required, bool) or not isinstance(required, int) or required < 1:
        raise ValueError("required independent signal families must be a positive integer")
    active = [
        signal for signal in signals
        if signal.status == "SIGNAL" and signal.direction in {"BULLISH", "BEARISH"}
    ]
    directions_by_family: dict[str, set[str]] = {}
    for signal in active:
        strategy = str(signal.strategy or "").strip().upper()
        # Only explicitly reviewed signal families may contribute to a
        # directional decision. Unknown/future strategies must not silently
        # become independent confirmations by virtue of a new name.
        family = {
            "IV_SKEW": "IV_SURFACE",
            "IV_FLIP": "IV_SURFACE",
            "GAMMA_BLAST": "OI_PREMIUM_FLOW",
        }.get(strategy)
        if family is not None:
            directions_by_family.setdefault(family, set()).add(signal.direction)
    # If correlated members of a family disagree (e.g. skew bullish but
    # flip bearish), suppress that entire family rather than selecting the
    # convenient member that happens to agree with another indicator.
    families_by_direction: dict[str, set[str]] = {
        "BULLISH": set(), "BEARISH": set(),
    }
    for family, directions in directions_by_family.items():
        if len(directions) == 1:
            direction = next(iter(directions))
            families_by_direction[direction].add(family)
    counts = {direction: len(families) for direction, families in families_by_direction.items()}
    winner = max(counts, key=counts.get)
    if counts[winner] >= required:
        return Signal(
            "CONFLUENCE", winner, float(counts[winner]), float(required), "SIGNAL",
            f"{counts[winner]} independent signal families agree",
        )
    return Signal(
        "CONFLUENCE", None, float(max(counts.values())), float(required), "NEUTRAL",
        "insufficient agreement across independent signal families",
    )
