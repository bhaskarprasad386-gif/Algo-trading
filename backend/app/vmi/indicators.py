"""Gap-aware, zero-lookahead technical & derivatives indicators for VMI.

Invariants:
- Indicators never bridge invalid gaps (`candle.gap_before`) without re-warming.
- Swing highs/lows, S/R, breakout/retest, and RSI divergences are strictly causal
  (zero lookahead: a pivot at index p is only known at p + right_bars).
- Derivatives metrics (local PCR, CE/PE OI, delta-OI, IV) are computed strictly
  from observed subscribed contracts and never claim full-chain coverage.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from math import isfinite, sqrt
from typing import Sequence

from app.vmi.data_quality import IST, OHLCVCandle, SECOND_NS


@dataclass(frozen=True, slots=True)
class BollingerPoint:
    upper: float | None
    middle: float | None
    lower: float | None
    bandwidth: float | None
    squeeze: bool = False
    expansion: bool = False


@dataclass(frozen=True, slots=True)
class MACDPoint:
    macd: float | None
    signal: float | None
    histogram: float | None


@dataclass(frozen=True, slots=True)
class SwingPoint:
    index: int
    timestamp_ns: int
    price: float
    kind: str  # "HIGH" | "LOW"
    confirmed_at_index: int


@dataclass(frozen=True, slots=True)
class SupportResistanceLevel:
    price: float
    kind: str  # "SUPPORT" | "RESISTANCE"
    touches: int


@dataclass(frozen=True, slots=True)
class BreakoutRetestSignal:
    index: int
    timestamp_ns: int
    kind: str  # "BREAKOUT_UP" | "BREAKOUT_DOWN" | "RETEST_SUPPORT" | "RETEST_RESISTANCE" | "FALSE_BREAKOUT"
    level_price: float
    close_price: float


@dataclass(frozen=True, slots=True)
class DivergenceCandidate:
    kind: str  # "BULLISH_RSI_DIVERGENCE" | "BEARISH_RSI_DIVERGENCE"
    pivot_1_index: int
    pivot_2_index: int
    confirmed_at_index: int
    price_1: float
    price_2: float
    rsi_1: float
    rsi_2: float


@dataclass(frozen=True, slots=True)
class OptionStrikeObservation:
    strike: float
    option_type: str  # "CE" | "PE"
    oi: int
    delta_oi: int | None = None
    iv: float | None = None


@dataclass(frozen=True, slots=True)
class DerivativesMetrics:
    available: bool
    scope: str  # "SUBSCRIBED_STRIKES_ONLY" | "NONE"
    futures_price: float | None = None
    futures_oi: int | None = None
    futures_delta_oi: int | None = None
    prev_day_futures_oi: int | None = None
    ce_oi_total: int = 0
    pe_oi_total: int = 0
    ce_delta_oi_total: int | None = None
    pe_delta_oi_total: int | None = None
    local_pcr: float | None = None
    subscribed_strike_count: int = 0
    top_ce_strikes: tuple[tuple[float, int], ...] = ()
    top_pe_strikes: tuple[tuple[float, int], ...] = ()
    iv_level: float | None = None
    iv_change: float | None = None
    prev_day_oi_reference: int | None = None


@dataclass(frozen=True, slots=True)
class IndicatorBundle:
    ema9: tuple[float | None, ...]
    ema21: tuple[float | None, ...]
    ema50: tuple[float | None, ...]
    bollinger: tuple[BollingerPoint, ...]
    vwap: tuple[float | None, ...]
    rsi14: tuple[float | None, ...]
    macd: tuple[MACDPoint, ...]
    volume_ma20: tuple[float | None, ...]
    swings: tuple[SwingPoint, ...]
    sr_levels: tuple[SupportResistanceLevel, ...]
    breakout_retests: tuple[BreakoutRetestSignal, ...]
    divergences: tuple[DivergenceCandidate, ...]
    bb_squeeze_active: bool
    bb_expansion_active: bool


def compute_ema(candles: Sequence[OHLCVCandle], period: int) -> tuple[float | None, ...]:
    """Compute gap-aware EMA. Resets warm-up whenever candle.gap_before is True."""
    if period <= 0:
        raise ValueError("EMA period must be positive")
    n = len(candles)
    out: list[float | None] = [None] * n
    if n == 0:
        return ()

    alpha = 2.0 / (period + 1.0)
    window: list[float] = []
    ema_val: float | None = None

    for i, c in enumerate(candles):
        if c.gap_before:
            window.clear()
            ema_val = None
        if not isfinite(c.close):
            window.clear()
            ema_val = None
            continue
        if ema_val is None:
            window.append(c.close)
            if len(window) == period:
                ema_val = sum(window) / period
                out[i] = ema_val
        else:
            ema_val = (c.close - ema_val) * alpha + ema_val
            out[i] = ema_val
    return tuple(out)


def compute_bollinger_bands(
    candles: Sequence[OHLCVCandle],
    period: int = 20,
    num_std: float = 2.0,
    squeeze_lookback: int = 20,
) -> tuple[BollingerPoint, ...]:
    """Compute gap-aware Bollinger Bands (20, 2) with squeeze & expansion flags."""
    n = len(candles)
    out: list[BollingerPoint] = [
        BollingerPoint(None, None, None, None, False, False) for _ in range(n)
    ]
    if n == 0 or period <= 1:
        return tuple(out)

    window: list[float] = []
    bw_history: list[float] = []

    for i, c in enumerate(candles):
        if c.gap_before:
            window.clear()
            bw_history.clear()
        if not isfinite(c.close):
            window.clear()
            bw_history.clear()
            continue
        window.append(c.close)
        if len(window) > period:
            window.pop(0)
        if len(window) < period:
            continue

        mean = sum(window) / period
        var = sum((x - mean) ** 2 for x in window) / period
        std = sqrt(max(0.0, var))
        upper = mean + num_std * std
        lower = mean - num_std * std
        bw = ((upper - lower) / mean) if mean > 0 else 0.0

        squeeze = False
        expansion = False
        if len(bw_history) >= min(5, squeeze_lookback):
            recent = bw_history[-squeeze_lookback:]
            min_bw = min(recent)
            avg_bw = sum(recent) / len(recent)
            if bw <= min_bw * 1.05 or (avg_bw > 0 and bw <= avg_bw * 0.65):
                squeeze = True
            elif avg_bw > 0 and bw >= avg_bw * 1.35 and bw > bw_history[-1] * 1.05:
                expansion = True
        bw_history.append(bw)
        out[i] = BollingerPoint(upper, mean, lower, bw, squeeze, expansion)

    return tuple(out)


def compute_session_vwap(candles: Sequence[OHLCVCandle]) -> tuple[float | None, ...]:
    """Compute session VWAP when valid volume is present. Returns None if volume missing."""
    out: list[float | None] = [None] * len(candles)
    cum_pv = 0.0
    cum_vol = 0
    current_day: tuple[int, int, int] | None = None
    broken = False

    for i, c in enumerate(candles):
        day = datetime.fromtimestamp(c.start_ns / SECOND_NS, tz=IST).timetuple()[:3]
        if day != current_day:
            current_day = day
            cum_pv = 0.0
            cum_vol = 0
            broken = False
        if c.gap_before:
            # Cannot claim continuous session VWAP after a data gap
            broken = True
        if broken or c.volume is None or c.volume <= 0:
            out[i] = None
            continue
        typical = (c.high + c.low + c.close) / 3.0
        cum_pv += typical * c.volume
        cum_vol += c.volume
        out[i] = (cum_pv / cum_vol) if cum_vol > 0 else None

    return tuple(out)


def compute_rsi(candles: Sequence[OHLCVCandle], period: int = 14) -> tuple[float | None, ...]:
    """Compute Wilder's RSI(14), resetting across data gaps."""
    n = len(candles)
    out: list[float | None] = [None] * n
    if n <= period:
        return tuple(out)

    gains: list[float] = []
    losses: list[float] = []
    avg_gain: float | None = None
    avg_loss: float | None = None
    prev_close: float | None = None

    for i, c in enumerate(candles):
        if c.gap_before or prev_close is None:
            gains.clear()
            losses.clear()
            avg_gain = None
            avg_loss = None
            prev_close = c.close if isfinite(c.close) else None
            continue
        if not isfinite(c.close):
            gains.clear()
            losses.clear()
            avg_gain = None
            avg_loss = None
            prev_close = None
            continue

        change = c.close - prev_close
        prev_close = c.close
        gain = max(0.0, change)
        loss = max(0.0, -change)

        if avg_gain is None:
            gains.append(gain)
            losses.append(loss)
            if len(gains) == period:
                avg_gain = sum(gains) / period
                avg_loss = sum(losses) / period
        else:
            avg_gain = (avg_gain * (period - 1) + gain) / period
            avg_loss = (avg_loss * (period - 1) + loss) / period

        if avg_gain is not None and avg_loss is not None:
            if avg_loss == 0.0:
                out[i] = 100.0 if avg_gain > 0 else 50.0
            else:
                rs = avg_gain / avg_loss
                out[i] = 100.0 - (100.0 / (1.0 + rs))

    return tuple(out)


def compute_macd(
    candles: Sequence[OHLCVCandle],
    fast: int = 12,
    slow: int = 26,
    signal: int = 9,
) -> tuple[MACDPoint, ...]:
    n = len(candles)
    ema_fast = compute_ema(candles, fast)
    ema_slow = compute_ema(candles, slow)
    macd_line: list[float | None] = [
        (f - s) if (f is not None and s is not None) else None
        for f, s in zip(ema_fast, ema_slow)
    ]

    out: list[MACDPoint] = [MACDPoint(None, None, None) for _ in range(n)]
    alpha = 2.0 / (signal + 1.0)
    sig_window: list[float] = []
    sig_val: float | None = None

    for i, m in enumerate(macd_line):
        if candles[i].gap_before or m is None:
            sig_window.clear()
            sig_val = None
            if m is not None:
                sig_window.append(m)
            out[i] = MACDPoint(m, None, None)
            continue
        if sig_val is None:
            sig_window.append(m)
            if len(sig_window) == signal:
                sig_val = sum(sig_window) / signal
                out[i] = MACDPoint(m, sig_val, m - sig_val)
            else:
                out[i] = MACDPoint(m, None, None)
        else:
            sig_val = (m - sig_val) * alpha + sig_val
            out[i] = MACDPoint(m, sig_val, m - sig_val)
    return tuple(out)


def compute_volume_ma(candles: Sequence[OHLCVCandle], period: int = 20) -> tuple[float | None, ...]:
    out: list[float | None] = [None] * len(candles)
    window: list[int] = []
    for i, c in enumerate(candles):
        if c.gap_before or c.volume is None:
            window.clear()
            continue
        window.append(c.volume)
        if len(window) > period:
            window.pop(0)
        if len(window) == period:
            out[i] = sum(window) / period
    return tuple(out)


def detect_swing_highs_lows(
    candles: Sequence[OHLCVCandle],
    *,
    left: int = 3,
    right: int = 3,
) -> tuple[SwingPoint, ...]:
    """Causal swing high/low detection. Pivot p is confirmed only at p + right."""
    n = len(candles)
    if n < left + right + 1:
        return ()
    swings: list[SwingPoint] = []
    for i in range(left + right, n):
        p = i - right
        # Do not confirm swings across a data gap
        if any(candles[k].gap_before for k in range(p - left + 1, i + 1)):
            continue
        pivot = candles[p]
        left_slice = candles[p - left : p]
        right_slice = candles[p + 1 : i + 1]
        if all(pivot.high > c.high for c in left_slice) and all(pivot.high >= c.high for c in right_slice):
            swings.append(SwingPoint(p, pivot.start_ns, pivot.high, "HIGH", i))
        if all(pivot.low < c.low for c in left_slice) and all(pivot.low <= c.low for c in right_slice):
            swings.append(SwingPoint(p, pivot.start_ns, pivot.low, "LOW", i))
    return tuple(swings)


def detect_support_resistance(
    candles: Sequence[OHLCVCandle],
    swings: Sequence[SwingPoint],
    *,
    tolerance_pct: float = 0.0025,
) -> tuple[SupportResistanceLevel, ...]:
    if not candles or not swings:
        return ()
    clusters: list[list[SwingPoint]] = []
    for sp in swings:
        placed = False
        for cluster in clusters:
            anchor = cluster[0].price
            if abs(sp.price - anchor) / max(anchor, 1e-6) <= tolerance_pct:
                cluster.append(sp)
                placed = True
                break
        if not placed:
            clusters.append([sp])

    last_close = candles[-1].close
    levels: list[SupportResistanceLevel] = []
    for cluster in clusters:
        avg_price = sum(s.price for s in cluster) / len(cluster)
        kind = "RESISTANCE" if avg_price >= last_close else "SUPPORT"
        levels.append(SupportResistanceLevel(avg_price, kind, len(cluster)))
    levels.sort(key=lambda lvl: (-lvl.touches, abs(lvl.price - last_close)))
    return tuple(levels[:6])


def detect_breakout_retest(
    candles: Sequence[OHLCVCandle],
    sr_levels: Sequence[SupportResistanceLevel],
    *,
    tolerance_pct: float = 0.0015,
) -> tuple[BreakoutRetestSignal, ...]:
    if len(candles) < 3 or not sr_levels:
        return ()
    signals: list[BreakoutRetestSignal] = []
    for i in range(1, len(candles)):
        prev = candles[i - 1]
        curr = candles[i]
        if curr.gap_before:
            continue
        for lvl in sr_levels:
            band = lvl.price * tolerance_pct
            if prev.close <= lvl.price and curr.close > lvl.price + band:
                signals.append(BreakoutRetestSignal(i, curr.start_ns, "BREAKOUT_UP", lvl.price, curr.close))
            elif prev.close >= lvl.price and curr.close < lvl.price - band:
                signals.append(BreakoutRetestSignal(i, curr.start_ns, "BREAKOUT_DOWN", lvl.price, curr.close))
            elif curr.low <= lvl.price + band and curr.close > lvl.price and prev.close > lvl.price:
                signals.append(BreakoutRetestSignal(i, curr.start_ns, "RETEST_SUPPORT", lvl.price, curr.close))
            elif curr.high >= lvl.price - band and curr.close < lvl.price and prev.close < lvl.price:
                signals.append(BreakoutRetestSignal(i, curr.start_ns, "RETEST_RESISTANCE", lvl.price, curr.close))
    return tuple(signals[-8:])


def detect_rsi_divergence_causal(
    candles: Sequence[OHLCVCandle],
    rsi_values: Sequence[float | None],
    swings: Sequence[SwingPoint],
    *,
    max_pivot_separation: int = 40,
) -> tuple[DivergenceCandidate, ...]:
    """Detect bullish/bearish RSI divergence strictly without lookahead.

    Disabled whenever a gap overlaps the region between the two pivots.
    """
    divs: list[DivergenceCandidate] = []
    lows = [s for s in swings if s.kind == "LOW"]
    highs = [s for s in swings if s.kind == "HIGH"]

    for idx in range(1, len(lows)):
        p1, p2 = lows[idx - 1], lows[idx]
        if p2.index - p1.index > max_pivot_separation:
            continue
        r1, r2 = rsi_values[p1.index], rsi_values[p2.index]
        if r1 is None or r2 is None:
            continue
        if any(candles[k].gap_before for k in range(p1.index + 1, p2.confirmed_at_index + 1)):
            continue
        if p2.price < p1.price and r2 > r1 + 1.5:
            divs.append(
                DivergenceCandidate(
                    kind="BULLISH_RSI_DIVERGENCE",
                    pivot_1_index=p1.index,
                    pivot_2_index=p2.index,
                    confirmed_at_index=p2.confirmed_at_index,
                    price_1=p1.price,
                    price_2=p2.price,
                    rsi_1=r1,
                    rsi_2=r2,
                )
            )

    for idx in range(1, len(highs)):
        p1, p2 = highs[idx - 1], highs[idx]
        if p2.index - p1.index > max_pivot_separation:
            continue
        r1, r2 = rsi_values[p1.index], rsi_values[p2.index]
        if r1 is None or r2 is None:
            continue
        if any(candles[k].gap_before for k in range(p1.index + 1, p2.confirmed_at_index + 1)):
            continue
        if p2.price > p1.price and r2 < r1 - 1.5:
            divs.append(
                DivergenceCandidate(
                    kind="BEARISH_RSI_DIVERGENCE",
                    pivot_1_index=p1.index,
                    pivot_2_index=p2.index,
                    confirmed_at_index=p2.confirmed_at_index,
                    price_1=p1.price,
                    price_2=p2.price,
                    rsi_1=r1,
                    rsi_2=r2,
                )
            )
    return tuple(divs[-6:])


def compute_indicators(candles: Sequence[OHLCVCandle]) -> IndicatorBundle:
    ema9 = compute_ema(candles, 9)
    ema21 = compute_ema(candles, 21)
    ema50 = compute_ema(candles, 50)
    bb = compute_bollinger_bands(candles, 20, 2.0)
    vwap = compute_session_vwap(candles)
    rsi14 = compute_rsi(candles, 14)
    macd = compute_macd(candles, 12, 26, 9)
    vol_ma = compute_volume_ma(candles, 20)
    swings = detect_swing_highs_lows(candles, left=3, right=3)
    sr_levels = detect_support_resistance(candles, swings)
    breakouts = detect_breakout_retest(candles, sr_levels)
    divergences = detect_rsi_divergence_causal(candles, rsi14, swings)
    last_bb = bb[-1] if bb else BollingerPoint(None, None, None, None)
    return IndicatorBundle(
        ema9=ema9,
        ema21=ema21,
        ema50=ema50,
        bollinger=bb,
        vwap=vwap,
        rsi14=rsi14,
        macd=macd,
        volume_ma20=vol_ma,
        swings=swings,
        sr_levels=sr_levels,
        breakout_retests=breakouts,
        divergences=divergences,
        bb_squeeze_active=last_bb.squeeze,
        bb_expansion_active=last_bb.expansion,
    )


def compute_derivatives_metrics(
    options: Sequence[OptionStrikeObservation],
    *,
    futures_price: float | None = None,
    futures_oi: int | None = None,
    futures_delta_oi: int | None = None,
    prev_day_futures_oi: int | None = None,
    iv_history: Sequence[float] = (),
) -> DerivativesMetrics:
    """Compute derivatives metrics strictly from subscribed contracts."""
    if not options and futures_price is None and futures_oi is None:
        return DerivativesMetrics(available=False, scope="NONE")

    ce_rows = [o for o in options if o.option_type == "CE" and o.oi >= 0]
    pe_rows = [o for o in options if o.option_type == "PE" and o.oi >= 0]
    ce_oi = sum(o.oi for o in ce_rows)
    pe_oi = sum(o.oi for o in pe_rows)

    ce_deltas = [o.delta_oi for o in ce_rows if o.delta_oi is not None]
    pe_deltas = [o.delta_oi for o in pe_rows if o.delta_oi is not None]
    ce_doi = sum(ce_deltas) if ce_deltas else None
    pe_doi = sum(pe_deltas) if pe_deltas else None

    local_pcr = (pe_oi / ce_oi) if (ce_oi > 0 and pe_rows) else None

    top_ce = tuple(
        sorted(((o.strike, o.oi) for o in ce_rows), key=lambda x: -x[1])[:3]
    )
    top_pe = tuple(
        sorted(((o.strike, o.oi) for o in pe_rows), key=lambda x: -x[1])[:3]
    )

    ivs = [o.iv for o in options if o.iv is not None and isfinite(o.iv) and o.iv > 0]
    iv_level = (sum(ivs) / len(ivs)) if ivs else (iv_history[-1] if iv_history else None)
    iv_change = (iv_history[-1] - iv_history[0]) if len(iv_history) >= 2 else None

    strikes = {o.strike for o in options}
    return DerivativesMetrics(
        available=True,
        scope="SUBSCRIBED_STRIKES_ONLY" if options else "FUTURES_ONLY",
        futures_price=futures_price,
        futures_oi=futures_oi,
        futures_delta_oi=futures_delta_oi,
        prev_day_futures_oi=prev_day_futures_oi,
        ce_oi_total=ce_oi,
        pe_oi_total=pe_oi,
        ce_delta_oi_total=ce_doi,
        pe_delta_oi_total=pe_doi,
        local_pcr=round(local_pcr, 4) if local_pcr is not None else None,
        subscribed_strike_count=len(strikes),
        top_ce_strikes=top_ce,
        top_pe_strikes=top_pe,
        iv_level=round(iv_level, 2) if iv_level is not None else None,
        iv_change=round(iv_change, 2) if iv_change is not None else None,
        prev_day_oi_reference=prev_day_futures_oi,
    )
