"""Lightweight, deterministic Pillow PNG chart renderer for VMI.

Renders multi-panel dark-terminal candlestick charts (Price, Momentum, and
Derivatives when available) without matplotlib/X11 overhead so memory and CPU
remain tightly bounded on the 4-vCPU VPS.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import io
from typing import Any

from PIL import Image, ImageDraw, ImageFont

from app.vmi.contracts import DataQualityStatus
from app.vmi.data_quality import CandleSeries, IST, OHLCVCandle, SECOND_NS
from app.vmi.indicators import DerivativesMetrics, IndicatorBundle

# Dark-terminal palette aligned with DESIGN_SYSTEM.md
BG_COLOR = (7, 17, 31)          # #07111F
PANEL_BG = (13, 27, 46)         # #0D1B2E
BORDER_COLOR = (29, 53, 82)     # #1D3552
GRID_COLOR = (22, 42, 68)
TEXT_PRIMARY = (238, 245, 255)  # #EEF5FF
TEXT_MUTED = (130, 149, 174)    # #8295AE
BULL_COLOR = (34, 197, 94)      # #22C55E
BEAR_COLOR = (239, 68, 68)      # #EF4444
ACCENT_BLUE = (59, 130, 246)    # #3B82F6
WARN_AMBER = (251, 191, 36)     # #FBBF24
EMA9_COLOR = (56, 189, 248)     # Sky
EMA21_COLOR = (251, 191, 36)    # Amber
EMA50_COLOR = (217, 70, 239)    # Fuchsia
VWAP_COLOR = (248, 250, 252)    # White
BB_COLOR = (99, 102, 241)       # Indigo
RSI_COLOR = (45, 212, 191)      # Teal
MACD_COLOR = (56, 189, 248)
SIGNAL_COLOR = (251, 146, 60)
GAP_SHADE = (68, 28, 36)


@dataclass(frozen=True, slots=True)
class RenderedChart:
    png_bytes: bytes
    image_sha256: str
    width: int
    height: int
    numerical_facts: dict[str, Any]


def _load_font(size: int = 12) -> ImageFont.ImageFont:
    for path in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ):
        try:
            return ImageFont.truetype(path, size=size)
        except OSError:
            continue
    return ImageFont.load_default()


def _status_color(status: DataQualityStatus) -> tuple[int, int, int]:
    if status == DataQualityStatus.VALID:
        return BULL_COLOR
    if status in (DataQualityStatus.PARTIAL, DataQualityStatus.INSUFFICIENT_HISTORY):
        return WARN_AMBER
    return BEAR_COLOR


def _fmt_time_ist(ts_ns: int, timeframe: str) -> str:
    dt = datetime.fromtimestamp(ts_ns / SECOND_NS, tz=IST)
    if timeframe == "1d":
        return dt.strftime("%d %b")
    return dt.strftime("%H:%M")


def render_vmi_chart(
    series: CandleSeries,
    indicators: IndicatorBundle,
    derivatives: DerivativesMetrics | None = None,
    *,
    width: int = 1280,
    height: int = 840,
) -> RenderedChart:
    """Render a multi-panel PNG chart and extract verified numerical facts."""
    has_deriv = bool(derivatives and derivatives.available)
    if not has_deriv and height == 840:
        height = 700

    img = Image.new("RGB", (width, height), BG_COLOR)
    draw = ImageDraw.Draw(img)
    font_sm = _load_font(11)
    font_md = _load_font(13)
    font_lg = _load_font(16)

    margin_x = 16
    header_h = 46
    footer_h = 24
    usable_h = height - header_h - footer_h - 16
    plot_left = margin_x
    plot_right = width - 86  # room for right price axis
    plot_w = plot_right - plot_left

    if has_deriv:
        price_top = header_h + 6
        price_h = int(usable_h * 0.52)
        mom_top = price_top + price_h + 10
        mom_h = int(usable_h * 0.26)
        deriv_top = mom_top + mom_h + 10
        deriv_h = usable_h - price_h - mom_h - 20
    else:
        price_top = header_h + 6
        price_h = int(usable_h * 0.64)
        mom_top = price_top + price_h + 10
        mom_h = usable_h - price_h - 10
        deriv_top = 0
        deriv_h = 0

    candles: list[OHLCVCandle] = list(series.candles)
    if series.developing is not None:
        candles.append(series.developing)

    # Header
    draw.rectangle([0, 0, width, header_h], fill=PANEL_BG)
    draw.line([(0, header_h), (width, header_h)], fill=BORDER_COLOR, width=1)
    as_of_str = datetime.fromtimestamp(series.as_of_ns / SECOND_NS, tz=IST).strftime("%Y-%m-%d %H:%M:%S IST")
    last_close = candles[-1].close if candles else None
    title = f"VMI | {series.instrument.value} | {series.timeframe.value.upper()} | {as_of_str}"
    if last_close is not None:
        title += f" | Close: {last_close:,.2f}"
    draw.text((margin_x, 14), title, fill=TEXT_PRIMARY, font=font_lg)

    badge_text = series.status.value
    badge_col = _status_color(series.status)
    badge_w = max(90, len(badge_text) * 8 + 18)
    draw.rounded_rectangle(
        [width - badge_w - margin_x, 10, width - margin_x, 36],
        radius=6,
        outline=badge_col,
        width=2,
    )
    draw.text((width - badge_w - margin_x + 10, 16), badge_text, fill=badge_col, font=font_sm)

    # Panel backgrounds
    draw.rectangle([plot_left, price_top, plot_right, price_top + price_h], fill=PANEL_BG, outline=BORDER_COLOR)
    draw.rectangle([plot_left, mom_top, plot_right, mom_top + mom_h], fill=PANEL_BG, outline=BORDER_COLOR)
    if has_deriv:
        draw.rectangle([plot_left, deriv_top, plot_right, deriv_top + deriv_h], fill=PANEL_BG, outline=BORDER_COLOR)

    if not candles:
        draw.text(
            (plot_left + 30, price_top + price_h // 2 - 10),
            f"NO RECORDED CANDLES AVAILABLE ({series.status.value})",
            fill=BEAR_COLOR,
            font=font_lg,
        )
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        raw = buf.getvalue()
        return RenderedChart(
            png_bytes=raw,
            image_sha256=hashlib.sha256(raw).hexdigest(),
            width=width,
            height=height,
            numerical_facts={"status": series.status.value, "candle_count": 0},
        )

    n = len(candles)
    step_x = plot_w / max(n, 1)
    candle_w = max(2, min(14, int(step_x * 0.65)))

    def x_for(idx: int) -> float:
        return plot_left + (idx + 0.5) * step_x

    # Price bounds including Bollinger Bands
    lows = [c.low for c in candles]
    highs = [c.high for c in candles]
    for bp in indicators.bollinger[:n]:
        if bp.lower is not None:
            lows.append(bp.lower)
        if bp.upper is not None:
            highs.append(bp.upper)
    p_min = min(lows)
    p_max = max(highs)
    p_pad = max((p_max - p_min) * 0.08, 1.0)
    p_min -= p_pad
    p_max += p_pad

    def y_price(val: float) -> float:
        ratio = (val - p_min) / max(p_max - p_min, 1e-6)
        return price_top + price_h - 10 - ratio * (price_h - 20)

    # Gridlines & price axis
    for g in range(5):
        gy = price_top + 10 + g * (price_h - 20) / 4
        draw.line([(plot_left + 1, gy), (plot_right - 1, gy)], fill=GRID_COLOR, width=1)
        g_val = p_max - g * (p_max - p_min) / 4
        draw.text((plot_right + 6, gy - 6), f"{g_val:,.1f}", fill=TEXT_MUTED, font=font_sm)

    # Visibly mark missing-data gap intervals
    for idx, c in enumerate(candles):
        if c.gap_before:
            gx = x_for(idx)
            gx0 = max(plot_left + 1, int(gx - step_x * 0.6))
            gx1 = min(plot_right - 1, int(gx - step_x * 0.1))
            if gx1 > gx0:
                draw.rectangle([gx0, price_top + 1, gx1, price_top + price_h - 1], fill=GAP_SHADE)
                draw.text((gx0 + 2, price_top + 6), "GAP", fill=BEAR_COLOR, font=font_sm)

    # Support/Resistance horizontal levels
    for lvl in indicators.sr_levels:
        if p_min <= lvl.price <= p_max:
            ly = y_price(lvl.price)
            col = BULL_COLOR if lvl.kind == "SUPPORT" else BEAR_COLOR
            for dx in range(plot_left + 2, plot_right - 2, 10):
                draw.line([(dx, ly), (min(dx + 5, plot_right - 2), ly)], fill=col, width=1)
            draw.text((plot_right + 6, ly - 6), f"{lvl.kind[0]} {lvl.price:,.0f}", fill=col, font=font_sm)

    # Line helper
    def draw_series(vals: list[float | None] | tuple[float | None, ...], color: tuple[int, int, int], w: int = 1) -> None:
        prev_pt = None
        for i in range(min(n, len(vals))):
            v = vals[i]
            if v is None or candles[i].gap_before:
                prev_pt = None
                continue
            pt = (x_for(i), y_price(v))
            if prev_pt is not None:
                draw.line([prev_pt, pt], fill=color, width=w)
            prev_pt = pt

    draw_series([b.upper for b in indicators.bollinger], BB_COLOR, 1)
    draw_series([b.lower for b in indicators.bollinger], BB_COLOR, 1)
    draw_series(indicators.ema9, EMA9_COLOR, 1)
    draw_series(indicators.ema21, EMA21_COLOR, 1)
    draw_series(indicators.ema50, EMA50_COLOR, 1)
    draw_series(indicators.vwap, VWAP_COLOR, 2)

    # Candlesticks
    for i, c in enumerate(candles):
        cx = x_for(i)
        col = BULL_COLOR if c.close >= c.open else BEAR_COLOR
        if not c.complete:
            col = WARN_AMBER  # highlight developing candle
        draw.line([(cx, y_price(c.high)), (cx, y_price(c.low))], fill=col, width=1)
        yo = y_price(c.open)
        yc = y_price(c.close)
        top_y = min(yo, yc)
        bot_y = max(yo, yc)
        if bot_y - top_y < 1.5:
            bot_y = top_y + 1.5
        draw.rectangle(
            [cx - candle_w / 2, top_y, cx + candle_w / 2, bot_y],
            fill=col,
            outline=col,
        )

    # Swing markers
    for sp in indicators.swings:
        if sp.index < n:
            sx = x_for(sp.index)
            if sp.kind == "HIGH":
                draw.text((sx - 3, max(price_top + 2, y_price(sp.price) - 14)), "H", fill=WARN_AMBER, font=font_sm)
            else:
                draw.text((sx - 3, min(price_top + price_h - 14, y_price(sp.price) + 3)), "L", fill=EMA9_COLOR, font=font_sm)

    # Legend in Price Panel
    legend = "EMA9  EMA21  EMA50  BB(20,2)  VWAP"
    draw.text((plot_left + 8, price_top + 6), legend, fill=TEXT_MUTED, font=font_sm)

    # Momentum Panel: RSI(14) in top half, MACD/Volume in bottom half
    rsi_top = mom_top + 4
    rsi_h = int(mom_h * 0.48)
    macd_top = rsi_top + rsi_h + 6
    macd_h = mom_top + mom_h - macd_top - 4

    def y_rsi(val: float) -> float:
        clamped = max(0.0, min(100.0, val))
        return rsi_top + rsi_h - (clamped / 100.0) * rsi_h

    for level in (30.0, 50.0, 70.0):
        ry = y_rsi(level)
        draw.line([(plot_left + 1, ry), (plot_right - 1, ry)], fill=GRID_COLOR, width=1)
    draw.text((plot_right + 6, y_rsi(70.0) - 6), "RSI 70", fill=TEXT_MUTED, font=font_sm)
    draw.text((plot_right + 6, y_rsi(30.0) - 6), "RSI 30", fill=TEXT_MUTED, font=font_sm)

    prev_rsi_pt = None
    for i in range(min(n, len(indicators.rsi14))):
        rv = indicators.rsi14[i]
        if rv is None or candles[i].gap_before:
            prev_rsi_pt = None
            continue
        pt = (x_for(i), y_rsi(rv))
        if prev_rsi_pt is not None:
            draw.line([prev_rsi_pt, pt], fill=RSI_COLOR, width=2)
        prev_rsi_pt = pt

    # Divergence lines on RSI
    for div in indicators.divergences:
        if div.pivot_2_index < n:
            r1 = indicators.rsi14[div.pivot_1_index]
            r2 = indicators.rsi14[div.pivot_2_index]
            if r1 is not None and r2 is not None:
                d_col = BULL_COLOR if "BULLISH" in div.kind else BEAR_COLOR
                draw.line(
                    [(x_for(div.pivot_1_index), y_rsi(r1)), (x_for(div.pivot_2_index), y_rsi(r2))],
                    fill=d_col,
                    width=2,
                )

    # MACD histogram
    draw.line([(plot_left + 1, macd_top), (plot_right - 1, macd_top)], fill=BORDER_COLOR, width=1)
    hists = [m.histogram for m in indicators.macd[:n] if m.histogram is not None]
    if hists:
        m_abs = max(max(abs(h) for h in hists), 1e-6)
        zero_y = macd_top + macd_h / 2
        for i, mp in enumerate(indicators.macd[:n]):
            if mp.histogram is None:
                continue
            bar_h = (mp.histogram / m_abs) * (macd_h * 0.45)
            col = BULL_COLOR if mp.histogram >= 0 else BEAR_COLOR
            cx = x_for(i)
            draw.rectangle(
                [cx - max(1, candle_w // 2), min(zero_y, zero_y - bar_h), cx + max(1, candle_w // 2), max(zero_y, zero_y - bar_h)],
                fill=col,
            )
    draw.text((plot_left + 8, rsi_top + 2), "RSI(14) & Divergences", fill=TEXT_MUTED, font=font_sm)
    draw.text((plot_left + 8, macd_top + 2), "MACD(12,26,9)", fill=TEXT_MUTED, font=font_sm)

    # Derivatives Panel (only when real data exists)
    if has_deriv and derivatives is not None:
        draw.text(
            (plot_left + 10, deriv_top + 8),
            f"DERIVATIVES ({derivatives.scope} — {derivatives.subscribed_strike_count} strikes)",
            fill=ACCENT_BLUE,
            font=font_md,
        )
        col1_x = plot_left + 14
        col2_x = plot_left + plot_w // 3
        col3_x = plot_left + (2 * plot_w) // 3
        row_y = deriv_top + 32

        fut_txt = f"Fut Price: {derivatives.futures_price:,.2f}" if derivatives.futures_price else "Fut Price: N/A"
        fut_oi = f"Fut OI: {derivatives.futures_oi:,}" if derivatives.futures_oi is not None else "Fut OI: N/A"
        prev_oi = f"Prev Day OI: {derivatives.prev_day_oi_reference:,}" if derivatives.prev_day_oi_reference is not None else "Prev Day OI: N/A"
        draw.text((col1_x, row_y), fut_txt, fill=TEXT_PRIMARY, font=font_sm)
        draw.text((col1_x, row_y + 18), fut_oi, fill=TEXT_PRIMARY, font=font_sm)
        draw.text((col1_x, row_y + 36), prev_oi, fill=TEXT_MUTED, font=font_sm)

        pcr_txt = f"Local PCR: {derivatives.local_pcr:.3f}" if derivatives.local_pcr is not None else "Local PCR: N/A"
        iv_txt = f"IV: {derivatives.iv_level:.2f}%" if derivatives.iv_level is not None else "IV: N/A"
        if derivatives.iv_change is not None:
            iv_txt += f" ({derivatives.iv_change:+.2f})"
        draw.text((col2_x, row_y), pcr_txt, fill=WARN_AMBER, font=font_sm)
        draw.text((col2_x, row_y + 18), f"CE OI: {derivatives.ce_oi_total:,}  |  PE OI: {derivatives.pe_oi_total:,}", fill=TEXT_PRIMARY, font=font_sm)
        draw.text((col2_x, row_y + 36), iv_txt, fill=RSI_COLOR, font=font_sm)

        top_ce = ", ".join(f"{int(s)}({o//1000}k)" for s, o in derivatives.top_ce_strikes) or "N/A"
        top_pe = ", ".join(f"{int(s)}({o//1000}k)" for s, o in derivatives.top_pe_strikes) or "N/A"
        draw.text((col3_x, row_y), f"Top CE OI: {top_ce}", fill=BEAR_COLOR, font=font_sm)
        draw.text((col3_x, row_y + 18), f"Top PE OI: {top_pe}", fill=BULL_COLOR, font=font_sm)

    # X-axis timestamps
    tick_step = max(1, n // 6)
    for idx in range(0, n, tick_step):
        tx = x_for(idx)
        draw.text((tx - 16, height - footer_h + 4), _fmt_time_ist(candles[idx].start_ns, series.timeframe.value), fill=TEXT_MUTED, font=font_sm)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    raw = buf.getvalue()

    last_rsi = next((r for r in reversed(indicators.rsi14) if r is not None), None)
    last_vwap = next((v for v in reversed(indicators.vwap) if v is not None), None)
    numerical_facts: dict[str, Any] = {
        "status": series.status.value,
        "candle_count": len(candles),
        "complete_candles": len(series.candles),
        "missing_intervals": len(series.missing_intervals),
        "last_close": round(last_close, 2) if last_close is not None else None,
        "last_rsi14": round(last_rsi, 2) if last_rsi is not None else None,
        "last_vwap": round(last_vwap, 2) if last_vwap is not None else None,
        "bb_squeeze": indicators.bb_squeeze_active,
        "bb_expansion": indicators.bb_expansion_active,
        "divergences": [d.kind for d in indicators.divergences],
        "local_pcr": derivatives.local_pcr if derivatives else None,
        "derivatives_scope": derivatives.scope if derivatives else "NONE",
    }
    return RenderedChart(
        png_bytes=raw,
        image_sha256=hashlib.sha256(raw).hexdigest(),
        width=width,
        height=height,
        numerical_facts=numerical_facts,
    )
