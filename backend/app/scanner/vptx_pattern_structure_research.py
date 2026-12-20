"""Descriptive pattern geometry at a single closed-bar frontier; no entry logic."""
from __future__ import annotations

from statistics import median
from app.scanner.vptx_rsi_bb_research import _closed_bars, _confirmed_pivots


def describe_pattern_structure(rows, *, timeframe, horizons=(5, 15, 30, 45, 60),
                               pivot_radius=3, v_impulse_bars=5, compression_bars=5):
    """Independent V, compression and swing geometry; no threshold optimisation.

    Horizons are minutes, not tick counts. No direction is selected: both
    sides are returned as evidence and missing history stays unknown.
    """
    bars = _closed_bars(rows, timeframe)
    step = 1 if timeframe == "1m" else 5
    if (not isinstance(horizons, (tuple, list)) or not horizons or len(horizons)>12
            or any(type(h) is not int or h < step or h > 120 or h % step for h in horizons)
            or len(set(horizons)) != len(horizons)
            or any(type(x) is not int or not 2 <= x <= 30
                   for x in (pivot_radius,v_impulse_bars,compression_bars))):
        raise ValueError("invalid pattern research window")
    ranges = [max(h-l,abs(h-bars[i-1][3]),abs(l-bars[i-1][3])) if i else h-l
              for i,(_,h,l,_) in enumerate(bars)]
    out = {}
    for minutes in horizons:
        count = minutes//step
        if len(bars)<count:
            out[minutes] = {"status":"INSUFFICIENT_WINDOW_HISTORY"}
            continue
        w = bars[-count:]
        scale = median(ranges[-count:])
        result = {"status":"OBSERVED","bars":count,"median_true_range_points":scale}
        for direction, side in (("bullish",1),("bearish",-1)):
            # Orient price so rejection/recovery is upward for either side.
            highs = [h if side==1 else -l for _,h,l,_ in w]
            lows = [l if side==1 else -h for _,h,l,_ in w]
            closes = [side*c for _,_,_,c in w]
            v = {"status":"INSUFFICIENT_GEOMETRY"}
            if count >= 4:
                # Extreme must have a prior impulse and a later closed bar.
                # Never infer high/low order inside the same candle.
                begin = max(1,count-v_impulse_bars)
                i = min(range(begin,count),key=lambda x:(lows[x],-x))
                if i < count-1:
                    start = max(0,i-v_impulse_bars)
                    peak = max(highs[start:i])
                    impulse = peak-lows[i]
                    recovery = closes[-1]-lows[i]
                    direction_change = closes[-1]-closes[i]
                    v = {"status":"OBSERVED","extreme_bars_ago":count-1-i,
                         "impulse_points":impulse,"recovery_points":recovery,
                         "recovery_fraction":recovery/impulse if impulse>0 else None,
                         "impulse_in_median_ranges":impulse/scale if scale>0 else None,
                         "post_extreme_close_change":direction_change,
                         "prior_high_reclaimed":closes[-1]>peak}
            compression = {"status":"INSUFFICIENT_GEOMETRY"}
            if count >= compression_bars+3:
                # Compression is measured BEFORE the latest bar, never from a window
                # including its expansion. Distinguish breakout from failed breakout.
                prior_high = max(highs[-compression_bars-1:-1])
                prior_low = min(lows[-compression_bars-1:-1])
                older_ranges = ranges[-count:-compression_bars-1]
                ref = median(older_ranges)
                band = prior_high-prior_low
                compression = {"status":"OBSERVED","compression_bars":compression_bars,"pre_expansion_range_points":band,
                               "range_per_bar_vs_prior_median":band/compression_bars/ref if ref>0 else None,
                               "latest_range_vs_prior_median":ranges[-1]/ref if ref>0 else None,
                               "close_outside_range":closes[-1]>prior_high,
                               "failed_breakout":highs[-1]>prior_high and closes[-1]<=prior_high}
            kind = "LOW" if side==1 else "HIGH"
            pivots = [(i,p) for i,k,p in _confirmed_pivots(w,pivot_radius) if k==kind]
            swing = {"status":"TWO_CONFIRMED_EXTREMES_REQUIRED"}
            if len(pivots)>=2:
                (a,p),(b,q) = pivots[-2:]
                swing = {"status":"OBSERVED","previous_extreme":p,"current_extreme":q,
                         "adverse_extension_points":side*(p-q),
                         "minutes_between_extremes":(b-a)*step,
                         "current_extreme_age_minutes":(count-1-b)*step,
                         "current_confirmed_age_minutes":(count-1-b-pivot_radius)*step,
                         "recovery_from_current_extreme":closes[-1]-side*q}
            result[direction] = {"V_REVERSAL":v,"COMPRESSION_REVERSAL":compression,
                                 "SWING_EXHAUSTION":swing}
        out[minutes] = result
    return {"timeframe":timeframe,"windows":out,"actionable":False,"signal":None,
            "backtest_executed":False,"interpretation":"GEOMETRY_ONLY_NO_PATTERN_QUALIFICATION"}
