"""Descriptive pattern geometry at a single closed-bar frontier; no entry logic."""
from __future__ import annotations

from statistics import median
from app.scanner.vptx_rsi_bb_research import _closed_bars, _confirmed_pivots


def _structure_sequence(w, anchor, side, pivots, radius, *, compression_bars=None):
    """Closed-bar sequence only, with a reference known before the anchor.

    A reclaim is a close through the reference. A retest must occur on a
    strictly later candle; neither wick order nor future outcome is inferred.
    """
    high=lambda b: b[1] if side==1 else -b[2]
    low=lambda b: b[2] if side==1 else -b[1]
    close=lambda b: side*b[3]
    base={"actionable":False,"signal":None,"future_outcome_verified":False,
          "anchor_bar_start_ns":w[anchor][0],"post_anchor_closed_bars":len(w)-1-anchor}
    if compression_bars is not None:
        prior=w[anchor-compression_bars:anchor]
        reference=max(map(high,prior))
        adverse=min(map(low,prior))
        source="PRE_EXPANSION_RANGE"
        scan_start=anchor
        reference_ts=None
        confirmed_ts=w[anchor-1][0]
    else:
        kind="HIGH" if side==1 else "LOW"
        candidates=[(i,p) for i,k,p in pivots if k==kind and i+radius<anchor]
        if not candidates:
            return {**base,"status":"UNKNOWN","reason":"NO_PRE_ANCHOR_CONFIRMED_OPPOSITE_PIVOT"}
        i,p=candidates[-1]
        reference=side*p
        reference_ts=w[i][0]
        confirmed_ts=w[i+radius][0]
        adverse=low(w[anchor])
        source="PRE_ANCHOR_CONFIRMED_OPPOSITE_PIVOT"
        scan_start=anchor+1
    base.update({"status":"OBSERVED","reference_source":source,
                 "reference_price":side*reference,"reference_bar_start_ns":reference_ts,
                 "reference_confirmation_bar_start_ns":confirmed_ts,
                 "adverse_boundary_price":side*adverse})
    # A close already through the level on the extreme candle cannot prove
    # the sequence of its high and low. Do not manufacture a later reclaim.
    if compression_bars is None and close(w[anchor])>reference:
        return {**base,"sequence_state":"REFERENCE_ALREADY_CROSSED_AT_ANCHOR",
                "intrabar_order_verified":False}
    crossed=lost=retest=adverse_close=adverse_wick=None
    episodes=[]
    touch_active=False
    for j in range(scan_start,len(w)):
        b=w[j]
        if close(b)<adverse and adverse_close is None:adverse_close=j
        if low(b)<adverse and adverse_wick is None:adverse_wick=j
        if crossed is None:
            if close(b)>reference:crossed=j
        elif j>crossed:
            if close(b)<=reference and lost is None:lost=j
            # A continuous cluster of touching candles is one retest, not
            # multiple confirmations. A wholly clear candle separates episodes.
            touches=low(b)<=reference<=high(b)
            if touches:
                if not touch_active:
                    episodes.append({"first_touch_bar_start_ns":w[j][0],
                                     "last_touch_bar_start_ns":w[j][0],
                                     "first_held_close_bar_start_ns":None,
                                     "first_lost_close_bar_start_ns":None})
                episode=episodes[-1]
                episode["last_touch_bar_start_ns"]=w[j][0]
                key="first_held_close_bar_start_ns" if close(b)>reference else "first_lost_close_bar_start_ns"
                if episode[key] is None:episode[key]=w[j][0]
                if close(b)>reference and lost is None and retest is None:retest=j
            touch_active=touches
    if adverse_close is not None:
        state="ADVERSE_BOUNDARY_CLOSED_THROUGH"
    elif lost is not None:
        state="RECLAIM_LOST"
    elif retest is not None:
        state="RECLAIM_RETEST_HELD"
    elif crossed is not None:
        state="RECLAIM_NO_CONFIRMED_RETEST"
    elif scan_start==len(w):
        state="NO_POST_ANCHOR_CLOSE"
    elif compression_bars is not None and high(w[anchor])>reference:
        state="BREAKOUT_WICK_ONLY"
    else:
        state="REFERENCE_NOT_RECLAIMED"
    def timestamp(i):return w[i][0] if i is not None else None
    return {**base,"sequence_state":state,"first_reclaim_bar_start_ns":timestamp(crossed),
            "first_loss_bar_start_ns":timestamp(lost),"first_held_retest_bar_start_ns":timestamp(retest),
            "first_adverse_close_bar_start_ns":timestamp(adverse_close),
            "first_adverse_wick_bar_start_ns":timestamp(adverse_wick),
            "current_close_beyond_reference":close(w[-1])>reference,
            "retest_episodes":episodes,
            "retest_episode_count":len(episodes),
            "intrabar_order_verified":False}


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
        confirmed = _confirmed_pivots(w,pivot_radius)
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
                         "prior_high_reclaimed":closes[-1]>peak,
                         "structure_sequence":_structure_sequence(w,i,side,confirmed,pivot_radius)}
            compression = {"status":"INSUFFICIENT_GEOMETRY"}
            if count >= compression_bars+3:
                # Compression is measured BEFORE the latest bar, never from a window
                # including its expansion. Distinguish breakout from failed breakout.
                prior_high = max(highs[-compression_bars-1:-1])
                prior_low = min(lows[-compression_bars-1:-1])
                older_ranges = ranges[-count:-compression_bars-1]
                ref = median(older_ranges)
                band = prior_high-prior_low
                # Separate earlier price breakout from the latest-bar setup.
                # Do not join today's latest BB/RSI evidence to that older event.
                prior_break=None
                for j in range(count-2,compression_bars-1,-1):
                    if closes[j]>max(highs[j-compression_bars:j]):
                        prior_break=_structure_sequence(w,j,side,confirmed,pivot_radius,
                                                        compression_bars=compression_bars)
                        break
                compression = {"status":"OBSERVED","compression_bars":compression_bars,"pre_expansion_range_points":band,
                               "range_per_bar_vs_prior_median":band/compression_bars/ref if ref>0 else None,
                               "latest_range_vs_prior_median":ranges[-1]/ref if ref>0 else None,
                               "close_outside_range":closes[-1]>prior_high,
                               "failed_breakout":highs[-1]>prior_high and closes[-1]<=prior_high,
                               "structure_sequence":_structure_sequence(w,count-1,side,confirmed,pivot_radius,compression_bars=compression_bars),
                               "prior_price_breakout_followup":prior_break}
            kind = "LOW" if side==1 else "HIGH"
            pivots = [(i,p) for i,k,p in confirmed if k==kind]
            swing = {"status":"TWO_CONFIRMED_EXTREMES_REQUIRED"}
            if len(pivots)>=2:
                (a,p),(b,q) = pivots[-2:]
                swing = {"status":"OBSERVED","previous_extreme":p,"current_extreme":q,
                         "adverse_extension_points":side*(p-q),
                         "minutes_between_extremes":(b-a)*step,
                         "current_extreme_age_minutes":(count-1-b)*step,
                         "current_confirmed_age_minutes":(count-1-b-pivot_radius)*step,
                         "recovery_from_current_extreme":closes[-1]-side*q,
                         "structure_sequence":_structure_sequence(w,b,side,confirmed,pivot_radius)}
            result[direction] = {"V_REVERSAL":v,"COMPRESSION_REVERSAL":compression,
                                 "SWING_EXHAUSTION":swing}
        out[minutes] = result
    return {"timeframe":timeframe,"windows":out,"actionable":False,"signal":None,
            "backtest_executed":False,"interpretation":"GEOMETRY_ONLY_NO_PATTERN_QUALIFICATION"}

