"""Offline descriptive trend/sideways and quote-pressure research.

No trade classification, alerts, direction selection, live imports or backtest.
Visible quotes and cumulative volume cannot prove hidden/aggressor-side flow.
"""
from __future__ import annotations

from math import isfinite
from statistics import median
from app.scanner.vptx_rsi_bb_research import _closed_bars

SECOND = 1_000_000_000


def describe_market_regime(rows, *, timeframe, horizons=(15,30,60),
                           sideways_efficiency=0.25, trend_efficiency=0.65,
                           sideways_overlap=0.5):
    """Separate path efficiency, candle overlap, and prior-range location.

    Labels are explicit, uncalibrated geometry hypotheses, not trade filters.
    Current candle never defines the prior range used to assess a breakout.
    """
    bars = _closed_bars(rows,timeframe)
    step = 1 if timeframe=="1m" else 5
    if (not isinstance(horizons,(tuple,list)) or not horizons or len(horizons)>12
            or len(set(horizons))!=len(horizons)
            or any(type(h) is not int or h<3*step or h>120 or h%step for h in horizons)
            or any(type(v) not in (int,float) or not isfinite(v) for v in
                   (sideways_efficiency,trend_efficiency,sideways_overlap))
            or not 0<=sideways_efficiency<trend_efficiency<=1 or not 0<=sideways_overlap<=1):
        raise ValueError("invalid regime research configuration")
    result={}
    for minutes in horizons:
        n=minutes//step
        if len(bars)<n:
            result[minutes]={"status":"INSUFFICIENT_WINDOW_HISTORY"}
            continue
        w=bars[-n:]
        # Path includes only close-to-close moves within selected window.
        net=w[-1][3]-w[0][3]
        path=sum(abs(b[3]-a[3]) for a,b in zip(w,w[1:]))
        eff=abs(net)/path if path>0 else 0.0
        overlap=[]
        for a,b in zip(w,w[1:]):
            union=max(a[1],b[1])-min(a[2],b[2])
            overlap.append(max(0,min(a[1],b[1])-max(a[2],b[2]))/union if union else 1.0)
        overlap_mean=sum(overlap)/len(overlap)
        prior_high=max(b[1] for b in w[:-1]);prior_low=min(b[2] for b in w[:-1])
        width=prior_high-prior_low;close=w[-1][3]
        regime=("SIDEWAYS_GEOMETRY" if eff<=sideways_efficiency and overlap_mean>=sideways_overlap
                else "UPTREND_GEOMETRY" if eff>=trend_efficiency and net>0
                else "DOWNTREND_GEOMETRY" if eff>=trend_efficiency and net<0
                else "MIXED_GEOMETRY")
        result[minutes]={"status":"OBSERVED","regime_geometry":regime,
                         "net_close_change":net,"gross_close_path":path,"close_path_efficiency":eff,
                         "mean_adjacent_range_overlap":overlap_mean,
                         "higher_high_steps":sum(b[1]>a[1] for a,b in zip(w,w[1:])),
                         "lower_low_steps":sum(b[2]<a[2] for a,b in zip(w,w[1:])),
                         "median_bar_range_points":median(b[1]-b[2] for b in w),
                         "prior_range_high":prior_high,"prior_range_low":prior_low,
                         "close_position_in_prior_range":(close-prior_low)/width if width>0 else None,
                         "distance_to_prior_high":prior_high-close,
                         "distance_to_prior_low":close-prior_low,
                         "close_above_prior_range":close>prior_high,
                         "close_below_prior_range":close<prior_low,
                         "failed_upside_break":w[-1][1]>prior_high and close<=prior_high,
                         "failed_downside_break":w[-1][2]<prior_low and close>=prior_low}
    return {"timeframe":timeframe,"windows":result,"actionable":False,"signal":None,
            "thresholds":{"sideways_efficiency":sideways_efficiency,"trend_efficiency":trend_efficiency,
                          "sideways_overlap":sideways_overlap},
            "interpretation":"UNCALIBRATED_PRICE_GEOMETRY_ONLY"}


def _quote_window(rows,start,end,max_gap_ns):
    # Receipt-time half-open interval; no carried quote before start.
    q=[r for r in rows if start<=r["available_at_ns"]<end]
    times=sorted({r["available_at_ns"] for r in q})
    gap=max(b-a for a,b in zip([start,*times],[*times,end]))
    base={"start_ns":start,"end_ns":end,"observations":len(q),
          "distinct_receipt_times":len(times),"max_receipt_gap_ns":gap}
    if len(times)<3 or gap>max_gap_ns:
        return {**base,"status":"INSUFFICIENT_RECEIPT_COVERAGE"}
    # Equal receipt timestamp with distinct states has ambiguous dwell ordering;
    # retain the explicit sequence only when provided and unique.
    groups={}
    for r in q:
        groups.setdefault(r["available_at_ns"],[]).append(r)
    ordered=[]
    for receipt in times:
        group=groups[receipt]
        if len(group)>1:
            seq=[r.get("sequence") for r in group]
            if any(type(x) is not int for x in seq) or len(set(seq))!=len(seq):
                return {**base,"status":"AMBIGUOUS_EQUAL_RECEIPT_ORDER"}
            group=sorted(group,key=lambda r:r["sequence"])
        ordered.extend(group)
    # A late older exchange event cannot rewind the observable quote state.
    # Keep the original packet clocks; explicitly count discarded stale states.
    # Pre-window watermark is used only to establish ordering, not price or flow.
    watermark=max((r["source_timestamp_ns"] for r in rows if r["available_at_ns"]<start),default=0)
    q=[];stale=0
    for r in ordered:
        if r["source_timestamp_ns"]<watermark:
            stale+=1
            continue
        q.append(r);watermark=r["source_timestamp_ns"]
    times=sorted({r["available_at_ns"] for r in q})
    gap=max(b-a for a,b in zip([start,*times],[*times,end]))
    base.update({"accepted_observations":len(q),"late_older_source_packets_excluded":stale,
                 "distinct_receipt_times":len(times),"max_receipt_gap_ns":gap})
    if len(times)<3 or gap>max_gap_ns:
        return {**base,"status":"INSUFFICIENT_COVERAGE_AFTER_STALE_EXCLUSION"}
    keys=("price","bid","ask","bid_qty","ask_qty","cumulative_volume","futures_oi")
    if any(any(type(r.get(k)) not in (int,float) or not isfinite(r[k]) or r[k]<0 for k in keys)
           or not 0<r["bid"]<=r["ask"] or r["price"]<=0 for r in q):
        return {**base,"status":"INVALID_FUTURES_FIELDS"}
    max_delay=max(r["available_at_ns"]-r["source_timestamp_ns"] for r in q)
    if max_delay>max_gap_ns:
        return {**base,"status":"DELAYED_SOURCE_COVERAGE","max_receipt_delay_ns":max_delay}
    # Dwell weight only between observed receipts, not past last receipt.
    weight=imbalance_weight=imbalance_sum=spread_sum=bid_depth=ask_depth=bid_dwell=ask_dwell=0
    for a,b in zip(q,q[1:]):
        dt=b["available_at_ns"]-a["available_at_ns"]
        weight+=dt
        spread_sum+=dt*(a["ask"]-a["bid"])/((a["ask"]+a["bid"])/2)*10000
        bid_depth+=dt*a["bid_qty"];ask_depth+=dt*a["ask_qty"]
        total=a["bid_qty"]+a["ask_qty"]
        if total>0:
            imbalance_weight+=dt
            imbalance_sum+=dt*(a["bid_qty"]-a["ask_qty"])/total
            if a["bid_qty"]>a["ask_qty"]:bid_dwell+=dt
            if a["ask_qty"]>a["bid_qty"]:ask_dwell+=dt
    depth_qualified=weight>0 and imbalance_weight/weight>=0.5
    reset=any(b["cumulative_volume"]<a["cumulative_volume"] for a,b in zip(q,q[1:]))
    volume=None if reset else q[-1]["cumulative_volume"]-q[0]["cumulative_volume"]
    moves=[b["price"]-a["price"] for a,b in zip(q,q[1:])]
    return {**base,"status":"OBSERVED","observed_receipt_span_fraction":weight/(end-start),
            "depth_valid_duration_fraction":imbalance_weight/weight if weight else 0,
            "visible_imbalance_time_weighted":imbalance_sum/imbalance_weight if depth_qualified else None,
            "visible_bid_dominance_duration_share":bid_dwell/imbalance_weight if depth_qualified else None,
            "visible_ask_dominance_duration_share":ask_dwell/imbalance_weight if depth_qualified else None,
            "spread_bps_time_weighted":spread_sum/weight if weight else None,
            "bid_depth_time_weighted":bid_depth/weight if weight else None,
            "ask_depth_time_weighted":ask_depth/weight if weight else None,
            "price_change":q[-1]["price"]-q[0]["price"],
            "upward_price_path":sum(max(0,m) for m in moves),
            "downward_price_path":sum(max(0,-m) for m in moves),
            "oi_change":q[-1]["futures_oi"]-q[0]["futures_oi"],
            "cumulative_volume_delta":volume,"volume_reset_or_reordering":reset,
            "volume_per_observed_second":volume/(weight/SECOND) if weight and volume is not None else None,
            "max_receipt_delay_ns":max_delay}


def describe_pressure_transfer(rows, *, as_of_ns, session_start_ns, session_end_ns,
                               horizons=(15,60,180), max_gap_ns=30*SECOND):
    """Compare two adjacent equal-time receipt windows for each horizon.

    Caller supplies single-contract validated normalized tape. No inference
    from missing/quiet data. Absorption-like conditions are explicitly only
    total-volume/price-impact proxies, not actual signed trade flow.
    """
    if (any(type(v) is not int for v in (as_of_ns,session_start_ns,session_end_ns,max_gap_ns))
            or not 0<session_start_ns<session_end_ns or as_of_ns<=0 or not 0<max_gap_ns
            or not isinstance(horizons,(tuple,list)) or not horizons or len(horizons)>12
            or any(type(h) is not int or not 5<=h<=300 for h in horizons)
            or len(set(horizons))!=len(horizons) or not isinstance(rows,(list,tuple)) or len(rows)>500000):
        raise ValueError("invalid pressure research configuration")
    frontier=min(as_of_ns,session_end_ns)
    identity=None;eligible=[]
    for r in rows:
        t,receipt=r.get("source_timestamp_ns"),r.get("available_at_ns")
        if type(t) is not int or type(receipt) is not int or not session_start_ns<=t<=receipt or t>=session_end_ns:
            raise ValueError("invalid futures event/receipt clock")
        if receipt>as_of_ns:continue
        key=(r.get("underlying"),r.get("session_date"),r.get("contract_id"))
        if not all(key) or identity is not None and identity!=key:
            raise ValueError("mixed futures identity")
        if r.get("contract_id")!=r.get("instrument_id") or r.get("flow_provenance")!="CUMULATIVE_VOLUME_AND_VISIBLE_BOOK_ONLY":
            raise ValueError("invalid futures provenance")
        identity=key;eligible.append(r)
    result={}
    for sec in horizons:
        width=sec*SECOND
        if frontier-2*width<session_start_ns:
            result[sec]={"status":"INSUFFICIENT_SESSION_HISTORY"};continue
        gap=min(max_gap_ns,width//2)
        old=_quote_window(eligible,frontier-2*width,frontier-width,gap)
        new=_quote_window(eligible,frontier-width,frontier,gap)
        comparison={}
        if old["status"]==new["status"]=="OBSERVED":
            for direction,side,path in (("bullish",1,"downward_price_path"),("bearish",-1,"upward_price_path")):
                a,b=old["cumulative_volume_delta"],new["cumulative_volume_delta"]
                pa=old[path]/a if a is not None and a>0 else None
                pb=new[path]/b if b is not None and b>0 else None
                x,y=old["visible_imbalance_time_weighted"],new["visible_imbalance_time_weighted"]
                reversal=side*old["price_change"]<0 and side*new["price_change"]>0
                comparison[direction]={"price_direction_flip":reversal,
                     "visible_book_direction_flip":side*x<0<side*y if x is not None and y is not None else None,
                     "prior_adverse_path_per_total_volume":pa,"current_adverse_path_per_total_volume":pb,
                     "adverse_impact_change":pb-pa if pa is not None and pb is not None else None,
                     "absorption_like_effort_response":(pa>0 and pb<pa and side*old["price_change"]<0
                           and side*new["price_change"]>side*old["price_change"]
                           and new["volume_per_observed_second"]>=old["volume_per_observed_second"])
                           if pa is not None and pb is not None else None}
            comparison["bid_depth_fall_with_spread_widening"] = (
                new["bid_depth_time_weighted"]<old["bid_depth_time_weighted"]
                and new["spread_bps_time_weighted"]>old["spread_bps_time_weighted"])
            comparison["ask_depth_fall_with_spread_widening"] = (
                new["ask_depth_time_weighted"]<old["ask_depth_time_weighted"]
                and new["spread_bps_time_weighted"]>old["spread_bps_time_weighted"])
            for key in ("visible_imbalance_time_weighted","spread_bps_time_weighted",
                        "visible_bid_dominance_duration_share","visible_ask_dominance_duration_share",
                        "bid_depth_time_weighted","ask_depth_time_weighted","oi_change","volume_per_observed_second"):
                a,b=old[key],new[key]
                comparison[key+"_change"]=b-a if a is not None and b is not None else None
        result[sec]={"status":"OBSERVED" if comparison else "PARTIAL_OR_INSUFFICIENT",
                     "previous":old,"current":new,"comparison":comparison or None}
    return {"windows":result,"frontier_ns":frontier,"actionable":False,"signal":None,
            "aggressor_side_verified":False,"backtest_executed":False,
            "interpretation":"VISIBLE_BOOK_AND_TOTAL_VOLUME_PROXIES_ONLY"}
