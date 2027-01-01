"""Independent observed-spot research, never used by the IV evaluator."""
from bisect import bisect_left, bisect_right
from collections import Counter
from math import isfinite
from statistics import median

NS=10**9
HORIZONS=(60,180,300,600,900)
DIRECTIONS=("BULLISH","BEARISH")
MAX_GAP=5*NS
MAX_LEAD=600*NS


def performance_summary(outcomes):
    """Do not count censored observations as losses or claim option P&L."""
    groups={}
    for row in outcomes:
        key=":".join(row[k] for k in ("underlying","strategy","direction"))
        groups.setdefault(key,[]).append(row)
    result={}
    for key, rows in sorted(groups.items()):
        horizons={}
        for h in HORIZONS:
            samples=[r["horizons_seconds"][str(h)] for r in rows]
            known=[s for s in samples if s["status"]=="OBSERVED"]
            moves=[x["move_points"] for x in known]
            horizons[str(h)]={"observed":len(known),"censored":len(samples)-len(known),
                "positive":sum(v>0 for v in moves),"negative":sum(v<0 for v in moves),
                "flat":sum(v==0 for v in moves),
                "positive_fraction_observed":sum(v>0 for v in moves)/len(moves) if moves else None,
                "median_directional_points":median(moves) if moves else None,
                "median_mfe_points":median(x["mfe_points"] for x in known) if known else None,
                "median_mae_points":median(x["mae_points"] for x in known) if known else None}
        result[key]={"accepted_signals":len(rows),"horizons_seconds":horizons}
    return {"contract":"iv-observed-spot-performance-v1","option_pnl":False,
            "population":"ACCEPTED_REPLAY_SIGNALS","groups":result}


def move_inventory(indexed, events, *, start, end, symbols, barrier_bps):
    """Fixed 5/10m exchange-clock windows, independent of any alert.

    A crossing is sampled displacement, not a true market move onset.
    Prior decisions may be outside the anchor window (up to ten minutes).
    Do not conflate covered-window matching with total market recall.
    """
    if type(barrier_bps) not in (int,float) or not isfinite(barrier_bps) or not 0<barrier_bps<=1000:
        raise ValueError("invalid research move barrier")
    if start>=end:
        raise ValueError("invalid research session")
    by_key={(s,d):[] for s in symbols for d in DIRECTIONS}
    for event in events:
        key=(event["underlying"],event["direction"])
        if key in by_key and start<=event["decision_ns"]<end:
            by_key[key].append(event)
    for rows in by_key.values():
        rows.sort(key=lambda r:(r["decision_ns"],r["event_id"]))
    clocks={k:[r["decision_ns"] for r in v] for k,v in by_key.items()}
    result={}
    for s in symbols:
        tape=indexed[s]
        stamps=[t for t,_ in tape]
        by_window={}
        for seconds in (300,600):
            width=seconds*NS
            counts=Counter(windows=0,covered=0,censored=0,no_crossing=0,crossings=0,
                           before_crossing=0,at_crossing=0,after_crossing=0,no_matched_alert=0,
                           latest_prior_lead_at_least_300s=0,latest_prior_lead_at_least_600s=0)
            moves=[]
            reasons=Counter()
            # Expose the last 5m in the 10m grid as a censored partial window.
            for a in range(start,end,width):
                b=min(a+width,end)
                counts["windows"]+=1
                lo=bisect_left(stamps,a)
                hi=bisect_left(stamps,b,lo=lo)
                reason=None
                if b-a!=width:
                    reason="PARTIAL_SESSION_WINDOW"
                elif lo==hi or stamps[lo]-a>MAX_GAP or b-stamps[hi-1]>MAX_GAP:
                    reason="ANCHOR_OR_ENDPOINT_GAP"
                elif any(stamps[i]-stamps[i-1]>MAX_GAP for i in range(lo+1,hi)):
                    reason="INTERNAL_OBSERVATION_GAP"
                if reason:
                    counts["censored"]+=1; reasons[reason]+=1; continue
                counts["covered"]+=1
                anchor=tape[lo][1]
                crossings={}
                for i in range(lo+1,hi):
                    ts,price=tape[i]
                    bps=(price-anchor)*10000/anchor
                    side="BULLISH" if bps>=barrier_bps else "BEARISH" if bps<=-barrier_bps else None
                    if side and side not in crossings:
                        crossings[side]=(ts,price,bps)
                    if len(crossings)==2: break
                if not crossings:
                    counts["no_crossing"]+=1
                for side,(ts,price,bps) in crossings.items():
                    key=(s,side); times=clocks[key]; rows=by_key[key]
                    first=bisect_left(times,max(start,ts-MAX_LEAD))
                    last=bisect_left(times,ts,lo=first)
                    at_end=bisect_right(times,ts,lo=last)
                    after_end=bisect_left(times,b,lo=at_end)
                    if last>first:
                        label="before_crossing"; match=rows[last-1]
                    elif at_end>last:
                        label="at_crossing"; match=rows[last]
                    elif after_end>at_end:
                        label="after_crossing"; match=rows[at_end]
                    else:
                        label="no_matched_alert"; match=None
                    lead=(ts-match["decision_ns"])/NS if match else None
                    counts["crossings"]+=1; counts[label]+=1
                    if lead is not None:
                        counts["latest_prior_lead_at_least_300s"]+=lead>=300
                        counts["latest_prior_lead_at_least_600s"]+=lead>=600
                    moves.append({"underlying":s,"direction":side,"window_start_ns":a,
                        "window_end_ns":b,"anchor_source_ns":stamps[lo],"anchor_spot":anchor,
                        "crossing_source_ns":ts,"crossing_spot":price,"crossing_bps":round(bps,8),
                        "matching_status":label.upper(),"matched_event_id":match["event_id"] if match else None,
                        "strategy":match["strategy"] if match else None,
                        "decision_ns":match["decision_ns"] if match else None,
                        "lead_seconds_to_crossing":lead,
                        "earliest_prior_lead_seconds":(ts-times[first])/NS if last>first else None,
                        "prior_matching_alerts":last-first,"at_crossing_alerts":at_end-last,
                        "later_in_window_alerts":after_end-at_end})
            by_window[str(seconds)]={**counts,"censored_reasons":dict(reasons),"moves":moves}
        result[s]=by_window
    return {"contract":"iv-independent-session-crossings-v1","barrier_bps":barrier_bps,
            "window_seconds":[300,600],"max_gap_seconds":5,"matching_lookback_seconds":600,
            "match_policy":"LATEST_PRIOR_SAME_DIRECTION_ELSE_AT_OR_LATER_IN_WINDOW",
            "non_independent_crossings_across_horizons":True,"move_onset_measured":False,
            "true_market_recall_certified":False,"indices":result}
