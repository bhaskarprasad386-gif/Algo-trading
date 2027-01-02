"""Bounded, post-decision IV replay evidence; never a strategy or live gate.

Three different populations are kept separate: offered evaluator frames,
qualified candidates (including publication/store rejections), and independent
observed-price crossings. No inferred condition-failed directional candidates.
"""
from array import array
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import date
import json
from math import isfinite
from statistics import median

NS=10**9
SYMBOLS=("NIFTY","BANKNIFTY")
STRATEGIES=("IV_VOLUME_MOMENTUM","OI_WALL_REJECTION")
DIRECTIONS=("BULLISH","BEARISH")
DECISIONS=("ACCEPTED","STORE_REJECTED","CONFLICT","PUBLICATION_BLOCKED","RANKED_OUT")
MAX_FRAMES=50_000
MAX_CANDIDATES=20_000
MAX_PATTERN_BYTES=8*1024**2
MAX_SPOTS=500_000
MAX_GAP=5*NS
LOOKBACK=600*NS
HORIZONS=(300,600)
BLOCK=128


def require(ok,message):
    if not ok:
        raise ValueError(message)


def positive(v):
    return type(v) in (int,float) and isfinite(v) and v>0


def text(v):
    require(isinstance(v,str) and 0<len(v)<=256,"invalid decision diagnostic label")
    return v


def optional_text(v):
    return None if v is None else text(v)


def count(v):
    require(type(v) is int and 0<=v<=100_000,"invalid evaluator diagnostic count")
    return v


def count_map(v):
    require(isinstance(v,dict) and len(v)<=128,"invalid evaluator reason map")
    return {text(k):count(n) for k,n in sorted(v.items())}


class DecisionTimeline:
    """Full offered-frame trace with deduplicated exact diagnostic patterns.

    The callback runs only inside the offline replay, after store decisions.
    It cannot authorize a candidate or affect live code. Exceeding bounds fails
    the manual research run without silently truncating the evidence.
    """
    columns=("underlying","decision_ns","expiry","pattern_id","spot_source_ns","spot_price")

    def __init__(self):
        self.frames=[]
        self.patterns=[]
        self._keys={}
        self._bytes=0
        self._last=0
        self._by_symbol={s:0 for s in SYMBOLS}

    def observe(self,*,underlying,expiry,now_ns,sampler_status,spot,result):
        require(underlying in SYMBOLS and type(now_ns) is int and
                now_ns>=self._last and now_ns>self._by_symbol[underlying] and len(self.frames)<MAX_FRAMES,
                "invalid or oversized frame decision timeline")
        require(date.fromisoformat(expiry).isoformat()==expiry,"invalid timeline expiry")
        require(result["state"] in ("WATCH","EARLY_ENTRY","CONFLICT"),"unknown evaluator state")
        diagnostics=result.get("evaluation_diagnostics",{})
        reasons=result.get("reason_counts",{})
        require(isinstance(reasons,dict) and set(reasons)<=set(STRATEGIES),"unknown frame strategy")
        warning=result.get("pressure_warning")
        pattern={"state":result["state"],"sampler_status":text(sampler_status),
                 "engine_reason":optional_text(result.get("reason")),
                 "diagnostic_status":optional_text(diagnostics.get("status")),
                 "publication_block":optional_text(diagnostics.get("publication_block")),
                 "strategy_reason_counts":{s:count_map(v) for s,v in sorted(reasons.items())},
                 "store_rejections":count_map(diagnostics.get("store_rejections",{})),
                 "qualified_candidates":count(diagnostics["qualified_candidates"]) if "qualified_candidates" in diagnostics else None,
                 "publication_candidates":count(diagnostics["publication_candidates"]) if "publication_candidates" in diagnostics else None,
                 "accepted_count":sum(r.get("accepted") is True for r in result.get("accepted_alerts",[])),
                 "warning":None if warning is None else {k:optional_text(warning.get(k)) for k in
                     ("state","reason","direction")}}
        # The engine's separate reason list can include non-directional gates
        # not represented in strategy counters. Preserve its bounded output.
        labels=result.get("reasons",[])
        require(isinstance(labels,(list,tuple)) and len(labels)<=128,"invalid evaluator reason list")
        pattern["engine_reason_labels"]=[text(label) for label in labels]
        key=json.dumps(pattern,sort_keys=True,separators=(",",":"),allow_nan=False)
        pattern_id=self._keys.get(key)
        if pattern_id is None:
            self._bytes+=len(key.encode())
            require(self._bytes<=MAX_PATTERN_BYTES,"decision pattern budget exceeded")
            pattern_id=len(self.patterns)
            self._keys[key]=pattern_id
            self.patterns.append(pattern)
        stamp=getattr(spot,"timestamp_ns",None)
        price=getattr(spot,"price",None)
        if spot is not None:
            require(type(stamp) is int and 0<stamp<=now_ns and positive(price),"invalid evaluation spot")
        self.frames.append((underlying,now_ns,expiry,pattern_id,stamp,price))
        self._last=now_ns
        self._by_symbol[underlying]=now_ns

    def report(self):
        return {"contract":"iv-offered-frame-decision-timeline-v1","columns":self.columns,
                "frames":self.frames,"patterns":self.patterns,"pattern_count":len(self.patterns),
                "frame_count":len(self.frames),"pattern_encoded_bytes":self._bytes,
                "condition_reason_counts_are_occurrences_not_rejected_candidate_counts":True,
                "pre_evaluator_runtime_gates_included":False,"original_live_decisions_proven":False}


class SpotRanges:
    """Bounded block extrema + prefix gap counts for many overlapping outcomes."""
    def __init__(self,tape):
        require(len(tape)<=MAX_SPOTS,"candidate outcome spot bound exceeded")
        self.times=[]
        self.prices=[]
        self.gaps=array("I",[0])
        for stamp,price in tape:
            require(type(stamp) is int and stamp>0 and positive(price) and
                    (not self.times or stamp>self.times[-1]),"invalid outcome spot order")
            bad=bool(self.times and stamp-self.times[-1]>MAX_GAP)
            self.times.append(stamp); self.prices.append(price)
            self.gaps.append(self.gaps[-1]+bad)
        self.lows=[]; self.highs=[]
        for i in range(0,len(self.prices),BLOCK):
            block=self.prices[i:i+BLOCK]
            self.lows.append(min(block)); self.highs.append(max(block))

    def extrema(self,lo,hi):
        # [lo,hi) with at most two partial blocks and precomputed interior.
        left=min(hi,((lo+BLOCK-1)//BLOCK)*BLOCK)
        right=max(left,hi//BLOCK*BLOCK)
        small=self.prices[lo:left]+self.prices[right:hi]
        lows=self.lows[left//BLOCK:right//BLOCK] if right>left else []
        highs=self.highs[left//BLOCK:right//BLOCK] if right>left else []
        return min([*small,*lows]),max([*small,*highs])

    def outcome(self,*,decision,reference,source,direction,horizon,start,end,barrier):
        target=decision+horizon*NS
        def censored(reason):
            return {"status":"CENSORED","reason":reason}
        if not start<=decision<end or target>=end:
            return censored("SESSION_BOUNDARY")
        if not positive(reference) or type(source) is not int or not start<=source<=decision:
            return censored("REFERENCE_UNAVAILABLE")
        lo=bisect_right(self.times,decision)
        hi=bisect_left(self.times,target,lo=lo)
        if hi>=len(self.times) or self.times[hi]>=end or self.times[hi]-target>MAX_GAP:
            return censored("ENDPOINT_UNAVAILABLE")
        if self.times[lo]-decision>MAX_GAP or self.gaps[hi+1]-self.gaps[lo+1]:
            return censored("OBSERVATION_GAP")
        low,high=self.extrema(lo,hi+1)
        side=1 if direction=="BULLISH" else -1
        signed=(self.prices[hi]-reference)*side*10000/reference
        mfe=max(0,(high-reference if side==1 else reference-low)*10000/reference)
        mae=max(0,(reference-low if side==1 else high-reference)*10000/reference)
        favorable=None if barrier is None else mfe>=barrier
        adverse=None if barrier is None else mae>=barrier
        retrace=None if barrier is None else favorable and signed<=0
        return {"status":"OBSERVED","endpoint_source_ns":self.times[hi],
                "endpoint_delay_seconds":(self.times[hi]-target)/NS,
                "observed_spot_updates":hi-lo+1,"reference_age_seconds":(decision-source)/NS,
                "endpoint_direction":"POSITIVE" if signed>0 else "NEGATIVE" if signed<0 else "FLAT",
                "directional_bps":round(signed,8),
                "mfe_bps":round(mfe,8),"mae_bps":round(mae,8),
                "favorable_barrier_seen":favorable,"adverse_barrier_seen":adverse,
                "favorable_barrier_retraced_to_nonpositive_endpoint":retrace}


def _identity(row):
    return tuple(row[k] for k in ("underlying","strategy","direction","expiry","strike","option_type"))


def _top(counter,limit=10):
    return [{"reason":k,"occurrences":v} for k,v in sorted(counter.items(),key=lambda x:(-x[1],x[0]))[:limit]]


def _validate_reconcile(timeline,evaluation,symbols):
    frames=timeline.frames
    patterns=timeline.patterns
    frame_by_key={(r[0],r[1]):r for r in frames}
    require(len(frame_by_key)==len(frames) and all(r[0] in symbols for r in frames),"timeline scope mismatch")
    candidates=evaluation["qualified_setup_research"]
    require(candidates["population"]=="QUALIFIED_CANDIDATES_BEFORE_PUBLICATION" and
            candidates["condition_failed_candidates_included"] is False,"unexpected candidate population")
    rows=candidates["rows"]
    require(len(rows)<=MAX_CANDIDATES,"qualified candidate bound exceeded")
    by_frame=Counter(); selected_by_frame=Counter(); accepted_by_frame=Counter(); dispositions=Counter()
    rejected_by_frame=defaultdict(Counter)
    ids=set(); candidate_keys=set(); accepted={}
    events={r["id"]:r for r in evaluation["events"]}
    require(len(events)==len(evaluation["events"]),"duplicate accepted event identity")
    elapsed={r["event_id"]:r for r in evaluation["elapsed_outcome_audit"]["events"]}
    require(len(elapsed)==len(evaluation["elapsed_outcome_audit"]["events"]) and
            set(elapsed)==set(events),"accepted elapsed event identity mismatch")
    last=0
    for row in rows:
        ident=row["candidate_id"]; key=(row["underlying"],row["decision_ns"])
        frame=frame_by_key.get(key)
        require(type(ident) is int and ident==len(ids)+1 and row["decision_ns"]>=last
                and row["strategy"] in STRATEGIES and row["direction"] in DIRECTIONS
                and row["decision"] in DECISIONS and row["option_type"] in ("CE","PE")
                and positive(row["strike"]) and frame is not None and frame[2]==row["expiry"],
                "qualified candidate identity or timeline mismatch")
        unique=(key,_identity(row))
        require(unique not in candidate_keys,"duplicate qualified candidate in frame")
        candidate_keys.add(unique); ids.add(ident); last=row["decision_ns"]
        by_frame[key]+=1; dispositions[row["decision"]]+=1
        if row["decision"] in ("ACCEPTED","STORE_REJECTED","CONFLICT"):
            selected_by_frame[key]+=1
        if row["decision"]=="STORE_REJECTED":
            rejected_by_frame[key][row["decision_reason"]]+=1
        source,ref_spot=row["reference_source_ns"],row["reference_spot"]
        require((source is None and ref_spot is None) or
                (source==frame[4] and ref_spot==frame[5] and positive(ref_spot)),
                "candidate reference differs from offered frame spot")
        event_id=row["accepted_event_id"]
        if row["decision"]=="ACCEPTED":
            e=events.get(event_id); ref=elapsed.get(event_id)
            require(e is not None and ref is not None and event_id not in accepted and row["decision_reason"] is None
                    and all(e[k]==row[k] for k in ("underlying","strategy","direction","expiry","strike"))
                    and all(ref[k]==row[k] for k in ("underlying","strategy","direction","decision_ns")),
                    "qualified accepted candidate does not match replay alert")
            accepted[event_id]=row
            accepted_by_frame[key]+=1
        else:
            require(event_id is None and isinstance(row["decision_reason"],str) and row["decision_reason"],
                    "nonaccepted candidate has no explicit rejection or has accepted event")
    require(dict(dispositions)==candidates["decisions"] and set(accepted)==set(events),
            "qualified candidate/accepted event disposition accounting mismatch")
    for symbol in symbols:
        stats=evaluation["indices"][symbol]
        own=[r for r in frames if r[0]==symbol]
        states=Counter(); reasons=Counter(); store=Counter()
        for frame in own:
            p=patterns[frame[3]]; key=(symbol,frame[1])
            states[p["state"]]+=1
            for strategy,hist in p["strategy_reason_counts"].items():
                reasons.update({strategy+":"+k:v for k,v in hist.items()})
            if p["engine_reason"]:
                reasons["ENGINE:"+p["engine_reason"]]+=1
            store.update(p["store_rejections"])
            require(p["accepted_count"]==accepted_by_frame[key] and
                    (p["qualified_candidates"] if p["qualified_candidates"] is not None else 0)==by_frame[key]
                    and (p["publication_candidates"] if p["publication_candidates"] is not None else 0)==selected_by_frame[key]
                    and dict(rejected_by_frame.get(key,{}))==p["store_rejections"],
                    "per-frame candidate/accepted accounting mismatch")
        require(len(own)==stats["frames"] and dict(states)==dict(stats["states"])
                and dict(reasons)==dict(stats["reasons"]) and dict(store)==dict(stats["store_rejections"]),
                "frame diagnostic reconciliation failed")
    require(len(frames)==evaluation["performance"]["frames"],"replay frame total mismatch")
    return rows


def build_intelligence(timeline,evaluation,indexed,inventory,*,start,end,symbols,barrier_bps):
    require(start<end and symbols and set(symbols)<=set(SYMBOLS),"invalid signal intelligence scope")
    require(barrier_bps is None or (positive(barrier_bps) and barrier_bps<=1000),"invalid signal intelligence barrier")
    rows=_validate_reconcile(timeline,evaluation,symbols)
    ranges={s:SpotRanges(indexed[s]) for s in symbols}
    outcomes=[]; groups={}; outcome_values=defaultdict(list); prior_by_contract={}; accepted_context=[]
    directional=defaultdict(list)
    for row in rows:
        key=_identity(row); decision=row["decision_ns"]; ident=row["candidate_id"]
        group=":".join((row["underlying"],row["strategy"],row["direction"],row["decision"]))
        g=groups.setdefault(group,{"candidates":0,"reason_counts":Counter(),"horizons_seconds":{
            str(h):Counter(observed=0,censored=0,positive=0,negative=0,flat=0,
                           favorable_barrier_seen=0,adverse_barrier_seen=0,retrace_to_nonpositive=0) for h in HORIZONS}})
        g["candidates"]+=1
        if row["decision_reason"]: g["reason_counts"][row["decision_reason"]]+=1
        source=row["reference_source_ns"]
        hrows={}
        for h in HORIZONS:
            r=ranges[row["underlying"]].outcome(decision=decision,reference=row["reference_spot"],source=source,
                direction=row["direction"],horizon=h,start=start,end=end,barrier=barrier_bps)
            hrows[str(h)]=r; c=g["horizons_seconds"][str(h)]
            if r["status"]!="OBSERVED":
                c["censored"]+=1; continue
            c["observed"]+=1
            c[r["endpoint_direction"].lower()]+=1
            outcome_values[(group,h)].append((r["directional_bps"],r["mfe_bps"],r["mae_bps"]))
            c["favorable_barrier_seen"]+=r["favorable_barrier_seen"] is True
            c["adverse_barrier_seen"]+=r["adverse_barrier_seen"] is True
            c["retrace_to_nonpositive"]+=r["favorable_barrier_retraced_to_nonpositive_endpoint"] is True
        outcomes.append({"candidate_id":ident,"horizons_seconds":hrows})
        previous=prior_by_contract.get(key)
        if row["decision"]=="ACCEPTED":
            valid=previous is not None and start<=previous["decision_ns"]<decision<end and 0<decision-previous["decision_ns"]<=LOOKBACK
            accepted_context.append({"event_id":row["accepted_event_id"],"candidate_id":ident,
                "prior_same_contract_candidate_id":previous["candidate_id"] if valid else None,
                "prior_same_contract_disposition":previous["decision"] if valid else None,
                "prior_same_contract_lead_seconds":(decision-previous["decision_ns"])/NS if valid else None,
                "horizons_seconds":hrows})
        prior_by_contract[key]=row
        directional[(row["underlying"],row["direction"])].append(row)
    for group,g in groups.items():
        for h in HORIZONS:
            c=g["horizons_seconds"][str(h)]
            v=outcome_values.get((group,h),[])
            n=c["observed"]
            c["positive_fraction_observed"]=c["positive"]/n if n else None
            for column,label in enumerate(("median_directional_bps","median_mfe_bps","median_mae_bps")):
                c[label]=median(x[column] for x in v) if v else None
            c["favorable_barrier_fraction_observed"]=c["favorable_barrier_seen"]/n if n and barrier_bps is not None else None
            hit=c["favorable_barrier_seen"]
            c["retrace_fraction_of_favorable_barrier_hits"]=c["retrace_to_nonpositive"]/hit if hit and barrier_bps is not None else None
            if barrier_bps is None:
                for field in ("favorable_barrier_seen","adverse_barrier_seen","retrace_to_nonpositive"):
                    c[field]=None
    crossing_report=None if inventory is None else _crossings(timeline,directional,inventory,start,symbols)
    return {"contract":"iv-advanced-signal-intelligence-v1",
            "scope":"OFFERED_REPLAY_DECISIONS_AND_INDEPENDENT_OBSERVED_SPOT",
            "frame_timeline":timeline.report(),"qualified_candidate_count":len(rows),
            "qualified_candidate_outcomes":outcomes,"disposition_groups":groups,
            "accepted_signal_context":accepted_context,
            "crossing_attribution":crossing_report,"move_barrier_bps":barrier_bps,
            "barrier_policy":"EXPLICIT_OPERATOR_RESEARCH_ONLY" if barrier_bps is not None else "NOT_CONFIGURED",
            "candidate_horizons_seconds":HORIZONS,"max_outcome_observation_gap_seconds":MAX_GAP/NS,
            "false_breakout_proxy":"FAVORABLE_OBSERVED_BARRIER_HIT_AND_NONPOSITIVE_DIRECTIONAL_ENDPOINT",
            "true_false_breakout_or_market_onset_proven":False,"candidate_episode_delay_proven":False,"repeated_candidates_are_not_independent_trades":True,
            "condition_failed_directional_candidates_enumerated":False,"true_market_recall_certified":False,
            "option_pnl":False,"live_accuracy_certified":False}


def _crossings(timeline,directional,inventory,start,symbols):
    frames={s:[r for r in timeline.frames if r[0]==s] for s in symbols}
    clocks={s:[r[1] for r in v] for s,v in frames.items()}
    candidate_clocks={key:[r["decision_ns"] for r in v] for key,v in directional.items()}
    report={}
    for s in symbols:
        by_window={}
        for width,window in inventory["indices"][s].items():
            counts=Counter(PRIOR_ACCEPTED=0,AT_OR_LATE_ACCEPTED=0,NO_PRIOR_OFFERED_FRAME=0,
                           PRIOR_QUALIFIED_NOT_ACCEPTED=0,NO_PRIOR_QUALIFIED_SAME_DIRECTION=0,
                           earliest_prior_5_to_10_minutes=0,latest_prior_5_to_10_minutes=0)
            for band in ("NO_ACCEPTED_MATCH","AT_OR_LATE","5_TO_10_MINUTES","UNDER_5_MINUTES"):
                counts["lead:"+band]=0
            entries=[]
            for move in window["moves"]:
                cross=move["crossing_source_ns"]; begin=max(start,cross-LOOKBACK)
                key=(s,move["direction"])
                source=directional.get(key,[])
                ct=candidate_clocks.get(key,[])
                lo,hi=bisect_left(ct,begin),bisect_left(ct,cross)
                prior=source[lo:hi]
                a,b=bisect_left(clocks[s],begin),bisect_left(clocks[s],cross)
                offered=frames[s][a:b]
                reasons=Counter(); states=Counter(); blocked=Counter()
                for f in offered:
                    p=timeline.patterns[f[3]]
                    states[p["state"]]+=1
                    if p["engine_reason"]: reasons["ENGINE:"+p["engine_reason"]]+=1
                    if p["publication_block"]: blocked[p["publication_block"]]+=1
                    for strategy,hist in p["strategy_reason_counts"].items():
                        reasons.update({strategy+":"+k:v for k,v in hist.items()})
                dispositions=Counter(r["decision"] for r in prior)
                candidate_rejections=Counter(r["decision"]+":"+r["decision_reason"]
                    for r in prior if r["decision_reason"] is not None)
                matching=move["matching_status"]
                if matching=="BEFORE_CROSSING":
                    require(dispositions["ACCEPTED"]>0,"prior accepted crossing lacks qualified provenance")
                    label="PRIOR_ACCEPTED"
                elif matching in ("AT_CROSSING","AFTER_CROSSING"):
                    require(not dispositions["ACCEPTED"],"late crossing has prior accepted candidate")
                    label="AT_OR_LATE_ACCEPTED"
                else:
                    require(matching=="NO_MATCHED_ALERT" and not dispositions["ACCEPTED"],
                            "unmatched crossing has prior accepted candidate")
                    label=("NO_PRIOR_OFFERED_FRAME" if not offered else
                           "PRIOR_QUALIFIED_NOT_ACCEPTED" if prior else "NO_PRIOR_QUALIFIED_SAME_DIRECTION")
                lead=move["lead_seconds_to_crossing"]
                band=("NO_ACCEPTED_MATCH" if lead is None else "AT_OR_LATE" if lead<=0 else
                      "5_TO_10_MINUTES" if 300<=lead<=600 else "UNDER_5_MINUTES")
                counts[label]+=1; counts["lead:"+band]+=1
                earliest=move["earliest_prior_lead_seconds"]
                counts["earliest_prior_5_to_10_minutes"]+=earliest is not None and 300<=earliest<=600
                counts["latest_prior_5_to_10_minutes"]+=band=="5_TO_10_MINUTES"
                entries.append({"crossing_source_ns":cross,"direction":move["direction"],
                    "window_start_ns":move["window_start_ns"],"matching_status":matching,
                    "accepted_lead_seconds":lead,"accepted_lead_band":band,"attribution":label,
                    "earliest_prior_accepted_lead_seconds":earliest,
                    "prior_window_start_ns":begin,"prior_offered_frames":len(offered),
                    "prior_first_frame_ns":offered[0][1] if offered else None,
                    "prior_last_frame_ns":offered[-1][1] if offered else None,
                    "prior_frame_states":dict(states),"prior_publication_blocks":dict(blocked),
                    "top_prior_strategy_or_engine_reason_occurrences":_top(reasons),
                    "prior_same_direction_qualified_candidates":len(prior),
                    "prior_dispositions":dict(dispositions),"top_prior_candidate_rejections":_top(candidate_rejections),
                    "earliest_prior_candidate_id":prior[0]["candidate_id"] if prior else None,
                    "latest_prior_candidate_id":prior[-1]["candidate_id"] if prior else None,
                    "earliest_qualified_lead_seconds":(cross-prior[0]["decision_ns"])/NS if prior else None,
                    "latest_qualified_lead_seconds":(cross-prior[-1]["decision_ns"])/NS if prior else None})
            require(len(entries)==window["crossings"],"crossing attribution accounting mismatch")
            by_window[width]={"counts":dict(counts),"crossings":entries,
                              "independent_inventory_censored_windows":window["censored"]}
        report[s]=by_window
    return {"scope":"INDEPENDENT_COVERED_WINDOWS_ONLY","prior_lookback_seconds":600,
            "reason_occurrences_not_directional_attribution":True,
            "causal_reason_for_missing_market_signal_proven":False,
            "indices":report}
