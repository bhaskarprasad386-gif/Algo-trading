"""Detached direct-transfer validation; never imported by the live worker.

Use raw causal candidate geometry, not the live frozen PRE-ARM anchor.
Compare fixed, predeclared variants on identical forward observations.
Research paths are not orders, execution simulations or live alerts.
"""
from collections import Counter
from math import isfinite
from app.scanner.vptx_daily_research import frozen_geometry, label, outcome_summary

VARIANTS = ("COMMON_DIRECT", "PATTERN_DIRECT", "PATTERN_CONTEXT", "PATTERN_CONTEXT_BUFFER",
            "PATTERN_CONTEXT_LIQUIDITY", "PATTERN_CONTEXT_EXPANSION_LIQUIDITY")
LIQUIDITY_VARIANTS = frozenset({"PATTERN_CONTEXT_LIQUIDITY", "PATTERN_CONTEXT_EXPANSION_LIQUIDITY"})
DIRECTIONS = ("BUY", "SELL")
BUFFER_MULTIPLIER = 1.5


def finite(x):
    return type(x) in (int,float) and isfinite(x)


def liquidity_reason(direction, memory, evidence, *, require_expansion=False):
    """Fixed research policy. Unknown evidence is not positive confirmation."""
    episode=memory.get(direction)
    if not isinstance(episode,dict):
        return "RSI_VOLATILITY_UNAVAILABLE"
    if require_expansion and episode.get("expansion_seen") is not True:
        return "EXPANSION_NOT_OBSERVED"
    e=(evidence or {}).get(direction) or {}
    if e.get("continuation") is True:
        return "ADVERSE_CONTINUATION"
    if e.get("continuation") is not False:
        return "CONTINUATION_UNKNOWN"
    coverage=e.get("terminal_flow_coverage")
    if not finite(coverage) or not .6<=coverage<=1:
        return "FLOW_COVERAGE_UNAVAILABLE"
    if e.get("terminal_flow_favorable") is not True:
        return "FAVORABLE_FLOW_NOT_CONFIRMED"
    # OFI and microprice are one quote family, not two independent votes.
    # Reclaim and CVD are snapshot/inferred proxies, not exchange order events.
    if not any(e.get(k) is True for k in ("quote_pressure_agreement","sweep_reclaim","cvd_divergence_proxy")):
        return "LIQUIDITY_TRANSFER_NOT_CONFIRMED"
    return "QUALIFIED"


def geometry(candidate, variant, price, memory):
    """No prior PRE-ARM requirement, but all existing direct gates remain."""
    side=1 if candidate["direction"]=="BUY" else -1
    if variant.startswith("PATTERN"):
        g=candidate.get("pattern_geometry_shadow") or {}
        ready=g.get("direct_entry_ready")
        pivot,stop,limit=(g.get(k) for k in ("pivot","invalidation","entry_limit"))
    else:
        ready=candidate.get("direct_entry_ready")
        pivot,stop,limit=(candidate.get(k) for k in
                           ("direct_pivot","invalidation_price","entry_limit"))
    if variant.startswith("PATTERN_CONTEXT") and candidate["direction"] not in memory:
        return None
    unit=candidate.get("unit")
    margin=candidate.get("pivot_margin")
    if not ready or not all(finite(x) for x in (price,pivot,stop,limit,unit,margin)):
        return None
    if not (unit>0 and margin>=0 and side*(price-pivot)>margin and side*(limit-price)>=0):
        return None
    risk=side*(price-stop)
    if risk<=0:
        return None
    target=price+side*risk
    if variant=="PATTERN_CONTEXT_BUFFER":
        # Widen only the stop by half of the measured noise unit.
        # Keep the SAME target and no-chase limit for a fair stop comparison.
        stop-=side*(BUFFER_MULTIPLIER-1)*unit
    return {"pattern":candidate["pattern"],"direction":candidate["direction"],
            "price":price,"pivot":pivot,"stop":stop,"limit":limit,"unit":unit,
            "risk":side*(price-stop),"target":target,"target_distance":risk}


class DirectStudy:
    def __init__(self,symbols,patterns,horizons):
        self.symbols=tuple(symbols)
        self.patterns=tuple(patterns)
        self.horizons=tuple(horizons)
        if not self.horizons or min(self.horizons)<1 or max(self.horizons)>256:
            raise ValueError("invalid direct research horizon")
        self.active={s:[] for s in self.symbols}
        self.episodes={s:{} for s in self.symbols}
        self.daily_counts={}
        self.paired_counts={}
        self.qualification={(s,v,p,d):Counter() for s in self.symbols for v in LIQUIDITY_VARIANTS
                            for p in self.patterns for d in DIRECTIONS}
        self.counts={(s,v,p,d,h):Counter() for s in self.symbols for v in VARIANTS
                     for p in self.patterns for d in DIRECTIONS for h in self.horizons}

    def _key(self,s,item,h):
        return (s,item["variant"],item["pattern"],item["direction"],h)

    def _daily_outcome(self,s,item,h,outcome):
        for dimension,value in item["daily_labels"]:
            key=(*self._key(s,item,h),dimension,value)
            self.daily_counts.setdefault(key,Counter())[outcome]+=1

    def _paired_outcome(self,s,item,h,outcome):
        # Both filters are evaluated on the SAME PATTERN_CONTEXT opportunity.
        # Rejected opportunities still follow the identical frozen price path.
        for variant,reason in item.get("paired_filters",()):
            key=(s,variant,item["pattern"],item["direction"],h)
            buckets=self.paired_counts.setdefault(key,{})
            buckets.setdefault(reason,Counter())[outcome]+=1

    def _finish_lead(self,counts,item,*,censored):
        # A baseline already present on the entry observation cannot be
        # counted again as proof of a direct-entry lead on a later event.
        if item["same_baseline"]:
            counts["SAME_BASELINE_FINAL"]+=1
        elif item["baseline_lead"]:
            key="LEAD_CENSORED_LATER_BASELINE" if censored else "LATER_BASELINE"
            counts[key]+=1
            counts[key+"_LEAD_SUM"]+=item["baseline_lead"]
        else:
            counts["LEAD_CENSORED_NO_BASELINE" if censored else "NO_BASELINE_OBSERVED"]+=1

    def censor(self,s,reason):
        for item in self.active[s]:
            for h in item["pending"]:
                counts=self.counts[self._key(s,item,h)]
                counts["CENSORED_"+reason]+=1
                self._finish_lead(counts,item,censored=True)
                self._daily_outcome(s,item,h,"CENSORED_"+reason)
                self._paired_outcome(s,item,h,"CENSORED_"+reason)
        self.active[s].clear()
        self.episodes[s].clear()

    def observe(self,s,price,candidates,alerts,memory,quote_ok,uncertain=None,*,daily_view=None,microstructure=None):
        if uncertain:
            self.censor(s,uncertain)
            return
        # Advance before opening opportunities; entry tick is never an outcome.
        pending=[]
        for item in self.active[s]:
            side=1 if item["direction"]=="BUY" else -1
            item["samples"]+=1
            move=side*(price-item["price"])/item["risk"]
            item["mfe"]=max(item["mfe"],move)
            item["mae"]=max(item["mae"],-move)
            # Later baseline event must match pattern and be inside frozen
            # direct corridor. Still a contextual association, not a trade.
            if not item["same_baseline"] and not item["baseline_lead"]:
                for alert in alerts:
                    if (alert.get("status")=="TRIGGERED" and
                        alert.get("pattern")==item["pattern"] and
                        alert.get("direction")==item["direction"] and
                        side*(price-item["stop"])>0 and side*(item["limit"]-price)>=0):
                        item["baseline_lead"]=item["samples"]
                        break
            outcome=("INVALIDATION_FIRST" if side*(price-item["stop"])<=0 else
                     "TARGET_FIRST" if side*(price-item["target"])>=0 else None)
            for h in tuple(item["pending"]):
                if outcome or item["samples"]>=h:
                    c=self.counts[self._key(s,item,h)]
                    c[outcome or "NO_TOUCH"]+=1
                    self._daily_outcome(s,item,h,outcome or "NO_TOUCH_WITHIN_HORIZON")
                    self._paired_outcome(s,item,h,outcome or "NO_TOUCH_WITHIN_HORIZON")
                    c["MFE_SUM"]+=item["mfe"]
                    c["MAE_SUM"]+=item["mae"]
                    self._finish_lead(c,item,censored=False)
                    # Barrier-normalized outcome uses the actual stop distance.
                    # Wider stops do not receive the same +1R reward for an
                    # unchanged target. This is NOT a fill/return simulation.
                    if outcome:
                        c["BARRIER_R_SUM"]+=(item["target_distance"]/item["risk"]
                                             if outcome=="TARGET_FIRST" else -1.0)
                    # Actual observed displacement includes overshoot and
                    # horizon-end moves, never claims a fill at that price.
                    c["OBSERVED_TERMINAL_R_SUM"]+=move
                    c["INITIAL_RISK_UNITS_SUM"]+=item["risk"]/item["unit"]
                    item["pending"].remove(h)
            if item["pending"]:
                pending.append(item)
        self.active[s]=pending

        # Retire frozen corridors on every valid forward price observation,
        # including when the evaluator no longer emits that candidate.
        for (_,_,direction),old in self.episodes[s].items():
            side=1 if direction=="BUY" else -1
            if side*(price-old["stop"])<=0 or side*(price-old["limit"])>0:
                old["retired"]=True

        for variant in VARIANTS:
            for c in candidates:
                if c.get("pattern") not in self.patterns or c.get("direction") not in DIRECTIONS:
                    continue
                key=(variant,c["pattern"],c["direction"])
                old=self.episodes[s].get(key)
                if not quote_ok:
                    continue
                g=geometry(c,variant,price,memory)
                if g is None:
                    continue
                if old:
                    # One opportunity until structural retirement AND a
                    # materially different pivot and invalidation. No timer.
                    u=max(g["unit"],old["unit"])
                    if (not old["retired"] or abs(g["pivot"]-old["pivot"])<u or
                            abs(g["stop"]-old["stop"])<u):
                        continue
                if variant in LIQUIDITY_VARIANTS:
                    reason=liquidity_reason(c["direction"],memory,microstructure,
                        require_expansion=variant=="PATTERN_CONTEXT_EXPANSION_LIQUIDITY")
                    self.qualification[(s,*key)][reason]+=1
                    if reason!="QUALIFIED":
                        continue
                same=any(a.get("status")=="TRIGGERED" and a.get("pattern")==c["pattern"]
                         and a.get("direction")==c["direction"] for a in alerts)
                self.episodes[s][key]={**g,"retired":False}
                prior,month=frozen_geometry(daily_view,c["direction"])
                daily_labels=(("prior_range",prior),("month_range",month),("rejection",label(daily_view,c["direction"])))
                item={**g,"variant":variant,"daily_labels":daily_labels,"samples":0,"mfe":0.0,"mae":0.0,
                      "same_baseline":same,"baseline_lead":0,"pending":set(self.horizons)}
                if variant=="PATTERN_CONTEXT":
                    item["paired_filters"]=tuple((v,liquidity_reason(c["direction"],memory,microstructure,
                        require_expansion=v=="PATTERN_CONTEXT_EXPANSION_LIQUIDITY"))
                        for v in sorted(LIQUIDITY_VARIANTS))
                for h in self.horizons:
                    stats=self.counts[self._key(s,item,h)]
                    stats["OPPORTUNITY"]+=1
                    stats["SAME_OBSERVATION_BASELINE" if same else "WITHOUT_SAME_OBSERVATION_BASELINE"]+=1
                self.active[s].append(item)
        if len(self.active[s])>len(VARIANTS)*len(self.patterns)*2*max(self.horizons):
            raise ValueError("direct research pending bound exceeded")

    def _paired_report(self):
        rows=[]
        for (s,variant,p,d,h),buckets in sorted(self.paired_counts.items()):
            base=self.counts[(s,"PATTERN_CONTEXT",p,d,h)]
            accepted=buckets.get("QUALIFIED",Counter())
            rejected=Counter()
            for reason,counts in buckets.items():
                if reason!="QUALIFIED":
                    rejected.update(counts)
            combined=accepted+rejected
            expected=Counter({k:v for k,v in base.items()
                if k in ("TARGET_FIRST","INVALIDATION_FIRST","NO_TOUCH") or k.startswith("CENSORED_")})
            if "NO_TOUCH" in expected:
                expected["NO_TOUCH_WITHIN_HORIZON"]=expected.pop("NO_TOUCH")
            if combined!=expected or sum(combined.values())!=base["OPPORTUNITY"]:
                raise ValueError("paired filter outcome accounting mismatch")
            a,b,total=map(outcome_summary,(accepted,rejected,combined))
            def ratio(n,denominator):
                return n/denominator if denominator else None
            rows.append({"underlying":s,"filter":variant,"pattern":p,"direction":d,"horizon":h,
                "baseline":total,"accepted":a,"rejected":b,
                "opportunity_retention":ratio(a["total"],total["total"]),
                "target_retention":ratio(a["target_first"],total["target_first"]),
                "invalidation_exclusion":ratio(b["invalidation_first"],total["invalidation_first"]),
                "resolved_target_fraction_delta":(
                    a["target_first_fraction_of_resolved"]-total["target_first_fraction_of_resolved"]
                    if a["resolved"] and total["resolved"] else None),
                "reasons":{reason:outcome_summary(counts) for reason,counts in sorted(buckets.items())}})
        # Missing a populated baseline cohort is an accounting error, not a
        # zero-opportunity result. No silent omission of rejected opportunities.
        for (s,v,p,d,h),c in self.counts.items():
            if v=="PATTERN_CONTEXT" and c["OPPORTUNITY"]:
                for variant in LIQUIDITY_VARIANTS:
                    if (s,variant,p,d,h) not in self.paired_counts:
                        raise ValueError("missing paired filter cohort")
        return rows

    def report(self):
        for s in self.symbols:
            self.censor(s,"CAPTURE_ENDED")
        cohorts=[]
        for (s,v,p,d,h),c in self.counts.items():
            wins,losses,no_touch=c["TARGET_FIRST"],c["INVALIDATION_FIRST"],c["NO_TOUCH"]
            censored=sum(n for k,n in c.items() if k.startswith("CENSORED_"))
            resolved=wins+losses
            complete=resolved+no_touch
            if c["OPPORTUNITY"]!=complete+censored:
                raise ValueError("direct outcome accounting mismatch")
            if c["OPPORTUNITY"]!=c["SAME_OBSERVATION_BASELINE"]+c["WITHOUT_SAME_OBSERVATION_BASELINE"]:
                raise ValueError("direct baseline accounting mismatch")
            leads=c["LATER_BASELINE"]
            censored_leads=c["LEAD_CENSORED_LATER_BASELINE"]
            if c["SAME_BASELINE_FINAL"]!=c["SAME_OBSERVATION_BASELINE"] or (
                leads+censored_leads+c["NO_BASELINE_OBSERVED"]+c["LEAD_CENSORED_NO_BASELINE"]
                !=c["WITHOUT_SAME_OBSERVATION_BASELINE"]):
                raise ValueError("direct lead partition accounting mismatch")
            cohorts.append({"underlying":s,"variant":v,"pattern":p,"direction":d,"horizon":h,
                "opportunities":c["OPPORTUNITY"],"target_first":wins,"invalidation_first":losses,
                "no_touch":no_touch,"censored":censored,
                "same_observation_baseline":c["SAME_OBSERVATION_BASELINE"],
                "without_same_observation_baseline":c["WITHOUT_SAME_OBSERVATION_BASELINE"],
                "later_baseline":leads,"mean_lead_observations":c["LATER_BASELINE_LEAD_SUM"]/leads if leads else None,
                "censored_later_baseline":censored_leads,
                "mean_censored_lead_observations":c["LEAD_CENSORED_LATER_BASELINE_LEAD_SUM"]/censored_leads if censored_leads else None,
                "no_baseline_observed":c["NO_BASELINE_OBSERVED"],
                "censored_no_baseline":c["LEAD_CENSORED_NO_BASELINE"],
                "mean_resolved_barrier_r":c["BARRIER_R_SUM"]/resolved if resolved else None,
                "mean_observed_terminal_r":c["OBSERVED_TERMINAL_R_SUM"]/complete if complete else None,
                "mean_initial_risk_noise_units":c["INITIAL_RISK_UNITS_SUM"]/complete if complete else None,
                "target_first_fraction_of_resolved":wins/resolved if resolved else None,
                "mean_mfe_r":c["MFE_SUM"]/complete if complete else None,
                "mean_mae_r":c["MAE_SUM"]/complete if complete else None})
        daily=[]
        totals={}
        for (s,v,p,d,h,dimension,value),counts in sorted(self.daily_counts.items()):
            summary=outcome_summary(counts)
            daily.append({"underlying":s,"variant":v,"pattern":p,"direction":d,
                          "horizon":h,"dimension":dimension,"label":value,**summary})
            totals.setdefault((s,v,p,d,h,dimension),Counter()).update(counts)
        for key,c in self.counts.items():
            for dimension in ("prior_range","month_range","rejection"):
                observed=totals.get((*key,dimension),Counter())
                expected=Counter({k:v for k,v in c.items()
                    if k in ("TARGET_FIRST","INVALIDATION_FIRST","NO_TOUCH") or k.startswith("CENSORED_")})
                if "NO_TOUCH" in expected:
                    expected["NO_TOUCH_WITHIN_HORIZON"]=expected.pop("NO_TOUCH")
                if observed!=expected:
                    raise ValueError("direct historical cohort accounting mismatch")
        return {"research_only":True,"thresholds_predeclared":True,
                "historical_context_definition":"Frozen prior completed frame spot labels at opportunity; UNKNOWN when unavailable; no gate",
                "historical_cohorts":daily,
                "paired_filter_definition":"Same PATTERN_CONTEXT entry tick, geometry and horizon; eligibility frozen at entry; rejected paths retained; not independent variant execution",
                "paired_filter_outcomes":self._paired_report(),
                "liquidity_policy":"Known non-continuation, >=0.6 classified terminal volume, favorable flow, and quote/sweep/divergence proxy",
                "expansion_policy":"Simultaneous provisional RSI extreme, elevated and expanding BB width remembered until structural retirement",
                "qualification_counts_are_observations_not_independent_episodes":True,
                "liquidity_qualification":[{"underlying":s,"variant":v,"pattern":p,"direction":d,"reasons":dict(counts)}
                    for (s,v,p,d),counts in sorted(self.qualification.items())],
                "pattern_context":"remembered elevated volatility and RSI extreme",
                "buffer_definition":"0.5 noise unit extra stop distance, unchanged original target and no-chase",
                "target_definition":"one unbuffered frozen risk unit",
                "lead_definition":"First later same-pattern/direction baseline in corridor, only if absent at direct entry; completed and censored associations separate; not a matched trade",
                "risk_definition":"Resolved barrier outcome +target_distance/actual_stop_distance or -1; observed terminal displacement includes overshoot and horizon-end, excludes censored; no execution, fees or slippage simulation",
                "correlated_pattern_and_variant_outcomes_not_independent":True,
                "cohorts":cohorts}
