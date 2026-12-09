"""Detached VPT-X microstructure research. Snapshot proxies, not order events.

Only the already accepted futures quotes and classified intervals are used.
No live worker import, broker calls, time gates or trading side effects.
"""
from collections import Counter
from math import isfinite
from statistics import median

WINDOW = 32
TERMINAL = 8
FLOW_COVERAGE = .6


def _number(x):
    return type(x) in (int, float) and isfinite(x)


def _quote(row):
    b, a, bq, aq, p = (row.get(k) for k in ("bid","ask","bid_qty","ask_qty","price"))
    if not all(_number(x) for x in (b,a,bq,aq,p)):
        return None
    if not (p > 0 and 0 < b < a and bq > 0 and aq > 0 and (a-b)/p <= .001):
        return None
    return b,a,bq,aq


def snapshot_ofi(previous, current):
    """Best-quote change proxy, normalized by displayed depth."""
    x,y = _quote(previous),_quote(current)
    if x is None or y is None:
        return None
    b,a,bq,aq=x
    nb,na,nbq,naq=y
    raw = (nbq if nb>=b else 0)-(bq if nb<=b else 0)
    raw += (aq if na>=a else 0)-(naq if na<=a else 0)
    return raw / (bq+aq+nbq+naq)


def microprice_pressure(row):
    q = _quote(row)
    if q is None:
        return None
    b,a,bq,aq=q
    # Equivalent to twice weighted-midpoint displacement divided by spread.
    return (bq-aq)/(bq+aq)


def _flow(intervals):
    total = sum(t.get("volume_delta",0) for t in intervals)
    buys = sum(t.get("buy_volume",0) for t in intervals)
    sells = sum(t.get("sell_volume",0) for t in intervals)
    classified=buys+sells
    coverage=classified/total if total>0 else 0
    return (buys-sells, coverage) if classified>0 and FLOW_COVERAGE<=coverage<=1 else (None,coverage)


def features(rows, intervals):
    """Fixed-size causal suffix; missing quote/flow evidence stays unknown.

    The input intervals must represent consecutive rows in the same tape.
    A sweep is a terminal breach AND current reclaim of an earlier extreme;
    a low/high print alone is not a reversal. CVD is an inferred delta proxy.
    """
    rows=list(rows)[-WINDOW:]
    if len(rows)<WINDOW:
        return {}
    ticks=list(intervals)[-(WINDOW-1):]
    if len(ticks)!=len(rows)-1:
        return {}
    prices=[r["price"] for r in rows]
    if not all(_number(p) and p>0 for p in prices):
        return {}
    ref=prices[:-TERMINAL]
    tail=prices[-TERMINAL:]
    steps=[abs(b-a) for a,b in zip(ref,ref[1:]) if a!=b]
    unit=max(.05,median(steps) if steps else 0, prices[-1]*.000005)
    ofis=[snapshot_ofi(a,b) for a,b in zip(rows[-TERMINAL-1:-1],rows[-TERMINAL:])]
    micro=[microprice_pressure(r) for r in rows[-TERMINAL:]]
    book_ready=all(x is not None for x in ofis+micro)
    flow,coverage=_flow(ticks[-TERMINAL:])
    result={}
    for direction,side in (("BUY",1),("SELL",-1)):
        rp=[side*p for p in ref]
        tp=[side*p for p in tail]
        ref_i=min(range(len(rp)),key=lambda i:rp[i])
        ext_i=len(ref)+min(range(len(tp)),key=lambda i:tp[i])
        extreme=side*prices[ext_i]
        reference=rp[ref_i]
        current=tp[-1]
        breached=extreme < reference-unit*.5
        reclaimed=breached and current>=reference
        # Delta from prior extremum to new extremum, without the rebound.
        between,cov=_flow(ticks[ref_i:ext_i])
        divergence=(side*between>0 if between is not None and breached else
                    False if between is not None else None)
        book=(side*sum(ofis)>0 and side*sum(micro)>0 and side*micro[-1]>0
              if book_ready else None)
        adverse_move=tp[0]-current
        continuation=(bool(current<reference-unit*.5 and adverse_move>=unit and side*flow<0)
                      if flow is not None else None)
        previous_velocity=(rp[-1]-rp[max(0,len(rp)-TERMINAL)])/max(1,TERMINAL-1)
        terminal_velocity=(tp[-1]-tp[0])/max(1,TERMINAL-1)
        result[direction]={"reference":side*reference,"extreme":side*extreme,
            "unit":unit,"sweep_reclaim":reclaimed,"cvd_divergence_proxy":divergence,
            "cvd_segment_coverage":cov,"quote_pressure_agreement":book,
            "ofi_mean":sum(ofis)/len(ofis) if book_ready else None,
            "microprice_pressure":micro[-1] if book_ready else None,
            "continuation":continuation,"terminal_flow_coverage":coverage,
            "terminal_flow_favorable":side*flow>0 if flow is not None else None,
            "velocity_recovery":previous_velocity<0 and terminal_velocity>previous_velocity}
    return result


def qualify(candidate, direction, price, previous, evidence, ordinary):
    """Compare two research routes without changing the existing live trigger."""
    if not evidence or evidence.get("continuation") is not False:
        return None
    if candidate.get("direction")!=direction or previous is None:
        return None
    # OFI and microprice share one quote evidence family; don't double count.
    if ordinary is not None and (evidence.get("quote_pressure_agreement") is True or
                                 evidence.get("cvd_divergence_proxy") is True or
                                 evidence.get("sweep_reclaim") is True):
        return {**ordinary,"route":"ENRICHED_ANTICIPATION"}
    if candidate.get("pattern")!="SWING_EXHAUSTION" or candidate.get("status") not in {"WATCH","ARMED","MISSED"}:
        return None
    p=candidate.get("opportunity_pressure") or {}
    comp=candidate.get("opportunity_components") or {}
    side=1 if direction=="BUY" else -1
    if not (evidence.get("sweep_reclaim") and evidence.get("quote_pressure_agreement") is True
            and evidence.get("terminal_flow_favorable") is True
            and comp.get("adverse_impulse") and p.get("absorption") and p.get("failed_continuation")
            and p.get("micro_flow_coverage",0)>=FLOW_COVERAGE
            and p.get("latest_favorable_volume",0)>p.get("latest_adverse_volume",0)
            and side*(price-previous)>0):
        return None
    unit=evidence["unit"]
    invalidation=evidence["extreme"]-side*unit
    risk=side*(price-invalidation)
    # Freeze a sweep-specific no-chase corridor. Defaults are uncalibrated.
    if not (0<risk<=4*unit and side*(price-evidence["reference"])<=2*unit):
        return None
    return {"direction":direction,"pattern":candidate["pattern"],"price":price,
            "risk":risk,"invalidation":invalidation,"route":"SWEEP_RECLAIM"}


class MicrostructureStudy:
    """One outcome per directional context episode; never emits a live alert."""
    def __init__(self,symbols,horizon,*,policy=None):
        self.horizon=horizon
        self.policy=policy
        self.episode_key=getattr(policy,"episode_key","meta_emitted") if policy is not None else "microstructure_emitted"
        self.policy_name=getattr(policy,"name","MULTISCALE_AUCTION") if policy is not None else "MICROSTRUCTURE_BASELINE"
        self.active={s:[] for s in symbols}
        self.counts={s:Counter() for s in symbols}
        self.context_counts={s:Counter() for s in symbols}

    def censor(self,symbol,reason):
        for item in self.active[symbol]:
            self.counts[symbol][item["route"]+":"+item["direction"]+":CENSORED_"+reason]+=1
            self._context_outcome(symbol,item,"CENSORED_"+reason)
        self.active[symbol].clear()
        if self.policy is not None:
            self.policy.reset(symbol)

    def observe(self,symbol,price,previous,memory,candidates,alerts,evidence,ordinary_candidate):
        counts=self.counts[symbol]
        if self.policy is not None:
            evidence=self.policy.observe(symbol,price,evidence)
        pending=[]
        for item in self.active[symbol]:
            item["samples"]+=1
            side=1 if item["direction"]=="BUY" else -1
            move=side*(price-item["price"])/item["risk"]
            item["mfe_r"]=max(item["mfe_r"],move)
            item["mae_r"]=max(item["mae_r"],-move)
            outcome=("INVALIDATION_FIRST" if side*(price-item["invalidation"])<=0 else "TARGET_FIRST" if move>=1 else
                     "NO_TOUCH" if item["samples"]>=self.horizon else None)
            key=item["route"]+":"+item["direction"]
            if not item["baseline_seen"] and any(a["status"]=="TRIGGERED" and a["direction"]==item["direction"] for a in alerts):
                counts[key+":LATER_BASELINE"]+=1
                counts[key+":LEAD_OBSERVATIONS_TOTAL"]+=item["samples"]
                item["baseline_seen"]=True
            if outcome:
                counts[key+":"+outcome]+=1
                self._context_outcome(symbol,item,outcome)
                counts[key+":MFE_R_SUM"]+=item["mfe_r"]
                counts[key+":MAE_R_SUM"]+=item["mae_r"]
            else:
                pending.append(item)
        self.active[symbol]=pending
        for direction,episode in memory.items():
            if episode.get(self.episode_key):
                continue
            e=evidence.get(direction,{})
            if not e:
                counts[direction+":FEATURES_UNAVAILABLE"]+=1
                continue
            if e.get("continuation") is True:
                counts[direction+":CONTINUATION_BLOCKED_OBSERVATION"]+=1
                continue
            if any(a["status"]=="TRIGGERED" and a["direction"]==direction for a in alerts):
                continue
            options=[x for c in candidates if (x:=qualify(c,direction,price,previous,e,
                                       ordinary_candidate(c,direction,price,previous))) is not None]
            if not options:
                continue
            # Predeclared preference for original anticipatory route if both
            # qualify, rather than double-counting one market episode.
            item=min(options,key=lambda x:(x["route"]!="ENRICHED_ANTICIPATION",x["risk"],x["pattern"]))
            if self.policy is not None and not self.policy.gate(symbol,direction,e):
                continue
            episode[self.episode_key]=True
            counts[item["route"]+":"+direction+":OPPORTUNITY"]+=1
            context=e.get("market_context") or {}
            item={**item,"samples":0,"baseline_seen":False,"mfe_r":0.0,"mae_r":0.0,
                  "context_labels":tuple((k,context.get(k,"UNKNOWN")) for k in ("relation","location","oi_state"))}
            self._context_outcome(symbol,item,"OPPORTUNITY")
            self.active[symbol].append(item)

    def _context_outcome(self,symbol,item,outcome):
        for family,label in item.get("context_labels",()):
            self.context_counts[symbol][":".join((item["direction"],family,label,outcome))]+=1

    def report(self):
        for s in self.active:
            self.censor(s,"CAPTURE_ENDED")
        return {"research_only":True,"snapshot_proxy_only":True,"window_observations":WINDOW,
                "policy":self.policy_name,
                "market_context_outcomes":{s:dict(c) for s,c in self.context_counts.items()},
                "policy_qualification":self.policy.report() if self.policy is not None else None,
                "outcome_horizon_forward_observations":self.horizon,
                "target":"first forward price reaching +1 frozen invalidation-distance unit",
                "lead_definition":"later same-direction live entry before or at resolution, not a matched trade",
                "symbols":{s:dict(c) for s,c in self.counts.items()},
                "cohorts":[self._cohort(s,route,direction) for s in self.counts
                           for route in ("ENRICHED_ANTICIPATION","SWEEP_RECLAIM")
                           for direction in ("BUY","SELL")]}

    def _cohort(self,symbol,route,direction):
        c=self.counts[symbol]
        key=route+":"+direction+":"
        wins,losses=c[key+"TARGET_FIRST"],c[key+"INVALIDATION_FIRST"]
        no_touch=c[key+"NO_TOUCH"]
        resolved=wins+losses
        completed=resolved+no_touch
        censored=sum(v for k,v in c.items() if k.startswith(key+"CENSORED_"))
        emitted=c[key+"OPPORTUNITY"]
        if emitted!=completed+censored:
            raise ValueError("microstructure outcome accounting mismatch")
        leads=c[key+"LATER_BASELINE"]
        return {"underlying":symbol,"route":route,"direction":direction,
                "opportunities":emitted,"target_first":wins,"invalidation_first":losses,
                "no_touch":no_touch,"censored":censored,
                "target_first_fraction_of_resolved":wins/resolved if resolved else None,
                "mean_mfe_r":c[key+"MFE_R_SUM"]/completed if completed else None,
                "mean_mae_r":c[key+"MAE_R_SUM"]/completed if completed else None,
                "mean_lead_observations":c[key+"LEAD_OBSERVATIONS_TOTAL"]/leads if leads else None}
