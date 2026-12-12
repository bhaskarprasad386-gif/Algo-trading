"""Observed-outcome metrics, never used by the live positioning engine."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from math import isfinite
from .live_engine import key, num

NS = 1_000_000_000
HORIZONS = (30,60,180)
MAX_PENDING = 256  # per index; saturation censored and visible


def avg(total,count):
    return round(total/count,6) if count else None


def ratio(n,d):
    return round(n/d,6) if d else None


def quote(row,side):
    bid,ask = num(row.get("bid")),num(row.get("ask"))
    return (ask if side==1 else bid) if bid is not None and ask is not None and 0<bid<=ask else None


@dataclass
class Window:
    horizon: int
    start: int
    side: int
    price: float
    risk: float
    cost: float | None
    samples: int = 0
    last: int = 0
    mfe: float = 0.
    mae: float = 0.
    end_move: float = 0.
    first_touch: str = "NEITHER"
    first_touch_stamp: int | None = None
    entry: float | None = None
    exit: float | None = None
    entry_stamp: int | None = None
    exit_stamp: int | None = None

    @property
    def deadline(self):
        return self.start+self.horizon*NS

    def observe(self,row):
        stamp,p = key(row)[0],float(row["price"])
        if stamp <= self.start or stamp > self.deadline:
            return
        self.samples += 1
        self.last = stamp
        move = self.side*(p-self.price)
        self.mfe = max(self.mfe,move)
        self.mae = max(self.mae,-move)
        self.end_move = move
        if self.first_touch == "NEITHER":
            if move >= self.risk:
                self.first_touch = "TARGET_FIRST"
                self.first_touch_stamp = stamp
            elif move <= -self.risk:
                self.first_touch = "STOP_FIRST"
                self.first_touch_stamp = stamp
        # Conservative chronological quote path: enter on first later
        # executable quote, exit on a strictly later quote within horizon.
        # No fill or cost assumed when quote evidence missing.
        if self.entry is None:
            self.entry=quote(row,self.side)
            if self.entry is not None:self.entry_stamp=stamp
        elif stamp>self.entry_stamp:
            out=quote(row,-self.side)
            if out is not None:self.exit,self.exit_stamp=out,stamp

    def result(self,complete,reason):
        if not complete or not self.samples:
            return {"status":"CENSORED","reason":reason if not complete else "NO_IN_WINDOW_OBSERVATION"}
        net = (self.side*(self.exit-self.entry)-self.cost
               if self.exit is not None and self.cost is not None else None)
        return {"status":"COMPLETE","outcome":self.first_touch,"mfe_points":self.mfe,
                "mae_points":self.mae,"mfe_r":self.mfe/self.risk,"mae_r":self.mae/self.risk,
                "end_move_points":self.end_move,"samples":self.samples,
                "first_touch_offset_seconds":(self.first_touch_stamp-self.start)/NS if self.first_touch_stamp else None,
                "last_offset_seconds":(self.last-self.start)/NS,
                "hypothetical_net_points":net,
                "quote_path_observed":self.entry is not None and self.exit is not None,
                "exit_offset_seconds":(self.exit_stamp-self.start)/NS if self.exit_stamp else None}


@dataclass
class Aggregate:
    counts: Counter = field(default_factory=Counter)
    sums: Counter = field(default_factory=Counter)

    def add(self,result):
        self.counts["total"] += 1
        if result["status"] != "COMPLETE":
            self.counts["censored"] += 1
            self.counts["censor_"+result["reason"]] += 1
            return
        self.counts["complete"] += 1
        self.counts[result["outcome"].lower()] += 1
        if result["quote_path_observed"]:self.counts["quote_paths"]+=1
        for name in ("mfe_points","mae_points","mfe_r","mae_r","end_move_points","samples","last_offset_seconds"):
            self.sums[name]+=result[name]
        if result["hypothetical_net_points"] is not None:
            self.counts["net_samples"]+=1
            self.sums["hypothetical_net_points"]+=result["hypothetical_net_points"]
            self.sums["exit_offset_seconds"]+=result["exit_offset_seconds"]

    def report(self):
        c=self.counts
        n=c["complete"]
        return {**{k:c[k] for k in ("total","complete","censored","target_first","stop_first","neither","quote_paths","net_samples")},**dict(c),"precision_target_first":ratio(c["target_first"],n),
                "non_target_rate":ratio(c["stop_first"]+c["neither"],n),
                "stop_first_rate":ratio(c["stop_first"],n),
                **{"mean_"+k:avg(self.sums[k],n) for k in
                   ("mfe_points","mae_points","mfe_r","mae_r","end_move_points","samples","last_offset_seconds")},
                "hypothetical_expectancy_points":avg(self.sums["hypothetical_net_points"],c["net_samples"]),
                "mean_quote_exit_offset_seconds":avg(self.sums["exit_offset_seconds"],c["net_samples"])}


class MoveBucket:
    """Independent first crossing of a fixed price fraction in a source bucket."""
    def __init__(self,row,bps):
        self.bucket=key(row)[0]//(180*NS)
        self.price=float(row["price"])
        self.threshold=self.price*bps/10000
        self.start=key(row)[0]
        self.alerts={stage:{1:None,-1:None} for stage in ("PRE_IMPULSE","TRIGGERED")}
        self.direction=0
        self.cross_stamp=None
        self.detected={}
        self.samples=1
        self.last=self.start

    def observe(self,row):
        self.samples+=1
        self.last=key(row)[0]
        if self.direction:return
        stamp=key(row)[0]
        change=float(row["price"])-self.price
        if abs(change)>=self.threshold:
            self.direction=1 if change>0 else -1
            self.cross_stamp=stamp
            self.detected={stage:(prior is not None and prior<stamp)
                           for stage,by_side in self.alerts.items() for prior in [by_side[self.direction]]}

    def event(self,event):
        if event["state"] in self.alerts:
            side=1 if event["direction"]=="BULLISH" else -1
            if self.alerts[event["state"]][side] is None:
                self.alerts[event["state"]][side]=event["source_ns"]


class Research:
    def __init__(self,*,cost=None,move_bps=5.,holdout_from=None,trace=None):
        if cost is not None and (not isfinite(cost) or cost<0 or cost>1e4):
            raise ValueError("invalid explicit round-trip research cost")
        if not isfinite(move_bps) or not .1<=move_bps<=1000:
            raise ValueError("move_bps must be within 0.1–1000")
        self.cost,self.move_bps,self.holdout_from=cost,move_bps,holdout_from
        self.trace=trace
        self.trace_count=0
        self.pending=defaultdict(list)
        self.watch={}
        self.buckets={}
        self.metrics=defaultdict(Aggregate)
        self.watches=defaultdict(Counter)
        self.moves=defaultdict(Counter)
        self.events=Counter()
        self.overflow=0

    def split(self,day):
        return "ALL" if self.holdout_from is None else "HOLDOUT" if day>=self.holdout_from else "DEVELOPMENT"

    def groups(self,event,regime):
        split=self.split(event["session_date"])
        symbol=event["underlying"]
        score=min(9,int(event["score"]//10))
        groups=((split,symbol,"ALL"),(split,symbol,"POSITIONING:"+(event["positioning"] or "OI_PENDING")),
                (split,symbol,"REGIME:"+regime),(split,symbol,f"SCORE:{score*10}-{(score+1)*10}"))
        if "daily_geometry" in event:
            from app.scanner.vptx_daily_research import GEOMETRY_LABELS, MONTH_LABELS
            prior,month=event["daily_geometry"],event.get("month_geometry")
            if prior not in GEOMETRY_LABELS or month not in MONTH_LABELS:
                raise ValueError("unrecognized historical context cohort")
            groups+=((split,symbol,"DAILY:"+prior),(split,symbol,"MONTH:"+month))
        return groups

    def _trace(self,record):
        self.trace_count+=1
        if self.trace is not None:self.trace(record)

    def _done(self,item,complete,reason):
        groups,event_id,w=item
        result=w.result(complete,reason)
        for group in groups:self.metrics[(*group,w.horizon)].add(result)
        self._trace({"type":"OUTCOME","event_id":event_id,"horizon_seconds":w.horizon,"groups":groups,**result})

    def _bucket_done(self,symbol,complete):
        entry=self.buckets.pop(symbol,None)
        if entry is None:return
        group,b=entry
        c=self.moves[group]
        complete=complete and b.last>b.start
        self._trace({"type":"REFERENCE_WINDOW","split":group[0],"underlying":symbol,
                     "first_source_ns":b.start,"last_source_ns":b.last,"price":b.price,
                     "threshold_points":b.threshold,"samples":b.samples,
                     "status":"COMPLETE" if complete else "CENSORED",
                     "cross_source_ns":b.cross_stamp,
                     "direction":"BULLISH" if b.direction==1 else "BEARISH" if b.direction==-1 else None,
                     "detected":b.detected})
        if not complete:
            c["censored_windows"]+=1;return
        c["complete_windows"]+=1
        if b.direction:
            c["reference_moves"]+=1
            c["bullish_moves" if b.direction==1 else "bearish_moves"]+=1
            for state,detected in b.detected.items():
                c[state+"_detected" if detected else state+"_missed"]+=1

    def observe(self,symbol,row,day):
        # Called strictly before emitting the signal at this observation.
        stamp=key(row)[0]
        keep=[]
        for item in self.pending[symbol]:
            _,_,w=item
            w.observe(row)
            if stamp>w.deadline:self._done(item,True,"")
            else:keep.append(item)
        self.pending[symbol]=keep
        entry=self.buckets.get(symbol)
        bucket=stamp//(180*NS)
        if entry and entry[1].bucket!=bucket:
            self.moves[entry[0]]["empty_intermediate_windows"]+=max(0,bucket-entry[1].bucket-1)
            self._bucket_done(symbol,True)
            entry=None
        if entry:entry[1].observe(row)
        else:self.buckets[symbol]=((self.split(day),symbol),MoveBucket(row,self.move_bps))

    def event(self,event,regime):
        symbol,state=event["underlying"],event["state"]
        split=self.split(event["session_date"])
        self.events[(split,symbol,state)]+=1
        self._trace({"type":"SIGNAL","split":split,"market_regime":regime,**event})
        group=(split,symbol)
        c=self.watches[group]
        # Regime and OI labels are anchored on actual emitted events.
        if state=="PRE_IMPULSE":
            self._watch_end(symbol,"REPLACED")
            self.watch[symbol]=(group,event["setup_id"],event["source_ns"])
            c["armed"]+=1
        elif state in ("TRIGGERED","INVALIDATED","MISSED"):
            previous=self.watch.get(symbol)
            if previous and previous[1]==event["setup_id"]:
                self.watch.pop(symbol)
                c[state.lower()]+=1
                if state=="TRIGGERED":
                    c["lead_seconds_sum"]+=(event["source_ns"]-previous[2])/NS
        if state=="TRIGGERED":
            side=1 if event["direction"]=="BULLISH" else -1
            p=event["price"]
            risk=side*(p-event["invalidation_level"])
            if risk<=0:raise ValueError("invalid replay risk geometry")
            groups=self.groups(event,regime)
            for h in HORIZONS:
                item=(groups,event["event_id"],Window(h,event["source_ns"],side,p,risk,self.cost))
                if len(self.pending[symbol])>=MAX_PENDING:
                    self.overflow+=1
                    self._done(item,False,"CAPACITY")
                else:self.pending[symbol].append(item)
        entry=self.buckets.get(symbol)
        if entry:entry[1].event(event)

    def _watch_end(self,symbol,reason):
        prior=self.watch.pop(symbol,None)
        if prior:self.watches[prior[0]]["censored_"+reason]+=1

    def fence(self,symbol,reason):
        for item in self.pending.pop(symbol,[]):self._done(item,False,reason)
        self._watch_end(symbol,reason)
        self._bucket_done(symbol,False)

    def finish(self):
        for symbol in ("NIFTY","BANKNIFTY"):self.fence(symbol,"END_OF_CORPUS")
        watches=[]
        for (split,symbol),c in sorted(self.watches.items()):
            if not c:continue
            resolved=c["triggered"]+c["invalidated"]+c["missed"]
            watches.append({"split":split,"symbol":symbol,**{k:c[k] for k in ("armed","triggered","invalidated","missed")},
                            **{k:v for k,v in c.items() if k!="lead_seconds_sum"},
                            "conversion":ratio(c["triggered"],resolved),
                            "mean_lead_seconds":avg(c["lead_seconds_sum"],c["triggered"])})
        moves=[]
        for (split,symbol),c in sorted(self.moves.items()):
            moves.append({"split":split,"symbol":symbol,**{k:c[k] for k in ("complete_windows","censored_windows","reference_moves","bullish_moves","bearish_moves","empty_intermediate_windows",
                                          "PRE_IMPULSE_detected","PRE_IMPULSE_missed","TRIGGERED_detected","TRIGGERED_missed")},**dict(c),
                          **{stage+"_recall":ratio(c[stage+"_detected"],c["reference_moves"])
                             for stage in ("PRE_IMPULSE","TRIGGERED")}})
        return {"events":[{"split":s,"symbol":u,"stage":st,"count":n} for (s,u,st),n in sorted(self.events.items())],
                "early_watches":watches,"reference_moves":moves,
                "trigger_outcomes":[{"split":s,"symbol":u,"group":g,"horizon_seconds":h,**v.report()}
                                    for (s,u,g,h),v in sorted(self.metrics.items())],
                "outcome_capacity_censored":self.overflow,"trace_records":self.trace_count}
