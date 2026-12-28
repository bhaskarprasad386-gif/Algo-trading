"""Bounded option corroboration from the existing IV sampler projection.

Quote, OI and broker IV have independent source identities. These are sampled
context (not raw tick coverage); OI is never interpreted as aggressor intent.
No wall time, synchronization tolerance, or expiry TTL participates in scores.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

from bisect import bisect_left
from math import isclose
from .live_engine import num, clip, _source_day
from .option_projection import OPTION_SOURCE, STREAMS

SERIES_CAPACITY = 24
CONTEXT_CAPACITY = 12
MIN_PAIRS = 3
BOOST_CAP = 8.


def stamp(value):
    return value if type(value) is int and 0 < value < 10**20 else None


def day(value):
    return _source_day((value//10**9+19800)//86400)


class Series:
    def __init__(self, compress=False):
        self.rows = []
        self.compress = compress

    def insert(self, source_ns, value):
        source_ns, value = stamp(source_ns), num(value)
        if source_ns is None or value is None or value < 0:
            return False
        rows = self.rows
        i = bisect_left(rows,(source_ns,-1.))
        entry = (source_ns,value)
        if i<len(rows) and rows[i][0]==source_ns:
            if rows[i]==entry:
                return False
            rows[i]=entry
        else:
            rows.insert(i,entry)
        if self.compress:
            # Preserve the first and tail of identical OI runs, not thousands
            # of repeated cached OI prints. A late insert remains source ordered.
            compact = []
            for r in rows:
                if len(compact)>1 and compact[-1][1]==compact[-2][1]==r[1]:
                    compact[-1]=r
                else:
                    compact.append(r)
            rows=compact
        self.rows=rows[-SERIES_CAPACITY:]
        return True

    def acceleration(self):
        if len(self.rows)<3:
            return None
        rows=self.rows
        if self.compress:
            # Acceleration uses distinct OI run anchors, not repeated prints.
            anchors=[]
            for row in rows:
                if not anchors or anchors[-1][1]!=row[1]:
                    anchors.append(row)
            rows=anchors
        if len(rows)<3:
            return None
        a,b,c=rows[-3:]
        dt1=(b[0]-a[0])/1e9
        dt2=(c[0]-b[0])/1e9
        if min(dt1,dt2)<=0:
            return None
        return ((c[1]-b[1])/dt2-(b[1]-a[1])/dt1)/dt2

    def change(self):
        if len(self.rows)<2:
            return None
        last=self.rows[-1]
        prev=self.rows[-2]
        if self.compress:
            j=len(self.rows)-1
            while j>0 and self.rows[j-1][1]==last[1]:
                j-=1
            if j==0:
                return None
            last=self.rows[j]
            j-=1
            while j>0 and self.rows[j-1][1]==self.rows[j][1]:
                j-=1
            prev=self.rows[j]
        elapsed=(last[0]-prev[0])/1e9
        if elapsed<=0:
            return None
        delta=last[1]-prev[1]
        return {"value":last[1],"previous":prev[1],"delta":delta,
                "velocity":delta/elapsed,"source_ns":last[0],"previous_ns":prev[0]}


class Contract:
    def __init__(self):
        self.mark=Series()
        self.ltp=Series()
        self.oi=Series(compress=True)
        self.iv=Series()
        self.volume=Series()
        self.quote_ns=None
        self.metric_day=None
        self.price_basis=None

    def ingest(self, row):
        q=stamp(row.get("source_timestamp_ns"))
        if q is None:
            return
        current_day=day(q)
        if current_day is None:
            return
        if self.metric_day is None or current_day>self.metric_day:
            self.__init__()
            self.metric_day=current_day
        elif current_day!=self.metric_day:
            # Trading-date identity, not an observation-age threshold.
            return
        mark,ltp=num(row.get("mark")),num(row.get("ltp"))
        if mark is not None and mark>0:
            self.mark.insert(q,mark)
        if ltp is not None and ltp>0:
            self.ltp.insert(q,ltp)
        if self.quote_ns is None or q>=self.quote_ns:
            self.quote_ns=q
            self.price_basis="MARK" if mark is not None and mark>0 else "LTP" if ltp is not None and ltp>0 else None
        oi_ns=stamp(row.get("oi_timestamp_ns"))
        if oi_ns is not None and day(oi_ns)==current_day:
            self.oi.insert(oi_ns,row.get("oi"))
        native_iv=num(row.get("iv"))
        iv_ns=stamp(row.get("iv_timestamp_ns"))
        if (row.get("iv_source")=="ANGEL_ONE" and native_iv is not None and 0<native_iv<=500
                and iv_ns is not None and day(iv_ns)==current_day):
            self.iv.insert(iv_ns,native_iv)
        self.volume.insert(q,row.get("volume"))

    def premium(self):
        return self.mark.change() if self.price_basis=="MARK" else self.ltp.change() if self.price_basis=="LTP" else None


def _roster(symbol, chain):
    _, expiry_type, count=STREAMS[symbol]
    expiry=chain.get("expiry")
    if (not isinstance(expiry,str) or not expiry or len(expiry)>32
            or not locked_option_expiry_type_allowed(symbol, chain.get("expiry_type"))):
        raise ValueError("expiry identity")
    atm,step=num(chain.get("atm")),num(chain.get("strike_step"))
    if atm is None or step is None or min(atm,step)<=0:
        raise ValueError("ATM identity")
    rows=chain.get("contracts")
    samples=chain.get("samples")
    if not isinstance(rows,list) or len(rows)!=count or not isinstance(samples,list) or len(samples)>count:
        raise ValueError("roster length")
    tokens={}
    pairs={}
    for raw in rows:
        if not isinstance(raw,dict):
            raise ValueError("contract identity")
        token,side,strike=raw.get("token"),raw.get("side"),num(raw.get("strike"))
        if (not isinstance(token,str) or not token or len(token)>64 or token in tokens or
                not isinstance(side,str) or side not in {"CE","PE"} or strike is None or strike<=0):
            raise ValueError("contract identity")
        grid=(strike-atm)/step
        if not isclose(grid,round(grid),abs_tol=1e-7) or abs(round(grid))>(count//2-1)//2:
            raise ValueError("strike window")
        tokens[token]=(strike,side)
        pair=pairs.setdefault(strike,{})
        if side in pair:
            raise ValueError("duplicate strike side")
        pair[side]=token
    if len(pairs)!=count//2 or any(set(p)!={"CE","PE"} for p in pairs.values()):
        raise ValueError("CE/PE match")
    seen=set()
    for row in samples:
        if not isinstance(row,dict) or not isinstance(row.get("token"),str) or row["token"] not in tokens or row["token"] in seen:
            raise ValueError("sample token identity")
        seen.add(row["token"])
    return expiry,atm,step,tokens,pairs


class OptionChain:
    def __init__(self,symbol):
        self.symbol=symbol
        self.expiry=None
        self.atm=None
        self.roster={}
        self.contracts={}
        self.contexts=[]
        self.status="WAITING"
        self.calculations=0
        self.last_frame=None

    def disable(self,status,*,clear=False):
        changed=self.status!=status
        self.status=status
        if clear:
            self.last_frame=None
            self.expiry=self.atm=None
            self.roster={}
            self.contracts={}
            self.contexts=[]
        return changed

    def ingest(self, chain):
        if not isinstance(chain,dict):
            return self.disable("INVALID_PROJECTION",clear=True)
        state=chain.get("status")
        if state!="CAPTURED":
            if state=="BUSY":
                return self.disable("BUSY_IDENTITY_UNVERIFIED")
            return self.disable(state if isinstance(state,str) and state in {"DETACHED","WAITING","INVALID_ROSTER"} else "INVALID_PROJECTION",clear=True)
        # The preceding validated frame is immutable and retained by the
        # consumer. Skip pair/roster work for unchanged heartbeat payloads.
        if chain==self.last_frame and self.status in {"CALCULATED","WARMING_UP","WAITING_FOR_OBSERVATIONS"}:
            return False
        try:
            expiry,atm,step,roster,pairs=_roster(self.symbol,chain)
        except (ValueError,TypeError,KeyError,OverflowError):
            return self.disable("INVALID_ROSTER",clear=True)
        self.last_frame=chain
        changed_roster=self.expiry!=expiry or self.roster!=roster
        if changed_roster:
            # Retain only overlapping exact identities within the same expiry.
            self.contracts={t:self.contracts[t] for t,identity in roster.items()
                            if self.expiry==expiry and self.roster.get(t)==identity and t in self.contracts}
            self.contexts=[]
        self.expiry,self.atm,self.roster=expiry,atm,roster
        observed={row["token"] for row in chain["samples"]}
        for row in chain["samples"]:
            self.contracts.setdefault(row["token"],Contract()).ingest(row)
        # An explicitly empty/partial sampler projection is not an age gate.
        # Retain histories, but only current reported contracts contribute.
        context=self.aggregate(pairs,step,observed)
        self.calculations+=1
        # No old option context can be applied after the roster identity changed.
        self.status=("CALCULATED" if any(context[k]>=MIN_PAIRS for k in ("premium_pairs","iv_pairs","oi_pairs"))
                     else "WARMING_UP" if context["source_ns"] else "WAITING_FOR_OBSERVATIONS")
        if not context["source_ns"]:
            self.contexts=[]
        else:
            # The cached aggregate is causal w.r.t. futures source frontier.
            i=bisect_left([c["source_ns"] for c in self.contexts],context["source_ns"])
            if i<len(self.contexts) and self.contexts[i]["source_ns"]==context["source_ns"]:
                self.contexts[i]=context
            else:
                self.contexts.insert(i,context)
            self.contexts=self.contexts[-CONTEXT_CAPACITY:]
        return True

    def aggregate(self,pairs,step,observed):
        # Only compare contracts from the *same observed source session*.
        dated=[c.metric_day for token,c in self.contracts.items() if token in observed and c.metric_day]
        session=max(dated,default=None)
        source_ns=0
        premium_weight=iv_weight=0.
        premium_tilt=iv_tilt=0.
        premium_pairs=iv_pairs=oi_pairs=volume_pairs=accel_pairs=0
        ce_iv=pe_iv=ce_iv_accel=pe_iv_accel=ce_volume=pe_volume=0.
        ce_oi=pe_oi=ce_velocity=pe_velocity=0.
        ce_oi_accel=pe_oi_accel=0.
        oi_accel_pairs=0
        ce_prior=ce_now=pe_prior=pe_now=0.
        ce_prior_strike=ce_now_strike=pe_prior_strike=pe_now_strike=0.
        for strike,pair in pairs.items():
            if not all(token in observed for token in pair.values()):
                continue
            ce,pe=(self.contracts.get(pair[x]) for x in ("CE","PE"))
            if ce is None or pe is None or ce.metric_day!=session or pe.metric_day!=session:
                continue
            w=1/(1+abs(strike-self.atm)/step)
            source_ns=max(source_ns,ce.quote_ns or 0,pe.quote_ns or 0)
            cp,pp=ce.premium(),pe.premium()
            if cp and pp and cp["previous"]>0 and pp["previous"]>0:
                # Bounded signed relative premium change; no trade-side claims.
                val=(cp["delta"]/cp["previous"]-pp["delta"]/pp["previous"])/.10
                premium_tilt+=w*max(-1.,min(1.,val))
                premium_weight+=w
                premium_pairs+=1
            ci,pi=ce.iv.change(),pe.iv.change()
            if ci and pi:
                iv_tilt+=w*max(-1.,min(1.,(ci["delta"]-pi["delta"])/2))
                iv_weight+=w
                iv_pairs+=1
                ce_iv+=ci["delta"];pe_iv+=pi["delta"]
                ca,pa=ce.iv.acceleration(),pe.iv.acceleration()
                if ca is not None and pa is not None:
                    accel_pairs+=1;ce_iv_accel+=ca;pe_iv_accel+=pa
                source_ns=max(source_ns,ci["source_ns"],pi["source_ns"])
            cv,pv=ce.volume.change(),pe.volume.change()
            if cv and pv and cv["delta"]>=0 and pv["delta"]>=0:
                volume_pairs+=1;ce_volume+=cv["delta"];pe_volume+=pv["delta"]
            co,po=ce.oi.change(),pe.oi.change()
            if co and po:
                oi_pairs+=1
                ce_oi+=co["delta"];pe_oi+=po["delta"]
                ce_velocity+=co["velocity"];pe_velocity+=po["velocity"]
                ca,pa=ce.oi.acceleration(),pe.oi.acceleration()
                if ca is not None and pa is not None:
                    oi_accel_pairs+=1;ce_oi_accel+=ca;pe_oi_accel+=pa
                ce_prior+=co["previous"];ce_now+=co["value"];pe_prior+=po["previous"];pe_now+=po["value"]
                ce_prior_strike+=strike*co["previous"];ce_now_strike+=strike*co["value"]
                pe_prior_strike+=strike*po["previous"];pe_now_strike+=strike*po["value"]
                source_ns=max(source_ns,co["source_ns"],po["source_ns"])
        total=len(pairs)
        premium=premium_tilt/premium_weight if premium_pairs>=MIN_PAIRS else None
        iv=iv_tilt/iv_weight if iv_pairs>=MIN_PAIRS else None
        # OI is reported separately. It is not directional buy/sell evidence.
        # Correlated premium and IV signals share one optional small cap.
        signed=premium*(.75 if iv is not None else 1.)+(iv*.25 if iv is not None else 0.) if premium is not None else None
        coverage=premium_pairs/total
        return {"expiry":self.expiry,"atm":self.atm,"session_date":session,"source_ns":source_ns or None,
                "expected_pairs":total,"premium_pairs":premium_pairs,"iv_pairs":iv_pairs,"oi_pairs":oi_pairs,
                "premium_tilt":premium,"iv_tilt":iv,"coverage":coverage,
                "ce_iv_change":ce_iv/iv_pairs if iv_pairs>=MIN_PAIRS else None,
                "pe_iv_change":pe_iv/iv_pairs if iv_pairs>=MIN_PAIRS else None,
                "ce_iv_acceleration":ce_iv_accel/accel_pairs if accel_pairs>=MIN_PAIRS else None,
                "pe_iv_acceleration":pe_iv_accel/accel_pairs if accel_pairs>=MIN_PAIRS else None,
                "volume_pairs":volume_pairs,
                "ce_volume_delta":ce_volume if volume_pairs>=MIN_PAIRS else None,
                "pe_volume_delta":pe_volume if volume_pairs>=MIN_PAIRS else None,
                "ce_oi_delta":ce_oi if oi_pairs>=MIN_PAIRS else None,"pe_oi_delta":pe_oi if oi_pairs>=MIN_PAIRS else None,
                "ce_oi_velocity":ce_velocity if oi_pairs>=MIN_PAIRS else None,"pe_oi_velocity":pe_velocity if oi_pairs>=MIN_PAIRS else None,
                "ce_oi_acceleration":ce_oi_accel if oi_accel_pairs>=MIN_PAIRS else None,
                "pe_oi_acceleration":pe_oi_accel if oi_accel_pairs>=MIN_PAIRS else None,
                "ce_centroid_shift":ce_now_strike/ce_now-ce_prior_strike/ce_prior if oi_pairs>=MIN_PAIRS and ce_now and ce_prior else None,
                "pe_centroid_shift":pe_now_strike/pe_now-pe_prior_strike/pe_prior if oi_pairs>=MIN_PAIRS and pe_now and pe_prior else None,
                "bullish_support":clip(signed)*coverage if signed is not None else None,
                "bearish_support":clip(-signed)*coverage if signed is not None else None}

    def asof(self, frontier, session):
        if self.status not in {"CALCULATED","WARMING_UP"}:
            return None
        for ctx in reversed(self.contexts):
            if ctx["session_date"]==session and ctx["source_ns"]<=frontier:
                return ctx
        return None


class OptionContext:
    def __init__(self):
        self.generation=None
        self.last_publication=None
        self.chains={s:OptionChain(s) for s in STREAMS}
        self.input_status="WAITING"
        self.faults=0

    def reset(self,generation):
        self.__init__()
        self.generation=generation

    def ingest(self,frame,generation):
        if self.generation!=generation:
            self.reset(generation)
        if frame is None:
            changed=self.input_status!="UNAVAILABLE"
            self.input_status="UNAVAILABLE"
            for chain in self.chains.values():
                changed=chain.disable("UNAVAILABLE") or changed
            return changed
        if (not isinstance(frame,dict) or type(frame.get("version")) is not int or frame["version"]!=1
                or frame.get("generation")!=generation or frame.get("source")!=OPTION_SOURCE
                or stamp(frame.get("published_at_ns")) is None or not isinstance(frame.get("chains"),dict)):
            self.faults+=1
            changed=self.input_status!="INVALID_PROJECTION"
            self.input_status="INVALID_PROJECTION"
            for chain in self.chains.values():
                changed=chain.disable("INVALID_PROJECTION") or changed
            return changed
        publication=frame["published_at_ns"]
        if self.last_publication is not None and publication<self.last_publication:
            self.faults+=1
            return False  # publication sequence regression, never a wall-age comparison
        if publication==self.last_publication and self.input_status=="TRACKING":
            return False
        self.last_publication=publication
        self.input_status="TRACKING"
        changed=False
        for symbol,chain in self.chains.items():
            try:
                changed=chain.ingest(frame["chains"].get(symbol,{})) or changed
            except (ValueError,TypeError,KeyError,OverflowError,AttributeError):
                self.faults+=1
                changed=chain.disable("INVALID_PROJECTION",clear=True) or changed
        return changed


def apply_option_confirmation(scores, context):
    if not context:
        return scores
    for sign,field in ((1,"bullish_support"),(-1,"bearish_support")):
        evidence=scores[sign]
        support=context.get(field)
        base=evidence["score"]
        evidence["base_score"]=base
        evidence["options_support"]=support
        bonus=0.
        # No option-only watch, and the score/coverage group counts stay
        # independent of the correlated premium/IV context.
        if support is not None and base>=32 and evidence["supporting_groups"]>=2:
            bonus=min(BOOST_CAP*support,100-base)
        evidence["options_bonus"]=round(bonus,2)
        evidence["score"]=round(base+bonus,1)
    return scores
