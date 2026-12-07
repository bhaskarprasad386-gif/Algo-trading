"""Count-bounded observed session liquidity; no broker I/O or source-age gate.

Session membership is a source-date/clock definition, not tick acceptance.
All admitted futures observations still reach the base positioning engine.
Volume is a quote-snapshot proxy, not exchange-native transaction VWAP.
"""
from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from math import floor, sqrt
from collections import defaultdict
from pathlib import Path
import json
import sqlite3

from app.market_data.live_exchange_calendar import exchange_is_open, SUPPORTED_YEARS
from app.scanner.vptx_arrival_recovery import ReadOnlyJournal, JOURNAL_SOURCE, _compact_payload
from .live_engine import IST, epoch, key, num, valid_price

NS = 1_000_000_000
OPEN = (9*60+15)*60
OR_END = (9*60+30)*60
CLOSE = (15*60+30)*60
VOLUME_WINDOW = 128
PROFILE_RADIUS = 128  # maximum 257 bins
PRIOR_PAGE = 128
PROFILE_WIDTH = {"NIFTY": 10., "BANKNIFTY": 20.}


def source_second(stamp):
    return (stamp//NS+19800)%86400


def in_regular_session(row):
    # Use the canonical accepted source clock used by the lane and journal.
    seconds = source_second(key(row)[0])
    return OPEN <= seconds <= CLOSE


def previous_regular_day(value):
    """Existing calendar, no guesses beyond its supported schedule."""
    try:
        d = date.fromisoformat(value)
        if d.year not in SUPPORTED_YEARS:
            return None
        for _ in range(14):
            d -= timedelta(days=1)
            if d.year not in SUPPORTED_YEARS:
                return None
            if exchange_is_open("NFO", datetime.combine(d,time(12),IST)):
                return d.isoformat()
    except (TypeError,ValueError,OverflowError):
        pass
    return None


@dataclass
class ObservedRange:
    low: float | None = None
    high: float | None = None
    first: tuple | None = None
    last: tuple | None = None
    open: float | None = None
    close: float | None = None
    opening_high: float | None = None
    opening_low: float | None = None
    opening_count: int = 0
    count: int = 0

    def add(self,row):
        if not valid_price(row) or not in_regular_session(row):
            return False
        k,p=key(row),float(row["price"])
        self.count+=1
        self.high=p if self.high is None else max(self.high,p)
        self.low=p if self.low is None else min(self.low,p)
        if self.first is None or k<self.first:
            self.first,self.open=k,p
        if self.last is None or k>self.last:
            self.last,self.close=k,p
        if source_second(k[0])<OR_END:
            self.opening_count+=1
            self.opening_high=p if self.opening_high is None else max(self.opening_high,p)
            self.opening_low=p if self.opening_low is None else min(self.opening_low,p)
        return True

    def merge(self,other):
        """Only merge count-proven disjoint observations (journal gap replay)."""
        if other.first is None:
            return
        self.count+=other.count
        self.high=other.high if self.high is None else max(self.high,other.high)
        self.low=other.low if self.low is None else min(self.low,other.low)
        if self.first is None or other.first<self.first:
            self.first,self.open=other.first,other.open
        if self.last is None or other.last>self.last:
            self.last,self.close=other.last,other.close
        self.opening_count+=other.opening_count
        if other.opening_high is not None:
            self.opening_high=other.opening_high if self.opening_high is None else max(self.opening_high,other.opening_high)
            self.opening_low=other.opening_low if self.opening_low is None else min(self.opening_low,other.opening_low)

    def snapshot(self):
        return {"observations":self.count,"high":self.high,"low":self.low,
                "open":self.open,"close":self.close,
                "first_source_ns":self.first[0] if self.first else None,
                "last_source_ns":self.last[0] if self.last else None,
                "opening_high":self.opening_high,"opening_low":self.opening_low,
                "opening_observations":self.opening_count}


class VolumeLedger:
    """Repair adjacent edges in a bounded source window; fold older edges.

    A segment gap, counter reset or missing endpoint cannot create volume.
    Very old insertions revise the range but cannot rewrite folded volume:
    report the unrepaired observation instead of silently double-counting.
    """
    def __init__(self,width):
        self.width=width
        self.anchor=None
        self.anchor_bin=None
        self.keys=[]
        self.rows=[]
        self.segment=0
        self.folded=False
        self.late_unallocated=0
        self.total=0.
        self.first_moment=0.
        self.second_moment=0.
        self.overflow=0.
        self.bins=defaultdict(float)
        self.resets=0
        self.missing_edges=0
        self.gap_edges=0

    def new_segment(self):
        self.segment+=1

    def _edge(self,a,b,sign):
        p,v,segment=a
        q,w,next_segment=b
        if segment!=next_segment:
            self.gap_edges+=sign
            return
        if p is None or q is None or v is None or w is None:
            self.missing_edges+=sign
            return
        if w<v:
            self.resets+=sign
            return
        amount=(w-v)*sign
        if not amount:
            return
        self.total+=amount
        delta=q-self.anchor
        self.first_moment+=delta*amount
        self.second_moment+=delta*delta*amount
        bucket=floor(q/self.width)
        if abs(bucket-self.anchor_bin)>PROFILE_RADIUS:
            self.overflow+=amount
        else:
            self.bins[bucket]+=amount
            if abs(self.bins[bucket])<1e-8:
                del self.bins[bucket]

    def insert(self,row):
        k=key(row)
        p= float(row["price"]) if valid_price(row) else None
        v=num(row.get("volume"))
        if v is not None and v<0:
            v=None
        if self.anchor is None and p is not None:
            self.anchor=p
            self.anchor_bin=floor(p/self.width)
        i=bisect_left(self.keys,k)
        if i==0 and self.folded:
            # Includes correction of the folded boundary endpoint; changing
            # it would require its evicted predecessor. No double-count.
            if self.keys and k==self.keys[0] and self.rows[0][:2]==(p,v):
                return
            self.late_unallocated+=1
            return
        existing=i<len(self.keys) and self.keys[i]==k
        if existing and self.rows[i][:2]==(p,v):
            return
        if existing:
            if i:
                self._edge(self.rows[i-1],self.rows[i],-1)
            if i+1<len(self.rows):
                self._edge(self.rows[i],self.rows[i+1],-1)
            # Correction of a retained identity keeps its original segment.
            self.rows[i]=(p,v,self.rows[i][2])
        else:
            if 0<i<len(self.rows):
                self._edge(self.rows[i-1],self.rows[i],-1)
            self.rows.insert(i,(p,v,self.segment))
            self.keys.insert(i,k)
        if i:
            self._edge(self.rows[i-1],self.rows[i],1)
        if i+1<len(self.rows):
            self._edge(self.rows[i],self.rows[i+1],1)
        if len(self.keys)>VOLUME_WINDOW:
            self.keys.pop(0)
            self.rows.pop(0)
            self.folded=True

    def vwap(self):
        return self.anchor+self.first_moment/self.total if self.total>0 and self.anchor is not None else None

    def snapshot(self):
        vwap=self.vwap()
        variance=max(0., self.second_moment/self.total-(self.first_moment/self.total)**2) if vwap is not None else None
        sd=sqrt(variance) if variance is not None else None
        bins={k:v for k,v in self.bins.items() if v>0}
        profiled=sum(bins.values())
        def center(k):
            return (k+.5)*self.width if k is not None else None
        poc=max(bins,key=lambda k:(bins[k],-k),default=None)
        # Neighbour-confirmed nodes only. Empty or unobserved bins are not LVNs.
        highs=[k for k,v in bins.items() if k-1 in bins and k+1 in bins
               and v>=bins[k-1] and v>=bins[k+1] and (v>bins[k-1] or v>bins[k+1])]
        lows=[k for k,v in bins.items() if k-1 in bins and k+1 in bins
              and v<=bins[k-1] and v<=bins[k+1] and (v<bins[k-1] or v<bins[k+1])]
        highs=sorted(highs,key=lambda k:(-bins[k],k))[:3]
        lows=sorted(lows,key=lambda k:(bins[k],k))[:3]
        # Fixed bounded contiguous 70% observed-volume area around POC.
        lo=hi=poc
        if poc is not None:
            area=bins[poc]
            minimum,maximum=min(bins),max(bins)
            while area<.70*profiled and (lo>minimum or hi<maximum):
                left=bins.get(lo-1,0.) if lo>minimum else -1.
                right=bins.get(hi+1,0.) if hi<maximum else -1.
                if left>=right:
                    lo-=1;area+=max(0.,left)
                else:
                    hi+=1;area+=max(0.,right)
        return {"vwap":vwap,"vwap_upper":vwap+sd if sd is not None else None,
                "vwap_lower":vwap-sd if sd is not None else None,
                "observed_volume":max(0.,self.total),"profiled_volume":profiled,
                "profile_coverage":min(1.,profiled/self.total) if self.total>0 else None,
                "profile_overflow_volume":max(0.,self.overflow),
                "volume_resets":self.resets,"missing_volume_edges":self.missing_edges,
                "gap_edges":self.gap_edges,"late_volume_unallocated":self.late_unallocated,
                "profile_bin_width":self.width,"profile_bins":len(bins),
                "poc":center(poc),"hvn":[center(k) for k in highs],"lvn":[center(k) for k in lows],
                "value_area_low":lo*self.width if lo is not None else None,
                "value_area_high":(hi+1)*self.width if hi is not None else None}


class PriorSessionReader:
    """One indexed, read-only, bounded page per call, after live publication.

    No writer/catalog construction, no full-table aggregate, no previous-day
    fallback across an expiry. Complete means all *available journal rows*
    for the chosen regular day were read, not all exchange trades.
    """
    def __init__(self,identity,*,opening=False):
        self.identity=identity
        self.opening=opening
        self.day=identity[-1] if opening else previous_regular_day(identity[-1])
        self.range=ObservedRange()
        self.status="WAITING_FOR_JOURNAL" if self.day else "CALENDAR_UNAVAILABLE"
        self.path=None
        self.cursor=None
        self.pages=0
        self.faults=0
        self.retry_cycles=0
        self.provisional=None

    def work(self,base):
        if not self.day or self.status in {"JOURNAL_OBSERVED","NO_PRIOR_OBSERVATIONS","JOURNAL_INVALID"}:
            return False
        if not base:
            return False
        if self.retry_cycles:
            self.retry_cycles-=1
            return False
        day=date.fromisoformat(self.day)
        start=int(datetime.combine(day,time(9,15),IST).timestamp())*NS
        end=(int(datetime.combine(day,time(9,30),IST).timestamp())*NS-1 if self.opening
             else (int(datetime.combine(day,time(15,30),IST).timestamp())+1)*NS-1)
        try:
            base=Path(base)
            shard=base.with_name(f"{base.stem}_{day:%Y_%m_%d}{base.suffix or '.sqlite3'}")
            if self.path is None:
                self.path=shard if shard.is_file() else base if base.is_file() else None
                if self.path is None:
                    self.status="JOURNAL_NOT_PRESENT"
                    self.retry_cycles=20
                    return False
            stamp,seq=self.cursor or (start-1,0)
            rows=ReadOnlyJournal._query(self.path, """SELECT sequence,timestamp_ns,
                CASE WHEN length(payload_json)<=16384 THEN payload_json ELSE NULL END
                FROM data_catalog WHERE source=? AND instrument=? AND timeframe='tick' AND timestamp_ns>=? AND timestamp_ns<=?
                AND (timestamp_ns,sequence)>(?,?) ORDER BY timestamp_ns,sequence LIMIT ?""",
                (JOURNAL_SOURCE,self.identity[0],start,end,stamp,seq,PRIOR_PAGE))
            for sequence,stamp,raw in rows:
                if type(sequence) is not int or sequence<=0 or not isinstance(raw,str) or len(raw)>16384:
                    raise ValueError("invalid prior journal row")
                row=_compact_payload(self.identity[0],stamp,json.loads(raw))
                if epoch(row)[2:]!=(self.identity[2],self.day):
                    continue
                self.range.add(row)
            if rows:
                self.cursor=rows[-1][1],rows[-1][0]
            self.pages+=1
            if len(rows)<PRIOR_PAGE:
                self.status="JOURNAL_OBSERVED" if self.range.count else "NO_PRIOR_OBSERVATIONS"
                return True
            self.status="READING_JOURNAL"
        except (OSError,sqlite3.Error):
            self.faults+=1
            self.status="JOURNAL_RETRY"
            self.retry_cycles=8
        except (ValueError,TypeError,KeyError,AttributeError,OverflowError,RecursionError):
            self.faults+=1
            self.status="JOURNAL_INVALID"
            return True
        return False

    def snapshot(self):
        observed=self.range if self.status=="JOURNAL_OBSERVED" else self.provisional
        return {"status":self.status,"date":self.day,"pages":self.pages,"faults":self.faults,
                "source":"JOURNAL_OBSERVED" if self.status=="JOURNAL_OBSERVED" else
                    "PREVIOUS_LIVE_PARTIAL" if observed else None,
                "high":observed.high if observed else None,"low":observed.low if observed else None,
                "close":observed.close if observed else None,"observations":observed.count if observed else 0}


class SessionContext:
    def __init__(self,symbol):
        self.symbol=symbol
        self.identity=None
        self.range=ObservedRange()
        self.volume=VolumeLedger(PROFILE_WIDTH[symbol])
        self.prior=None
        self.opening_reader=None
        self.history_cursor=0
        self.bootstrap_truncated=False
        self.gaps=0
        self.outside_session=0
        self.partial_price=0
        self._cached=None
        self.faulted=False
        self.faults=0

    def reset(self,identity,truncated=False):
        # Retain no prices/volume across provider epoch or contract/session
        # change; prior-day history is an independent exact-contract lookup.
        if self.identity==identity:
            self.bootstrap_truncated |= truncated
            self.volume.new_segment()
            self._cached=None
            return
        old_identity,old_range=self.identity,self.range
        self.__init__(self.symbol)
        self.identity=identity
        self.bootstrap_truncated=truncated
        self.prior=PriorSessionReader(identity) if identity and identity[-1] else None
        self.opening_reader=PriorSessionReader(identity,opening=True) if self.prior else None
        if (self.prior and old_identity and old_range.count and
                old_identity[0]==identity[0] and old_identity[2]==identity[2] and
                old_identity[3]==self.prior.day):
            self.prior.provisional=old_range

    def mark_gap(self):
        self.gaps+=1
        self.volume.new_segment()
        self._cached=None

    def add(self,row):
        if self.identity is None or epoch(row)!=self.identity:
            return
        self._cached=None
        if not in_regular_session(row):
            self.outside_session+=1
            return
        if not self.range.add(row):
            self.partial_price+=1
        self.volume.insert(row)

    def merge_recovered_range(self,observed):
        self.range.merge(observed)
        self._cached=None

    def work_prior(self,base):
        if self.prior is None:
            return False
        old=(self.prior.status,self.prior.pages,self.prior.faults)
        done=self.prior.work(base)
        if old!=(self.prior.status,self.prior.pages,self.prior.faults):
            self._cached=None
        return done

    def opening_levels(self):
        lo,hi=self.range.opening_low,self.range.opening_high
        journal=self.opening_reader
        if journal is not None and journal.status=="JOURNAL_OBSERVED":
            other=journal.range
            lo=other.low if lo is None else min(lo,other.low)
            hi=other.high if hi is None else max(hi,other.high)
        return lo,hi

    def work_history(self,base):
        # One page on a regular source-defined range, not a wall-time gate.
        # Rotate jobs rather than letting an unavailable opening shard block
        # independent prior-session work.
        opening=self.opening_reader
        ready=(opening is not None and self.range.last is not None and
               source_second(self.range.last[0])>=OR_END)
        jobs=[j for j in (self.prior,opening if ready else None) if j is not None
              and j.status not in {"JOURNAL_OBSERVED","NO_PRIOR_OBSERVATIONS","JOURNAL_INVALID","CALENDAR_UNAVAILABLE"}]
        if not jobs:
            return False
        job=jobs[self.history_cursor%len(jobs)]
        self.history_cursor+=1
        old=(job.status,job.pages,job.faults)
        changed=job.work(base)
        if old!=(job.status,job.pages,job.faults):
            self._cached=None
        return changed

    def snapshot(self):
        if self._cached is None:
            out=self.range.snapshot()
            lo,hi=self.opening_levels()
            out["opening_low"],out["opening_high"]=lo,hi
            # The separate opening journal can overlap live arrivals: take
            # extrema only, never sum counts or volumes from both sources.
            if hi is not None:
                out["high"]=hi if out["high"] is None else max(out["high"],hi)
                out["low"]=lo if out["low"] is None else min(out["low"],lo)
            out.update(self.volume.snapshot())
            out.update({"status":"OBSERVED_PARTIAL" if self.range.count else "WAITING_FOR_SESSION",
                        "session_date":self.identity[-1] if self.identity else None,"faults":self.faults,
                        "bootstrap_truncated":self.bootstrap_truncated,"arrival_gaps":self.gaps,
                        "outside_session_observations":self.outside_session,"partial_price":self.partial_price,
                        "opening_status":("JOURNAL_OBSERVED" if self.opening_reader and self.opening_reader.status=="JOURNAL_OBSERVED" else
                            "NOT_OBSERVED" if not self.range.opening_count else
                            "FORMING" if self.range.last and source_second(self.range.last[0])<OR_END else "OBSERVED"),
                        "opening_journal":self.opening_reader.snapshot() if self.opening_reader else None,
                        "prior":self.prior.snapshot() if self.prior else None})
            self._cached=out
        return self._cached

    def corroborate(self,rows,m):
        """Causal sweep/reclaim of fixed observed levels; capped same group.

        Use only opening levels completed before the six-observation path,
        and prior exact-contract journal levels. An observed partial range
        is never promoted to a verified exchange high/low.
        """
        m["session_vwap"]=self.volume.vwap()
        m["session_bull_reclaim"]=None
        m["session_bear_reclaim"]=None
        m["session_bull_level"]=None
        m["session_bear_level"]=None
        if len(rows)<6 or not self.identity:
            return
        path=rows[-6:]
        if not in_regular_session(path[0]) or not in_regular_session(path[-1]):
            return
        lower=[];upper=[]
        if self.prior and self.prior.status=="JOURNAL_OBSERVED" and self.prior.range.count>=3:
            lower.append(("PRIOR_LOW",self.prior.range.low))
            upper.append(("PRIOR_HIGH",self.prior.range.high))
        journal=self.opening_reader
        journal_count=journal.range.count if journal and journal.status=="JOURNAL_OBSERVED" else 0
        if max(self.range.opening_count,journal_count)>=3 and source_second(key(path[0])[0])>=OR_END:
            lo,hi=self.opening_levels()
            lower.append(("OPENING_LOW",lo))
            upper.append(("OPENING_HIGH",hi))
        if not lower and not upper:
            return
        prices=[float(r["price"]) for r in path]
        p=prices[-1];unit=m["unit"]
        # A meaningful excursion followed by return, never merely proximity.
        bull=next(((name,level) for name,level in lower if level is not None and
                   any(a>=level and b<level-unit/2 for a,b in zip(prices,prices[1:])) and p>level),None)
        bear=next(((name,level) for name,level in upper if level is not None and
                   any(a<=level and b>level+unit/2 for a,b in zip(prices,prices[1:])) and p<level),None)
        m["session_bull_reclaim"],m["session_bull_level"]=bull or (None,None)
        m["session_bear_reclaim"],m["session_bear_level"]=bear or (None,None)
        # Session VWAP is informational. It includes observed revisions and
        # missing coverage, so no second price-derived group or entry gate.
