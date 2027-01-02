"""Bounded minute-level research evidence, independent of signal eligibility."""
from collections import Counter
from math import isfinite
import re

NS=10**9
MINUTE=60*NS
BUCKETS=375
FLAGS=("sample","native_pair","roster_size","same_minute_native_pair",
       "causal_spot","causal_future","same_minute_spot","same_minute_future",
       "joint_same_minute","spot_source","spot_receive","future_source","future_receive",
       "native_receipt_reference","native_receipt_verified","native_receipt_complete_frame")
HEX=re.compile(r"[0-9a-f]{64}")


def _number(v):
    return type(v) in (float,int) and isfinite(v)


def _positive(v):
    return _number(v) and v>0


def missing_ranges(values):
    """Half-open minute offsets from 09:15 IST; bounded even for alternating gaps."""
    result=[]
    start=None
    for minute,present in enumerate([*values,True]):
        if not present and start is None: start=minute
        elif present and start is not None:
            result.append([start,minute]); start=None
    return result


class MinuteEvidence:
    def __init__(self,start,roster,*,scope="DETACHED_RECORDED_ROWS"):
        self.start=start
        self.roster=roster
        self.scope=scope
        self.matrix={flag:[0]*BUCKETS for flag in FLAGS}
        self.counts=Counter()
        self.last={}
        self.source_extrema={}
        self.largest_forward_gap={}
        self.first_frame=None
        self.last_frame=None
        self.largest_frame_gap=0
        self.receipt_column=False
        self.receipt_bundle_supplied=False

    def bucket(self,stamp):
        if type(stamp) is not int: return None
        minute=(stamp-self.start)//MINUTE
        return minute if 0<=minute<BUCKETS else None

    def mark(self,flag,minute):
        if minute is not None: self.matrix[flag][minute]+=1

    def source(self,kind,stamp,receive,*,valid=True):
        self.counts[kind+"_rows"]+=1
        if not valid:
            self.counts[kind+"_invalid_rows"]+=1
            return
        for label,t in (("source",stamp),("receive",receive)):
            self.mark(kind+"_"+label,self.bucket(t))
        old=self.last.get(kind)
        if old is None or stamp>old:
            if old is not None:
                self.largest_forward_gap[kind]=max(self.largest_forward_gap.get(kind,0),stamp-old)
            self.last[kind]=stamp
            self.counts[kind+"_advancing_source_rows"]+=1
        elif stamp==old:
            self.counts[kind+"_repeated_latest_source_rows"]+=1
        else:
            self.counts[kind+"_source_regressions"]+=1
        first,last=self.source_extrema.get(kind,(stamp,stamp))
        self.source_extrema[kind]=(min(first,stamp),max(last,stamp))

    def option_row(self,row,receipt=None,*,native):
        self.counts["option_rows"]+=1
        if native:
            self.counts["native_rows"]+=1
            if receipt is None:
                self.counts["native_without_receipt_reference"]+=1
            elif isinstance(receipt,str) and HEX.fullmatch(receipt):
                self.counts["native_with_receipt_reference"]+=1
                self.mark("native_receipt_reference",self.bucket(row["sampled_at_ns"]))
            else:
                self.counts["native_invalid_receipt_reference"]+=1
            if row["iv_timestamp_ns"]<self.start:
                self.counts["native_capture_before_session"]+=1
        if row.get("oi") is not None: self.counts["option_rows_with_oi"]+=1
        if row.get("volume") is not None: self.counts["option_rows_with_volume"]+=1
        if _positive(row.get("ltp")): self.counts["option_rows_with_premium"]+=1
        if (_positive(row.get("bid")) and _positive(row.get("ask")) and row["ask"]>=row["bid"]):
            self.counts["option_rows_with_valid_book"]+=1

    def receipt_result(self,row,status):
        self.counts["native_receipt_"+status.lower()]+=1
        if status=="VERIFIED_EXACT_RECEIPT":
            self.mark("native_receipt_verified",self.bucket(row["sampled_at_ns"]))

    def receipt_frame(self,now,native_count,verified_count):
        if native_count and native_count==verified_count:
            self.mark("native_receipt_complete_frame",self.bucket(now))
            self.counts["frames_all_present_native_rows_receipt_verified"]+=1

    def excluded(self,reason):
        self.counts["excluded_"+reason]+=1

    def frame(self,now,rows,spot_stamp,future_stamp,*,status="LIVE"):
        minute=self.bucket(now)
        if minute is None: return
        if self.last_frame is not None:
            self.largest_frame_gap=max(self.largest_frame_gap,now-self.last_frame)
        if self.first_frame is None: self.first_frame=now
        self.last_frame=now
        self.counts["regular_frames"]+=1
        if status!="LIVE" or not rows:
            self.counts["non_live_or_empty_frames"]+=1
            return
        self.mark("sample",minute)
        self.counts["live_nonempty_frames"]+=1
        if len(rows)==self.roster: self.mark("roster_size",minute)
        paired={}
        current={}
        for r in rows:
            if r.get("iv_input")!="BROKER_NATIVE" or not _positive(r.get("iv")): continue
            side=r["option_type"]
            paired.setdefault(r["strike"],set()).add(side)
            if (self.bucket(r.get("iv_timestamp_ns"))==minute and
                    self.bucket(r.get("source_timestamp_ns"))==minute):
                current.setdefault(r["strike"],set()).add(side)
        has_pair=any(sides=={"CE","PE"} for sides in paired.values())
        current_pair=any(sides=={"CE","PE"} for sides in current.values())
        if has_pair: self.mark("native_pair",minute)
        if current_pair: self.mark("same_minute_native_pair",minute)
        spot_ok=type(spot_stamp) is int and 0<spot_stamp<=now
        future_ok=type(future_stamp) is int and 0<future_stamp<=now
        current_spot=spot_ok and self.bucket(spot_stamp)==minute
        current_future=future_ok and self.bucket(future_stamp)==minute
        if spot_ok:
            self.mark("causal_spot",minute)
            if current_spot: self.mark("same_minute_spot",minute)
            else: self.counts["frames_with_carried_spot"]+=1
        if future_ok:
            self.mark("causal_future",minute)
            if current_future: self.mark("same_minute_future",minute)
            else: self.counts["frames_with_carried_future"]+=1
        if has_pair and not current_pair: self.counts["frames_with_carried_or_incomplete_current_native_pair"]+=1
        if current_pair and current_spot and current_future: self.mark("joint_same_minute",minute)

    def report(self):
        # All arrays are exactly 375 buckets, never per-tick or per-token logs.
        buckets={flag:sum(n>0 for n in values) for flag,values in self.matrix.items()}
        missing={flag:missing_ranges(values) for flag,values in self.matrix.items()}
        return {"contract":"iv-minute-evidence-v1","scope":self.scope,
                "minute_origin_ist":"09:15","minute_count":BUCKETS,
                "missing_ranges_are_half_open_minute_offsets":True,
                "covered_minutes":buckets,"missing_minute_ranges":missing,
                "sample_frames_per_minute":self.matrix["sample"][:],
                "native_pair_frames_per_minute":self.matrix["native_pair"][:],
                "joint_same_minute_frames_per_minute":self.matrix["joint_same_minute"][:],
                "counts":dict(self.counts),"receipt_reference_column_present":self.receipt_column,
                "receipt_bundle_supplied":self.receipt_bundle_supplied,
                "native_receipt_contents_verified":bool(self.receipt_bundle_supplied and self.counts["native_rows"]
                    and self.counts["native_rows"]==self.counts["native_receipt_verified_exact_receipt"]),
                "source_extrema_ns":{k:list(v) for k,v in self.source_extrema.items()},
                "largest_forward_source_gap_ns":dict(self.largest_forward_gap),
                "first_frame_ns":self.first_frame,"last_frame_ns":self.last_frame,
                "largest_frame_gap_ns":self.largest_frame_gap,
                "tick_complete":False,"runtime_roster_proven":False,
                "signal_freshness_rule_added":False}
