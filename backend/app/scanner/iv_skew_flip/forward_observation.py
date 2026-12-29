"""Advisory-only native/forward timing and causal rolling risk-reversal context."""
from collections import deque
from datetime import datetime, timezone
from math import isfinite
from statistics import mean, stdev
from zoneinfo import ZoneInfo

from app.analytics.forward_iv_research import NS, MAX_AGE_NS, MAX_SKEW_NS, AUTHORIZATION

BUCKET_NS = 30 * NS
MAX_REFERENCE_GAP_NS = 90 * NS
MIN_REFERENCE = 20
MAX_REFERENCE = 60


def native_alignment(research, metrics, now_ns):
    """Use exact model endpoint weights, not an independent native delta surface."""
    by_token = {r["token"]:r for r in metrics}
    rows = research.get("wing_rows", [])
    aligned = {}
    for row in rows:
        source = row["source_timestamp_ns"]
        native = by_token.get(row["token"], {})
        capture, digest, iv = (native.get(k) for k in
                                  ("broker_iv_timestamp_ns","broker_iv_capture_digest","broker_iv"))
        valid_clock = type(capture) is int and 0<capture<=now_ns
        valid_digest = isinstance(digest,str) and len(digest)==64 and all(c in "0123456789abcdef" for c in digest)
        close = (valid_clock and now_ns-capture<=MAX_AGE_NS and abs(capture-source)<=MAX_AGE_NS)
        row["native_capture_age_ms"] = (now_ns-capture)/1e6 if valid_clock else None
        row["native_capture_minus_quote_ms"] = (capture-source)/1e6 if valid_clock else None
        row["native_alignment_status"] = ("RESPONSE_CLOCK_NEAR_QUOTE" if close and valid_digest
                                             else "MISSING_OR_DISTANT_NATIVE_CAPTURE")
        row["native_iv_points"] = iv if close and valid_digest else None
        row["forward_minus_native_iv_points"] = (row["iv_points"]-iv if close and valid_digest and iv is not None else None)
        if close and valid_digest and type(iv) in (int,float) and isfinite(iv) and 0<iv<=500:
            aligned[row["token"]] = (iv,capture,digest)
    research["native_comparison"] = {"status":"UNAVAILABLE",
        "clock_basis":"REST_RESPONSE_CAPTURE_NOT_EXCHANGE_IV_TIME",
        "max_capture_distance_ms":MAX_AGE_NS/1e6,
        "aligned_wing_contracts":len(aligned),
        "native_25d_rr_using_model_weights":None}
    if research.get("risk_reversal_status")!="OBSERVED":
        return
    endpoints = [e for side in ("call_25d","put_25d") for e in research[side]["endpoints"]]
    if any(e["token"] not in aligned for e in endpoints):
        return
    captures = {(aligned[e["token"]][1],aligned[e["token"]][2]) for e in endpoints}
    if len(captures)!=1:
        research["native_comparison"]["status"]="MIXED_NATIVE_CAPTURES"
        return
    capture,_ = next(iter(captures))
    def component(side):
        return sum(aligned[e["token"]][0]*e["weight"] for e in research[side]["endpoints"])
    value = component("call_25d")-component("put_25d")
    research["native_comparison"].update(status="SAME_CAPTURE_MODEL_DELTA_WEIGHTS",
        native_capture_ns=capture,native_25d_rr_using_model_weights=value,
        forward_minus_native_rr_points=research["risk_reversal_25d_iv_points"]-value)


class RollingRiskReversal:
    """At most one source observation per 30s bucket, prior buckets only.

    No previous-session history, no replay, no fitted live trading threshold.
    """
    def __init__(self):
        self.context = None
        self.samples = deque(maxlen=MAX_REFERENCE)
        self.last = None

    def reset(self):
        self.context = None
        self.samples.clear()
        self.last = None

    def observe(self, research, identity):
        base = {"authorization":AUTHORIZATION,"status":"UNAVAILABLE",
                "z_score":None,"reference_count":0,
                "reference_bucket_seconds":30,"minimum_prior_buckets":MIN_REFERENCE}
        stamp,value = research.get("reference_ns"),research.get("risk_reversal_25d_iv_points")
        expiry_seconds=research.get("expiry_seconds")
        if (research.get("risk_reversal_status")!="OBSERVED" or type(stamp) is not int
                or type(value) not in (int,float) or not isfinite(value)
                or type(expiry_seconds) not in (int,float) or not isfinite(expiry_seconds) or expiry_seconds<=0):
            self.reset()
            return base
        day=datetime.fromtimestamp(stamp/NS,tz=timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        dte=expiry_seconds/86400
        regime="LE_1D" if dte<=1 else "LE_3D" if dte<=3 else "GT_3D"
        identity=(identity,day,regime)
        if self.context!=identity or (self.last and stamp-self.last[0]>MAX_REFERENCE_GAP_NS):
            self.reset()
            self.context=identity
        elif self.last and (stamp<self.last[0] or (stamp==self.last[0] and value!=self.last[1])):
            self.reset()
            return {**base,"status":"SOURCE_CLOCK_CONFLICT"}
        bucket=stamp//BUCKET_NS
        # Exclude candidate bucket, even when a later quote in it arrives.
        prior=[v for b,v in self.samples if b<bucket]
        base.update(status="WARMING",reference_count=len(prior),dte_regime=regime,
                    dte_days=dte,reference_scope="SAME_SESSION_EXPIRY_ROSTER_ATM_DTE")
        if len(prior)>=MIN_REFERENCE:
            sigma=stdev(prior)
            average=mean(prior)
            base.update(reference_mean_iv_points=average,reference_std_iv_points=sigma)
            if sigma>1e-8:
                base.update(status="OBSERVED",z_score=(value-average)/sigma)
            else:
                base["status"]="ZERO_REFERENCE_VARIANCE"
        # Source clock can repeat during native-only updates: no additional sample.
        if not self.samples or bucket>self.samples[-1][0]:
            self.samples.append((bucket,value))
        self.last=(stamp,value)
        return base
