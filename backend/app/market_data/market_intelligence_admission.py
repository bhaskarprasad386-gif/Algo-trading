"""Shared causal context gate at existing independent scanner publication boundaries.

Observe mode adds evidence only; enforce mode may block, never authorize an
upstream-rejected candidate. A quote-book imbalance is a proxy, not actual
aggressor-side exchange trade data. Existing scanner invalidation and no-chase
policies remain mandatory. No network or recorder dependency.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from math import isfinite
from pathlib import Path

from .market_intelligence_live import DEFAULT_MAILBOX, MAX_FRAME_BYTES, NANO
from .market_intelligence_trigger import qualified_microstructure

SCANNERS = {"VPT_X","EARLY_IMPULSE_PRO","VOLATILITY_PULSE_PRO"}
MAX_CONTEXT_AGE_NS = 2*NANO
MIN_CONTEXT_NS = 300*NANO
MAX_CONTEXT_NS = 3600*NANO


def read_mailbox(path=None):
    try:
        with Path(path or os.environ.get("ALGO_MARKET_INTELLIGENCE_MAILBOX",DEFAULT_MAILBOX)).open("rb") as stream:
            raw = stream.read(MAX_FRAME_BYTES+1)
        if len(raw)>MAX_FRAME_BYTES:
            return ()
        frames = json.loads(raw).get("frames")
        return tuple(frames) if isinstance(frames,list) and len(frames)<=8 else ()
    except (OSError,ValueError,TypeError,AttributeError,RecursionError):
        return ()


def _expiry(raw):
    for fmt in ("%Y-%m-%d","%d%b%Y","%d%b%y","%d-%b-%Y","%d-%b-%y"):
        try:
            return datetime.strptime(str(raw).upper(),fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _valid_number(v):
    return type(v) in (int,float) and isfinite(v)



def assess_context(frames, *, scanner, underlying, direction, now_ns, source_ns,
                   future_key, future_expiry, generation=None, instance=None,
                   option_expiry=None, native_confirmed=False, native_evidence=None, require_native_alignment=False,
                   expected_future_source_ns=None, require_directional=True, roster_revision=None):
    base={"scanner":scanner,"status":"BLOCKED","reason":"SHARED_CONTEXT_UNAVAILABLE"}
    if (scanner not in SCANNERS or underlying not in {"NIFTY","BANKNIFTY"}
            or direction not in {"BUY","SELL"} or type(now_ns) is not int
            or type(source_ns) is not int or not 0<source_ns<=now_ns
            or now_ns-source_ns>MAX_CONTEXT_AGE_NS or not future_key or _expiry(future_expiry) is None
            or (generation is None and instance is None)):
        return dict(base,reason="INVALID_OR_STALE_SCANNER_IDENTITY")
    frames=tuple(f for f in frames if isinstance(f,dict) and f.get("version")==1
                 and type(f.get("as_of_ns")) is int
                 and type(f.get("generation")) is int and type(f.get("roster_revision")) is int and 0<=source_ns-f["as_of_ns"]<=MAX_CONTEXT_AGE_NS
                 and 0<=now_ns-f["as_of_ns"]<=MAX_CONTEXT_AGE_NS
                 and (generation is None or f.get("generation")==generation)
                 and (instance is None or f.get("instance")==instance)
                 and (roster_revision is None or f.get("roster_revision")==roster_revision))
    if not frames:
        return base
    frame=max(frames,key=lambda f:f["as_of_ns"])
    symbols=frame.get("symbols")
    data=symbols.get(underlying) if isinstance(symbols,dict) else None
    if not isinstance(data,dict) or data.get("future_key")!=future_key:
        return dict(base,reason="FUTURE_CONTRACT_MISMATCH")
    contract=data.get("contract")
    if not isinstance(contract,dict) or _expiry(contract.get("expiry"))!=_expiry(future_expiry):
        return dict(base,reason="FUTURE_EXPIRY_MISMATCH")
    coverage=data.get("coverage_ns")
    if (data.get("status")!="READY" or type(coverage) is not int or not MIN_CONTEXT_NS<=coverage<=MAX_CONTEXT_NS
            or type(data.get("source_ns")) is not int or not 0<=source_ns-data["source_ns"]<=NANO):
        return dict(base,reason="INSUFFICIENT_OR_STALE_OBSERVATION")
    if scanner=="VOLATILITY_PULSE_PRO" and (
            native_confirmed is not True or _expiry(option_expiry) is None
            or _expiry(option_expiry)!=_expiry(data.get("option_expiry"))):
        return dict(base,reason="NATIVE_IV_OR_OPTION_EXPIRY_UNVERIFIED")
    if scanner=="VOLATILITY_PULSE_PRO" and require_native_alignment:
        if not isinstance(native_evidence,dict) or native_evidence.get("status")!="ALIGNED_NATIVE_PAIR":
            return dict(base,reason=native_evidence.get("status","NATIVE_PAIR_UNAVAILABLE") if isinstance(native_evidence,dict) else "NATIVE_PAIR_UNAVAILABLE")
        if type(expected_future_source_ns) is not int or data.get("source_ns")!=expected_future_source_ns:
            return dict(base,reason="NATIVE_FUTURE_SOURCE_NOT_ALIGNED")
        legs=native_evidence.get("legs",())
        quotes=data.get("option_quotes",())
        if (not isinstance(legs,(list,tuple)) or len(legs)!=2
                or not all(isinstance(leg,dict) for leg in legs)
                or {leg.get("side") for leg in legs}!={"CE","PE"}
                or not isinstance(quotes,(list,tuple))):
            return dict(base,reason="NATIVE_PAIR_IDENTITY_MISMATCH")
        for leg in legs:
            matches=[q for q in quotes if isinstance(q,dict) and q.get("token")==leg.get("token")
                     and q.get("strike")==leg.get("strike") and q.get("side")==leg.get("side")
                     and _expiry(q.get("expiry"))==_expiry(option_expiry)]
            if (len(matches)!=1 or type(leg.get("quote_ns")) is not int
                    or type(leg.get("iv_ns")) is not int or not 0<leg["iv_ns"]<=source_ns
                    or not 0<=source_ns-leg["quote_ns"]<=MAX_CONTEXT_AGE_NS
                    or matches[0]["quote_ns"]!=leg["quote_ns"]
                    or matches[0]["bid"]!=leg["bid"] or matches[0]["ask"]!=leg["ask"]):
                return dict(base,reason="NATIVE_OPTION_SHARED_QUOTE_NOT_ALIGNED")
            native_rows=data.get("native_iv",())
            if require_directional and (not isinstance(native_rows,(list,tuple)) or not any(
                    isinstance(r,dict) and r.get("token")==leg.get("token") and r.get("side")==leg.get("side")
                    and r.get("strike")==leg.get("strike") and r.get("iv_ns")==leg.get("iv_ns")
                    and r.get("iv")==leg.get("iv") and r.get("quote_ns")==leg.get("quote_ns")
                    and r.get("source")=="ANGEL_ONE" and _expiry(r.get("expiry"))==_expiry(option_expiry)
                    for r in native_rows)):
                return dict(base,reason="NATIVE_CAPTURE_NOT_IN_SHARED_SNAPSHOT",stage="PRE_ARM")
    directional = data.get("directional")
    scanner_state = directional.get(scanner) if isinstance(directional,dict) else None
    decision = scanner_state.get(direction,{}) if isinstance(scanner_state,dict) else {}
    if not isinstance(decision,dict):
        decision = {}
    since = 0
    if require_directional:
        stage = decision.get("state","OBSERVING")
        since = decision.get("confirmed_since_ns")
        if (stage != "CONFIRMED" or type(since) is not int
                or not 0 < since <= frame["as_of_ns"]
                or decision.get("as_of_ns") != frame["as_of_ns"]):
            return dict(base,reason=decision.get("reason","SCANNER_DIRECTIONAL_CONTEXT_UNAVAILABLE"),
                        stage=stage,coverage_ns=coverage)
        if scanner=="VOLATILITY_PULSE_PRO" and (
                not require_native_alignment or native_evidence.get("change_status")!="ALIGNED_NATIVE_CHANGE"):
            return dict(base,reason="NATIVE_IV_CHANGE_UNAVAILABLE",stage="PRE_ARM",coverage_ns=coverage)
    raw=data.get("micro")
    micro=qualified_microstructure(raw,direction,source_ns,confirmed_since_ns=since) if isinstance(raw,(list,tuple)) else None
    if micro is None:
        return dict(base,reason="MICROSTRUCTURE_NOT_CONFIRMED",stage="CONFIRMED",coverage_ns=coverage)
    # The existing VPT/reversal, impulse/breakout and IV rules have already
    # independently confirmed direction. This gate never generates a candidate.
    result={"scanner":scanner,"status":"CONFIRMED","reason":"SHARED_CAUSAL_CONTEXT_AND_MICROSTRUCTURE",
            "coverage_ns":coverage,"as_of_ns":frame["as_of_ns"],"generation":frame["generation"],
            "roster_revision":frame["roster_revision"],"micro":micro,
            "stage":"EARLY_ENTRY","directional":decision if require_directional else None,
            "positioning":data.get("positioning"),"option_context":data.get("option_context"),
            "live_price_zones":data.get("live_price_zones",[]),"rollover_reference":data.get("rollover_reference"),
            "oi_time_quality":data.get("oi_time_quality"),
            "previous_oi":data.get("previous_oi"),"packet_oi_change":data.get("packet_oi_change"),
            "futures_zones":data.get("futures_zones",[]),"basis":data.get("basis"),
            "previous_price_zones":data.get("previous_price_zones",[]),
            "native_pair":native_evidence if require_native_alignment else None}
    return result


def publication_allowed(mode, context):
    return mode in {"off","observe"} or (mode=="enforce" and context.get("status")=="CONFIRMED")


def alert_evidence_lines(context):
    if not isinstance(context,dict) or context.get("status")!="CONFIRMED":
        return []
    coverage=context.get("coverage_ns")
    micro=context.get("micro")
    duration=micro.get("persistence_ns") if isinstance(micro,dict) else None
    if (type(coverage) is not int or not MIN_CONTEXT_NS<=coverage<=MAX_CONTEXT_NS
            or type(duration) is not int or not NANO<=duration<=2*NANO):
        return []
    lines=[f"Observation: {coverage/NANO/60:.1f}m",
           f"Book-pressure persistence: {duration/NANO:.2f}s (quote proxy)"]
    prev=context.get("previous_oi")
    if isinstance(prev,dict) and type(prev.get("delta")) is int:
        lines.append(f"Previous-session observed OI delta: {prev['delta']:+d}")
    else:
        lines.append("Previous-session OI: UNAVAILABLE")
    change=context.get("packet_oi_change")
    if isinstance(change,dict) and type(change.get("delta")) is int:
        lines.append(f"Observed packet OI change: {change['delta']:+d}; update rate UNKNOWN")
    positioning=context.get("positioning")
    if isinstance(positioning,dict) and positioning.get("status")=="OBSERVED_PACKET_CANDIDATE" and isinstance(positioning.get("classification"),str):
        lines.append("Futures positioning: "+positioning["classification"].replace("_"," ").lower()+" (inferred)")
    decision=context.get("directional")
    if isinstance(decision,dict) and decision.get("state")=="CONFIRMED":
        lines.append("Scanner-specific structure and observed volume confirmed")
    options=context.get("option_context")
    if isinstance(options,dict):
        synthetic=options.get("synthetic")
        if isinstance(synthetic,dict) and synthetic.get("status")=="SECONDARY_ONLY_UNADJUSTED_CARRY":
            lines.append(f"Synthetic basis range: {synthetic['basis_low']:.2f} to {synthetic['basis_high']:.2f} (unadjusted carry)")
    zones=context.get("previous_price_zones") or []
    for zone in zones[:3]:
        if zone.get("name") in {"PDH","PDL","VWAP_PROXY"} and _valid_number(zone.get("level")):
            lines.append(f"Previous {zone['name']}: {zone['level']:.2f} ({zone['state']})")
    pair=context.get("native_pair")
    if isinstance(pair,dict) and pair.get("status")=="ALIGNED_NATIVE_PAIR":
        lines.append("Native CE/PE IV and shared executable quotes aligned")
    return lines
