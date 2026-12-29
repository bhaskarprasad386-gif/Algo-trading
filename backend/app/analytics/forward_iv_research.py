"""Bounded, source-aligned synthetic-forward Black-76 research.

Only the analytics child calls the IV solver. The consumer may repeat the
cheap input/price reconciliation, never inversion. No trading authority.
"""
from __future__ import annotations

from math import exp, isfinite, log, sqrt
from statistics import median

from app.analytics.model_iv import _cdf, black_scholes_price, implied_volatility

NS = 1_000_000_000
MAX_AGE_NS = 5 * NS
MAX_SKEW_NS = NS
SCHEMA = "synthetic-forward-black76-research-v1"
AUTHORIZATION = "OBSERVATION_ONLY"


def _finite(value, positive=False):
    return (type(value) in (int, float) and isfinite(value)
            and (not positive or value > 0))


def _timestamp(value):
    return type(value) is int and value > 0


def _result(status, **extra):
    return {"schema": SCHEMA, "authorization": AUTHORIZATION, "status": status, **extra}


def forward_plan(payload):
    """Construct one common forward from three overlapping parity intervals."""
    meta = payload.get("forward_research")
    if not isinstance(meta, dict):
        return _result("NOT_REQUESTED"), ()
    now, ref = meta.get("frame_ns"), meta.get("reference_ns")
    spot, atm, years, step = (meta.get(k) for k in ("spot", "atm", "years", "strike_step"))
    rate = payload.get("risk_free_rate")
    if (not _timestamp(now) or not _timestamp(ref) or ref > now or now-ref > MAX_AGE_NS
            or not all(_finite(v, True) for v in (spot, atm, years, step))
            or years > 1 or not _finite(rate) or abs(rate) > 1):
        return _result("INVALID_OR_STALE_REFERENCE"), ()
    base = {"reference_ns": ref, "frame_ns": now, "years_to_expiry": years,
            "expiry_seconds": years * 365 * 86400, "rate": rate}
    rows = payload.get("contracts")
    expected = meta.get("expected_contracts")
    roster = meta.get("roster")
    if (type(expected) is not int or expected not in (22, 26)
            or not isinstance(roster,list) or len(roster)!=expected
            or not isinstance(rows,list) or not 1<=len(rows)<=expected):
        return _result("INCOMPLETE_PRICE_ROSTER", **base), ()
    by_key, tokens, eligible = {}, set(), {}
    for identity in roster:
        if not isinstance(identity,dict):
            return _result("INVALID_ROSTER", **base), ()
        k,side,token=(identity.get(f) for f in ("strike","option_type","contract_id"))
        if (not _finite(k,True) or side not in ("CE","PE") or not isinstance(token,str)
                or not token or token in tokens or (k,side) in by_key):
            return _result("INVALID_ROSTER", **base), ()
        tokens.add(token)
        by_key[k,side]=token
    seen=set()
    # Existing full authoritative quote roster is mandatory, but a missing
    # executable mark on an outer strike does not erase a valid local surface.
    for row in rows:
        if not isinstance(row,dict):
            return _result("INVALID_ROSTER", **base), ()
        k,side,token=(row.get(f) for f in ("strike","option_type","contract_id"))
        if (not _finite(k,True) or side not in ("CE","PE") or not isinstance(token,str)
                or token in seen or by_key.get((k,side))!=token):
            return _result("INVALID_ROSTER", **base), ()
        seen.add(token)
        stamp, bid, ask, premium = (row.get(f) for f in ("source_timestamp_ns", "bid", "ask", "premium"))
        if (not _timestamp(stamp) or stamp > now or now-stamp > MAX_AGE_NS
                or abs(stamp-ref) > MAX_SKEW_NS
                or not all(_finite(v, True) for v in (bid, ask, premium))
                or ask <= bid or (ask-bid)/premium > .08
                or abs((bid/2+ask/2)-premium) > 1e-7):
            continue
        eligible[k, side] = row
    strikes = sorted({k for k, _ in by_key})
    if (len(strikes)*2 != expected or strikes[len(strikes)//2] != atm
            or any(abs((b-a)-step) > 1e-8 for a,b in zip(strikes,strikes[1:]))
            or any((k,s) not in by_key for k in strikes for s in ("CE","PE"))):
        return _result("INVALID_ROSTER", **base), ()
    df_inv = exp(rate*years)
    intervals = []
    all_stamps = [ref]
    for strike in (atm-step, atm, atm+step):
        call, put = eligible.get((strike,"CE")), eligible.get((strike,"PE"))
        if call is None or put is None:
            return _result("INSUFFICIENT_ALIGNED_PARITY_PAIRS", **base), ()
        all_stamps += [call["source_timestamp_ns"], put["source_timestamp_ns"]]
        low = strike + df_inv*(call["bid"]-put["ask"])
        high = strike + df_inv*(call["ask"]-put["bid"])
        mid = strike + df_inv*(call["premium"]-put["premium"])
        if not all(_finite(v, True) for v in (low, high, mid)) or high < low:
            return _result("INVALID_PARITY_INTERVAL", **base), ()
        intervals.append((low, high, mid))
    if max(all_stamps)-min(all_stamps) > MAX_SKEW_NS:
        return _result("PARITY_CLOCK_SKEW", **base), ()
    low, high = max(x[0] for x in intervals), min(x[1] for x in intervals)
    if low > high:
        return _result("DISJOINT_PARITY_INTERVALS", **base), ()
    forward = min(high, max(low, median(x[2] for x in intervals)))
    # Only OTM/ATM wings; at most 14 legs on NIFTY, 12 BANKNIFTY.
    # Enforce the same clock envelope against every anchor mark, not just spot.
    candidates = tuple(row for (k, side), row in sorted(eligible.items())
                       if ((side=="CE" and k>=forward) or (side=="PE" and k<=forward))
                       and max(max(all_stamps),row["source_timestamp_ns"])
                           - min(min(all_stamps),row["source_timestamp_ns"]) <= MAX_SKEW_NS)
    return _result("FORWARD_READY", **base, forward=forward, parity_low=low, parity_high=high,
                   parity_pairs=3, parity_pair_strikes=[atm-step,atm,atm+step],
                   parity_source_skew_ms=(max(all_stamps)-min(all_stamps))/1e6,
                   synthetic_forward_minus_spot=forward-spot,
                   eligible_wing_contracts=len(candidates), strike_step=step,
                   forward_source="SAME_EXPIRY_PUT_CALL_PARITY",
                   delta_convention="UNDISCOUNTED_FORWARD_DELTA"), candidates


def solve_forward_research(payload):
    """Called on analytics child only; existing BS inversion is Black-76 when
    spot=F*exp(-rT), q=0. Do not substitute the scanner's spot-based model.
    """
    plan, rows = forward_plan(payload)
    if plan["status"] != "FORWARD_READY":
        return plan
    years, rate = plan["years_to_expiry"], plan["rate"]
    discounted_forward = plan["forward"] * exp(-rate*years)
    solved = []
    for row in rows:
        identity = {"contract_id":row["contract_id"], "source_timestamp_ns":row["source_timestamp_ns"],
                    "strike":row["strike"], "option_type":row["option_type"]}
        try:
            iv = implied_volatility(row["option_type"], discounted_forward, row["strike"],
                                    years, row["premium"], rate, 0.0)
            solved.append({**identity, "status":"VALID", "iv":iv.volatility,
                           "model_price":iv.model_price, "price_error":iv.absolute_price_error})
        except (ArithmeticError, TypeError, ValueError):
            solved.append({**identity, "status":"NO_SOLUTION"})
    return {**plan, "results":solved}


def reconcile_forward(payload, response):
    """Return validated research only; malformed/old worker does not veto spot IV."""
    plan, candidates = forward_plan(payload)
    if not isinstance(response, dict) or any(response.get(k)!=v for k,v in plan.items()):
        return _result("WORKER_RESEARCH_UNAVAILABLE_OR_MISMATCH")
    if plan["status"] != "FORWARD_READY":
        return plan
    results = response.get("results")
    if not isinstance(results,list) or len(results)!=len(candidates):
        return _result("INVALID_FORWARD_RESULT")
    rows = []
    years, rate, forward = plan["years_to_expiry"], plan["rate"], plan["forward"]
    discounted_forward = forward*exp(-rate*years)
    for row, candidate in zip(results, candidates):
        if not isinstance(row,dict) or any(row.get(k)!=candidate[k] for k in
                    ("contract_id","source_timestamp_ns","strike","option_type")):
            return _result("INVALID_FORWARD_RESULT")
        if row.get("status")=="NO_SOLUTION":
            continue
        iv, price, error = (row.get(k) for k in ("iv","model_price","price_error"))
        if (row.get("status")!="VALID" or not _finite(iv,True) or iv>5
                or not _finite(price,True) or not _finite(error) or not 0<=error<=1e-6
                or abs(price-candidate["premium"])>1e-6
                or abs(abs(price-candidate["premium"])-error)>1e-8):
            return _result("INVALID_FORWARD_RESULT")
        theoretical = black_scholes_price(row["option_type"], discounted_forward, row["strike"],
                                          years, iv, rate, 0.0)
        if abs(theoretical-price)>1e-6:
            return _result("INVALID_FORWARD_RESULT")
        d1=(log(forward)-log(row["strike"])+.5*iv*iv*years)/(iv*sqrt(years))
        delta = _cdf(d1) if row["option_type"]=="CE" else _cdf(d1)-1
        rows.append({"token":row["contract_id"],"source_timestamp_ns":row["source_timestamp_ns"],
                     "strike":row["strike"],"option_type":row["option_type"],
                     "iv_points":iv*100, "forward_delta":delta})
    return {**plan, "valid_wing_contracts":len(rows), "wing_rows":rows,
            **risk_reversal(rows, plan["strike_step"])}


def _wing(rows, side, step):
    """Bracket 25 absolute forward delta using adjacent real strikes only."""
    wing = sorted((r for r in rows if r["option_type"]==side), key=lambda r:r["strike"])
    if not wing:
        return None
    # A nonmonotonic delta surface is ambiguous. Never cherry-pick crossings.
    values=[abs(r["forward_delta"]) for r in wing]
    if any((b>a if side=="CE" else b<a) for a,b in zip(values,values[1:])):
        return None
    exact = [r for r,d in zip(wing,values) if abs(d-.25)<=1e-10]
    if len(exact)>1:
        return None
    if exact:
        r=exact[0]
        return {"iv_points":r["iv_points"],"endpoints":[{"token":r["token"],"weight":1.0}]}
    for a,b,da,db in zip(wing,wing[1:],values,values[1:]):
        if min(da,db)<.25<max(da,db) and abs(b["strike"]-a["strike"]-step)<=1e-8:
            w=(.25-da)/(db-da)
            return {"iv_points":a["iv_points"]*(1-w)+b["iv_points"]*w,
                    "endpoints":[{"token":a["token"],"weight":1-w},{"token":b["token"],"weight":w}]}
    return None


def risk_reversal(rows, step):
    call, put = _wing(rows,"CE",step), _wing(rows,"PE",step)
    if call and put:
        tokens = {e["token"] for wing in (call,put) for e in wing["endpoints"]}
        stamps = [row["source_timestamp_ns"] for row in rows if row["token"] in tokens]
        if max(stamps)-min(stamps)>MAX_SKEW_NS:
            return {"risk_reversal_status":"DELTA_ENDPOINT_CLOCK_SKEW", "call_25d":None,
                    "put_25d":None, "risk_reversal_25d_iv_points":None}
    return {"risk_reversal_status":"OBSERVED" if call is not None and put is not None else "DELTA_25_NOT_BRACKETED",
            "call_25d":call, "put_25d":put,
            "risk_reversal_25d_iv_points":call["iv_points"]-put["iv_points"] if call and put else None}
