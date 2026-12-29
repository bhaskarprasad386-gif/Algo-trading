"""Score-independent Early Impulse candidate; provisional research parameters."""
from math import isfinite, isclose
from statistics import median
from .common_futures_pressure import Pressure
from .early_impulse_structure import directional_room, session_matches

POLICY = "CONFIRMATION_ONLY_V1"
FLOORS = {"NIFTY": 10., "BANKNIFTY": 20.}
GATES = ("data", "pressure", "volume", "oi", "basis", "spread", "structure",
         "risk", "options", "cross", "prior_structure", "target_room")

def num(x):
    return type(x) in (int, float) and isfinite(x)

def series(x):
    return list(x) if isinstance(x, (list, tuple)) and all(num(v) and v > 0 for v in x) else []

def directional_regime(prices, sign, noise):
    """Bounded quote-path evidence, not candle ADX or a weighted score.

    Ignore consecutive unchanged prices for geometry. Compare the final two
    distinct prices with the *preceding* range, so one local high/low inside
    a wider balanced range cannot become an entry. No tick-age cutoff.
    Thresholds are provisional and must be assessed on recorded holdout data.
    """
    distinct = []
    for price in prices[-120:]:
        if not distinct or price != distinct[-1]:
            distinct.append(price)
    rows = distinct[-24:]
    if len(rows) < 8 or sign not in (-1, 1) or not num(noise) or noise <= 0:
        return {"state": "INSUFFICIENT", "accepted": False, "distinct_prices": len(rows)}
    prior = rows[:-2]
    boundary = max(prior) if sign > 0 else min(prior)
    prior_width = max(prior) - min(prior)
    path = sum(abs(b-a) for a,b in zip(rows,rows[1:]))
    tail = rows[-6:]
    tail_path = sum(abs(b-a) for a,b in zip(tail,tail[1:]))
    displacement = sign * (rows[-1] - rows[0])
    efficiency = displacement/path if path else 0.
    tail_efficiency = sign*(tail[-1]-tail[0])/tail_path if tail_path else 0.
    first_clearance = sign*(rows[-2]-boundary)
    clearance = sign*(rows[-1]-boundary)
    # A trivial marginal new high/low is not the first accepted breakout.
    # Require meaningful clearance on BOTH prices, not only the final jump.
    # Avoid chasing a jump already far beyond its observed range boundary.
    # This is a provisional geometry limit, not an estimate of future return.
    no_chase = clearance <= noise
    accepted = (displacement >= noise and first_clearance >= .15*noise
                and clearance >= .25*noise and no_chase
                and sign*(rows[-1]-rows[-2]) > 0)
    trend = efficiency >= .55 and tail_efficiency >= .65
    expansion = prior_width <= 2*noise and tail_efficiency >= .65
    state = ("TRENDING" if trend else "RANGE_EXPANSION" if expansion else "SIDEWAYS") if accepted else (
        "EXTENDED_BREAKOUT" if not no_chase and first_clearance >= .15*noise else
        "BREAKOUT_UNCONFIRMED" if clearance > 0 else "SIDEWAYS")
    return {"state": state, "accepted": bool(accepted and (trend or expansion)),
            "distinct_prices": len(rows), "prior_boundary": boundary,
            "prior_range_points": prior_width, "clearance_points": clearance,
            "first_clearance_points": first_clearance, "no_chase": no_chase,
            "directional_efficiency": efficiency, "recent_directional_efficiency": tail_efficiency,
            "displacement_points": displacement}


def futures_release_quality(pressure, sign):
    """Veto explicitly conflicting flow; absent optional proxies are not proof.

    The mandatory price, volume, OFI and book gates remain independent.
    Acceleration alone is not a veto: sustained positive flow may decelerate.
    """
    if not isinstance(pressure, Pressure) or sign not in (-1, 1):
        return {"accepted": False, "conflicts": ["DIRECTION_UNAVAILABLE"]}
    e = pressure.evidence
    if e is None:
        return {"accepted": False, "conflicts": ["EVIDENCE_UNAVAILABLE"]}
    side = "BULLISH" if sign > 0 else "BEARISH"
    opposite = "BEARISH" if sign > 0 else "BULLISH"
    conflicts = []
    for name, value in (("FLOW_EMA", pressure.flow_ema),
                        ("TOUCH_VOLUME_BIAS", pressure.touch_volume_bias),
                        ("MICROPRICE", e.microprice_displacement)):
        if value is not None and (not num(value) or sign*value < 0):
            conflicts.append(name)
    if pressure.exhaustion_proxy == side:
        conflicts.append("DIRECTIONAL_EXHAUSTION")
    if pressure.absorption_proxy == opposite:
        conflicts.append("OPPOSING_ABSORPTION")
    if pressure.price_flow_divergence is True:
        conflicts.append("PRICE_FLOW_DIVERGENCE")
    return {"accepted": not conflicts, "conflicts": conflicts,
            "flow_acceleration": pressure.flow_acceleration,
            "touch_volume_bias": pressure.touch_volume_bias,
            "exhaustion_proxy": pressure.exhaustion_proxy,
            "absorption_proxy": pressure.absorption_proxy}


def major_level_release(prices, sign, noise, context, underlying, session, pressure):
    """Alternative to a range breakout: observed major-level rejection.

    Require a prior-session/weekly level, a recent distinct-price pivot,
    two forward release prices, supportive futures book and flow. No
    inference of actual trade aggressors from quotes. No age cutoff.
    """
    out = {"accepted": False, "state": "NO_MAJOR_LEVEL_RELEASE"}
    if (sign not in (-1, 1) or not num(noise) or noise <= 0
            or not isinstance(context, dict) or context.get("for_session") != session
            or not isinstance(pressure, Pressure) or pressure.status != "PERSISTENT"):
        return out
    row = context.get("indices", {}).get(underlying, {})
    rows = []
    for price in prices[-120:]:
        if not rows or price != rows[-1]:
            rows.append(price)
    rows = rows[-12:]
    if len(rows) < 8:
        return out
    pivot_index = min(range(len(rows)-2), key=lambda i: sign*rows[i])
    pivot = rows[pivot_index]
    if not 2 <= pivot_index <= len(rows)-3:
        return out
    names = ("previous_low", "weekly_low") if sign > 0 else ("previous_high", "weekly_high")
    levels = [(abs(pivot-row[k]), k, row[k]) for k in names
              if num(row.get(k)) and row[k] > 0]
    if not levels:
        return out
    distance, kind, level = min(levels)
    release = rows[pivot_index:]
    progress = sign*(release[-1]-pivot)
    path = sum(abs(b-a) for a,b in zip(release,release[1:]))
    approach = sign*(rows[pivot_index-2]-pivot)
    e = pressure.evidence
    side = "BULLISH" if sign > 0 else "BEARISH"
    opposite = "BEARISH" if sign > 0 else "BULLISH"
    flow = (e is not None and num(pressure.flow_ema) and sign*pressure.flow_ema >= .1
            and num(e.microprice_displacement) and sign*e.microprice_displacement > 0
            and (pressure.refill_support == side or pressure.liquidity_thinning_proxy == side)
            and pressure.absorption_proxy != opposite and pressure.exhaustion_proxy != side)
    accepted = (distance <= .5*noise and approach >= .5*noise
                and noise <= progress <= 2*noise and path > 0 and progress/path >= .65
                and sign*(rows[-2]-level) >= .15*noise
                and sign*(rows[-1]-rows[-2]) > 0 and flow)
    edge = max(rows[:pivot_index]) if sign > 0 else min(rows[:pivot_index])
    room = sign*(edge-rows[-1])
    return {"accepted": bool(accepted), "state": "MAJOR_LEVEL_RELEASE" if accepted else "LEVEL_RELEASE_UNCONFIRMED",
            "level_kind": kind, "level": level, "pivot": pivot,
            "approach_points": approach, "release_points": progress,
            "book_flow_support": bool(flow), "local_room_points": room if room > 0 else None}


def is_confirmed(r):
    if not isinstance(r, dict):
        return False
    g = r.get("confirmation_gates")
    floor = FLOORS.get(r.get("underlying"))
    sequence = r.get("pressure_sequence")
    if (r.get("decision_policy") != POLICY or r.get("direction") not in ("BUY", "SELL")
            or floor is None or r.get("stage") == "PRE_IMPULSE_WARNING"
            or type(sequence) is not int or sequence <= 0
            or not isinstance(g, dict) or set(g) != set(GATES)
            or not all(g[k] is True for k in GATES)
            or not all(num(r.get(k)) and r[k] > 0 for k in ("entry", "invalidation", "target_1", "noise_floor"))):
        return False
    s = 1 if r["direction"] == "BUY" else -1
    risk=s*(r["entry"]-r["invalidation"])
    reward=s*(r["target_1"]-r["entry"])
    return floor<=r["noise_floor"]<=risk<=3*r["noise_floor"] and isclose(reward,1.5*risk,rel_tol=1e-9,abs_tol=1e-8)


def validate_delivery_policy(signal, confirmation_only):
    """Pin caller policy; never infer legacy fallback from missing metadata."""
    if not isinstance(signal, dict):
        raise ValueError("invalid signal payload")
    if confirmation_only:
        if not is_confirmed(signal):
            raise ValueError("confirmation-only entry required")
    elif signal.get("decision_policy") is not None:
        raise ValueError("signal policy mismatch")

def apply_confirmation(result, f, p, underlying, oi=None, *, structure=None, session=None):
    """Direction and eligibility do not depend on legacy score, grade or votes."""
    g = dict.fromkeys(GATES, False)
    raw_spot = series(f.get("prices"))[-120:]
    spot = raw_spot[-24:]
    fut = series(f.get("future_prices"))[-12:]
    paired = series(f.get("spot_prices"))[-12:]
    cross = series(f.get("cross_prices"))[-24:]
    current = f.get("current_price")
    floor = FLOORS.get(underlying)
    steps = [abs(b-a) for a,b in zip(spot,spot[1:]) if b != a]
    noise = max(floor,3*median(steps)) if floor and steps else floor
    d = {"BULLISH":"BUY","BEARISH":"SELL"}.get(p.direction if isinstance(p,Pressure) else None,"NEUTRAL")
    s = 1 if d == "BUY" else -1 if d == "SELL" else 0
    g["data"] = bool(floor and len(spot)>=8 and num(current) and current==spot[-1] and f.get("feed_ready") is True)
    e = p.evidence if isinstance(p,Pressure) else None
    quality = futures_release_quality(p, s)
    if e is not None and s:
        g["pressure"] = bool(p.status=="PERSISTENT" and p.persistence>=2 and num(e.price_delta)
            and s*e.price_delta>0 and num(e.normalized_ofi) and s*e.normalized_ofi>=.1
            and num(e.book_imbalance) and s*e.book_imbalance>=.1 and quality["accepted"])
        g["volume"] = bool(e.volume_status=="OBSERVED" and num(e.volume_delta) and e.volume_delta>0
            and num(e.signed_touch_volume_proxy)
            and s*e.signed_touch_volume_proxy >= 0.15 * e.volume_delta
            and p.volume_expansion is True)
        g["spread"] = bool(num(e.spread) and e.spread>0 and num(e.spread_bps)
            and e.spread_bps<=2 and p.spread_expansion is not True)
        g["oi"] = bool(isinstance(oi,dict) and oi.get("positioning") in (
            ("LONG_BUILD_UP","SHORT_COVERING") if s>0 else ("SHORT_BUILD_UP","LONG_UNWINDING"))
            and num(oi.get("price")) and num(e.price) and noise and s*(e.price-oi["price"])>=-0.5*noise
            and type(oi.get("sequence")) is int and 0<oi["sequence"]<=e.sequence)
        if len(fut)==len(paired) and len(fut)>=3:
            g["basis"] = bool(num(e.basis) and s*((fut[-1]-paired[-1])-(fut[0]-paired[0]))>0
                              and s*(fut[-1]-fut[0])>0)
    stop=target=risk=None
    regime = directional_regime(raw_spot, s, noise)
    level_release = major_level_release(raw_spot, s, noise, structure, underlying, session, p)
    # Independent structure path; never bypass OI, volume, book or basis.
    if g["data"] and s and noise:
        prior=spot[:-1]
        g["structure"] = regime["accepted"] or level_release["accepted"]
        stop=(level_release["pivot"] if level_release["accepted"] and not regime["accepted"]
              else min(prior) if s>0 else max(prior))
        risk=s*(current-stop)
        g["risk"]=noise<=risk<=3*noise
        if g["risk"]:
            target=current+s*1.5*risk
            g["risk"]=target>0
        features=result.get("features",{})
        option=features.get("option_confirmation")
        shift=features.get("option_premium_shift")
        opposite="SELL" if s>0 else "BUY"
        premium_conflict=(isinstance(shift,dict) and shift.get("state")=="DIRECTIONAL"
                          and shift.get("source_session")==session
                          and shift.get("direction")==opposite)
        g["options"]=option != opposite and not premium_conflict
        g["cross"]=len(cross)>=2 and s*(cross[-1]-cross[0])/cross[0]>=-0.25*noise/current
    room = None
    g["prior_structure"] = bool(structure and structure.get("for_session") == session
        and underlying in structure.get("indices", {}) and e is not None
        and session_matches(e.source_ns, session))
    if g["prior_structure"] and g["risk"]:
        room=directional_room(structure,underlying,session,current,s,target)
        g["target_room"]=bool(room and room["target_room_ok"])
        if level_release["accepted"] and not regime["accepted"]:
            local_room = level_release["local_room_points"]
            g["target_room"] = (g["target_room"] and local_room is not None
                                and local_room >= s*(target-current))
    eligible=all(g.values())
    return {**result,"underlying":underlying,"decision_policy":POLICY,"direction":d,"confirmation_gates":g,
            "pressure_sequence": e.sequence if e is not None else None,
            "prior_structure_evidence":room,
            "regime_evidence":regime,
            "major_level_evidence":level_release,
            "futures_release_quality":quality,
            "setup_kind":("RANGE_BREAKOUT" if regime["accepted"] else
                          "MAJOR_LEVEL_REVERSAL" if level_release["accepted"] else "WAIT"),
            "futures_confirmation_evidence":{
                "positioning": oi.get("positioning") if isinstance(oi,dict) else None,
                "positioning_sequence": oi.get("sequence") if isinstance(oi,dict) else None,
                "book_imbalance": e.book_imbalance if e is not None else None,
                "normalized_ofi": e.normalized_ofi if e is not None else None,
                "microprice_displacement": e.microprice_displacement if e is not None else None,
                "volume_delta": e.volume_delta if e is not None else None,
                "flow_ema": p.flow_ema if isinstance(p,Pressure) else None,
                "refill_support": p.refill_support if isinstance(p,Pressure) else None,
                "liquidity_thinning_proxy": p.liquidity_thinning_proxy if isinstance(p,Pressure) else None},
            "noise_floor":noise,"eligible":eligible,"grade":"CONFIRMED" if eligible else "WAIT",
            "rejection_reasons":[k.upper() for k,v in g.items() if not v],
            "entry":current if eligible else None,"invalidation":stop if eligible else None,
            "target_1":target if eligible else None,"risk_distance":risk if eligible else None,
            "risk_reward":1.5 if eligible else None}
