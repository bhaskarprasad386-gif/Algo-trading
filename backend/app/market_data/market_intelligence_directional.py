"""Causal shared evidence for independent scanner decisions.

This module does not originate alerts. Provisional directional policies only
qualify the existing independent strategies. All price/volume/quote evidence
comes from the bounded current session; previous-session levels are references.
"""
from dataclasses import asdict
from math import isfinite, sqrt

from .market_intelligence_options import ExecutableQuote, synthetic_forward
from .market_intelligence_zones import classify_positioning

NANO = 1_000_000_000
SCANNERS = ("VPT_X", "EARLY_IMPULSE_PRO", "VOLATILITY_PULSE_PRO")


def number(value):
    return type(value) in (int, float) and isfinite(value)


def packet_positioning(change, now_ns):
    if (not change or not 0 <= now_ns - change["observed_at_ns"] <= 300 * NANO):
        return {"status": "UNAVAILABLE"}
    return {"status": "OBSERVED_PACKET_CANDIDATE",
            "classification": classify_positioning(change["price_delta"], change["delta"]),
            "delta": change["delta"], "price_delta": change["price_delta"],
            "observed_at_ns": change["observed_at_ns"],
            "provenance": "CONTRACT_OI_PACKET_CHANGE_NOT_ACTUAL_POSITIONS",
            "velocity": None, "acceleration": None}


def option_context(contracts, quotes, packet_oi, changes, future, future_row,
                   *, now_ns, required_pair_count=None):
    """Exact active option pairs only: no cross-expiry subtraction or side inference."""
    pairs = {}
    for contract in contracts:
        pairs.setdefault(contract.strike, {})[contract.option_type] = contract
    matched = []
    synth = []
    forward = None
    if future_row and number(future_row.bid) and number(future_row.ask):
        forward = ExecutableQuote(future, future_row.timestamp_ns, future_row.bid, future_row.ask)
    for strike, pair in sorted(pairs.items()):
        if set(pair) != {"CE", "PE"}:
            continue
        ce, pe = pair["CE"], pair["PE"]
        if ce.expiry != pe.expiry:
            continue
        c, p = packet_oi.get(ce), packet_oi.get(pe)
        if c and p and all(0 <= now_ns - x[0] <= 300 * NANO for x in (c, p)):
            row = {"strike": strike, "expiry": ce.expiry, "ce_token": ce.token, "pe_token": pe.token,
                   "ce_oi": c[1], "pe_oi": p[1], "ce_observed_ns": c[0], "pe_observed_ns": p[0]}
            for side, contract in (("ce", ce), ("pe", pe)):
                delta = changes.get(contract)
                row[side + "_delta"] = (delta["delta"] if delta and
                    0 <= now_ns - delta["observed_at_ns"] <= 300 * NANO else None)
            matched.append(row)
        cq, pq = quotes.get(ce), quotes.get(pe)
        if forward and cq and pq:
            evidence = synthetic_forward(
                ExecutableQuote(ce, cq["quote_ns"], cq["bid"], cq["ask"]),
                ExecutableQuote(pe, pq["quote_ns"], pq["bid"], pq["ask"]),
                forward, now_ns=now_ns, max_relative_spread=.05)
            synth.append({"strike": strike, **asdict(evidence)})
    valid = [x for x in synth if x["status"] == "SECONDARY_ONLY_UNADJUSTED_CARRY"]
    if valid:
        # Closest strike to actual future, not highest divergence.
        synthetic = min(valid, key=lambda x: abs(x["strike"] - future_row.price))
    elif contracts and contracts[0].expiry != future.expiry:
        synthetic = {"status": "MATCHING_ACTUAL_EXPIRY_UNAVAILABLE"}
    else:
        synthetic = {"status": "UNAVAILABLE"}
    # Concentration is actual OI at a strike, not a buy/sell inference.
    expected = required_pair_count if required_pair_count is not None else len(pairs)
    complete = bool(pairs) and len(matched) == len(pairs) == expected
    peaks = {}
    if complete:
        for side in ("ce", "pe"):
            peak = max(matched, key=lambda r: (r[side+"_oi"], -r["strike"]))
            peaks[side] = {"strike": peak["strike"], "oi": peak[side+"_oi"],
                           "token": peak[side+"_token"]}
    return {"status": "COMPLETE_OBSERVED_PAIRS" if complete else "PARTIAL_OR_UNAVAILABLE",
            "matched_pairs": len(matched), "expected_pairs": expected,
            "peaks": peaks, "strikes": matched,
            "synthetic": synthetic, "provenance": "PACKET_STRIKE_OI_NOT_AGGRESSOR_SIDE"}


def closed_structure(candles, now_ns, *, session_open_ns=None):
    """Compare two non-overlapping closed swing windows; no developing candles."""
    suffix = []
    for c in reversed(candles):
        if (not c.complete or c.quality != "CONTINUOUS" or c.end_ns > now_ns
                or (suffix and c.end_ns != suffix[-1].start_ns)):
            break
        suffix.append(c)
    rows = tuple(reversed(suffix))
    if len(rows) < 4:
        return {"status": "UNAVAILABLE"}
    recent, older = rows[-2:], rows[:-2]
    recent_low, recent_high = min(c.low for c in recent), max(c.high for c in recent)
    prior_low, prior_high = min(c.low for c in older[-10:]), max(c.high for c in older[-10:])
    # Actual prior and recent swing prices, not forward-looking pivots.
    prior_move = older[-1].close - older[0].open
    recent_move = recent[-1].close - recent[0].open
    volumes = [c.traded_volume for c in older[-5:] if type(c.traded_volume) is int]
    last_volume = recent[-1].traded_volume
    volume_expansion = (last_volume / (sum(volumes)/len(volumes))
                        if volumes and sum(volumes)>0 and type(last_volume) is int else None)
    old_ranges = [c.high-c.low for c in older[-5:]]
    old_range = sum(old_ranges)/len(old_ranges)
    recent_range = sum(c.high-c.low for c in recent)/len(recent)
    closes = [c.close for c in rows]
    def rsi(values):
        moves = [b-a for a,b in zip(values[-15:],values[-14:])]
        gain = sum(max(0.,m) for m in moves)
        loss = sum(max(0.,-m) for m in moves)
        return 50. if gain==loss==0 else 100. if loss==0 else 100.-100./(1.+gain/loss)
    def band_width(values):
        sample = values[-20:]
        mean = sum(sample)/len(sample)
        return 4*sqrt(sum((x-mean)**2 for x in sample)/len(sample))
    prior_rsi, recent_rsi = (rsi(closes[:-2]),rsi(closes)) if len(closes)>=17 else (None,None)
    prior_bb, recent_bb = (band_width(closes[:-2]),band_width(closes)) if len(closes)>=22 else (None,None)
    opening = tuple(c for c in rows if session_open_ns is not None
                    and session_open_ns<=c.start_ns<session_open_ns+300*NANO)
    opening_range = ({"high":max(c.high for c in opening),"low":min(c.low for c in opening)}
                     if len(opening)==5 and opening[0].start_ns==session_open_ns
                     and opening[-1].end_ns==session_open_ns+300*NANO else None)
    return {"status": "READY", "prior_low": prior_low, "prior_high": prior_high,
            "recent_low": recent_low, "recent_high": recent_high,
            "prior_move": prior_move, "recent_move": recent_move,
            "last_close": recent[-1].close, "volume_expansion": volume_expansion,
            "range_expansion": recent_range/old_range if old_range>0 else None,
            "prior_rsi":prior_rsi,"recent_rsi":recent_rsi,
            "bb_expansion":recent_bb/prior_bb if prior_bb is not None and prior_bb>0 else None,
            "closed_count": len(rows), "closed_end_ns": recent[-1].end_ns,
            "opening_range":opening_range}


def directional_evidence(*, scanner, direction, data, now_ns):
    """Separate reversal, impulse and volatility qualification.

    Missing longer indicators or a previous-session file do not require waiting
    60 minutes. They remain unavailable rather than manufacturing evidence.
    """
    if scanner not in SCANNERS or direction not in {"BUY", "SELL"}:
        return {"state": "OBSERVING", "reason": "INVALID_SCANNER_DIRECTION"}
    if data.get("status") != "READY":
        return {"state": "OBSERVING", "reason": "OBSERVATION_NOT_READY"}
    sign = 1 if direction == "BUY" else -1
    windows = {w.get("minutes"): w for w in data.get("windows", ())}
    short = windows.get(5, {})
    imbalance, move, volume = (short.get("quote_imbalance"), short.get("price_change"), short.get("volume_delta"))
    if (short.get("status") not in {"FULL", "PARTIAL"} or
            not number(imbalance) or not number(move) or type(volume) is not int or volume <= 0):
        return {"state": "OBSERVING", "reason": "FIVE_MINUTE_PRESSURE_UNAVAILABLE"}
    if sign * imbalance < -.10:
        return {"state": "INVALIDATED", "reason": "OPPOSING_OBSERVED_BOOK_PRESSURE"}
    structure = data.get("structure", {})
    last, vwap = data.get("last_price"), short.get("observed_vwap_proxy")
    if structure.get("status") != "READY" or not number(last):
        return {"state": "OBSERVING", "reason": "CLOSED_SWING_CONTEXT_UNAVAILABLE"}
    recent = structure["recent_move"]
    prior = structure["prior_move"]
    supported = any(z.get("state") == "HELD" and z.get("side") == ("SUPPORT" if sign>0 else "RESISTANCE")
                    and number(z.get("level")) and abs(last-z["level"])/last <= .003
                    for z in tuple(data.get("previous_price_zones", ())) + tuple(data.get("live_price_zones", ())))
    positioning = data.get("positioning", {})
    classification = positioning.get("classification")
    aligned_oi = classification in (("LONG_BUILDUP_CANDIDATE", "SHORT_COVERING_CANDIDATE")
                                   if sign>0 else ("SHORT_BUILDUP_CANDIDATE", "LONG_UNWINDING_CANDIDATE"))
    opposed_oi = classification in (("SHORT_BUILDUP_CANDIDATE", "LONG_UNWINDING_CANDIDATE")
                                   if sign>0 else ("LONG_BUILDUP_CANDIDATE", "SHORT_COVERING_CANDIDATE"))
    # OI is advisory. Opposing context can require extra price validation;
    # unverified OI time is never upgraded into actual participant intent.
    evidence = ["OBSERVED_VOLUME_PARTICIPATION"]
    if aligned_oi:
        evidence.append("ALIGNED_PACKET_POSITIONING_CANDIDATE")
    if supported:
        evidence.append("HELD_DIRECTIONAL_PRICE_ZONE")
    if scanner == "VPT_X":
        swing = sign * prior < 0 and sign * recent > 0
        expansion = (sign * recent > 0 and number(structure.get("range_expansion"))
                     and structure["range_expansion"] >= 1.25)
        rsi_divergence = (number(structure.get("prior_rsi")) and number(structure.get("recent_rsi"))
                          and sign*(structure["recent_rsi"]-structure["prior_rsi"])>0
                          and ((sign>0 and structure["recent_low"]<structure["prior_low"])
                               or (sign<0 and structure["recent_high"]>structure["prior_high"])))
        if rsi_divergence:
            evidence.append("CLOSED_SWING_RSI_DIVERGENCE_CANDIDATE")
        elif number(structure.get("recent_rsi")):
            evidence.append("CLOSED_RSI_AVAILABLE")
        if number(structure.get("bb_expansion")) and structure["bb_expansion"]>1.:
            evidence.append("CLOSED_BOLLINGER_EXPANSION")
        setup = swing or (supported and sign * recent > 0) or (expansion and sign * prior <= 0) or (rsi_divergence and sign*recent>0)
        if setup:
            evidence.append("CAUSAL_SWING_TRANSFER" if swing else "ZONE_OR_COMPRESSION_REACTION")
    elif scanner == "EARLY_IMPULSE_PRO":
        boundary = structure["prior_high"] if sign>0 else structure["prior_low"]
        near = sign*(last-boundary)/last >= -.001
        opening=structure.get("opening_range")
        if opening:
            level=opening["high"] if sign>0 else opening["low"]
            if sign*(last-level)/last>=-.001:
                near=True
                evidence.append("CURRENT_WINDOW_OPENING_RANGE_APPROACH")
        setup = bool(number(vwap) and sign*(last-vwap)>=0 and sign*recent>0 and near)
        if setup:
            evidence.append("VWAP_AND_PRIOR_SWING_APPROACH")
    else:
        setup = sign*move>0 and sign*recent>=0
        if setup:
            evidence.append("FUTURES_PRICE_PARTICIPATION")
        options=data.get("option_context",{})
        if options.get("status")=="COMPLETE_OBSERVED_PAIRS":
            evidence.append("MATCHED_STRIKE_OI_CONCENTRATION")
        if options.get("migration",{}).get("status")=="SAME_ROSTER_OBSERVED_PEAK_SHIFT":
            evidence.append("OBSERVED_STRIKE_CONCENTRATION_MIGRATION")
        if options.get("synthetic",{}).get("status")=="SECONDARY_ONLY_UNADJUSTED_CARRY":
            evidence.append("SAME_EXPIRY_EXECUTABLE_SYNTHETIC_CONTEXT")
    if not setup:
        return {"state": "OBSERVING", "reason": "SCANNER_STRUCTURE_UNCONFIRMED",
                "evidence": evidence}
    if sign*imbalance < .10 or (opposed_oi and not supported and sign*recent<=0):
        return {"state": "PRE_ARM", "reason": "DIRECTIONAL_PRESSURE_PENDING", "evidence": evidence}
    evidence.append("DIRECTIONAL_BOOK_PRESSURE_PROXY")
    # Longer observation windows are contextual; no lookahead or wait-60m rule.
    for horizon in (15,30,60):
        w=windows.get(horizon,{})
        if w.get("status") in {"PARTIAL","FULL"} and number(w.get("quote_imbalance")):
            evidence.append(f"{horizon}M_{w['status']}_PRESSURE")
    return {"state": "CONFIRMED", "reason": "SCANNER_SPECIFIC_SHARED_EVIDENCE",
            "evidence": evidence}
