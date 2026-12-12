"""Bounded adjacent-strike corroboration; no independent signal authority."""
from .data_adapter import contract_identity
from .conditions import _momentum_errors, _positive


def _leg_evidence(history, live, *, underlying, now_ns, anchor_interval):
    if live is None or len(history) < 2:
        return {"status": "UNAVAILABLE", "reason": "MISSING_LEG_HISTORY"}
    a, b = history[-2:]
    z = live
    if (any(contract_identity(row) != contract_identity(z) for row in (a,b))
            or any(_momentum_errors(row, underlying, now_ns) for row in (a,b,z))
            or any(type(row.source_timestamp_ns) is not int
                   or not 0 < row.source_timestamp_ns <= now_ns
                   or not 0 < row.spot_timestamp_ns <= now_ns
                   or (row.oi_timestamp_ns is not None and row.oi_timestamp_ns > now_ns)
                   for row in (a,b,z))
            or not a.source_timestamp_ns < b.source_timestamp_ns < z.source_timestamp_ns
            or any(type(row.volume) is not int or row.volume < 0 for row in (a,b,z))
            or not _positive(b.ltp) or not _positive(z.ltp)):
        return {"status": "UNAVAILABLE", "reason": "UNVERIFIED_LEG"}
    base = b.volume-a.volume
    delta = z.volume-b.volume
    if base <= 0 or delta < 0:
        return {"status": "UNAVAILABLE", "reason": "UNVERIFIED_VOLUME_BASELINE"}
    ratio = delta*(b.source_timestamp_ns-a.source_timestamp_ns)/(base*(z.source_timestamp_ns-b.source_timestamp_ns))
    overlap = max(anchor_interval[0], b.source_timestamp_ns) < min(anchor_interval[1], z.source_timestamp_ns)
    checks = {"overlapping_source_changes": overlap,
              "volume_rate_expansion": ratio >= 2.5,
              "traded_premium_rising": z.ltp > b.ltp and z.ltp >= b.ask and z.ltp > z.bid,
              "quote_support": z.ask > b.ask and z.bid >= b.bid,
              "spread_quality": b.ask > b.bid and 0 < z.ask-z.bid <= 2*(b.ask-b.bid)}
    return {"status": "CORROBORATING_TRADE" if all(checks.values()) else "NOT_CONFIRMED",
            "checks": checks, "token": z.token, "source_interval_ns": [b.source_timestamp_ns,z.source_timestamp_ns],
            "volume_increment": delta, "volume_rate_ratio": ratio,
            "premium_return": (z.ltp-b.ltp)/b.ltp,
            "iv_change_points": z.iv-b.iv}


def adjacent_strike_evidence(candidate, *, strike_step, by_strike, live_rows, token_rows, now_ns):
    """Inspect only +/- one exchange strike from an already qualified entry.

    Missing strikes are unknown, not weak or contrary. Source interval overlap
    attributes competing observations; it is not a live freshness gate.
    No ranking, suppression, waiting, probability or history mutation.
    """
    evidence = {"authorization": "DIAGNOSTIC_ONLY",
                "provenance": "SAMPLED_TRADE_INFERENCE_NOT_AGGRESSOR_PROOF",
                "anchor_strike": candidate.strike, "neighbors": []}
    if not _positive(strike_step) or candidate.option_type not in ("CE","PE"):
        return evidence
    pair = by_strike.get(float(candidate.strike), {})
    token = pair.get(candidate.option_type)
    live = live_rows.get(token)
    history = token_rows.get(token, ())
    if live is None or not history or history[-1].source_timestamp_ns >= live.source_timestamp_ns:
        return evidence
    interval = (history[-1].source_timestamp_ns, live.source_timestamp_ns)
    opposite = "PE" if candidate.option_type == "CE" else "CE"
    for strike in (candidate.strike-strike_step, candidate.strike+strike_step):
        pair = by_strike.get(float(strike), {})
        neighbor = {"strike": strike}
        for role, side in (("aligned",candidate.option_type),("opposing",opposite)):
            token = pair.get(side)
            row = live_rows.get(token)
            if (row is None or row.expiry != candidate.expiry or row.underlying != candidate.underlying
                    or row.strike != strike or row.option_type != side):
                neighbor[role] = {"status": "UNAVAILABLE", "reason": "MISSING_ACTIVE_LEG"}
            else:
                neighbor[role] = _leg_evidence(token_rows.get(token,()),row,
                    underlying=candidate.underlying,now_ns=now_ns,anchor_interval=interval)
        evidence["neighbors"].append(neighbor)
    evidence["aligned_strikes"] = [r["strike"] for r in evidence["neighbors"]
                                  if r["aligned"]["status"] == "CORROBORATING_TRADE"]
    evidence["opposing_strikes"] = [r["strike"] for r in evidence["neighbors"]
                                   if r["opposing"]["status"] == "CORROBORATING_TRADE"]
    return evidence


def strike_migration_evidence(candidate, *, strike_step, by_strike, live_rows,
                              token_rows, now_ns, session_start_ns, reference_spot):
    """Compare two observed participation intervals for active same-side legs.

    Four distinct source observations per leg, including current. A change
    in ATM or roster membership alone cannot create a migration. Both legs
    must supply valid histories in the same session and overlap in both
    comparison intervals. This is sampled participation redistribution,
    not evidence that a particular trader moved positions.
    """
    report = {"authorization": "DIAGNOSTIC_ONLY", "status": "UNAVAILABLE",
              "reference_spot": reference_spot, "transitions": [],
              "provenance": "SAMPLED_PARTICIPATION_SHIFT_NOT_POSITION_TRANSFER"}
    if (not _positive(strike_step) or not _positive(reference_spot)
            or candidate.option_type not in ("CE", "PE")
            or type(session_start_ns) is not int or not 0 < session_start_ns <= now_ns):
        return report

    def lane(strike):
        token = by_strike.get(float(strike), {}).get(candidate.option_type)
        live = live_rows.get(token)
        history = token_rows.get(token, ())
        if live is None or len(history) < 3:
            return None
        a, b, c = history[-3:]
        if (live.underlying != candidate.underlying or live.expiry != candidate.expiry
                or live.strike != strike or live.option_type != candidate.option_type
                or not session_start_ns <= a.source_timestamp_ns < b.source_timestamp_ns
                       < c.source_timestamp_ns < live.source_timestamp_ns <= now_ns
                or any(contract_identity(row) != contract_identity(live) for row in (a,b,c))):
            return None
        prior = _leg_evidence((a,b), c, underlying=candidate.underlying, now_ns=now_ns,
                              anchor_interval=(b.source_timestamp_ns,c.source_timestamp_ns))
        current = _leg_evidence((b,c), live, underlying=candidate.underlying, now_ns=now_ns,
                                anchor_interval=(c.source_timestamp_ns,live.source_timestamp_ns))
        if prior["status"] == "UNAVAILABLE" or current["status"] == "UNAVAILABLE":
            return None
        return prior, current

    def overlaps(left, right):
        a,b = left["source_interval_ns"]
        c,d = right["source_interval_ns"]
        return max(a,c) < min(b,d)

    def moneyness(strike):
        # Fixed reference for both legs: changing ATM cannot alone change
        # the classification of a pressure shift.
        if abs(strike-reference_spot) <= strike_step/2:
            return "NEAR_ATM"
        itm = strike < reference_spot if candidate.option_type == "CE" else strike > reference_spot
        return "ITM" if itm else "OTM"

    anchor = lane(candidate.strike)
    if anchor is None:
        return report
    report["status"] = "NO_CONFIRMED_SHIFT"
    report["comparable_neighbors"] = 0
    for strike in (candidate.strike-strike_step, candidate.strike+strike_step):
        neighbor = lane(strike)
        if neighbor is None or not all(overlaps(a,b) for a,b in zip(anchor,neighbor)):
            continue
        report["comparable_neighbors"] += 1
        # Report a transfer of observed participation only if the old leg
        # loses its prior confirmation and the new leg gains it. A missing
        # leg or a nonoverlapping interval is not a loss of pressure.
        for source_strike, source, target_strike, target in (
                (strike,neighbor,candidate.strike,anchor),
                (candidate.strike,anchor,strike,neighbor)):
            if (source[0]["status"] != "CORROBORATING_TRADE"
                    or source[1]["status"] != "NOT_CONFIRMED"
                    or target[0]["status"] != "NOT_CONFIRMED"
                    or target[1]["status"] != "CORROBORATING_TRADE"):
                continue
            # Do not treat a worse quote spread alone as participation loss.
            if (source[1]["checks"]["volume_rate_expansion"]
                    and source[1]["checks"]["traded_premium_rising"]):
                continue
            report["transitions"].append({
                "from_strike": source_strike, "to_strike": target_strike,
                "from_moneyness_at_reference": moneyness(source_strike),
                "to_moneyness_at_reference": moneyness(target_strike),
                "source_prior": source[0], "source_current": source[1],
                "target_prior": target[0], "target_current": target[1],
            })
    if report["transitions"]:
        report["status"] = "OBSERVED_PARTICIPATION_SHIFT"
    elif not report["comparable_neighbors"]:
        report["status"] = "UNAVAILABLE"
    return report
