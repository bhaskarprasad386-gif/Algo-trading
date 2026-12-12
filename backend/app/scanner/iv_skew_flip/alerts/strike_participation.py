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
