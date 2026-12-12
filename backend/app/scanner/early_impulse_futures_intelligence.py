"""Opt-in Early Impulse futures intelligence; no wall-clock freshness gates."""
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from .common_futures_evidence import LaneIdentity, Observation
from .common_futures_pressure import FuturesPressureLane, Pressure

IST = timezone(timedelta(hours=5, minutes=30))


def causal_basis_series(futures, spots):
    """Pair each distinct futures observation with a known causal spot.

    Inputs are receipt-ordered, bounded local histories. Do not zip unequal
    histories or treat carried futures prices as fresh independent observations.
    A source-time regression is omitted from this forward-only feature, not
    from the canonical feed. No maximum elapsed skew or age.
    """
    fp, sp = [], []
    i = 0
    latest = None
    last_future_source = 0
    for future in futures:
        while i < len(spots) and spots[i].timestamp_ns <= future.timestamp_ns:
            spot = spots[i]
            source = spot.exchange_timestamp_ns
            if (type(source) is int and source > 0 and
                    (latest is None or source >= latest.exchange_timestamp_ns)):
                latest = spot
            i += 1
        source = future.exchange_timestamp_ns
        if type(source) is not int or source <= 0 or source < last_future_source:
            continue
        last_future_source = source
        if latest is not None and latest.exchange_timestamp_ns <= source:
            fp.append(future.price)
            sp.append(latest.price)
    return fp, sp


def futures_observation(record, received_ns, epoch, generation, spot):
    """Adapt an already owner-fenced record; receipt identity orders local input."""
    source = record.exchange_timestamp_ns
    if type(source) is not int or not 0 < source < 10**19:
        return None
    try:
        day = datetime.fromtimestamp(source // 10**9, IST).date().isoformat()
        identity = LaneIdentity(record.underlying, record.instrument.value,
                                record.expiry, record.provider_session_id,
                                f"{epoch}:{generation}", day)
    except (TypeError, ValueError, OverflowError, OSError):
        return None
    causal_spot = (spot is not None and spot.timestamp_ns <= received_ns
                   and type(spot.exchange_timestamp_ns) is int
                   and 0 < spot.exchange_timestamp_ns <= source)
    return Observation(identity, received_ns, source, record.ltp,
                       record.volume, record.oi, record.bid, record.ask,
                       record.bid_qty, record.ask_qty,
                       spot.price if causal_spot else None,
                       spot.exchange_timestamp_ns if causal_spot else None)


def apply_pressure_decision(result, pressure):
    """Experimental combined decision; preserve structural and execution gates.

    Persistent pressure agrees/opposes an independently selected baseline
    direction. Alignment adds a bounded 20% evidence contribution; opposition
    vetoes eligibility. Missing, building or non-forward pressure is neutral,
    not manufactured confidence. These are research weights, not probabilities.
    """
    if not isinstance(pressure, Pressure):
        return {**result, "futures_pressure_decision": {"status": "UNAVAILABLE"}}
    direction = {"BULLISH": "BUY", "BEARISH": "SELL"}.get(pressure.direction)
    baseline = result["score"]
    qualified = pressure.status == "PERSISTENT" and pressure.persistence >= 2
    relation = ("ALIGNED" if direction == result["direction"] else "OPPOSED"
                if result["direction"] in {"BUY", "SELL"} else "NEUTRAL") if qualified and direction else "NEUTRAL"
    score = round(.8 * baseline + 20) if relation == "ALIGNED" else baseline
    gates = dict(result["gates"])
    gates["no_persistent_futures_opposition"] = relation != "OPPOSED"
    reasons = [key.upper() for key, ok in gates.items() if not ok]
    if result["direction"] == "NEUTRAL":
        reasons.append("NO_DIRECTION")
    if score < 75:
        reasons.append("SCORE_BELOW_TRADE_THRESHOLD")
    return {**result, "score": score,
            "grade": "A" if score >= 85 else "B" if score >= 75 else "WATCH" if score >= 65 else "REJECT",
            "eligible": not reasons, "gates": gates, "rejection_reasons": reasons,
            "futures_pressure_decision": {"status": relation, "baseline_score": baseline,
                                          "combined_score": score,
                                          "pressure_weight": .2 if relation == "ALIGNED" else 0.,
                                          "evidence": asdict(pressure)}}
