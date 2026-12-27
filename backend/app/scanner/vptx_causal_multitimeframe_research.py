"""Offline research only: receipt-aware journal ticks, sealed candles and swing context.

Inputs must be normalized from a caller-verified journal archive. No downloads,
replay loops, scoring, entry decisions or production integration.
"""
from __future__ import annotations

from collections import defaultdict
from math import isfinite

from app.scanner.vptx_rsi_bb_research import _closed_bars, _confirmed_pivots
from app.scanner.vptx_rsi_timeframe_comparison import compare_timeframes
from app.scanner.vptx_closed_bar_retest_research import analyze_closed_bar_retest
from app.scanner.vptx_pattern_structure_research import describe_pattern_structure
from app.scanner.vptx_market_context_research import describe_market_regime, describe_pressure_transfer
from app.scanner.vptx_evidence_alignment_research import describe_aligned_evidence, compare_timeframe_context

SECOND = 1_000_000_000
MINUTE = 60 * SECOND
MAX_ROWS = 500_000


def ordered_as_of(rows, *, as_of_ns):
    """Keep legitimate equal event timestamps; exclude unavailable observations.

    Ties use receipt and explicit sequence. Exact retransmissions are removed;
    conflicting equal ordering keys fail closed rather than guessing OHLC.
    Source timestamps are never modified.
    """
    if type(as_of_ns) is not int or as_of_ns <= 0:
        raise ValueError("invalid observation frontier")
    if not isinstance(rows, (list, tuple)) or len(rows) > MAX_ROWS:
        raise ValueError("bounded normalized tape required")
    identity, selected = None, {}
    unavailable = duplicates = 0
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid normalized row")
        t, receipt = row.get("source_timestamp_ns"), row.get("available_at_ns")
        if type(t) is not int or type(receipt) is not int or not 0 < t <= receipt:
            raise ValueError("invalid event/receipt clocks")
        if receipt > as_of_ns:
            unavailable += 1
            continue
        key_id = (row.get("underlying"), row.get("session_date"), row.get("instrument_id"))
        if not all(key_id) or (identity is not None and identity != key_id):
            raise ValueError("mixed or missing tape identity")
        identity = key_id
        p, seq = row.get("price"), row.get("sequence")
        if type(p) not in (int, float) or not isfinite(p) or p <= 0:
            raise ValueError("invalid normalized price")
        if seq is not None and (type(seq) is not int or seq < 0):
            raise ValueError("invalid sequence")
        key = (t, receipt, -1 if seq is None else seq)
        if key in selected:
            if selected[key] != row:
                raise ValueError("ambiguous equal event and receipt ordering key")
            duplicates += 1
        else:
            selected[key] = row
    ordered = [selected[k] for k in sorted(selected)]
    repeated = len(ordered) - len({r["source_timestamp_ns"] for r in ordered})
    return {"rows": ordered, "identity": identity, "not_available": unavailable,
            "exact_retransmissions": duplicates, "equal_event_timestamp_repeats": repeated}


def _coverage(rows, start, end):
    times = sorted({r["source_timestamp_ns"] for r in rows})
    return {"distinct_event_times": len(times),
            "max_gap_ns": max(b-a for a, b in zip([start, *times], [*times, end])),
            "span_fraction": (times[-1]-times[0])/(end-start) if len(times) > 1 else 0.0}


def build_sealed_candles(spot_rows, *, session_start_ns, session_end_ns, as_of_ns,
                         seal_grace_ns=0, max_gap_ns=30*SECOND):
    """Construct independently sealed 1m candles and exact 5x1m aggregates.

    A minute seals at close + explicit grace. Ticks received after that seal
    never rewrite it, even on an EOD query. Empty/poor-coverage bars are absent;
    no synthetic fills or broker daily OHLC. Grace delays research availability.
    """
    if any(type(v) is not int for v in (session_start_ns, session_end_ns, as_of_ns, seal_grace_ns, max_gap_ns)):
        raise ValueError("exact integer clocks required")
    if (not 0 < session_start_ns < session_end_ns or session_start_ns % (5*MINUTE)
            or session_end_ns % MINUTE or session_end_ns-session_start_ns > 24*60*MINUTE
            or not 0 <= seal_grace_ns <= MINUTE or not 0 < max_gap_ns <= MINUTE):
        raise ValueError("invalid session/seal/coverage configuration")
    tape = ordered_as_of(spot_rows, as_of_ns=as_of_ns)
    buckets = defaultdict(list)
    late = 0
    for r in tape["rows"]:
        if r.get("flow_provenance") != "SPOT_PRICE_ONLY":
            raise ValueError("spot-price-only tape required")
        t = r["source_timestamp_ns"]
        if not session_start_ns <= t < session_end_ns:
            raise ValueError("event outside session")
        start = session_start_ns + (t-session_start_ns)//MINUTE*MINUTE
        if r["available_at_ns"] > start+MINUTE+seal_grace_ns:
            late += 1
            continue
        buckets[start].append(r)
    bars, missing = {}, []
    for start in range(session_start_ns, session_end_ns, MINUTE):
        seal = start+MINUTE+seal_grace_ns
        if seal > as_of_ns:
            break
        rows = buckets[start]
        coverage = _coverage(rows, start, start+MINUTE)
        if coverage["distinct_event_times"] < 2 or coverage["max_gap_ns"] > max_gap_ns:
            missing.append({"start_timestamp_ns": start, **coverage})
            continue
        prices = [r["price"] for r in rows]
        underlying, session, instrument = tape["identity"]
        bars[start] = {"start_timestamp_ns": start, "available_at_ns": seal,
                       "underlying": underlying, "session_date": session, "instrument_id": instrument,
                       "open": prices[0], "high": max(prices), "low": min(prices), "close": prices[-1],
                       "closed": True, "observations": len(rows), **coverage}
    five = []
    for start in range(session_start_ns, session_end_ns-4*MINUTE, 5*MINUTE):
        group = [bars.get(start+i*MINUTE) for i in range(5)]
        if any(r is None for r in group):
            continue
        first, last = group[0], group[-1]
        five.append({**{k: first[k] for k in ("underlying", "session_date", "instrument_id")},
                     "start_timestamp_ns": start, "available_at_ns": last["available_at_ns"],
                     "open": first["open"], "high": max(r["high"] for r in group),
                     "low": min(r["low"] for r in group), "close": last["close"], "closed": True,
                     "observations": sum(r["observations"] for r in group)})
    expected = max(0, min((session_end_ns-session_start_ns)//MINUTE,
                            (as_of_ns-seal_grace_ns-session_start_ns)//MINUTE))
    return {"one_minute": list(bars.values()), "five_minute": five, "missing_minutes": missing,
            "expected_closed_minutes": expected, "excluded_after_minute_seal": late,
            "seal_grace_ns": seal_grace_ns, "as_of_ns": as_of_ns,
            "not_available": tape["not_available"], "exact_retransmissions": tape["exact_retransmissions"],
            "equal_event_timestamp_repeats": tape["equal_event_timestamp_repeats"],
            "actionable": False}


def _latest_contiguous(bars, interval, expected_last_start):
    if not bars or bars[-1]["start_timestamp_ns"] != expected_last_start:
        return []
    i = len(bars)-1
    while i > 0 and bars[i]["start_timestamp_ns"]-bars[i-1]["start_timestamp_ns"] == interval:
        i -= 1
    return bars[i:]


def _basis(spot, quote, max_age_ns):
    # At the futures receipt frontier, use only spot observations that were
    # already received AND have no future event timestamp.
    t, receipt = quote["source_timestamp_ns"], quote["available_at_ns"]
    candidates = [s for s in spot if t-max_age_ns <= s["source_timestamp_ns"] <= t
                  and s["available_at_ns"] <= receipt]
    if not candidates:
        return None
    s = candidates[-1]
    return {"basis_points": quote["price"]-s["price"],
            "spot_event_ns": s["source_timestamp_ns"], "spot_receipt_ns": s["available_at_ns"]}


def _leg_context(spot, futures, start, end, max_gap_ns, basis_max_age_ns):
    rows = [r for r in futures if start <= r["source_timestamp_ns"] < end]
    coverage = _coverage(rows, start, end)
    base = {"coverage": coverage, "start_ns": start, "end_ns": end, "actionable": False}
    if coverage["distinct_event_times"] < 2 or coverage["max_gap_ns"] > max_gap_ns:
        return {**base, "status": "INSUFFICIENT_COVERAGE"}
    required = ("futures_oi", "cumulative_volume", "bid", "ask", "bid_qty", "ask_qty")
    if any(any(type(r.get(k)) not in (int, float) or not isfinite(r[k]) or r[k] < 0 for k in required)
           or not 0 < r["bid"] <= r["ask"] for r in rows):
        return {**base, "status": "INVALID_FUTURES_FIELDS"}
    first, last = rows[0], rows[-1]
    reset = any(b["cumulative_volume"] < a["cumulative_volume"] for a,b in zip(rows,rows[1:]))
    depth = [(r["bid_qty"]-r["ask_qty"])/(r["bid_qty"]+r["ask_qty"]) for r in rows
             if r["bid_qty"]+r["ask_qty"] > 0]
    b1, b2 = _basis(spot, first, basis_max_age_ns), _basis(spot, last, basis_max_age_ns)
    return {**base, "status": "OBSERVED", "price_change": last["price"]-first["price"],
            "oi_change": last["futures_oi"]-first["futures_oi"],
            "cumulative_volume_delta": None if reset else last["cumulative_volume"]-first["cumulative_volume"],
            "volume_reset_or_reordering": reset,
            "visible_imbalance_sample_mean": sum(depth)/len(depth) if depth else None,
            "basis_first": b1, "basis_last": b2,
            "basis_change": b2["basis_points"]-b1["basis_points"] if b1 and b2 else None,
            "aggressor_side_verified": False}


def _compare_legs(previous, current, kind):
    """Compare observed price progress, effort proxy, OI and book separately."""
    if previous["status"] != "OBSERVED" or current["status"] != "OBSERVED":
        return None
    direction = 1 if kind == "HIGH" else -1
    def difference(key):
        a,b = previous.get(key),current.get(key)
        return b-a if a is not None and b is not None else None
    def progress(leg):
        return direction*leg["price_change"]
    def efficiency(leg):
        volume = leg["cumulative_volume_delta"]
        return progress(leg)/volume if volume is not None and volume > 0 else None
    a,b = efficiency(previous),efficiency(current)
    return {"directional_price_progress_change":progress(current)-progress(previous),
            "cumulative_volume_delta_change":difference("cumulative_volume_delta"),
            "oi_change_difference":difference("oi_change"),
            "visible_imbalance_mean_change":difference("visible_imbalance_sample_mean"),
            "basis_change_difference":difference("basis_change"),
            "previous_signed_progress_per_total_volume":a,
            "current_signed_progress_per_total_volume":b,
            "signed_progress_per_total_volume_change":b-a if a is not None and b is not None else None,
            "interpretation":"TOTAL_VOLUME_EFFORT_PROXY_NOT_AGGRESSOR_SIDE"}


def analyze_causal_context(spot_rows, futures_rows, *, session_start_ns, session_end_ns, as_of_ns,
                           swing_window_minutes=45, seal_grace_ns=0, max_gap_ns=30*SECOND,
                           basis_max_age_ns=5*SECOND, pivot_radius=3, prior_session=None):
    """One explicitly requested as-of research snapshot; no backtest loop.

    Swing boundaries are closed 1m bar geometry, not tick-exact extremes.
    RSI/BB retain contiguous session history independently of the swing window.
    """
    if (type(swing_window_minutes) is not int or not 5 <= swing_window_minutes <= 120
            or type(pivot_radius) is not int or not 2 <= pivot_radius <= 20
            or type(basis_max_age_ns) is not int or basis_max_age_ns < 0):
        raise ValueError("invalid research context configuration")
    candles = build_sealed_candles(spot_rows, session_start_ns=session_start_ns,
                                  session_end_ns=session_end_ns, as_of_ns=as_of_ns,
                                  seal_grace_ns=seal_grace_ns, max_gap_ns=max_gap_ns)
    n = candles["expected_closed_minutes"]
    last = session_start_ns+(n-1)*MINUTE
    one = _latest_contiguous(candles["one_minute"], MINUTE, last)
    five = _latest_contiguous(candles["five_minute"], 5*MINUTE,
                              session_start_ns+(n//5-1)*5*MINUTE)
    # Require the 5m suffix to be backed by the same contiguous 1m segment.
    five = [b for b in five if one and b["start_timestamp_ns"] >= one[0]["start_timestamp_ns"]]
    one_seed = five_seed = None
    seed_status = "NOT_REQUESTED"
    if prior_session is not None:
        if not isinstance(prior_session, dict) or set(prior_session) != {"spot_rows","session_start_ns","session_end_ns","session_date"}:
            raise ValueError("explicit verified preceding session required")
        a,b = prior_session["session_start_ns"],prior_session["session_end_ns"]
        if type(a) is not int or type(b) is not int or not 0<a<b<=session_start_ns:
            raise ValueError("preceding session must end before current session")
        previous = build_sealed_candles(prior_session["spot_rows"],session_start_ns=a,session_end_ns=b,
                                        as_of_ns=session_start_ns,seal_grace_ns=seal_grace_ns,
                                        max_gap_ns=max_gap_ns)
        p1,p5 = previous["one_minute"],previous["five_minute"]
        if p1 and (p1[0]["session_date"] != prior_session["session_date"] or
                   one and (p1[0]["underlying"],p1[0]["instrument_id"]) !=
                           (one[0]["underlying"],one[0]["instrument_id"])):
            raise ValueError("preceding session identity mismatch")
        if (not p1 or previous["missing_minutes"] or len(p1)*MINUTE != b-a
                or len(p5)*5*MINUTE != b-a or len(p5)<=14):
            seed_status = "PRECEDING_SESSION_INCOMPLETE"
        elif not one or one[0]["start_timestamp_ns"] != session_start_ns:
            seed_status = "CURRENT_SESSION_GAP_OR_NO_CLOSED_BAR"
        else:
            one_seed = {"bars":p1,"start_ns":a,"end_ns":b}
            if five and five[0]["start_timestamp_ns"] == session_start_ns:
                five_seed = {"bars":p5,"start_ns":a,"end_ns":b}
            seed_status = "BOTH_TIMEFRAMES_SEEDED" if five_seed else "ONE_MINUTE_ONLY_SEEDED"
    indicators = compare_timeframes(one, five, pivot_radius=pivot_radius,
                                    one_rsi_seed=one_seed,five_rsi_seed=five_seed)
    structures = {name:describe_pattern_structure(bars,timeframe=name,pivot_radius=pivot_radius)
                  for name,bars in (("1m",one),("5m",five))}
    regimes = {name:describe_market_regime(bars,timeframe=name) for name,bars in (("1m",one),("5m",five))}
    retest = {name: analyze_closed_bar_retest(bars, timeframe=name, pivot_radius=pivot_radius)
              for name,bars in (("1m",one),("5m",five))}
    st = ordered_as_of(spot_rows, as_of_ns=as_of_ns)
    ft = ordered_as_of(futures_rows, as_of_ns=as_of_ns)
    if ft["identity"] and (not st["identity"] or ft["identity"][:2] != st["identity"][:2]):
        raise ValueError("spot/futures session or underlying mismatch")
    if any(not session_start_ns <= r["source_timestamp_ns"] < session_end_ns
           or r.get("flow_provenance") != "CUMULATIVE_VOLUME_AND_VISIBLE_BOOK_ONLY"
           or r.get("contract_id") != ft["identity"][2] for r in ft["rows"]):
        raise ValueError("invalid futures contract or session bounds")
    transfer = describe_pressure_transfer(ft["rows"],as_of_ns=as_of_ns,session_start_ns=session_start_ns,
                                          session_end_ns=session_end_ns,max_gap_ns=max_gap_ns)
    # No quotes after the leg's final candle seal: late history cannot improve
    # past leg evidence. Basis uses the original per-quote receipt frontier.
    window = one[-swing_window_minutes:]
    geometry = _confirmed_pivots(_closed_bars(window,"1m"), pivot_radius)
    swings = {}
    for kind in ("HIGH","LOW"):
        legs = []
        for j,(i,side,price) in enumerate(geometry):
            if side != kind:
                continue
            start = next((a for a,k,_ in reversed(geometry[:j]) if k != kind), None)
            if start is None:
                continue
            a, b = window[start]["start_timestamp_ns"], window[i]["start_timestamp_ns"]+MINUTE
            seal = window[i]["available_at_ns"]
            leg = _leg_context(st["rows"], [r for r in ft["rows"] if r["available_at_ns"] <= seal],
                               a,b,max_gap_ns,basis_max_age_ns)
            legs.append({**leg,"pivot_price":price,"confirmed_at_ns":window[i+pivot_radius]["available_at_ns"]})
        if len(legs) < 2 or legs[-1]["start_ns"] < legs[-2]["end_ns"]:
            swings[kind] = {"status":"TWO_DISTINCT_CONFIRMED_LEGS_REQUIRED"}
        else:
            previous,current = legs[-2:]
            swings[kind] = {"status":"OBSERVED" if previous["status"] == current["status"] == "OBSERVED"
                            else "PARTIAL_OR_INSUFFICIENT","previous":previous,"current":current,
                            "comparison":_compare_legs(previous,current,kind)}
    # Re-evaluate only the two sealed candle frontiers, not a replay loop.
    # A later futures quote cannot be joined to an earlier closed-bar turn.
    aligned={}
    by_frontier={as_of_ns:transfer}
    for name,bars,key in (("1m",one,"one_minute"),("5m",five,"five_minute")):
        f=bars[-1]["available_at_ns"] if bars else None
        if f is not None and f not in by_frontier:
            by_frontier[f]=describe_pressure_transfer(ft["rows"],as_of_ns=f,session_start_ns=session_start_ns,
                                                     session_end_ns=session_end_ns,max_gap_ns=max_gap_ns)
        aligned[name]=describe_aligned_evidence(
            bars,timeframe=name,indicators=indicators[key],structure=structures[name],
            regime=regimes[name],retests=retest[name],swings=swings,transfer=by_frontier.get(f,{}))
    return {"as_of_ns":as_of_ns,"swing_window_minutes":swing_window_minutes,
            "actual_swing_bars":len(window),"contiguous_1m_bars":len(one),"contiguous_5m_bars":len(five),
            "candles":candles,"indicators":indicators,"retests":retest,"swings":swings,
            "rsi_seed_status":seed_status,"pattern_structure":structures,
            "market_regime":regimes,"futures_pressure_transfer":transfer,
            "aligned_evidence":aligned,
            "timeframe_context_agreement":compare_timeframe_context(indicators,regimes,aligned),
            "actionable":False,"signal":None,"backtest_executed":False}
