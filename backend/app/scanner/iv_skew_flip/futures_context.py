"""Read-only futures positioning/basis evidence for IV alerts.

Two bounded index states; no feed ownership, storage or I/O.
Combined pressure can qualify a joint IV setup or veto a conflicting one.
Price/OI inference uses observed changed OI snapshots, not a fabricated
exchange OI update time. Basis pairs can be asynchronous; skew is diagnostic.
"""
from datetime import datetime
from math import isfinite
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
NS = 10**9


def unavailable_context(reason):
    return {"mode":"SHADOW_ONLY","status":reason,"signals_allowed":False,
            "positioning":None,"basis_change_points":None}


def _positive(value):
    return type(value) in (int,float) and isfinite(value) and value > 0


def _day(stamp):
    return datetime.fromtimestamp(stamp/NS,tz=IST).date().isoformat()


def _bounded_number(value, *, positive=False):
    # Optional broker depth must never poison the native IV calculation.
    if type(value) not in (int, float) or not 0 <= value <= 10**15:
        return None
    if positive and value == 0:
        return None
    return value


class FuturesPositioningContext:
    def __init__(self):
        self._states = {}
        self._flow_states = {}

    def _market_flow(self, underlying, identity, stamp, price, quote, spot, now_ns):
        """Constant-space sampled quote evidence; no execution-flow inference.

        Volume is cumulative session volume. Rate uses actual observed source
        interval, not the IV polling clock. No maximum age or minimum cadence.
        Depth is top-of-book displayed liquidity, not executed aggressor flow.
        """
        prior = self._flow_states.get(underlying)
        if prior is not None and prior["identity"] != identity:
            prior = None
        volume = quote.get("volume")
        volume = volume if type(volume) is int and 0 <= volume <= 10**15 else None
        bid = _bounded_number(quote.get("bid"), positive=True)
        ask = _bounded_number(quote.get("ask"), positive=True)
        bq = _bounded_number(quote.get("bid_qty"))
        aq = _bounded_number(quote.get("ask_qty"))
        oi = quote.get("oi")
        oi = oi if type(oi) is int and 0 < oi <= 10**15 else None
        key = (price, volume, bid, ask, bq, aq, oi)
        if prior is not None and stamp <= prior["stamp"]:
            if stamp == prior["stamp"] and key == prior["key"]:
                return prior["result"]
            return {"status": "SOURCE_ORDER_REGRESSION" if stamp < prior["stamp"]
                    else "AMBIGUOUS_SOURCE_OBSERVATION", "source_timestamp_ns": stamp}
        valid_book = bid is not None and ask is not None and ask >= bid
        mid = (bid + ask) / 2 if valid_book else None
        spread = ask - bid if valid_book else None
        total = bq + aq if valid_book and bq is not None and aq is not None else 0
        imbalance = (bq - aq) / total if total > 0 else None
        microprice = (ask * bq + bid * aq) / total if total > 0 else None
        delta = rate = rate_ratio = elapsed = price_delta = spread_delta = None
        volume_status = "MISSING" if volume is None else "WARMING"
        if prior is not None:
            elapsed = (stamp - prior["stamp"]) / NS
            previous_price, previous_volume, *_ = prior["key"]
            price_delta = price - previous_price
            previous_spread = prior["result"]["spread_points"]
            if spread is not None and previous_spread is not None:
                spread_delta = spread - previous_spread
            if volume is not None and previous_volume is not None:
                if volume >= previous_volume:
                    delta = volume - previous_volume
                    rate = delta / elapsed
                    volume_status = "OBSERVED"
                    previous_rate = prior["result"]["volume_rate_per_second"]
                    if previous_rate is not None and previous_rate > 0:
                        rate_ratio = rate / previous_rate
                else:
                    volume_status = "CUMULATIVE_RESET"
        spot_stamp = getattr(spot, "timestamp_ns", None)
        spot_price = _bounded_number(getattr(spot, "price", None), positive=True)
        if (type(spot_stamp) is not int or not 0 < spot_stamp <= now_ns
                or _day(spot_stamp) != identity[2] or spot_price is None):
            spot_stamp = spot_price = None
        observation = {"source_timestamp_ns": stamp, "observed_at_ns": now_ns,
                       "price": price, "volume": volume, "oi": oi,
                       "bid": bid, "ask": ask, "bid_qty": bq, "ask_qty": aq,
                       "spot_timestamp_ns": spot_stamp, "spot_price": spot_price}
        # Four actual distinct source observations; do not synthesize samples
        # on repeated IV evaluation. No elapsed-time or quote-age threshold.
        points = (*prior["result"]["decision_points"][-3:], observation) if prior else (observation,)
        result = {
            "status": "OBSERVED", "source_timestamp_ns": stamp,
            "decision_points": points,
            "previous_source_timestamp_ns": prior["stamp"] if prior is not None else None,
            "source_interval_seconds": elapsed, "price_change_points": price_delta,
            "cumulative_volume": volume, "volume_status": volume_status,
            "volume_increment": delta, "volume_rate_per_second": rate,
            "volume_rate_ratio_to_previous_interval": rate_ratio,
            "bid": bid, "ask": ask, "bid_qty": bq, "ask_qty": aq,
            "depth_status": "TWO_SIDED" if valid_book else "UNAVAILABLE",
            "mid_price": mid, "spread_points": spread,
            "spread_bps": spread / mid * 10000 if mid is not None else None,
            "spread_change_points": spread_delta,
            "book_imbalance": imbalance, "microprice": microprice,
            "microprice_offset_points": microprice - mid if microprice is not None else None,
            "depth_provenance": "DISPLAYED_TOP_OF_BOOK",
        }
        self._flow_states[underlying] = {"identity": identity, "stamp": stamp,
                                         "key": key, "result": result}
        return result

    def advance_history(self, *, underlying, token, expiry, observations, now_ns,
                        latest_stamp, latest_spot_stamp):
        """Fill only unseen prior source buckets, preserving existing state.

        Recovered observations were available at this evaluation, not at a
        fabricated historical decision time. They cannot publish an alert.
        """
        identity = (str(token), expiry, _day(now_ns))
        advanced = 0
        for quote, spot in observations[-3:]:
            stamp = quote.get("timestamp_ns")
            spot_stamp = getattr(spot, "timestamp_ns", None)
            prior = self._flow_states.get(underlying)
            same = prior is not None and prior["identity"] == identity
            prior_spot = prior["result"]["decision_points"][-1]["spot_timestamp_ns"] if same else None
            if (type(stamp) is not int or not 0 < stamp < latest_stamp
                    or type(spot_stamp) is not int or not 0 < spot_stamp <= stamp
                    or type(latest_spot_stamp) is not int or spot_stamp > latest_spot_stamp
                    or (same and stamp <= prior["stamp"])
                    or (prior_spot is not None and spot_stamp < prior_spot)):
                continue
            result = self.update(underlying=underlying, token=token, expiry=expiry,
                                 quote=quote, spot=spot, now_ns=now_ns)
            if result.get("market_flow", {}).get("status") == "OBSERVED":
                advanced += 1
        return advanced

    def update(self, *, underlying, token, expiry, quote, spot, now_ns):
        if underlying not in {"NIFTY","BANKNIFTY"}:
            return unavailable_context("UNSUPPORTED_UNDERLYING")
        stamp=quote.get("timestamp_ns")
        price=quote.get("price")
        oi=quote.get("oi")
        if (quote.get("underlying")!=underlying or quote.get("expiry")!=expiry
                or type(stamp) is not int or not 0<stamp<=now_ns or not _positive(price)
                or _day(stamp)!=_day(now_ns)):
            return unavailable_context("FUTURE_SOURCE_UNVERIFIED")
        identity=(str(token),expiry,_day(stamp))
        prior=self._states.get(underlying)
        if prior is not None and prior["identity"]!=identity:
            prior=None
            self._states.pop(underlying,None)
        if prior is not None and stamp<prior["latest_stamp"]:
            return unavailable_context("FUTURE_SOURCE_ORDER_REGRESSION")
        if prior is not None and stamp == prior["latest_stamp"] and (price,oi)!=(prior["latest_price"],prior["latest_oi"]):
            return unavailable_context("AMBIGUOUS_FUTURE_SOURCE_ID")
        flow = self._market_flow(underlying, identity, stamp, price, quote, spot, now_ns)
        if type(oi) is not int or oi<=0:
            self._states.pop(underlying,None)
            return {**unavailable_context("FUTURES_OI_UNAVAILABLE"), "market_flow": flow,
                    "underlying": underlying, "future_token": str(token),
                    "future_expiry": expiry, "session_date": identity[2]}
        spot_stamp=getattr(spot,"timestamp_ns",None)
        spot_price=getattr(spot,"price",None)
        pair_valid=(type(spot_stamp) is int and 0<spot_stamp<=now_ns
                    and _day(spot_stamp)==identity[2] and _positive(spot_price))
        point={"future_price":price,"oi":oi,"future_timestamp_ns":stamp,
               "spot_price":spot_price if pair_valid else None,
               "spot_timestamp_ns":spot_stamp if pair_valid else None,
               "basis_points":price-spot_price if pair_valid else None}
        if prior is not None and stamp==prior["latest_stamp"]:
            if (price,oi)!=(prior["latest_price"],prior["latest_oi"]):
                return unavailable_context("AMBIGUOUS_FUTURE_SOURCE_ID")
            return {**prior["result"], "market_flow": flow}
        base={"mode":"SHADOW_ONLY","signals_allowed":False,"underlying":underlying,
              "future_token":str(token),"future_expiry":expiry,"session_date":identity[2],
              "oi_timestamp_provenance":"QUOTE_SOURCE_ONLY","latest":point,
              "pair_skew_ns":abs(stamp-spot_stamp) if pair_valid else None,
              "market_flow":flow}
        anchor=prior["anchor"] if prior is not None else point
        evidence=prior["evidence"] if prior is not None else None
        status="WARMING"
        if oi!=anchor["oi"]:
            dp=price-anchor["future_price"]
            do=oi-anchor["oi"]
            positioning=("LONG_BUILD_UP" if do>0 else "SHORT_COVERING") if dp>0 else (
                ("SHORT_BUILD_UP" if do>0 else "LONG_UNWINDING") if dp<0 else "PRICE_FLAT")
            basis_delta=None
            if (point["basis_points"] is not None and anchor["basis_points"] is not None
                    and point["spot_timestamp_ns"]>anchor["spot_timestamp_ns"]):
                basis_delta=point["basis_points"]-anchor["basis_points"]
            evidence={"positioning":positioning,"future_price_change":dp,"oi_change":do,
                      "basis_change_points":basis_delta,"from":anchor,"to":point}
            anchor=point
            status="OI_CHANGE_OBSERVED"
        elif evidence is not None:
            status="OI_UNCHANGED_SINCE_OBSERVATION"
        result={**base,"status":status,"evidence":evidence,
                "positioning":evidence["positioning"] if evidence else None,
                "basis_change_points":evidence["basis_change_points"] if evidence else None}
        self._states[underlying]={"identity":identity,"anchor":anchor,"evidence":evidence,
                                  "latest_stamp":stamp,"latest_price":price,"latest_oi":oi,"result":result}
        return result


def directional_alignment(context,direction):
    """No hard veto or positive authorization; historical evidence is labelled."""
    positioning=context.get("positioning")
    basis=context.get("basis_change_points")
    side=("BULLISH" if positioning in {"LONG_BUILD_UP","SHORT_COVERING"}
          else "BEARISH" if positioning in {"SHORT_BUILD_UP","LONG_UNWINDING"} else None)
    basis_side=("BULLISH" if basis>0 else "BEARISH" if basis<0 else None) if (
        type(basis) in (int,float) and isfinite(basis)) else None
    label=("UNAVAILABLE" if side is None or basis_side is None else
           "ALIGNED" if side==basis_side==direction else
           "OPPOSED" if side==basis_side and side!=direction else "MIXED")
    return {"label":label,"positioning_direction":side,"basis_direction":basis_side,
            "evidence_status":context.get("status"),"authorization":"SHADOW_ONLY",
            "signals_allowed":False}


# Provisional, explicit engineering policy, not calibrated accuracy claims.
# Four bps is about 10 NIFTY points at 25,000, scaled for BANKNIFTY.
COMBINED_POLICY = "IV_FUTURES_CONSENSUS_V1"
MOVE_NOISE_BPS = 4.0
MIN_VOLUME_RATE_RATIO = 1.2
MIN_BOOK_IMBALANCE = 0.2
MAX_SPREAD_MULTIPLE = 2.0


def _sampled_liquidity_evidence(points, sign):
    """Describe same-price displayed depth changes, not execution attribution.

    Called only after the bounded point series has passed identity, volume,
    book and source-order checks. A refill cannot establish who traded or
    whether displayed size was cancelled/replaced. No new alert authority.
    """
    touch_key, qty_key = ("ask", "ask_qty") if sign > 0 else ("bid", "bid_qty")
    intervals = []
    for previous, current in zip(points, points[1:]):
        volume = current["volume"] - previous["volume"]
        progress = sign * (current["price"] - previous["price"])
        same_level = current[touch_key] == previous[touch_key]
        depth_change = current[qty_key] - previous[qty_key] if same_level else None
        reached = (current["price"] >= previous[touch_key] if sign > 0
                   else current["price"] <= previous[touch_key])
        if not same_level:
            label = "LEVEL_CHANGED_DEPTH_NOT_COMPARABLE"
        elif volume <= 0:
            label = "BOOK_ONLY_CHANGE" if depth_change else "NO_TRADED_PARTICIPATION"
        elif reached and progress <= 0 and depth_change > 0:
            label = "REFILL_WITH_STALLED_TRADE"
        elif reached and progress <= 0 and depth_change == 0:
            label = "PERSISTENT_DEPTH_WITH_STALLED_TRADE"
        elif reached and progress >= 0 and depth_change < 0:
            label = "SAME_LEVEL_DEPLETION_WITH_TRADE"
        else:
            label = "MIXED"
        intervals.append({
            "from_source_ns": previous["source_timestamp_ns"],
            "to_source_ns": current["source_timestamp_ns"],
            "status": label, "volume_increment": volume,
            "directional_price_progress_points": progress,
            "previous_opposing_touch": previous[touch_key],
            "current_opposing_touch": current[touch_key],
            "same_level_depth_change": depth_change,
        })
    stalled = {"REFILL_WITH_STALLED_TRADE", "PERSISTENT_DEPTH_WITH_STALLED_TRADE"}
    latest = intervals[-1]
    prior = intervals[:-1]
    # Release is only a descriptive transition at the SAME opposing price
    # level, not a prediction. Require immediately preceding stalled evidence.
    release = (bool(prior) and prior[-1]["status"] in stalled
               and latest["status"] == "SAME_LEVEL_DEPLETION_WITH_TRADE"
               and prior[-1]["current_opposing_touch"] == latest["current_opposing_touch"])
    return {"latest_status": latest["status"],
            "refill_intervals": sum(row["status"] == "REFILL_WITH_STALLED_TRADE" for row in intervals),
            "stalled_participation_intervals": sum(row["status"] in stalled for row in intervals),
            "possible_absorption_release": release,
            "intervals": intervals,
            "authorization": "DIAGNOSTIC_ONLY",
            "provenance": "SAMPLED_DISPLAYED_DEPTH_AND_CUMULATIVE_VOLUME_NOT_EXECUTION_PROOF"}


def _early_interval_evidence(points, current_spot):
    """Evaluate a validated three-source window without future observations."""
    a, b, z = points
    baseline = (b["volume"]-a["volume"])*NS/(b["source_timestamp_ns"]-a["source_timestamp_ns"])
    traded = z["volume"]-b["volume"]
    rate = traded*NS/(z["source_timestamp_ns"]-b["source_timestamp_ns"])
    ratio = rate/baseline if baseline > 0 else None
    dp = z["price"]-b["price"]
    net_bps = (z["price"]-a["price"])/a["price"]*10000
    latest_move_bps = dp/b["price"]*10000
    basis_delta = (z["price"]-z["spot_price"])-(b["price"]-b["spot_price"])
    basis_known = z["spot_timestamp_ns"] > b["spot_timestamp_ns"]
    spread_before, spread_now = b["ask"]-b["bid"], z["ask"]-z["bid"]
    imbalance = (z["bid_qty"]-z["ask_qty"])/(z["bid_qty"]+z["ask_qty"])
    side = None
    side_checks = {}
    for sign, direction in ((1, "BULLISH"), (-1, "BEARISH")):
        touch = z["price"] >= b["ask"] if sign > 0 else z["price"] <= b["bid"]
        current_touch_consistent = (z["price"] > z["bid"] if sign > 0
                                    else z["price"] < z["ask"])
        depletion = (z["ask_qty"] < b["ask_qty"] and z["bid_qty"] >= b["bid_qty"]
                     if sign > 0 else
                     z["bid_qty"] < b["bid_qty"] and z["ask_qty"] >= b["ask_qty"])
        quote_support = (z["ask"] >= b["ask"] and z["bid"] >= b["bid"]
                         if sign > 0 else
                         z["bid"] <= b["bid"] and z["ask"] <= b["ask"])
        checks = {
            "traded_volume_expansion": traded > 0 and ratio is not None and ratio >= MIN_VOLUME_RATE_RATIO,
            "trade_at_previous_touch": touch,
            "trade_not_at_opposite_current_touch": current_touch_consistent,
            "opposing_depth_depletion": depletion,
            "supporting_quote": quote_support,
            "book_imbalance": sign*imbalance >= MIN_BOOK_IMBALANCE,
            "spread_quality": spread_before > 0 and 0 < spread_now <= MAX_SPREAD_MULTIPLE*spread_before,
            "no_chase": abs(net_bps) <= MOVE_NOISE_BPS,
            # Opposite prior movement can cancel a large latest move in the
            # net displacement. Reuse the existing cap, not a minimum move.
            "no_latest_interval_chase": abs(latest_move_bps) <= MOVE_NOISE_BPS,
            "no_opposite_price": sign*dp >= 0,
            "basis_not_opposed": not basis_known or sign*basis_delta >= 0,
            "no_spot_reversal": sign*(current_spot-z["spot_price"])/z["spot_price"]*10000 >= -MOVE_NOISE_BPS,
        }
        side_checks[direction] = checks
        if all(checks.values()):
            side = direction
    return {"direction": side, "checks_by_direction": side_checks,
            "volume_increment": traded, "volume_rate_ratio": ratio,
            "price_change_points": dp, "net_move_bps": net_bps,
            "latest_interval_move_bps": latest_move_bps,
            "basis_change_points": basis_delta if basis_known else None}


def combined_directional_evidence(context, *, underlying, now_ns, spot_price, spot_stamp,
                                  early_only=False):
    """Recompute a bounded futures consensus from raw point-in-time evidence.

    Positive confirmation/veto requires directional price participation, book
    persistence, reasonable spreads and aligned basis. Changed OI gives
    positioning context; missing/unchanged OI never forces a wait.
    Ambiguous/missing data and mixed evidence cannot positively confirm a
    production joint alert; legacy observation/research callers may defer.
    This function cannot create an alert or resolve competing native signals.
    """
    result = {"policy": COMBINED_POLICY, "label": "UNAVAILABLE", "direction": None}
    try:
        flow = context.get("market_flow") or {}
        points = flow.get("decision_points")
        day = _day(now_ns)
        if (context.get("underlying") != underlying or context.get("session_date") != day
                or not isinstance(context.get("future_token"), str) or not context["future_token"]
                or not isinstance(context.get("future_expiry"), str)
                or datetime.strptime(context["future_expiry"], "%Y-%m-%d").date().isoformat() != context["future_expiry"]
                or context["future_expiry"] < day or flow.get("status") != "OBSERVED"
                or not isinstance(points, (tuple, list))
                or len(points) not in ((3, 4) if early_only else (4,))):
            return result
        stamps, seen, prices, volumes, spreads, books, spots, spot_stamps, ois = ([] for _ in range(9))
        for p in points:
            ts, observed = p["source_timestamp_ns"], p["observed_at_ns"]
            ss, sp = p["spot_timestamp_ns"], p["spot_price"]
            if (type(ts) is not int or type(observed) is not int or not 0 < ts <= observed <= now_ns
                    or _day(ts) != day or _day(observed) != day
                    or type(ss) is not int or not 0 < ss <= observed or _day(ss) != day):
                return result
            price, sp, bid, ask = (_bounded_number(v, positive=True) for v in
                                  (p["price"], sp, p["bid"], p["ask"]))
            bq, aq = (_bounded_number(p[k]) for k in ("bid_qty", "ask_qty"))
            vol, oi = p["volume"], p.get("oi")
            if (any(v is None for v in (price, sp, bid, ask, bq, aq))
                    or ask < bid or bq + aq <= 0
                    or type(vol) is not int or not 0 <= vol <= 10**15
                    or (oi is not None and (type(oi) is not int or not 0 < oi <= 10**15))):
                return result
            stamps.append(ts); seen.append(observed); prices.append(price); volumes.append(vol)
            spreads.append(ask-bid); books.append((bq-aq)/(bq+aq))
            spots.append(sp); spot_stamps.append(ss); ois.append(oi)
        if (any(b <= a for a,b in zip(stamps,stamps[1:]))
                or any(b < a for a,b in zip(seen,seen[1:]))
                or any(b < a for a,b in zip(spot_stamps,spot_stamps[1:]))
                or any(a == b and x != y for a,b,x,y in zip(spot_stamps,spot_stamps[1:],spots,spots[1:]))
                or any(b < a for a,b in zip(volumes,volumes[1:]))
                or flow.get("source_timestamp_ns") != stamps[-1]):
            return result
        latest = context.get("latest")
        if latest is None:
            if context.get("status") != "FUTURES_OI_UNAVAILABLE" or ois[-1] is not None:
                return result
        elif (latest.get("future_timestamp_ns") != stamps[-1]
                or latest.get("future_price") != prices[-1] or latest.get("oi") != ois[-1]):
            return result
        # Require a causal current spot, not a maximum age or pair-skew gate.
        current_spot = _bounded_number(spot_price, positive=True)
        if (current_spot is None or type(spot_stamp) is not int
                or not spot_stamps[-1] <= spot_stamp <= now_ns
                or _day(spot_stamp) != day
                or (spot_stamp == spot_stamps[-1] and current_spot != spots[-1])):
            return result
        if early_only:
            # Current and preceding windows share raw validated sources.
            # Prior evidence is reconstructed at its own last observed spot;
            # it is not proof that a previous live alert was evaluated.
            a, b, z = points[-3:]
            current = _early_interval_evidence((a,b,z), current_spot)
            side = current["direction"]
            prior = _early_interval_evidence(points[:3], b["spot_price"]) if len(points) == 4 else None
            previous_side = prior["direction"] if prior is not None else None
            transition_status = ("PRIOR_WINDOW_UNAVAILABLE" if prior is None else
                                 "OPPOSITE_TO_CURRENT" if side and previous_side and side != previous_side else
                                 "CONTINUING_PRESSURE" if side and previous_side == side else
                                 "MIXED_TO_DIRECTIONAL" if side else
                                 "DIRECTIONAL_TO_MIXED" if previous_side else "MIXED")
            transition = {"status": transition_status, "previous_direction": previous_side,
                          "current_direction": side,
                          "previous_source_timestamp_ns": b["source_timestamp_ns"] if prior is not None else None,
                          "current_source_timestamp_ns": z["source_timestamp_ns"],
                          "previous_checks_by_direction": prior["checks_by_direction"] if prior is not None else None,
                          "authorization": "DIAGNOSTIC_ONLY",
                          "provenance": "RECONSTRUCTED_BOUNDED_SAMPLED_PRESSURE_NOT_PRIOR_LIVE_DECISION"}
            liquidity = {direction: _sampled_liquidity_evidence(points, sign)
                         for sign, direction in ((1, "BULLISH"), (-1, "BEARISH"))}
            return {**result, "policy": "IV_FUTURES_EARLY_PRESSURE_V1",
                    **current, "label": "EARLY_PRESSURE" if side else "MIXED",
                    "liquidity_by_direction": liquidity, "pressure_transition": transition,
                    "oi_change": z["oi"]-b["oi"] if z["oi"] is not None and b["oi"] is not None else None,
                    "source_timestamp_ns": stamps[-1],
                    "touch_evidence": {"previous_bid": b["bid"], "previous_ask": b["ask"],
                                       "current_bid": z["bid"], "current_ask": z["ask"],
                                       "last_trade_price": z["price"]},
                    "provenance": "SAMPLED_TRADE_AND_DISPLAYED_BOOK_INFERENCE"}
        baseline_rate = (volumes[1]-volumes[0])*NS/(stamps[1]-stamps[0])
        recent_rate = (volumes[3]-volumes[1])*NS/(stamps[3]-stamps[1])
        rate_ratio = recent_rate/baseline_rate if baseline_rate > 0 else None
        dp = prices[3]-prices[1]
        move_bps = dp/prices[1]*10000
        sign = 1 if dp > 0 else -1 if dp < 0 else 0
        side = "BULLISH" if sign > 0 else "BEARISH" if sign < 0 else None
        basis_delta = ((prices[3]-spots[3])-(prices[1]-spots[1])
                       if spot_stamps[3] > spot_stamps[1] else None)
        # Most recent observed changed OI, not a reused old OI anchor.
        oi_delta = None
        positioning = None
        oi_side = None
        for i in (3, 2):
            if ois[i] is not None and ois[i-1] is not None and ois[i] != ois[i-1]:
                oi_delta = ois[i]-ois[i-1]
                pdelta = prices[i]-prices[i-1]
                if pdelta > 0:
                    positioning = "LONG_BUILD_UP" if oi_delta > 0 else "SHORT_COVERING"
                    oi_side = "BULLISH"
                elif pdelta < 0:
                    positioning = "SHORT_BUILD_UP" if oi_delta > 0 else "LONG_UNWINDING"
                    oi_side = "BEARISH"
                else:
                    positioning = "PRICE_FLAT"
                break
        depth_aligned = sign != 0 and all(sign*b >= MIN_BOOK_IMBALANCE for b in books[-2:])
        spread_ok = spreads[1] > 0 and max(spreads[-2:]) <= MAX_SPREAD_MULTIPLE*spreads[1]
        spot_reversal = sign*(current_spot-spots[3])/spots[3]*10000 < -MOVE_NOISE_BPS
        checks = {"material_price_move": abs(move_bps) > MOVE_NOISE_BPS,
                  "price_persistence": sign != 0 and all(sign*(prices[i]-prices[i-1]) > 0 for i in (2,3)),
                  "volume_expansion": rate_ratio is not None and rate_ratio >= MIN_VOLUME_RATE_RATIO,
                  "depth_persistence": depth_aligned, "spread_quality": spread_ok,
                  "basis_alignment": basis_delta is not None and sign*basis_delta > 0,
                  "oi_compatible": oi_side is None or oi_side == side,
                  "no_material_spot_reversal": not spot_reversal}
        result.update({"label": "MIXED", "price_change_points": dp, "price_change_bps": move_bps,
                       "volume_rate_ratio": rate_ratio, "volume_increment": volumes[3]-volumes[1],
                       "book_imbalance": books[-1], "spread_points": spreads[-1],
                       "spread_change_points": spreads[-1]-spreads[1],
                       "basis_change_points": basis_delta, "oi_change": oi_delta,
                       "positioning": positioning, "checks": checks,
                       "source_timestamp_ns": stamps[-1]})
        if all(checks.values()):
            result.update(label="STRONG", direction=side)
        return result
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return result


def combined_alert_decision(context, *, underlying, now_ns, spot_price, spot_stamp, direction):
    evidence = combined_directional_evidence(context, underlying=underlying, now_ns=now_ns,
                                             spot_price=spot_price, spot_stamp=spot_stamp)
    return classify_directional_evidence(evidence, direction)


def classify_directional_evidence(evidence, direction):
    """Classify one already computed immutable futures evidence for a side."""
    label = ("ALIGNED" if evidence["direction"] == direction else "OPPOSED") if evidence["label"] == "STRONG" else evidence["label"]
    return {**evidence, "label": label, "blocks_alert": label == "OPPOSED"}
