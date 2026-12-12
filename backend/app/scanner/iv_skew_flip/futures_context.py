"""Read-only futures positioning/basis evidence for IV alerts.

Two bounded index states; no feed ownership, storage, I/O or trading gate.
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

    def _market_flow(self, underlying, identity, stamp, price, quote):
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
        key = (price, volume, bid, ask, bq, aq)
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
        result = {
            "status": "OBSERVED", "source_timestamp_ns": stamp,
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
        flow = self._market_flow(underlying, identity, stamp, price, quote)
        if type(oi) is not int or oi<=0:
            self._states.pop(underlying,None)
            return {**unavailable_context("FUTURES_OI_UNAVAILABLE"), "market_flow": flow}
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
