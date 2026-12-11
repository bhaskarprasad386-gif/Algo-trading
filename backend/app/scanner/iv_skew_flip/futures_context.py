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


class FuturesPositioningContext:
    def __init__(self):
        self._states = {}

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
        if type(oi) is not int or oi<=0:
            self._states.pop(underlying,None)
            return unavailable_context("FUTURES_OI_UNAVAILABLE")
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
            return prior["result"]
        base={"mode":"SHADOW_ONLY","signals_allowed":False,"underlying":underlying,
              "future_token":str(token),"future_expiry":expiry,"session_date":identity[2],
              "oi_timestamp_provenance":"QUOTE_SOURCE_ONLY","latest":point,
              "pair_skew_ns":abs(stamp-spot_stamp) if pair_valid else None}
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
