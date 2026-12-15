"""Read-only replay of full-window and intraday shadow evidence."""
from collections import Counter
from app.scanner.early_impulse_option_breadth import WINDOWS
from app.scanner.early_impulse_option_breadth_shadow import BreadthShadow
from app.scanner.early_impulse_intraday_context import IntradayContext

def validate_roster(roster, underlying, pair, roles):
    if type(roster) is not list or not pair or underlying not in WINDOWS:
        raise ValueError("explicit option roster and ATM pair required")
    family,width,step=WINDOWS[underlying]
    if not 2<=len(roster)<=2*(2*width+1):
        raise ValueError("invalid research roster size")
    allowed={pair["strike"]+i*step for i in range(-width,width+1)}
    identities={}
    strikes={}
    for row in roster:
        if (type(row) is not dict or set(row)!={"key","symbol","strike","side"}
                or type(row["key"]) is not str or not row["key"].startswith("NFO:NFO:")
                or not row["key"].split(":")[-1] or row["key"] in roles
                or type(row["symbol"]) is not str or not row["symbol"]
                or type(row["strike"]) not in (int,float) or row["strike"] not in allowed
                or row["side"] not in ("CE","PE") or row["key"] in identities):
            raise ValueError("invalid research option identity")
        strike,side=row["strike"],row["side"]
        legs=strikes.setdefault(strike,{})
        if side in legs:
            raise ValueError("duplicate research option leg")
        legs[side]=row["key"]
        identities[row["key"]]=(row["key"],row["symbol"],"option",underlying,
                                pair["expiry"],strike,side,family)
    if (pair["expiry_type"]!=family or any(set(legs)!={"CE","PE"} for legs in strikes.values())
            or strikes.get(pair["strike"])!={"CE":pair["ce_key"],"PE":pair["pe_key"]}):
        raise ValueError("incomplete research pair or ATM mismatch")
    return tuple(identities.values())

class UnifiedResearch:
    def __init__(self,roster,underlying,pair,roles):
        self.identities=validate_roster(roster,underlying,pair,roles)
        self.underlying,self.pair=underlying,pair
        self.counts=Counter()
        self.breadth=None
        self.intraday=IntradayContext()
        self.reset(1,1,0)

    def reset(self,epoch,generation,floor):
        if self.breadth is None or self.breadth.epoch!=epoch:
            self.breadth=BreadthShadow(self.identities,underlying=self.underlying,
                atm=self.pair["strike"],expiry=self.pair["expiry"],epoch=epoch,
                generation=generation,floor_ns=floor)
        else:
            self.breadth.reset(generation,floor)
        self.intraday.reset()
        self.counts["boundaries"]+=1

    def observe(self,record,role):
        key=record.instrument.value
        identity=self.breadth.identities.get(key)
        if identity is not None:
            actual=(key,record.symbol,record.instrument_type.value,record.underlying,
                    record.expiry,record.strike,record.option_type.value if record.option_type else None,
                    record.expiry_type)
            if actual!=identity:
                raise ValueError("research roster identity mismatch")
            self.breadth.observe(record)
            self.counts["option_records"]+=1
        if role in ("future","spot"):
            self.intraday.observe(role,record)
            if role=="future":
                self.breadth.observe_future(record)

    def assess(self,result,wall_ns,*,admitted=False):
        prefix="admitted" if admitted else "eligible"
        self.counts[prefix]+=1
        breadth=self.breadth.snapshot(wall_ns)
        context=self.intraday.snapshot(wall_ns)
        side=result.get("direction")
        direction=breadth.get("direction")
        label=("aligned" if direction==side else "opposite") if direction in ("BUY","SELL") else breadth["state"].lower()
        self.counts[f"{prefix}_breadth_{label}"]+=1
        bands=context.get("bollinger")
        label=("expanding" if bands["expanding"] else "not_expanding") if bands else "unavailable"
        self.counts[f"{prefix}_bb_{label}"]+=1
        vwap=context.get("futures_vwap_proxy")
        sign=1 if side=="BUY" else -1
        label=("aligned" if sign*vwap["price_minus_vwap"]>0 else "opposite_or_flat") if vwap else "unavailable"
        self.counts[f"{prefix}_vwap_{label}"]+=1
        opening=context.get("opening_range")
        if opening:
            edge=opening["high"] if sign>0 else opening["low"]
            label="blocked_room" if sign*(edge-result["entry"])>0 and sign*(edge-result["target_1"])<0 else "no_observed_opening_conflict"
        else:
            label="unavailable"
        self.counts[f"{prefix}_opening_{label}"]+=1
        self.counts[f"{prefix}_native_iv_unavailable"]+=1

    def report(self,wall_ns):
        return {"live_alert_authority":False,"native_iv_status":"RECEIPTS_NOT_SUPPLIED",
                "counts":dict(self.counts),"last_breadth":self.breadth.snapshot(wall_ns),
                "last_intraday":self.intraday.snapshot(wall_ns),
                "note":"observational overlap only; no counterfactual execution or gate calibration"}
