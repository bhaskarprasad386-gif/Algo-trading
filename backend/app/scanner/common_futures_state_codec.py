"""Explicit compact futures pressure state codec; detached recovery only.

Trusted private checkpoint input, not an arbitrary object decoder. Exact
identity, field sets and finite numeric values checked before a fresh lane
is returned. No mutation of a running lane or calculation formula.
"""
from dataclasses import asdict
from math import isfinite

from .common_futures_evidence import LaneIdentity, _Point, LIMIT
from .common_futures_pressure import FuturesPressureLane

CONTRACT = "futures-pressure-state-v1"
MAX_CLOCK = 10**19
PRESSURE_FIELDS = ("flow","signed","total","spread","impact","candidate","streak","control")


def _fields(value, names):
    if type(value) is not dict or set(value)!=set(names):
        raise ValueError("invalid compact state fields")
    return value


def _integer(value, lo, hi):
    if type(value) is not int or not lo<=value<=hi:
        raise ValueError("invalid compact integer")
    return value


def _finite(value, lo, hi, *, optional=False):
    if value is None and optional:
        return None
    if type(value) not in (int,float) or not lo<=value<=hi or not isfinite(value):
        raise ValueError("invalid compact number")
    return value


def _counter(value):
    return None if value is None else _integer(value,0,LIMIT)


def _tuple(value, length):
    if type(value) not in (list,tuple) or len(value)!=length:
        raise ValueError("invalid compact tuple")
    return value


def export_pressure_state(lane):
    if type(lane) is not FuturesPressureLane:
        raise ValueError("exact pressure lane required")
    e=lane._evidence
    return {"contract":CONTRACT,"identity":asdict(e.identity),
            "evidence":{"sequence":e._sequence,"source":e._source,
                "previous":asdict(e._previous) if e._previous is not None else None,
                "oi_anchor":e._oi_anchor,"rate_anchor":e._rate_anchor,"rate_ema":e._rate_ema},
            "pressure":{name:getattr(lane,"_"+name) for name in PRESSURE_FIELDS}}


def restore_pressure_state(state, *, expected_identity):
    """Return a new lane only after validating the complete v1 envelope."""
    _fields(state,("contract","identity","evidence","pressure"))
    if (state["contract"]!=CONTRACT or type(expected_identity) is not LaneIdentity
        or _fields(state["identity"],asdict(expected_identity))!=asdict(expected_identity)):
        raise ValueError("compact identity or contract mismatch")
    e=_fields(state["evidence"],("sequence","source","previous","oi_anchor","rate_anchor","rate_ema"))
    p=_fields(state["pressure"],PRESSURE_FIELDS)
    seq=_integer(e["sequence"],0,MAX_CLOCK-1)
    source=_integer(e["source"],0,MAX_CLOCK-1)
    previous=e["previous"]
    if (previous is None)!=(source==0) or (source==0)!=(seq==0):
        raise ValueError("compact evidence baseline mismatch")
    point=None
    if previous is not None:
        v=_fields(previous,("price","volume","oi","book","spread","basis"))
        price=_finite(v["price"],0,LIMIT)
        if price<=0:
            raise ValueError("invalid previous price")
        volume,oi=_counter(v["volume"]),_counter(v["oi"])
        spread=_finite(v["spread"],0,LIMIT,optional=True)
        basis=_finite(v["basis"],-LIMIT,LIMIT,optional=True)
        book=None
        if v["book"] is not None:
            book=tuple(_finite(n,0,LIMIT) for n in _tuple(v["book"],4))
            bid,ask,bq,aq=book
            if not 0<bid<=ask or bq+aq<=0 or spread!=ask-bid:
                raise ValueError("invalid compact book")
        point=_Point(price,volume,oi,book,spread,basis)
    oi_anchor=None
    if e["oi_anchor"] is not None:
        oi,price,stamp=_tuple(e["oi_anchor"],3)
        oi_anchor=(_integer(oi,0,LIMIT),_finite(price,0,LIMIT),_integer(stamp,1,source))
        if point is None or point.oi!=oi or price<=0:
            raise ValueError("invalid compact OI anchor")
    elif point is not None and point.oi is not None:
        raise ValueError("missing compact OI anchor")
    rate_anchor=None
    if e["rate_anchor"] is not None:
        stamp,count=_tuple(e["rate_anchor"],2)
        rate_anchor=(_integer(stamp,1,source),_integer(count,0,LIMIT))
        if point is None or point.volume is None or count>point.volume:
            raise ValueError("invalid compact volume anchor")
    elif point is not None and point.volume is not None:
        raise ValueError("missing compact volume anchor")
    rate_ema=_finite(e["rate_ema"],0,LIMIT*10**9,optional=True)
    if rate_ema is not None and rate_anchor is None:
        raise ValueError("missing rate anchor")
    values={
        "flow":_finite(p["flow"],-1,1,optional=True),
        "signed":_finite(p["signed"],-LIMIT,LIMIT),
        "total":_finite(p["total"],0,LIMIT),
        "spread":_finite(p["spread"],0,LIMIT,optional=True),
        "impact":_finite(p["impact"],0,LIMIT,optional=True),
        "candidate":_integer(p["candidate"],-1,1),
        "streak":_integer(p["streak"],0,255),
        "control":_integer(p["control"],-1,1),
    }
    # Allow a few ulps of accumulated EMA rounding, never a material excess.
    if (abs(values["signed"])>values["total"]+max(1e-12,values["total"]*1e-12)
        or (values["candidate"]==0)!=(values["streak"]==0)
        or (values["flow"] is None and (values["spread"] is not None
             or values["impact"] is not None or any(values[n] for n in
                 ("signed","total","candidate","streak","control"))))
        or (values["flow"] is not None and (point is None or values["spread"] is None
                                            or values["spread"]<=0))
        or (values["streak"]>=2 and values["control"]!=values["candidate"])):
        raise ValueError("compact pressure invariant mismatch")
    lane=FuturesPressureLane(expected_identity)
    ev=lane._evidence
    ev._sequence,ev._source,ev._previous=seq,source,point
    ev._oi_anchor,ev._rate_anchor,ev._rate_ema=oi_anchor,rate_anchor,rate_ema
    for name,value in values.items():
        setattr(lane,"_"+name,value)
    return lane
