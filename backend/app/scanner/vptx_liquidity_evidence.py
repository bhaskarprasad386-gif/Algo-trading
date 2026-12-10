"""Causal bounded snapshot evidence shared by live and detached replay."""
from math import isfinite
from statistics import median

WINDOW = 32
TERMINAL = 8
FLOW_COVERAGE = .6


def _number(x):
    return type(x) in (int, float) and isfinite(x)


def _quote(row):
    b, a, bq, aq, p = (row.get(k) for k in ("bid","ask","bid_qty","ask_qty","price"))
    if not all(_number(x) for x in (b,a,bq,aq,p)):
        return None
    if not (p > 0 and 0 < b < a and bq > 0 and aq > 0 and (a-b)/p <= .001):
        return None
    return b,a,bq,aq


def snapshot_ofi(previous, current):
    """Best-quote change proxy, normalized by displayed depth."""
    x,y = _quote(previous),_quote(current)
    if x is None or y is None:
        return None
    b,a,bq,aq=x
    nb,na,nbq,naq=y
    raw = (nbq if nb>=b else 0)-(bq if nb<=b else 0)
    raw += (aq if na>=a else 0)-(naq if na<=a else 0)
    return raw / (bq+aq+nbq+naq)


def microprice_pressure(row):
    q = _quote(row)
    if q is None:
        return None
    b,a,bq,aq=q
    # Equivalent to twice weighted-midpoint displacement divided by spread.
    return (bq-aq)/(bq+aq)


def _flow(intervals):
    total = sum(t.get("volume_delta",0) for t in intervals)
    buys = sum(t.get("buy_volume",0) for t in intervals)
    sells = sum(t.get("sell_volume",0) for t in intervals)
    classified=buys+sells
    coverage=classified/total if total>0 else 0
    return (buys-sells, coverage) if classified>0 and FLOW_COVERAGE<=coverage<=1 else (None,coverage)


def features(rows, intervals):
    """Fixed-size causal suffix; missing quote/flow evidence stays unknown.

    The input intervals must represent consecutive rows in the same tape.
    A sweep is a terminal breach AND current reclaim of an earlier extreme;
    a low/high print alone is not a reversal. CVD is an inferred delta proxy.
    """
    rows=list(rows)[-WINDOW:]
    if len(rows)<WINDOW:
        return {}
    ticks=list(intervals)[-(WINDOW-1):]
    if len(ticks)!=len(rows)-1:
        return {}
    prices=[r["price"] for r in rows]
    if not all(_number(p) and p>0 for p in prices):
        return {}
    ref=prices[:-TERMINAL]
    tail=prices[-TERMINAL:]
    steps=[abs(b-a) for a,b in zip(ref,ref[1:]) if a!=b]
    unit=max(.05,median(steps) if steps else 0, prices[-1]*.000005)
    ofis=[snapshot_ofi(a,b) for a,b in zip(rows[-TERMINAL-1:-1],rows[-TERMINAL:])]
    micro=[microprice_pressure(r) for r in rows[-TERMINAL:]]
    book_ready=all(x is not None for x in ofis+micro)
    flow,coverage=_flow(ticks[-TERMINAL:])
    result={}
    for direction,side in (("BUY",1),("SELL",-1)):
        rp=[side*p for p in ref]
        tp=[side*p for p in tail]
        ref_i=min(range(len(rp)),key=lambda i:rp[i])
        ext_i=len(ref)+min(range(len(tp)),key=lambda i:tp[i])
        extreme=side*prices[ext_i]
        reference=rp[ref_i]
        current=tp[-1]
        breached=extreme < reference-unit*.5
        reclaimed=breached and current>=reference
        # Delta from prior extremum to new extremum, without the rebound.
        between,cov=_flow(ticks[ref_i:ext_i])
        divergence=(side*between>0 if between is not None and breached else
                    False if between is not None else None)
        book=(side*sum(ofis)>0 and side*sum(micro)>0 and side*micro[-1]>0
              if book_ready else None)
        adverse_move=tp[0]-current
        continuation=(bool(current<reference-unit*.5 and adverse_move>=unit and side*flow<0)
                      if flow is not None else None)
        previous_velocity=(rp[-1]-rp[max(0,len(rp)-TERMINAL)])/max(1,TERMINAL-1)
        terminal_velocity=(tp[-1]-tp[0])/max(1,TERMINAL-1)
        result[direction]={"reference":side*reference,"extreme":side*extreme,
            "unit":unit,"sweep_reclaim":reclaimed,"cvd_divergence_proxy":divergence,
            "cvd_segment_coverage":cov,"quote_pressure_agreement":book,
            "ofi_mean":sum(ofis)/len(ofis) if book_ready else None,
            "microprice_pressure":micro[-1] if book_ready else None,
            "continuation":continuation,"terminal_flow_coverage":coverage,
            "terminal_flow_favorable":side*flow>0 if flow is not None else None,
            "velocity_recovery":previous_velocity<0 and terminal_velocity>previous_velocity}
    return result

