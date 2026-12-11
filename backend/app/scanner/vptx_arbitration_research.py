"""Detached event-level arbitration; correlated patterns are not independent votes."""
from math import isfinite

# Fixed tie-breaking, not score, risk minimization or subsequent performance.
PATTERN_ORDER = {"SWING_EXHAUSTION":0,"COMPRESSION_REVERSAL":1,"V_REVERSAL":2}


def _number(x):
    return type(x) in (int,float) and isfinite(x)


def arbitrate(entries, price):
    """One decision for one symbol and one observed forward event.

    Input is actual entry transitions, not ARMED, held or historical states.
    The caller supplies that event's observed price. A malformed geometry
    fails closed. No risk anchor is recomputed, no new entry is manufactured.
    """
    if not entries:
        return {"status":"NO_ENTRY","raw_count":0,"selected":None,"patterns":[]}
    sides = {e.get("direction") for e in entries}
    patterns = sorted({str(e.get("pattern")) for e in entries})
    result={"raw_count":len(entries),"patterns":patterns,"selected":None}
    if not _number(price) or price<=0 or not sides <= {"BUY","SELL"}:
        return {**result,"status":"INVALID_EVIDENCE"}
    seen=set()
    for e in entries:
        d=e["direction"]
        pattern=e.get("pattern")
        k=(d,pattern)
        if pattern not in PATTERN_ORDER or k in seen:
            return {**result,"status":"INVALID_EVIDENCE"}
        seen.add(k)
        side=1 if d=="BUY" else -1
        entry,stop,limit=(e.get(k) for k in ("reference_price","invalidation_price","entry_limit"))
        if (not all(_number(x) for x in (entry,stop,limit)) or entry!=price
                or not side*(entry-stop)>0 or side*(limit-entry)<0):
            return {**result,"status":"INVALID_EVIDENCE"}
    if len(sides)>1:
        return {**result,"status":"OPPOSITE_DIRECTION_CONFLICT"}
    chosen=min(entries,key=lambda e:PATTERN_ORDER[e["pattern"]])
    status="CORRELATED_GROUP" if len(entries)>1 else "SINGLE_PATTERN"
    return {**result,"status":status,
            "selected":{**chosen,"representative_pattern":chosen["pattern"],
                         "pattern":"UNIFIED_REVERSAL","route":status,
                         "correlated_patterns":patterns,"raw_pattern_count":len(entries)}}


def record_decision(counter, decision, uncertain=None):
    """Accounting partitions raw and selected transitions by quality."""
    counter["observations"]+=1
    counter["raw_entries"]+=decision["raw_count"]
    counter[decision["status"]]+=1
    if uncertain:
        counter["uncertain_observations"]+=1
        counter["uncertain_raw_entries"]+=decision["raw_count"]
    if decision["selected"] is not None:
        counter["selected_entries"]+=1
        counter["correlated_duplicates_removed"]+=decision["raw_count"]-1
        counter["selected_"+decision["selected"]["direction"]]+=1
    else:
        counter["abstained_raw_entries"]+=decision["raw_count"]


def assert_accounting(counter):
    if counter["raw_entries"] != (counter["selected_entries"]+
            counter["correlated_duplicates_removed"]+counter["abstained_raw_entries"]):
        raise ValueError("unified decision accounting mismatch")
