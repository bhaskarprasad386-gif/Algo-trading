"""Detached spot-led futures transfer hypothesis; no live I/O or age gate."""
from statistics import median
from app.scanner.vptx_entry_evidence import finite
from app.scanner.vptx_pressure import flow_window

POLICY = "spot_led_transfer"
DAY_NS = 86_400_000_000_000
IST_NS = 19_800_000_000_000
WINDOW = 6


def _day(stamp):
    return (stamp+IST_NS)//DAY_NS


def _provider(row):
    value = row.get("session")
    parts = value.rsplit(":",3) if isinstance(value,str) else []
    return parts[0] if len(parts)==4 and all(parts) else None


def _valid(row):
    return (type(row.get("timestamp_ns")) is int and row["timestamp_ns"]>0
            and type(row.get("received_ns")) is int and row["received_ns"]>0
            and finite(row.get("price")) and row["price"]>0
            and row.get("key") and _provider(row))


def aligned_lead_context(futures, spot):
    """Three causal as-of endpoints; exclude later source AND receipt rows.

    Independent socket epochs are not equal, but their provider must match.
    No wall-clock staleness gate. A missing distinct endpoint is unknown,
    never a directional confirmation. Only bounded observed tape is used.
    """
    f = list(futures)[-(2*WINDOW+1):]
    if len(f)<2*WINDOW+1 or not all(_valid(r) for r in f):
        return {"quality":"FUTURES_WINDOW_UNAVAILABLE"}
    epoch = (f[-1]["key"],f[-1]["session"])
    if any((r["key"],r["session"])!=epoch for r in f):
        return {"quality":"FUTURES_EPOCH_CHANGED"}
    times = [f[i]["timestamp_ns"] for i in (0,WINDOW,2*WINDOW)]
    if (not times[0]<times[1]<times[2] or _day(times[0])!=_day(times[2])
            or any(a["timestamp_ns"]>b["timestamp_ns"] or a["received_ns"]>b["received_ns"]
                   for a,b in zip(f,f[1:]))):
        return {"quality":"FUTURES_ORDER_UNAVAILABLE"}
    cutoff = f[-1]["received_ns"]
    # Find current observed spot epoch before filtering source time: a new
    # epoch cannot be hidden by selecting an older same-provider row.
    observed = [r for r in list(spot)[-180:] if _valid(r) and r["received_ns"]<=cutoff]
    if not observed:
        return {"quality":"SPOT_UNAVAILABLE"}
    latest = max(observed,key=lambda r:r["received_ns"])
    if _provider(latest)!=_provider(f[-1]):
        return {"quality":"PROVIDER_MISMATCH"}
    sepoch = (latest["key"],latest["session"])
    eligible = [r for r in observed if (r["key"],r["session"])==sepoch
                and _day(r["timestamp_ns"])==_day(times[2])]
    anchors = []
    for future in (f[0],f[WINDOW],f[-1]):
        # Each endpoint must have been received by that corresponding
        # futures observation, not merely by the current replay frame.
        choices = [r for r in eligible if r["timestamp_ns"]<=future["timestamp_ns"]
                   and r["received_ns"]<=future["received_ns"]]
        if not choices:
            return {"quality":"SPOT_ENDPOINT_UNAVAILABLE"}
        anchors.append(max(choices,key=lambda r:(r["timestamp_ns"],r["received_ns"])))
    stamps = [r["timestamp_ns"] for r in anchors]
    if not stamps[0]<stamps[1]<stamps[2]:
        return {"quality":"SPOT_ENDPOINTS_NOT_DISTINCT"}
    prefix = sorted((r for r in eligible if stamps[0]<=r["timestamp_ns"]<=stamps[2]
                     and r["received_ns"]<=anchors[-1]["received_ns"]),
                    key=lambda r:(r["timestamp_ns"],r["received_ns"]))
    # Deduplicate equal source timestamps for noise scale, not live data.
    by_time = {r["timestamp_ns"]:r["price"] for r in prefix}
    prices = list(by_time.values())
    steps = [abs(b-a) for a,b in zip(prices,prices[1:]) if abs(b-a)>1e-9]
    if len(steps)<3:
        return {"quality":"SPOT_NOISE_UNAVAILABLE"}
    noise = max(.05,median(steps),anchors[-1]["price"]*.000005)
    s0,s1,s2 = [r["price"] for r in anchors]
    f0,f1,f2 = [f[i]["price"] for i in (0,WINDOW,2*WINDOW)]
    return {"quality":"CAUSAL_ASOF","spot_noise_unit":noise,
            "spot_first":s1-s0,"spot_second":s2-s1,
            "futures_first":f1-f0,"futures_second":f2-f1,
            "spot_source_ns":stamps,"futures_source_ns":times,
            "spot_receipt_ns":[r["received_ns"] for r in anchors],
            "futures_receipt_ns":[f[i]["received_ns"] for i in (0,WINDOW,2*WINDOW)]}


def transfer_evidence(context,ticks,side,unit):
    if context["quality"]!="CAUSAL_ASOF" or not finite(unit) or unit<=0 or len(ticks)<4:
        return {"qualified":False,"reason":"ALIGNMENT_UNAVAILABLE"}
    noise=context["spot_noise_unit"]
    lead=(side*context["spot_first"]>=3*noise and
          side*context["futures_first"]<=.5*unit and
          side*context["spot_second"]>=-noise)
    local=ticks[-4:]
    flow=flow_window(local,side)
    latest=local[-1]
    favor,bad=("buy_volume","sell_volume") if side==1 else ("sell_volume","buy_volume")
    move=side*(latest["price"]-local[-2]["price"])
    confirmed=(flow["qualified"] and flow["known_intervals"]==len(local)
               and flow["share"]>=.25 and flow["favorable_bursts"]>=2
               and latest[favor]>latest[bad] and latest[favor]>0
               and 0<move<=unit and 0<side*context["futures_second"]<=2*unit)
    return {"qualified":bool(lead and confirmed),"reason":"QUALIFIED" if lead and confirmed else
            "SPOT_LEAD_NOT_ESTABLISHED" if not lead else "FUTURES_TRANSFER_NOT_ESTABLISHED",
            "spot_lead":bool(lead),"futures_transfer":bool(confirmed),
            "micro_coverage":flow["coverage"],"micro_share":flow["share"]}


def armed_entry_reason(candidate,anchor,current,side):
    pivot=side*anchor["micro_pivot"]+anchor.get("pivot_margin",.25*anchor["unit"])
    if candidate["control_shift"] and current>pivot:
        return "BASELINE_ARMED"
    old=anchor.get("armed_pressure") or {}
    evidence=candidate.get("spot_led_transfer") or {}
    if (evidence.get("qualified") is not True or old.get("absorption") is not True
            or old.get("failed_continuation") is not True
            or (candidate.get("pressure") or {}).get("state")=="ADVERSE_PRESSURE"):
        return None
    unit=anchor["unit"]
    stop=side*anchor["invalidation_price"]
    limit=side*anchor["entry_limit"]
    if (not stop<current<=limit or not current>side*anchor["extreme_price"]
            or not -.5*unit<=current-pivot<=unit
            or not 0<current-stop<=3*unit or limit-current<.5*unit):
        return None
    return "SPOT_LED_TRANSFER_RESEARCH"


def annotate(candidates,ticks,futures,spot):
    context=aligned_lead_context(futures,spot)
    views={}
    for c in candidates:
        side=1 if c["direction"]=="BUY" else -1
        key=(side,c["unit"])
        if key not in views:
            views[key]=transfer_evidence(context,ticks,*key)
        c["spot_led_transfer"]={**views[key],"alignment":context}
    return candidates
