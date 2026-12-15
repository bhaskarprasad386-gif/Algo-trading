"""Detached quote-transfer hypothesis and volume provenance; no trading I/O."""
from app.scanner.vptx_liquidity_evidence import snapshot_ofi, microprice_pressure
from app.scanner.vptx_entry_evidence import finite

POLICY = "quote_anticipation"


def volume_provenance(tick):
    if tick.get("volume_known") is not True:
        return "UNKNOWN_OR_RESET"
    delta = tick["volume_delta"]
    classified = tick["buy_volume"] + tick["sell_volume"]
    if delta == 0 and classified == 0:
        return "KNOWN_ZERO_DELTA"
    if delta > 0 and 0 <= classified <= delta:
        return ("POSITIVE_UNCLASSIFIED" if classified == 0 else
                "POSITIVE_CLASSIFIED" if classified == delta else "POSITIVE_PARTIAL")
    return "INCONSISTENT"


def quote_anticipation(ticks, side, unit):
    """Require a fresh observed price move and persistent quote repricing.

    Zero volume is not buyer/seller volume. Never use missing/reset or
    positive unclassified volume as a substitute for trade confirmation.
    This alternative is a quote snapshot proxy, not verified execution flow.
    """
    if len(ticks) < 4 or not finite(unit) or unit <= 0:
        return {"qualified":False,"reason":"INSUFFICIENT_CONTEXT"}
    rows = ticks[-4:]
    if any(volume_provenance(t) != "KNOWN_ZERO_DELTA" for t in rows):
        return {"qualified":False,"reason":"NOT_KNOWN_ZERO_VOLUME_WINDOW"}
    pressures = [microprice_pressure(t) for t in rows]
    ofi = [snapshot_ofi(a,b) for a,b in zip(rows,rows[1:])]
    if any(v is None for v in pressures+ofi):
        return {"qualified":False,"reason":"INVALID_QUOTE_SEQUENCE"}
    mids = [(t["bid"]+t["ask"])/2 for t in rows]
    steps = [side*(b-a) for a,b in zip(mids,mids[1:])]
    move = side*(rows[-1]["price"]-rows[-2]["price"])
    adverse = sum(max(0,-side*(b["price"]-a["price"])) for a,b in zip(rows,rows[1:]))
    spread = rows[-1]["ask"]-rows[-1]["bid"]
    qualified = (all(x >= 0 for x in steps) and sum(steps) >= .5*unit
                 and sum(x > 0 for x in steps) >= 2
                 and sum(side*x > 0 for x in ofi) >= 2
                 and all(side*x >= .1 for x in pressures[-3:])
                 and 0 < move <= unit and adverse <= .5*unit
                 and 0 < spread <= 2*unit)
    return {"qualified":bool(qualified),"reason":"QUALIFIED_QUOTE_PROXY" if qualified else "QUOTE_TRANSFER_NOT_ESTABLISHED",
            "spread":spread,"midpoint_progress":sum(steps),"price_move":move}


def quote_armed_entry_reason(candidate, anchor, current, side):
    """Alternative research entry BEFORE pivot, only on an observed event.

    Prior measured absorption is mandatory. The caller retains original
    invalidation, no-chase, valid quote and forward-identity protections.
    No backdating or hypothetical entry at a crossed price level.
    """
    pivot = side*anchor["micro_pivot"] + anchor.get("pivot_margin",.25*anchor["unit"])
    if candidate["control_shift"] and current > pivot:
        return "BASELINE_ARMED"
    p = anchor.get("armed_pressure") or {}
    q = candidate.get("quote_anticipation") or {}
    if not (p.get("absorption") is True and p.get("failed_continuation") is True
            and q.get("qualified") is True):
        return None
    unit = anchor["unit"]
    limit = side*anchor["entry_limit"]
    stop = side*anchor["invalidation_price"]
    extreme = side*anchor["extreme_price"]
    spread = q.get("spread")
    if (not finite(spread) or not 0 < spread <= 2*unit or
            not 0 <= pivot-current <= .5*unit or
            not current > extreme or not stop < current <= limit or
            not 0 < current-stop <= 3*unit or limit-current < spread):
        return None
    return "QUOTE_ANTICIPATION_RESEARCH"
