"""Shared canonical option-row conversion for live and offline replay."""
from app.market_data.contracts import MarketDataRecord
from math import isfinite
from .early_impulse_structure import source_day


def option_row(record: MarketDataRecord, previous: dict, *, epoch: int, generation: int) -> dict:
    old_volume, old_oi = previous.get("volume"), previous.get("oi")
    row = {
        "key": record.instrument.value, "symbol": record.symbol, "underlying": record.underlying,
        "strike": record.strike, "expiry": record.expiry, "expiry_type": record.expiry_type,
        "option_type": record.option_type.value if record.option_type else None,
        "ltp": record.ltp, "bid": record.bid, "ask": record.ask,
        "bid_qty": record.bid_qty, "ask_qty": record.ask_qty,
        "volume": record.volume, "oi": record.oi,
        "received_at_monotonic_ns": record.received_at_monotonic_ns,
        "exchange_timestamp_ns": record.exchange_timestamp_ns,
        "feed_epoch": epoch, "consumer_generation": generation,
        "volume_delta": record.volume - old_volume if record.volume is not None and old_volume is not None and record.volume >= old_volume else None,
        "oi_delta": record.oi - old_oi if record.oi is not None and old_oi is not None else None,
    }

    # Only compare identical canonical contracts within the same owner
    # generation and trading session. Missing/regressing clocks cannot
    # create premium-flow evidence, but the original quote is preserved.
    old_source = previous.get("exchange_timestamp_ns")
    source = row["exchange_timestamp_ns"]
    same_identity = all(previous.get(k) == row[k] for k in
                        ("key","underlying","strike","expiry","expiry_type",
                         "option_type","feed_epoch","consumer_generation"))
    prior_watermark = previous.get("premium_source_watermark", old_source)
    if type(source) is int and 0 < source < 10**19:
        # Keep a source high-water mark through regressing/equal callbacks.
        # A historical correction cannot become a new interval baseline.
        if (same_identity and type(prior_watermark) is int
                and 0 < prior_watermark < 10**19
                and source_day(prior_watermark) == source_day(source)):
            row["premium_source_watermark"] = max(source, prior_watermark)
        else:
            row["premium_source_watermark"] = source
    if (same_identity and type(old_source) is int and type(source) is int
            and old_source == prior_watermark
            and 0 < old_source < source < 10**19
            and source_day(old_source) == source_day(source)
            and type(previous.get("received_at_monotonic_ns")) is int
            and type(row["received_at_monotonic_ns"]) is int
            and 0 < previous["received_at_monotonic_ns"] < row["received_at_monotonic_ns"]):
        interval = {"source_ns":old_source,"bid":previous.get("bid"),"ask":previous.get("ask")}
        row["premium_interval"] = interval
        if not valid_premium_interval(row):
            row.pop("premium_interval")
    return row


def valid_premium_interval(row):
    """Validate optional compact prior BBO provenance, including on restore."""
    interval = row.get("premium_interval")
    if type(interval) is not dict or set(interval) != {"source_ns","bid","ask"}:
        return False
    start, end = interval["source_ns"],row.get("exchange_timestamp_ns")
    if (type(start) is not int or type(end) is not int
            or not 0 < start < end < 10**19 or source_day(start) != source_day(end)):
        return False
    def price(x):
        return type(x) in (int,float) and isfinite(x) and x > 0
    return (all(price(x) for x in (interval["bid"],interval["ask"],row.get("bid"),row.get("ask")))
            and interval["bid"] <= interval["ask"] and row["bid"] <= row["ask"])


def paired_premium_shift(pair, session=None):
    """Complementary BBO changes beyond spread, on overlapping source intervals.

    The CE-minus-PE midpoint change is a synthetic-forward proxy, not a
    synchronized or carry-adjusted fair value. No inference of aggressor side.
    """
    out = {"state":"UNAVAILABLE","direction":None}
    if not isinstance(pair,dict) or set(pair)!={"CE","PE"}:
        return out
    ce,pe=pair["CE"],pair["PE"]
    if not all(valid_premium_interval(row) for row in (ce,pe)):
        return out
    if any(ce.get(k)!=pe.get(k) for k in
           ("underlying","strike","expiry","expiry_type","feed_epoch","consumer_generation")):
        return out
    if (source_day(ce["exchange_timestamp_ns"]) != source_day(pe["exchange_timestamp_ns"])
            or (session is not None and source_day(ce["exchange_timestamp_ns"])!=session)):
        return out
    a,b=ce["premium_interval"],pe["premium_interval"]
    if max(a["source_ns"],b["source_ns"])>=min(ce["exchange_timestamp_ns"],pe["exchange_timestamp_ns"]):
        return out
    def move(row,old):
        return (row["bid"]-old["ask"] if row["bid"]>old["ask"] else
                row["ask"]-old["bid"] if row["ask"]<old["bid"] else 0.)
    cm,pm=move(ce,a),move(pe,b)
    def mid_change(row,old):
        return ((row["bid"]+row["ask"])-(old["bid"]+old["ask"]))/2
    synthetic=mid_change(ce,a)-mid_change(pe,b)
    traded=all(type(row.get("volume_delta")) is int and row["volume_delta"]>0 for row in (ce,pe))
    direction=("BUY" if cm>0 and pm<0 and synthetic>0 else
               "SELL" if cm<0 and pm>0 and synthetic<0 else None) if traded else None
    return {"state":"DIRECTIONAL" if direction else "NEUTRAL",
            "direction":direction,"ce_bbo_move":cm,"pe_bbo_move":pm,
            "synthetic_forward_change_proxy":synthetic,"both_volume_increased":traded,
            "source_session":source_day(ce["exchange_timestamp_ns"])}
