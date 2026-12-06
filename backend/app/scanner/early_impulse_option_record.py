"""Shared canonical option-row conversion for live and offline replay."""
from app.market_data.contracts import MarketDataRecord


def option_row(record: MarketDataRecord, previous: dict, *, epoch: int, generation: int) -> dict:
    old_volume, old_oi = previous.get("volume"), previous.get("oi")
    return {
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
