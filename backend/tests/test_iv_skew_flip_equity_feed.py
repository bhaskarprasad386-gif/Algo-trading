from types import SimpleNamespace

import pytest

from app.market_data.contracts import InstrumentKey
from app.scanner.iv_skew_flip.equity_feed import (
    IVWeightedEquityFeedAdapter,
    WeightedEquity,
)


class FakeFeed:
    def __init__(self):
        self.descriptors = ()
        self.callback = None
        self.stopped = 0

    def stop(self):
        self.stopped += 1

    def start(self, descriptors, callback):
        self.descriptors = tuple(descriptors)
        self.callback = callback
        return tuple(item.key for item in self.descriptors)


class FakeMaster:
    def resolve_cash_instrument(self, symbol, exchange):
        assert exchange == "NSE"
        return {"token": f"token-{symbol}", "symbol": f"{symbol}-EQ"}


def make_adapter():
    feed = FakeFeed()
    adapter = IVWeightedEquityFeedAdapter(
        feed=feed, clock_ns=lambda: 10_000_000_000,
    )
    adapter.start(FakeMaster(), (
        WeightedEquity("HDFCBANK", 0.105),
        WeightedEquity("ICICIBANK", 0.083),
    ))
    return adapter, feed


def send(feed, descriptor, *, ts=10_000_000_000, ltp=100.0, payload=None, **kwargs):
    feed.callback(SimpleNamespace(
        instrument=descriptor.key,
        timestamp_ns=ts,
        ltp=ltp,
        bid=99.9,
        ask=100.1,
        bid_qty=10,
        ask_qty=12,
        volume=1000,
        payload={"exchange_timestamp_ns": ts} if payload is None else payload,
        **kwargs,
    ))


def test_equity_feed_subscribes_only_its_weighted_nse_cash_basket():
    adapter, feed = make_adapter()
    assert len(feed.descriptors) == 2
    assert all(item.exchange == "NSE" for item in feed.descriptors)
    assert all(item.instrument_type == "equity" for item in feed.descriptors)
    assert adapter.snapshot()["status"] == "WAITING_FOR_TICKS"


def test_equity_feed_requires_every_basket_member_available_before_signals():
    adapter, feed = make_adapter()
    send(feed, feed.descriptors[0])
    state = adapter.snapshot()
    assert state["status"] == "PARTIAL"
    assert state["signals_allowed"] is False
    send(feed, feed.descriptors[1])
    state = adapter.snapshot()
    assert state["status"] == "LIVE"
    assert state["signals_allowed"] is True
    assert state["quotes"]["HDFCBANK"]["weight"] == 0.105
    assert state["quotes"]["HDFCBANK"]["bid"] == 99.9


def test_equity_feed_keeps_last_valid_tick_but_rejects_out_of_order_and_missing_source_timestamp():
    adapter, feed = make_adapter()
    descriptor = feed.descriptors[0]
    send(feed, descriptor, ts=1_000_000_000)
    send(feed, descriptor, ts=6_000_000_000, ltp=90.0)
    send(feed, descriptor, ts=10_000_000_000, payload={})
    state = adapter.snapshot()
    assert state["quotes"]["HDFCBANK"]["ltp"] == 90.0
    assert state["signals_allowed"] is False  # ICICIBANK is genuinely missing
    assert state["missing_symbols"] == ["ICICIBANK"]


def test_equity_feed_rejects_invalid_basket_entries():
    adapter = IVWeightedEquityFeedAdapter(feed=FakeFeed())
    with pytest.raises(ValueError):
        adapter.start(FakeMaster(), ())
    with pytest.raises(ValueError):
        adapter.start(FakeMaster(), (
            WeightedEquity("HDFCBANK", 0.1),
            WeightedEquity("HDFCBANK", 0.2),
        ))
    with pytest.raises(ValueError):
        adapter.start(FakeMaster(), (WeightedEquity("HDFCBANK", float("nan")),))


def test_equity_feed_rejects_unsubscribed_tokens_and_invalid_prices():
    adapter, feed = make_adapter()
    feed.callback(SimpleNamespace(
        instrument=InstrumentKey("NSE", "NSE", "not-subscribed"),
        timestamp_ns=10_000_000_000, ltp=100.0,
        payload={"exchange_timestamp_ns": 10_000_000_000},
    ))
    send(feed, feed.descriptors[0], ltp=float("nan"))
    assert adapter.snapshot()["status"] == "WAITING_FOR_TICKS"


def test_equity_feed_stop_releases_only_its_adapter_state():
    adapter, feed = make_adapter()
    adapter.stop()
    assert adapter.snapshot()["status"] == "STOPPED"
    assert feed.stopped >= 2


def test_equity_feed_requires_provider_timestamp_to_match_canonical_timestamp():
    adapter, feed = make_adapter()
    descriptor = feed.descriptors[0]
    # A valid lower-priority timestamp must not mask a malformed selected
    # exchange_timestamp_ns field that made the normalizer use local time.
    send(
        feed, descriptor, ts=10_000_000_000,
        payload={"exchange_timestamp_ns": "invalid", "timestamp_ns": 10_000_000_000},
    )
    assert adapter.snapshot()["status"] == "WAITING_FOR_TICKS"
    # A valid provider timestamp that differs from the canonical record time
    # must also be rejected.
    send(
        feed, descriptor, ts=10_000_000_000,
        payload={"exchange_timestamp_ns": 9_000_000_000},
    )
    assert adapter.snapshot()["status"] == "WAITING_FOR_TICKS"


def test_equity_feed_supports_distinct_validated_consumer_names():
    feed = FakeFeed()
    adapter = IVWeightedEquityFeedAdapter(feed=feed, consumer="iv-skew-flip-equities-nifty")
    adapter.start(FakeMaster(), (WeightedEquity("HDFCBANK", 100.0),))
    assert adapter.snapshot()["consumer"] == "iv-skew-flip-equities-nifty"


def test_equity_feed_rejects_invalid_consumer_name():
    with pytest.raises(ValueError, match="consumer"):
        IVWeightedEquityFeedAdapter(feed=FakeFeed(), consumer=" " * 65)
