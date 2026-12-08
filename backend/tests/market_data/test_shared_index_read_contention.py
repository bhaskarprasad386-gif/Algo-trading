"""Preserve existing read semantics while reducing shared-feed CPU/lock work."""
from collections import OrderedDict
from dataclasses import replace
from random import Random
from threading import Event, Thread
from time import time_ns

from app.market_data import shared_cache
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub


def _record(stamp, **kwargs):
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "read-contention"),
        symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
        timestamp_ns=stamp, underlying="NIFTY", strike=25000,
        option_type=OptionType.CALL, **kwargs,
    )


def test_enriched_snapshot_matches_linear_reference_for_delayed_and_sparse_ticks():
    rng = Random(403)
    now = time_ns()
    state = SharedIndexMarketDataState()
    # Force real histories to wrap, include exact horizon boundaries, missing
    # prices/quotes/metrics, volume resets, late arrivals and equal timestamps.
    records = []
    for i in range(650):
        records.append(_record(
            now - (650 - i) * 10_000_000,
            ltp=None if i % 7 == 0 or i in {149, 349, 549} else (0.0 if i % 11 == 0 else float(i)),
            bid=None if i % 3 == 0 else 9.0, ask=None if i % 5 == 0 else 11.0,
            bid_qty=None if i % 13 == 0 else float(i),
            ask_qty=None if i % 17 == 0 else float(i + 2),
            oi=None if i % 5 != 0 else i,
            volume=None if i % 5 != 0 else i % 251,
        ))
    for start in range(0, len(records), 30):
        block = records[start:start + 30]
        rng.shuffle(block)
        for record in block:
            assert state.on_record(record)
    latest = state.latest(records[0].instrument.value)
    assert state.on_record(replace(latest, ltp=830.0, volume=3, oi=1000,
                                   bid=8.0, ask=12.0, bid_qty=5.0, ask_qty=7.0))
    key = latest.instrument.value
    # Include short/single/empty metric histories, and a cutoff whose quote has
    # no price; use the same old linear formulas as the independent oracle.
    for truncate in (None, 1, 0):
        if truncate is not None:
            for histories in (state._oi_history, state._volume_history):
                history = histories[key]
                while len(history) > truncate:
                    history.pop()
        row = state.records_snapshot()[0]
        record = state.latest(key)
        ticks = state._tick_history[key]
        for window in (1, 3, 5):
            cutoff = record.timestamp_ns - window * 1_000_000_000
            oi_history = state._oi_history[key]
            vol_history = state._volume_history[key]
            oi = next((value for stamp, value in reversed(oi_history) if stamp <= cutoff), None)
            vol = next((value for stamp, value in reversed(vol_history) if stamp <= cutoff), None)
            price = next((item[1] for item in reversed(ticks)
                          if item[0] <= cutoff and item[1] is not None), None)
            quote = next((item for item in reversed(ticks) if item[0] <= cutoff), None)
            change = None if price is None else record.ltp - price
            assert row[f"oi_delta_{window}s"] == (
                record.oi - oi if oi is not None and (window != 1 or len(oi_history) >= 2) else None
            )
            assert row[f"volume_delta_{window}s"] == (
                record.volume - vol if vol is not None and record.volume >= vol
                and (window != 1 or len(vol_history) >= 2) else None
            )
            assert row[f"ltp_delta_{window}s"] == change
            assert row[f"ltp_change_pct_{window}s"] == (change / price * 100.0 if price and change is not None else None)
            assert row[f"ltp_velocity_{window}s"] == (change / window if change is not None else None)
            assert row[f"tick_rate_{window}s"] == sum(item[0] >= cutoff for item in ticks)
            for side, index, current in (("bid", 4, record.bid_qty), ("ask", 5, record.ask_qty)):
                assert row[f"{side}_qty_delta_{window}s"] == (
                    current - quote[index] if quote is not None and quote[index] is not None else None
                )
            spread = quote[3] - quote[2] if quote and quote[2] is not None and quote[3] is not None else None
            assert row[f"spread_delta_{window}s"] == (4.0 - spread if spread is not None else None)


def test_payload_omission_keeps_normalized_fields_and_health(monkeypatch):
    state = SharedIndexMarketDataState()
    record = _record(time_ns(), ltp=1.0, payload={"private": [1, 2]})
    normal = record.as_dict()
    assert normal.pop("payload") == {"private": [1, 2]}
    assert record.as_dict(include_payload=False) == normal
    assert state.on_record(record)
    cache = shared_cache.BoundedMarketDataCache()
    shared_cache.put_market_data_record(record, cache)
    assert cache.get(record.instrument.value) == normal
    def fail(*args, **kwargs):
        raise AssertionError("health must not serialize records")
    monkeypatch.setattr(MarketDataRecord, "as_dict", fail)
    group = state.snapshot()["feed_health_by_group"]["NIFTY:option"]
    assert group["ce_count"] == group["ce_fresh_count"] == 1


def test_cache_expiry_watermark_is_conservative_across_lru_refresh_and_clear(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(shared_cache.time, "monotonic", lambda: clock[0])
    cache = shared_cache.BoundedMarketDataCache(max_entries=2, ttl_seconds=10)
    class CountScans(OrderedDict):
        scans = 0
        def items(self):
            self.scans += 1
            return super().items()
    cache._entries = CountScans()
    cache.put("a", {"v": 1}, timestamp_ns=1)
    for stamp in range(2, 101):
        cache.put("a", {"v": stamp}, timestamp_ns=stamp)
    assert cache._entries.scans == 0
    clock[0] = 3.0
    cache.put("b", {"v": 2}, timestamp_ns=1)
    cache.get("a")
    clock[0] = 5.0
    cache.put("c", {"v": 3}, timestamp_ns=1)  # evicts b, whose expiry was not first
    cache.put("a", {"v": 4}, timestamp_ns=101)  # refresh earliest expiry
    cache.put("a", {"v": -1}, timestamp_ns=100)  # timestamp rejection
    assert cache.get("a") == {"v": 4}
    clock[0] = 10.0
    assert cache.stats() == {"entries": 2, "max_entries": 2, "evictions": 1, "expired": 0}
    scans = cache._entries.scans
    cache.stats()
    assert cache._entries.scans == scans
    clock[0] = 15.0
    assert cache.get("a") is None
    assert cache.stats()["expired"] == 2
    cache.put("d", {"v": 5})
    cache.clear()
    assert cache.stats()["entries"] == 0
    cache.put("e", {"v": 6})
    clock[0] = 25.0
    assert cache.stats()["expired"] == 3


def test_slow_reader_copy_cannot_hold_cache_writer_lock(monkeypatch):
    cache = shared_cache.BoundedMarketDataCache()
    cache.put("key", {"nested": [1]})
    entered, release, written = Event(), Event(), Event()
    original = shared_cache._copy_cache_value
    def block(value):
        if value == {"nested": [1]}:
            entered.set()
            assert release.wait(3)
        return original(value)
    monkeypatch.setattr(shared_cache, "_copy_cache_value", block)
    result = []
    reader = Thread(target=lambda: result.append(cache.get("key")))
    writer = Thread(target=lambda: (cache.put("key", {"nested": [2]}), written.set()))
    reader.start()
    try:
        assert entered.wait(1)
        writer.start()
        assert written.wait(1), "reader copy held the publication lock"
    finally:
        release.set()
        reader.join(3)
        if writer.ident is not None:
            writer.join(3)
    assert result == [{"nested": [1]}]
    result[0]["nested"].append(99)
    assert cache.get("key") == {"nested": [2]}


def test_live_consumer_cpu_metrics_exclude_blocked_wait():
    hub = SharedIndexConsumerHub()
    entered, release = Event(), Event()
    def callback(_):
        entered.set()
        assert release.wait(2)
        sum(i * i for i in range(10000))
    hub.register("worker", callback)
    hub.start()
    try:
        assert hub.publish("synthetic") == {"worker": True}
        assert entered.wait(1)
        from time import sleep
        sleep(0.05)
    finally:
        release.set()
        assert hub.stop(timeout=2)
    metrics = hub.snapshot()["consumers"]["worker"]
    assert metrics["delivery_attempts"] == metrics["processed"] == 1
    assert 0 < metrics["delivery_cpu_ns"] < metrics["delivery_wall_ns"]
    assert metrics["replay_scan_cpu_ns"] == 0


def test_observation_venue_filter_does_not_block_feed_writer():
    state = SharedIndexMarketDataState()
    entered, release, written = Event(), Event(), Event()
    armed = Event()
    class SlowVenue(str):
        def strip(self, *args):
            if armed.is_set():
                entered.set()
                assert release.wait(3)
            return super().strip(*args)

    stamp = time_ns()
    old = replace(_record(stamp, ltp=1.0),
                  instrument=InstrumentKey(SlowVenue("NFO"), "NFO", "same-token"))
    assert state.on_record(old)
    armed.set()
    observed = []
    reader = Thread(target=lambda: observed.extend(
        state.observation_history_for_tokens(("same-token",), exchange="NFO", segment="NFO")))
    new = replace(_record(stamp + 1, ltp=2.0),
                  instrument=InstrumentKey("NFO", "NFO", "same-token"))
    writer = Thread(target=lambda: (state.on_record(new), written.set()))
    reader.start()
    try:
        assert entered.wait(1)
        writer.start()
        assert written.wait(1), "venue filtering held the feed writer lock"
    finally:
        release.set()
        reader.join(3)
        if writer.ident is not None:
            writer.join(3)
    assert [row["ltp"] for row in observed] == [1.0]
    assert state.latest(new.instrument.value) == new
