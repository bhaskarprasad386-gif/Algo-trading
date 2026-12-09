"""Synthetic external IV frame projection, not production cutover proof."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_process_snapshot import FeedProcessFrame, FeedSnapshotUnavailable
from app.scanner.iv_skew_flip import external_feed_frame as module


def frame():
    descriptors, records = [], []
    def add(symbol, kind, token, expiry=None, strike=None, side=None, expiry_type=None):
        exchange = "NSE" if kind == "index" else "NFO"
        key = InstrumentKey(exchange, exchange, token)
        d = InstrumentDescriptor(key, token, kind, exchange, exchange,
            expiry=expiry, strike=strike, option_type=side, lot_size=25,
            underlying=symbol, expiry_type=expiry_type)
        descriptors.append(d)
        records.append(MarketDataRecord(key, token, InstrumentType(kind), 1,
            exchange_timestamp_ns=1, ltp=100., bid=99., ask=101., oi=1000,
            expiry=expiry, strike=strike, option_type=OptionType(side) if side else None,
            underlying=symbol, lot_size=25, payload={"not_exported": True}))
    for symbol, kind, radius, atm, step, expiry in (
        ("NIFTY", "WEEKLY", 6, 25000, 50, "2026-12-15"),
        ("BANKNIFTY", "MONTHLY", 5, 58000, 100, "2026-12-29"),
    ):
        add(symbol, "index", symbol)
        add(symbol, "future", symbol+"-F", "2026-12-29")
        for i in range(-radius, radius+1):
            for side in ("CE", "PE"):
                add(symbol, "option", f"{symbol}-{i}-{side}", expiry, atm+i*step, side, kind)
    return FeedProcessFrame("a"*32, 100, 10, 1000, 5, True, True, False,
        tuple(descriptors), tuple(records),
        {name: {"status": "RUNNING", "generation": 1, "local_loss_events": 0}
         for name in ("spot", "options", "futures")}, None)


def test_coherent_rosters_and_delayed_quotes():
    result = module.project_iv_frame(frame())
    assert result.mode == "SHADOW_LATEST_STATE_ONLY"
    assert result.authorizes_signals is result.orders_enabled is result.durable_replay_ready is False
    assert [len(c.universe.contracts) for c in result.chains] == [26, 22]
    for chain in result.chains:
        assert chain.spot.timestamp_ns == chain.future.exchange_timestamp_ns == 1
        assert not chain.missing_keys
        assert all(r.oi == 1000 and not r.payload for r in chain.options)
        with pytest.raises(TypeError):
            chain.options[0].payload["x"] = 1


def test_missing_quote_not_fabricated_and_invalid_roster_rejected():
    f = frame()
    result = module.project_iv_frame(replace(f, records=f.records[:-1]))
    assert len(result.chains[1].options) == 21
    assert result.chains[1].missing_keys == (f.descriptors[-1].key,)
    with pytest.raises(FeedSnapshotUnavailable, match="roster"):
        module.project_iv_frame(replace(f, descriptors=f.descriptors[:-1], records=f.records[:-1]))
    with pytest.raises(FeedSnapshotUnavailable, match="processing"):
        module.project_iv_frame(replace(f, durable_admission_failed=True))


def test_reader_fences_unready_generation_and_owner_handover(monkeypatch):
    first = frame()
    current = SimpleNamespace(value=first)
    def read(path):
        if current.value is None:
            raise FeedSnapshotUnavailable("owner dead")
        return current.value
    monkeypatch.setattr(module, "read_feed_process_snapshot", read)
    reader = module.ExternalIVFrameReader("/unused")
    assert reader.read() == reader.read()
    current.value = replace(first, sequence=11, capture_monotonic_ns=1100,
                            run_generation=6, enabled=False)
    with pytest.raises(FeedSnapshotUnavailable, match="processing"):
        reader.read()
    current.value = first
    with pytest.raises(FeedSnapshotUnavailable, match="regression"):
        reader.read()
    current.value = replace(first, owner_instance="b"*32, owner_pid=101,
                            sequence=1, capture_monotonic_ns=1200, run_generation=1)
    assert reader.read().owner_pid == 101
    current.value = first
    with pytest.raises(FeedSnapshotUnavailable, match="regression"):
        reader.read()
    current.value = None
    with pytest.raises(FeedSnapshotUnavailable, match="owner dead"):
        reader.read()
