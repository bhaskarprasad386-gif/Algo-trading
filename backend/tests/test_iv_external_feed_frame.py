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


def test_shadow_attachment_fences_only_rotated_index_and_single_use(monkeypatch):
    from app.scanner.iv_skew_flip.external_attachment import ExternalIVAttachmentFence
    first = frame()
    current = SimpleNamespace(value=first)
    monkeypatch.setattr(module, "read_feed_process_snapshot", lambda _: current.value)
    guard = ExternalIVAttachmentFence(module.ExternalIVFrameReader("/unused"))
    nifty = guard.begin("NIFTY")
    bank = guard.begin("BANKNIFTY")
    # Change NIFTY metadata without changing tokens or the BANKNIFTY roster.
    updated = tuple(replace(d, lot_size=50) if d.underlying == "NIFTY"
                    and d.instrument_type == "option" else d for d in first.descriptors)
    current.value = replace(first, sequence=11, capture_monotonic_ns=1100, descriptors=updated)
    assert not guard.complete(nifty)
    assert guard.complete(bank)
    assert not guard.complete(bank)
    newer = guard.begin("NIFTY")
    assert newer.generation > nifty.generation
    assert newer.chain.universe.contracts[0].lot_size == 50
    latest = guard.begin("NIFTY")
    assert not guard.complete(newer)
    assert guard.complete(latest)


def test_shadow_attachment_revokes_on_owner_lane_loss_or_unready(monkeypatch):
    from app.scanner.iv_skew_flip.external_attachment import ExternalIVAttachmentFence
    first = frame()
    current = SimpleNamespace(value=first)
    def read(_):
        if current.value is None:
            raise FeedSnapshotUnavailable("owner missing")
        return current.value
    monkeypatch.setattr(module, "read_feed_process_snapshot", read)
    guard = ExternalIVAttachmentFence(module.ExternalIVFrameReader("/unused"))
    a, b = guard.begin("NIFTY"), guard.begin("BANKNIFTY")
    lanes = {name: dict(lane) for name, lane in first.lanes.items()}
    lanes["options"]["local_loss_events"] = 1
    current.value = replace(first, sequence=11, capture_monotonic_ns=1100, lanes=lanes)
    assert not guard.complete(a) and not guard.complete(b)
    a = guard.begin("NIFTY")
    current.value = replace(current.value, owner_instance="b"*32, owner_pid=101,
                            sequence=1, capture_monotonic_ns=1200, run_generation=1)
    assert not guard.complete(a)
    a = guard.begin("NIFTY")
    current.value = None
    assert not guard.complete(a)
    with pytest.raises(FeedSnapshotUnavailable):
        guard.begin("BANKNIFTY")
    current.value = replace(first, owner_instance="b"*32, owner_pid=101,
                            sequence=2, capture_monotonic_ns=1300, run_generation=1)
    # The same owner cannot reset cumulative loss counters on recovery.
    with pytest.raises(FeedSnapshotUnavailable, match="watermark regression"):
        guard.begin("BANKNIFTY")
    current.value = replace(current.value, sequence=3, capture_monotonic_ns=1400, lanes=lanes)
    b = guard.begin("BANKNIFTY")
    guard.detach("BANKNIFTY")
    assert not guard.complete(b)


def test_durable_shadow_transitions_are_once_per_generation_and_restart_safe(tmp_path, monkeypatch):
    from app.scanner.iv_skew_flip.external_attachment import ExternalIVAttachmentFence
    from app.scanner.iv_skew_flip.external_attachment_timeline import ShadowAttachmentTimeline
    first = replace(frame(), replay_manifest={"stream_id": "a"*32, "committed_sequence": 7})
    current = SimpleNamespace(value=first)
    monkeypatch.setattr(module,"read_feed_process_snapshot",lambda _: current.value)
    with ShadowAttachmentTimeline(tmp_path) as ledger:
        guard = ExternalIVAttachmentFence(module.ExternalIVFrameReader("/unused"),timeline=ledger)
        old = guard.begin("NIFTY")
        latest = guard.begin("NIFTY")
        assert not guard.complete(old) and guard.complete(latest)
        rows = ledger.recent()
        assert len(rows) == 1 and rows[0]["kind"] == "ATTACH_OBSERVED"
        assert rows[0]["evidence"]["observed_committed_sequence"] == 7
        assert len(rows[0]["evidence"]["descriptors"]) == 28
        guard.detach("NIFTY")
        assert [r["kind"] for r in ledger.recent()] == ["REVOKED","ATTACH_OBSERVED"]
        old_session = ledger.session
    with ShadowAttachmentTimeline(tmp_path) as ledger:
        guard = ExternalIVAttachmentFence(module.ExternalIVFrameReader("/unused"),timeline=ledger)
        assert not guard.complete(latest)
        guard.begin("NIFTY")
        assert ledger.session != old_session
        assert len(ledger.recent()) == 3


def test_shadow_timeline_write_failure_fences_both_attachments(tmp_path, monkeypatch):
    from app.scanner.iv_skew_flip.external_attachment import ExternalIVAttachmentFence
    from app.scanner.iv_skew_flip.external_attachment_timeline import ShadowAttachmentTimeline
    monkeypatch.setattr(module,"read_feed_process_snapshot",lambda _: frame())
    with ShadowAttachmentTimeline(tmp_path) as ledger:
        guard = ExternalIVAttachmentFence(module.ExternalIVFrameReader("/unused"),timeline=ledger)
        a = guard.begin("NIFTY")
        def fail(*args):
            raise OSError("injected disk failure")
        monkeypatch.setattr(ledger,"attach",fail)
        with pytest.raises(FeedSnapshotUnavailable,match="timeline"):
            guard.begin("BANKNIFTY")
        assert not guard.complete(a)
        with pytest.raises(FeedSnapshotUnavailable,match="timeline"):
            guard.begin("NIFTY")
        assert len(ledger.recent()) == 1
