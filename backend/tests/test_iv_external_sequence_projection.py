"""Versioned shadow projection: no broker, live sampler or live database."""
from dataclasses import replace

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_external_replay import (
    ExternalObservation, ExternalReplayPage, ExternalReplayUnavailable,
)
from app.scanner.iv_skew_flip.external_sequence_projection import (
    WINDOW_PER_INDEX, open_iv_sequence_projection, reduce_sequence_projection,
)


def option(symbol="NIFTY", *, stamp=100, price=10., oi=1):
    return MarketDataRecord(
        InstrumentKey("NFO", "NFO", symbol+"-CE"), symbol, InstrumentType.OPTION,
        stamp, exchange_timestamp_ns=stamp, ltp=price, oi=oi, volume=100,
        underlying=symbol, expiry="2026-12-29", strike=25000., option_type=OptionType.CALL,
    )


def page(after, items, maximum=200):
    return ExternalReplayPage("a"*32, maximum, after,
        tuple(ExternalObservation(seq, row) for seq, row in items),
        (("journal_2026_12_09.sqlite3", maximum, 1, 2, 0),))


def test_equal_and_delayed_source_time_preserve_arrival_identity():
    items = [(1, option()), (3, option(price=11., oi=2)),
             (5, option(stamp=90, price=12.)), (7, option("BANKNIFTY"))]
    whole = reduce_sequence_projection(page(0, items), {})
    first = reduce_sequence_projection(page(0, items[:2]), {})
    assert reduce_sequence_projection(page(3, items[2:]), first) == whole
    rows = whole["recent"]["NIFTY"]
    assert [(r["sequence"], r["timestamp_ns"], r["ltp"]) for r in rows] == [
        (1, 100, 10.), (3, 100, 11.), (5, 90, 12.)]
    assert rows[1]["oi"] == 2
    assert "iv" not in rows[0] and "payload" not in rows[0]
    assert len(first["recent"]["NIFTY"]) == 2


def test_window_bounded_but_full_prefix_evidence_remains():
    items = [(i, option(price=float(i))) for i in range(1, 101)]
    state = reduce_sequence_projection(page(0, items), {})
    assert len(state["recent"]["NIFTY"]) == WINDOW_PER_INDEX
    assert state["recent"]["NIFTY"][0]["sequence"] == 101-WINDOW_PER_INDEX
    assert state["audit"]["chains"]["NIFTY"]["count"] == 100
    assert reduce_sequence_projection(page(100, [(101, option("BANKNIFTY"))]), state)["audit"]["total"] == 101


def test_wrong_stream_and_predecessor_fail_closed():
    prior = reduce_sequence_projection(page(0, [(1, option())]), {})
    next_page = page(1, [(2, option())])
    with pytest.raises(ExternalReplayUnavailable, match="predecessor"):
        reduce_sequence_projection(replace(next_page, stream_id="b"*32), prior)
    bad = {**prior, "recent": {"NIFTY": [], "BANKNIFTY": []}}
    with pytest.raises(ExternalReplayUnavailable, match="cardinality"):
        reduce_sequence_projection(next_page, bad)
    assert prior["recent"]["NIFTY"][0]["sequence"] == 1


def test_private_checkpoint_restores_same_timestamp_rows(tmp_path):
    source, private = tmp_path/"source", tmp_path/"private"
    source.mkdir()
    private.mkdir()
    items = [(1, option()), (2, option(price=11.))]
    class Reader:
        base = source/"journal.sqlite3"
        def page(self, *, after_sequence, **kwargs):
            return page(after_sequence, [(seq, row) for seq, row in items if seq > after_sequence], 2)
    reader = Reader()
    consumer, checkpoint = open_iv_sequence_projection(reader, private)
    try:
        assert consumer.consume_once(reduce_sequence_projection) == 2
        before = checkpoint.load_projection()
    finally:
        checkpoint.close()
    consumer, checkpoint = open_iv_sequence_projection(reader, private)
    try:
        assert consumer.consume_once(reduce_sequence_projection) == 0
        assert checkpoint.load_projection() == before
        assert [row["ltp"] for row in before[3]["recent"]["NIFTY"]] == [10., 11.]
    finally:
        checkpoint.close()
