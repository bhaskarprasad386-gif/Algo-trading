from dataclasses import replace

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_external_replay import (
    ExternalObservation, ExternalReplayPage, ExternalReplayUnavailable,
)
from app.scanner.iv_skew_flip.external_replay_audit import reduce_iv_replay, open_iv_replay_audit


def option(symbol="NIFTY", ltp=100.):
    return MarketDataRecord(InstrumentKey("NFO", "NFO", symbol+"-CE"), symbol,
        InstrumentType.OPTION, 1, exchange_timestamp_ns=1, ltp=ltp,
        underlying=symbol, expiry="2026-12-29", strike=25000.,
        option_type=OptionType.CALL, oi=100, volume=200)


def page(after, *items):
    return ExternalReplayPage("a"*32, 9, after,
        tuple(ExternalObservation(seq, record) for seq, record in items),
        (("journal_2026_12_09.sqlite3", 9, 1, 2, 0),))


def test_page_boundary_independent_digest_and_same_timestamp_changes():
    a, b, c = option(), option(ltp=101.), option("BANKNIFTY")
    spot = MarketDataRecord(InstrumentKey("NSE", "NSE", "spot"), "NIFTY",
                            InstrumentType.INDEX, 1, underlying="NIFTY", ltp=25000.)
    whole = reduce_iv_replay(page(0, (1,a),(3,b),(7,c),(9,spot)), {})
    first = reduce_iv_replay(page(0,(1,a),(3,b)), {})
    resumed = reduce_iv_replay(page(3,(7,c),(9,spot)), first)
    assert whole == resumed
    assert whole["chains"]["NIFTY"]["count"] == 2
    assert whole["chains"]["BANKNIFTY"]["count"] == 1
    assert whole["other"] == 1 and whole["cursor"] == 9
    assert first["cursor"] == 3 and first["total"] == 2
    changed = reduce_iv_replay(page(0,(1,a),(3,a),(7,c),(9,spot)), {})
    assert changed["chains"]["NIFTY"]["digest"] != whole["chains"]["NIFTY"]["digest"]


def test_bad_sequence_and_identity_do_not_mutate_prior():
    a = option()
    prior = reduce_iv_replay(page(0,(1,a)), {})
    for bad in (page(1,(1,a)), page(1,(3,replace(a,expiry="bad"))),
                page(1,(10,a)), page(0,(3,a))):
        with pytest.raises(ExternalReplayUnavailable):
            reduce_iv_replay(bad, prior)
    assert prior == reduce_iv_replay(page(0,(1,a)), {})


def test_atomic_checkpoint_retry_and_restart(tmp_path):
    source, private = tmp_path/"source", tmp_path/"private"
    source.mkdir()
    private.mkdir()
    class Reader:
        base = source/"journal.sqlite3"
        def page(self, *, after_sequence, **kwargs):
            return page(after_sequence, *((seq, record) for seq, record in
                ((1,option()),(3,option(ltp=101.)),(7,option("BANKNIFTY")))
                if seq > after_sequence) if after_sequence == 0 else page(after_sequence)
    reader = Reader()
    consumer, cp = open_iv_replay_audit(reader, private)
    try:
        def fail(page, prior):
            reduce_iv_replay(page, prior)
            raise RuntimeError("simulated failure before atomic commit")
        with pytest.raises(RuntimeError):
            consumer.consume_once(fail)
        assert cp.load_projection()[1] == 0
        assert consumer.consume_once(reduce_iv_replay) == 3
        committed = cp.load_projection()
        assert committed[1] == 7 and committed[3]["total"] == 3
    finally:
        cp.close()
    consumer, cp = open_iv_replay_audit(reader, private)
    try:
        assert consumer.consume_once(reduce_iv_replay) == 0
        assert cp.load_projection() == committed
    finally:
        cp.close()
