from time import time_ns
import pytest

from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType



def _record(token, ts=None):
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", token), symbol=token,
        instrument_type=InstrumentType.INDEX, timestamp_ns=ts or time_ns(),
        ltp=25000.0,
    )


def test_state_accepts_fresh_ticks_and_reports_freshness():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    assert state.on_record(_record("spot1"))
    snap = state.snapshot()
    assert snap["instrument_count"] == 1
    assert snap["fresh_count"] == 1
    assert snap["feed_fresh"] is True


def test_indexed_raw_accessors_return_only_requested_latest_records():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    nifty = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "spot-nifty"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now,
        ltp=25000.0, underlying="NIFTY",
    )
    bank = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "spot-bank"), symbol="BANKNIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now,
        ltp=58000.0, underlying="BANKNIFTY",
    )
    assert state.on_record(nifty) and state.on_record(bank)
    assert [row["token"] for row in state.latest_records_for_tokens(("spot-bank",))] == ["spot-bank"]
    assert [row["underlying"] for row in state.latest_records_for_instruments("index", ("NIFTY",))] == ["NIFTY"]
    assert state.retain_instruments((nifty.instrument,)) == 1
    assert state.latest_records_for_tokens(("spot-bank",)) == ()
    assert state.latest_records_for_instruments("index", ("BANKNIFTY",)) == ()




def test_delayed_ticks_are_inserted_in_timestamp_order_without_regressing_latest():
    published = []
    state = SharedIndexMarketDataState(publish=published.append)
    now = time_ns()
    newest = _record("spot2", now)
    delayed = _record("spot2", now - 100)
    assert state.on_record(newest)
    assert state.on_record(delayed)

    assert state.latest("NSE:NSE:spot2") is newest
    assert [item[0] for item in state._tick_history["NSE:NSE:spot2"]] == [now - 100, now]
    assert published == [newest]  # historical frames never regress live consumers
    snapshot = state.snapshot()
    assert snapshot["accepted_ticks"] == 2
    assert snapshot["delayed_ticks_processed"] == 1
    assert snapshot["out_of_order_ticks_dropped"] == 0



def test_state_accepts_delayed_tick_and_keeps_it_as_latest_known_data():
    state = SharedIndexMarketDataState(max_age_seconds=1)
    delayed = _record("spot3", time_ns() - 30_000_000_000)
    assert state.on_record(delayed)
    assert state.latest("NSE:NSE:spot3") is delayed
    snapshot = state.records_snapshot()
    assert len(snapshot) == 1
    assert snapshot[0]["ltp"] == delayed.ltp
    assert snapshot[0]["fresh"] is False
    assert state.snapshot()["accepted_ticks"] == 1
    assert state.snapshot()["stale_ticks_dropped"] == 0

def test_records_snapshot_exposes_quote_fields_and_one_second_oi_delta():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    option = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "opt1"), symbol="NIFTYCE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=now - 1_300_000_000,
        ltp=125.5, bid=124.9, ask=126.1, bid_qty=20, ask_qty=30,
        volume=800, oi=1000, underlying="NIFTY", expiry="2026-11-26",
        strike=25000, option_type=__import__("app.market_data.contracts", fromlist=["OptionType"]).OptionType.CALL,
        lot_size=25,
    )
    later = MarketDataRecord(
        instrument=option.instrument, symbol=option.symbol,
        instrument_type=option.instrument_type, timestamp_ns=time_ns() - 100_000_000,
        ltp=126.0, bid=125.5, ask=126.5, bid_qty=25, ask_qty=40,
        volume=820, oi=1060, underlying="NIFTY", expiry="2026-11-26",
        strike=25000, option_type=option.option_type, lot_size=25,
    )
    # Broker delivers newest first, then an older frame. History must be
    # timestamp-ordered so the calculated OI/volume change is still correct.
    assert state.on_record(later)
    assert state.on_record(option)
    rows = state.records_snapshot()
    assert len(rows) == 1
    row = rows[0]
    assert row["ltp"] == 126.0 and row["bid"] == 125.5 and row["ask"] == 126.5
    assert row["bid_qty"] == 25 and row["ask_qty"] == 40
    assert row["volume"] == 820 and row["oi"] == 1060
    assert row["oi_delta_1s"] == 60
    assert row["volume_delta_1s"] == 20
    assert row["fresh"] is True


def test_oi_delta_is_not_reported_for_subsecond_sample_window():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    option = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "opt-short"), symbol="NIFTYCE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=now - 300_000_000,
        ltp=125.5, oi=1000, volume=1200, underlying="NIFTY", expiry="2026-11-26",
        strike=25000, option_type=__import__("app.market_data.contracts", fromlist=["OptionType"]).OptionType.CALL,
        lot_size=25,
    )
    assert state.on_record(option)
    later = MarketDataRecord(
        instrument=option.instrument, symbol=option.symbol,
        instrument_type=option.instrument_type, timestamp_ns=time_ns() - 100_000_000,
        ltp=126.0, oi=1060, volume=1220, underlying="NIFTY", expiry=option.expiry,
        strike=option.strike, option_type=option.option_type, lot_size=25,
    )
    assert state.on_record(later)
    row = state.records_snapshot()[0]
    assert row["oi_delta_1s"] is None
    assert row["volume_delta_1s"] is None



def test_stale_record_does_not_expose_oi_or_volume_delta():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    option = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "opt-stale"), symbol="NIFTYCE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=now - 1_500_000_000,
        ltp=125.5, oi=1000, volume=1200, underlying="NIFTY", expiry="2026-11-26",
        strike=25000, option_type=__import__("app.market_data.contracts", fromlist=["OptionType"]).OptionType.CALL,
        lot_size=25,
    )
    assert state.on_record(option)
    state.max_age_ns = 1_000_000_000  # tighter threshold after acceptance
    row = state.records_snapshot()[0]
    assert row["fresh"] is False
    assert row["oi_delta_1s"] is None
    assert row["volume_delta_1s"] is None



def test_volume_reset_clears_old_session_baseline():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    inst = InstrumentKey("NFO", "NFO", "opt-reset")
    def tick(ts, volume, oi):
        return MarketDataRecord(
            instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=125.5, volume=volume, oi=oi, underlying="NIFTY",
            expiry="2026-11-26", strike=25000,
            option_type=__import__("app.market_data.contracts", fromlist=["OptionType"]).OptionType.CALL,
            lot_size=25,
        )
    assert state.on_record(tick(now - 1_300_000_000, 5000, 1000))
    assert state.on_record(tick(time_ns() - 100_000_000, 20, 1010))
    row = state.records_snapshot()[0]
    assert row["volume_delta_1s"] is None
    assert row["oi_delta_1s"] == 10



def test_state_cache_capacity_is_bounded_and_reports_dropped_ticks():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    for i in range(state.MAX_INSTRUMENTS):
        assert state.on_record(_record(f"cap-{i}", now + i))
    assert not state.on_record(_record("cap-overflow", now + state.MAX_INSTRUMENTS + 1000))
    snap = state.snapshot()
    assert snap["instrument_count"] == state.MAX_INSTRUMENTS
    assert snap["capacity_ticks_dropped"] == 1
    assert len(state.records_snapshot()) == state.MAX_INSTRUMENTS


def test_snapshot_exposes_microstructure_and_multi_window_momentum_metrics():
    state = SharedIndexMarketDataState(max_age_seconds=6)
    now = time_ns()
    inst = InstrumentKey("NFO", "NFO", "opt-micro")
    from app.market_data.contracts import OptionType
    def tick(ts, price, bid, ask, bq, aq, volume, oi):
        return MarketDataRecord(
            instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=price, bid=bid, ask=ask, bid_qty=bq, ask_qty=aq,
            volume=volume, oi=oi, underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
        )
    assert state.on_record(tick(now-4_200_000_000, 100, 99, 101, 10, 20, 1000, 2000))
    assert state.on_record(tick(now-2_200_000_000, 102, 101, 103, 20, 10, 1050, 2030))
    assert state.on_record(tick(now-200_000_000, 104, 103, 105, 30, 10, 1100, 2060))
    row = state.records_snapshot()[0]
    assert row["ltp_delta_3s"] == 4
    assert row["ltp_change_pct_3s"] == 4
    assert row["mid_price"] == 104
    assert row["spread"] == 2
    assert row["spread_pct"] == pytest.approx(2/104*100)
    assert row["quote_imbalance"] == pytest.approx(20/40)
    assert row["microprice"] == pytest.approx((105*30 + 103*10)/40)
    assert row["tick_rate_1s"] == 1
    assert row["oi_delta_3s"] == 60
    assert row["volume_delta_3s"] == 100
    assert row["oi_delta_5s"] is None  # no observation spans the full 5-second window
    assert row["volume_delta_5s"] is None  # no observation spans the full 5-second window


def test_quote_depth_and_spread_change_windows():
    state = SharedIndexMarketDataState(max_age_seconds=6)
    now = time_ns()
    from app.market_data.contracts import OptionType
    inst = InstrumentKey("NFO", "NFO", "opt-depth")
    def tick(ts, bid, ask, bid_qty, ask_qty):
        return MarketDataRecord(
            instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=(bid+ask)/2, bid=bid, ask=ask,
            bid_qty=bid_qty, ask_qty=ask_qty, underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
        )
    assert state.on_record(tick(now-5_200_000_000, 99, 101, 10, 20))
    assert state.on_record(tick(now-2_200_000_000, 101, 103, 15, 25))
    assert state.on_record(tick(now-200_000_000, 103, 106, 30, 10))
    row=state.records_snapshot()[0]
    assert row["bid_qty_delta_3s"] == 20
    assert row["ask_qty_delta_3s"] == -10
    assert row["spread_delta_3s"] == 1
    assert row["bid_qty_delta_5s"] == 20
    assert row["ask_qty_delta_5s"] == -10



def test_tick_rate_reports_one_three_and_five_second_windows():
    state = SharedIndexMarketDataState(max_age_seconds=6)
    now = time_ns()
    inst = InstrumentKey("NFO", "NFO", "tick-rate")
    def tick(ts):
        return MarketDataRecord(instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION, timestamp_ns=ts, ltp=100, bid=99, ask=101, underlying="NIFTY", expiry="2026-11-26", strike=25000, option_type=OptionType.CALL, lot_size=25)
    assert state.on_record(tick(now-4_200_000_000))
    assert state.on_record(tick(now-2_200_000_000))
    assert state.on_record(tick(now-200_000_000))
    row=state.records_snapshot()[0]
    assert row["tick_rate_1s"] == 1
    assert row["tick_rate_3s"] == 2
    assert row["tick_rate_5s"] == 3


def test_retaining_active_keys_invalidates_retired_cache_and_baselines():
    from app.market_data.shared_cache import get_shared_market_data_cache
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    old_key = InstrumentKey("NFO", "NFO", "retired-option")
    new_key = InstrumentKey("NFO", "NFO", "replacement-option")
    def tick(key, ts, volume, oi):
        return MarketDataRecord(instrument=key, symbol="OPT", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=125, volume=volume, oi=oi, underlying="NIFTY",
            expiry="2026-11-26", strike=25000, option_type=OptionType.CALL, lot_size=25)
    assert state.on_record(tick(old_key, now-1_300_000_000, 900, 1000))
    assert state.on_record(tick(old_key, time_ns()-100_000_000, 950, 1010))
    assert get_shared_market_data_cache().get(old_key.value) is not None
    assert state.retain_instruments([new_key]) == 1
    assert state.latest(old_key.value) is None
    assert get_shared_market_data_cache().get(old_key.value) is None
    # Late frames from an old subscription cannot restore retired quote state.
    assert not state.on_record(tick(old_key, time_ns(), 999, 999))
    assert state.snapshot()["retired_contract_ticks_dropped"] == 1
    assert old_key.value not in state._oi_history
    assert old_key.value not in state._volume_history
    assert old_key.value not in state._tick_history
    assert state.on_record(tick(new_key, time_ns(), 10, 5))
    new_rows = state.records_snapshot()
    assert len(new_rows) == 1 and new_rows[0]["volume_delta_1s"] is None
    assert new_rows[0]["oi_delta_1s"] is None


def test_cache_publication_is_serialized_with_retiring_instrument(monkeypatch):
    from threading import Event, Thread
    from app.market_data import shared_index_market_data_state as state_module
    from app.market_data.shared_cache import get_shared_market_data_cache

    state = SharedIndexMarketDataState(max_age_seconds=5)
    key = InstrumentKey("NFO", "NFO", "race-retired-cache")
    record = MarketDataRecord(instrument=key, symbol=key.token,
        instrument_type=InstrumentType.OPTION, timestamp_ns=time_ns(),
        ltp=25000.0, underlying="NIFTY", expiry="2026-11-26",
        strike=25000, option_type=OptionType.CALL, lot_size=25)
    publication_started, release_publication, retirement_done = Event(), Event(), Event()
    original_put = state_module.put_market_data_record

    def blocked_put(item):
        publication_started.set()
        assert release_publication.wait(timeout=3)
        return original_put(item)


    monkeypatch.setattr(state_module, "put_market_data_record", blocked_put)
    accepted = []
    tick_thread = Thread(target=lambda: accepted.append(state.on_record(record)), daemon=True)
    tick_thread.start()
    assert publication_started.wait(timeout=2)

    retire_thread = Thread(target=lambda: (state.retain_instruments([]), retirement_done.set()), daemon=True)
    retire_thread.start()
    # Retirement cannot delete the cache and then be overtaken by a late write.
    assert not retirement_done.wait(timeout=0.05)
    release_publication.set()
    tick_thread.join(timeout=3)
    retire_thread.join(timeout=3)

    assert not tick_thread.is_alive() and not retire_thread.is_alive()
    assert accepted == [True]
    assert retirement_done.is_set()
    assert state.latest(key.value) is None
    assert get_shared_market_data_cache().get(key.value) is None



def test_tick_histories_have_hard_caps_even_for_repeated_timestamps():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    from app.market_data.contracts import OptionType
    inst = InstrumentKey("NFO", "NFO", "opt-history-cap")
    timestamp = time_ns() - 10_000_000
    record = MarketDataRecord(
        instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
        timestamp_ns=timestamp, ltp=125.5, bid=125.0, ask=126.0,
        bid_qty=5, ask_qty=8, volume=100, oi=200, underlying="NIFTY",
        expiry="2026-11-26", strike=25000, option_type=OptionType.CALL, lot_size=25,
    )
    for i in range(1000):
        # Unique, increasing timestamps exercise history bounds without violating
        # the state's duplicate/out-of-order tick rejection contract.
        tick = MarketDataRecord(
            instrument=record.instrument, symbol=record.symbol,
            instrument_type=record.instrument_type, timestamp_ns=timestamp + i * 1_000_000,
            ltp=record.ltp, bid=record.bid, ask=record.ask, bid_qty=record.bid_qty,
            ask_qty=record.ask_qty, volume=record.volume + i, oi=record.oi + i,
            underlying=record.underlying, expiry=record.expiry, strike=record.strike,
            option_type=record.option_type, lot_size=record.lot_size,
        )
        assert state.on_record(tick)
    assert len(state._tick_history[inst.value]) <= state.MAX_TICK_HISTORY
    assert len(state._oi_history[inst.value]) <= state.MAX_OI_HISTORY
    assert len(state._volume_history[inst.value]) <= state.MAX_VOLUME_HISTORY


def test_state_rejects_duplicate_timestamp_frames():
    state = SharedIndexMarketDataState()
    stamp = time_ns()
    first = _record("duplicate-ts", stamp)
    second = _record("duplicate-ts", stamp)
    assert state.on_record(first)
    assert not state.on_record(second)
    snapshot = state.snapshot()
    assert snapshot["accepted_ticks"] == 1
    assert snapshot["out_of_order_ticks_dropped"] == 1


def test_publish_callback_error_does_not_drop_tick_or_break_state():
    def broken_publish(_record):
        raise RuntimeError("publish unavailable")

    state = SharedIndexMarketDataState(publish=broken_publish)
    assert state.on_record(_record("publish-error"))
    snap = state.snapshot()
    assert snap["accepted_ticks"] == 1
    assert snap["instrument_count"] == 1
    assert snap["publish_callback_errors"] == 1
    assert state.latest("NSE:NSE:publish-error") is not None


def test_token_index_is_scoped_to_exchange_and_segment_and_retires_independently():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    cash = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "shared-token"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now,
        ltp=25000.0, underlying="NIFTY",
    )
    derivative = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "shared-token"), symbol="NIFTY-FUT",
        instrument_type=InstrumentType.FUTURE, timestamp_ns=now + 1,
        ltp=25010.0, underlying="NIFTY", expiry="2026-12-31",
    )
    assert state.on_record(cash) and state.on_record(derivative)
    assert len(state.latest_records_for_tokens(("shared-token",))) == 2
    nfo = state.latest_records_for_tokens(("shared-token",), exchange="NFO", segment="NFO")
    assert len(nfo) == 1 and nfo[0]["symbol"] == "NIFTY-FUT"
    assert state.retain_instruments((cash.instrument,)) == 1
    assert state.latest_records_for_tokens(("shared-token",), exchange="NFO", segment="NFO") == ()
    nse = state.latest_records_for_tokens(("shared-token",), exchange="NSE", segment="NSE")
    assert len(nse) == 1 and nse[0]["symbol"] == "NIFTY"



def test_underlying_index_keeps_newest_active_spot_when_one_identity_retires():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    older = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "nifty-spot-old"), symbol="NIFTY-OLD",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now,
        ltp=25000.0, underlying="NIFTY",
    )
    newer = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "nifty-spot-new"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now + 1,
        ltp=25001.0, underlying="NIFTY",
    )
    assert state.on_record(older) and state.on_record(newer)
    rows = state.latest_records_for_instruments("index", ("NIFTY",))
    assert len(rows) == 1 and rows[0]["token"] == "nifty-spot-new"

    assert state.retain_instruments((older.instrument,)) == 1
    rows = state.latest_records_for_instruments("index", ("NIFTY",))
    assert len(rows) == 1 and rows[0]["token"] == "nifty-spot-old"


def test_state_reports_cache_and_consumer_publish_stage_timings(monkeypatch):
    import app.market_data.shared_index_market_data_state as state_module

    published = []
    state = SharedIndexMarketDataState(publish=lambda record: published.append(record))
    monkeypatch.setattr(state_module, "put_market_data_record", lambda record: None)

    assert state.on_record(_record("timed-spot"))
    timing = state.snapshot()["callback_stage_timing"]

    assert timing["cache_publish_count"] == 1
    assert timing["consumer_publish_count"] == 1
    assert timing["cache_publish_total_ns"] >= 0
    assert timing["consumer_publish_total_ns"] >= 0
    assert timing["cache_publish_max_ns"] <= timing["cache_publish_total_ns"]
    assert timing["consumer_publish_max_ns"] <= timing["consumer_publish_total_ns"]
    assert len(published) == 1

def test_delayed_stale_history_still_calculates_event_time_changes():
    state = SharedIndexMarketDataState(max_age_seconds=0.5)
    now = time_ns()
    inst = InstrumentKey("NFO", "NFO", "opt-delayed-history")

    def tick(ts, price, bid, ask, bid_qty, ask_qty, volume, oi):
        return MarketDataRecord(
            instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=price, bid=bid, ask=ask,
            bid_qty=bid_qty, ask_qty=ask_qty, volume=volume, oi=oi,
            underlying="NIFTY", expiry="2026-11-26", strike=25000,
            option_type=OptionType.CALL, lot_size=25,
        )

    # All three observations are historical at evaluation time. Their event
    # timestamps still span the requested one- and three-second windows.
    assert state.on_record(tick(now - 4_500_000_000, 100, 99, 101, 10, 20, 1000, 2000))
    assert state.on_record(tick(now - 2_500_000_000, 102, 100, 103, 15, 25, 1030, 2030))
    assert state.on_record(tick(now - 1_200_000_000, 104, 102, 105, 30, 10, 1050, 2060))

    row = state.records_snapshot()[0]
    assert row["fresh"] is False
    assert row["oi_delta_1s"] == 30
    assert row["oi_delta_3s"] == 60
    assert row["volume_delta_1s"] == 20
    assert row["volume_delta_3s"] == 50
    assert row["bid_qty_delta_3s"] == 20
    assert row["ask_qty_delta_3s"] == -10
    assert row["spread_delta_3s"] == 1

def test_volume_reset_uses_post_reset_baseline_when_delayed_frames_arrive_out_of_order():
    state = SharedIndexMarketDataState(max_age_seconds=0.5)
    now = time_ns()
    inst = InstrumentKey("NFO", "NFO", "opt-reset-delayed")

    def tick(ts, volume, oi):
        return MarketDataRecord(
            instrument=inst, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=ts, ltp=125.5, volume=volume, oi=oi,
            underlying="NIFTY", expiry="2026-11-26", strike=25000,
            option_type=OptionType.CALL, lot_size=25,
        )

    before_reset = tick(now - 3_200_000_000, 5000, 1000)
    after_reset = tick(now - 2_200_000_000, 5, 1010)
    latest = tick(now - 1_200_000_000, 15, 1020)

    # Delivery order is intentionally different from exchange event order.
    assert state.on_record(latest)
    assert state.on_record(before_reset)
    assert state.on_record(after_reset)

    row = state.records_snapshot()[0]
    assert row["fresh"] is False
    # The reset sample is the valid one-second baseline; never subtract the
    # previous session's cumulative volume from the new session's counter.
    assert row["volume_delta_1s"] == 10
    assert row["volume_delta_3s"] is None
    assert row["oi_delta_1s"] == 10


def test_duplicate_metric_history_preflight_is_atomic_for_all_indexes():
    state = SharedIndexMarketDataState(max_age_seconds=5)
    now = time_ns()
    inst = InstrumentKey("NSE", "NSE", "atomic-duplicate")

    first = MarketDataRecord(
        instrument=inst, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=now - 3_000_000_000, ltp=25000.0, underlying="NIFTY",
        volume=100, oi=200,
    )
    latest = MarketDataRecord(
        instrument=inst, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=now - 1_000_000_000, ltp=25020.0, underlying="NIFTY",
        volume=120, oi=220,
    )
    candidate_ts = now - 2_000_000_000
    candidate = MarketDataRecord(
        instrument=inst, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=candidate_ts, ltp=25010.0, underlying="NIFTY",
        volume=110, oi=210,
    )
    assert state.on_record(first)
    assert state.on_record(latest)

    key = inst.value
    # Simulate a partially inconsistent metric history: the timestamp exists
    # in volume history only. It is older than latest, so delayed-frame
    # duplicate preflight must reject before mutating any state.
    state._volume_history[key].append((candidate_ts, 999))
    before_latest = state._latest[key]
    before_token_index = dict(state._latest_by_token["atomic-duplicate"])
    before_underlying_index = dict(state._latest_by_underlying_type[("NIFTY", "index")])
    before_tick_history = tuple(state._tick_history[key])
    before_oi_history = tuple(state._oi_history[key])
    before_volume_history = tuple(state._volume_history[key])

    assert not state.on_record(candidate)
    assert state._latest[key] is before_latest
    assert state._latest_by_token["atomic-duplicate"] == before_token_index
    assert state._latest_by_underlying_type[("NIFTY", "index")] == before_underlying_index
    assert tuple(state._tick_history[key]) == before_tick_history
    assert tuple(state._oi_history[key]) == before_oi_history
    assert tuple(state._volume_history[key]) == before_volume_history
    assert state.snapshot()["accepted_ticks"] == 2
    assert state.snapshot()["out_of_order_ticks_dropped"] == 1



def test_observation_history_accessor_includes_delayed_events_in_source_order():
    state = SharedIndexMarketDataState()
    newest = _record("history-token", time_ns())
    delayed = _record("history-token", newest.timestamp_ns - 2_000_000_000)

    assert state.on_record(newest)
    assert state.on_record(delayed)

    rows = state.observation_history_for_tokens(("history-token",), exchange="NSE", segment="NSE")
    assert [row["timestamp_ns"] for row in rows] == [
        delayed.timestamp_ns, newest.timestamp_ns,
    ]
    assert state.latest(newest.instrument.value) is newest
    assert state.snapshot()["delayed_ticks_processed"] == 1



def test_state_accepts_new_oi_event_when_quote_timestamp_is_unchanged():
    state = SharedIndexMarketDataState()
    quote_ts = time_ns() - 5_000_000
    instrument = InstrumentKey("NFO", "NFO", "same-quote-oi")

    def event(oi_timestamp_ns, oi):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            ltp=100.0, bid=99.0, ask=101.0, oi=oi,
            underlying="NIFTY", expiry="2026-11-26", strike=25000,
            option_type=OptionType.CALL, lot_size=25,
            payload={"oi_timestamp_ns": oi_timestamp_ns},
        )

    first = event(quote_ts, 10000)
    second = event(quote_ts + 2_000_000, 9400)
    assert state.on_record(first)
    assert state.on_record(second)

    assert state.latest(instrument.value) is second
    history = state.observation_history_for_tokens(
        ("same-quote-oi",), exchange="NFO", segment="NFO",
    )
    assert len(history) == 2
    assert [row["oi"] for row in history] == [10000, 9400]
    assert [row["payload"]["oi_timestamp_ns"] for row in history] == [
        quote_ts, quote_ts + 2_000_000,
    ]
    assert list(state._oi_history[instrument.value]) == [
        (quote_ts, 10000), (quote_ts + 2_000_000, 9400),
    ]


def test_oi_deltas_use_oi_event_clock_when_quote_timestamp_is_unchanged():
    state = SharedIndexMarketDataState()
    now = time_ns()
    quote_ts = now - 4_500_000_000
    instrument = InstrumentKey("NFO", "NFO", "oi-event-clock-delta")

    def event(oi_ts, oi):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            ltp=100.0, oi=oi, underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
            payload={"oi_timestamp_ns": oi_ts},
        )

    assert state.on_record(event(quote_ts, 2000))
    assert state.on_record(event(now - 2_500_000_000, 2030))
    assert state.on_record(event(now - 1_200_000_000, 2060))
    row = state.records_snapshot()[0]
    assert row["oi_delta_1s"] == 30
    assert row["oi_delta_3s"] == 60


def test_state_rejects_future_oi_event_timestamp():
    state = SharedIndexMarketDataState()
    now = time_ns()
    instrument = InstrumentKey("NFO", "NFO", "future-oi-event")
    record = MarketDataRecord(
        instrument=instrument, symbol="NIFTYCE", instrument_type=InstrumentType.OPTION,
        timestamp_ns=now, ltp=100.0, oi=1000, underlying="NIFTY",
        expiry="2026-11-26", strike=25000, option_type=OptionType.CALL,
        lot_size=25, payload={"oi_timestamp_ns": now + 5_000_000_000},
    )
    assert not state.on_record(record)
    assert state.latest(instrument.value) is None
    assert state.snapshot()["stale_ticks_dropped"] == 1


def test_observation_history_sorts_numeric_string_oi_timestamps_safely():
    state = SharedIndexMarketDataState()
    quote_ts = time_ns() - 5_000_000
    instrument = InstrumentKey("NFO", "NFO", "oi-string-sort")

    def event(oi_ts, oi):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            ltp=100.0, oi=oi, underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
            payload={"oi_timestamp_ns": oi_ts},
        )

    assert state.on_record(event(str(quote_ts + 1_000_000), 9500))
    assert state.on_record(event(quote_ts + 2_000_000, 9400))
    rows = state.observation_history_for_tokens(
        ("oi-string-sort",), exchange="NFO", segment="NFO",
    )
    assert [int(row["payload"]["oi_timestamp_ns"]) for row in rows] == [
        quote_ts + 1_000_000, quote_ts + 2_000_000,
    ]



def test_state_accepts_later_angel_callback_with_same_quote_and_oi_source_clock():
    state = SharedIndexMarketDataState()
    now = time_ns()
    quote_ts = now - 10_000_000
    instrument = InstrumentKey("NFO", "NFO", "same-quote-receive-identity")

    def event(oi, received):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            received_at_wall_ns=received, ltp=100.0, oi=oi,
            underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
        )

    first = event(10000, now - 2_000_000)
    second = event(9900, now - 1_000_000)
    assert state.on_record(first)
    assert state.on_record(second)
    assert state.latest(instrument.value) is second
    rows = state.observation_history_for_tokens(
        ("same-quote-receive-identity",), exchange="NFO", segment="NFO",
    )
    assert len(rows) == 2
    assert [row["oi"] for row in rows] == [10000, 9900]
    assert [row["received_at_wall_ns"] for row in rows] == [
        now - 2_000_000, now - 1_000_000,
    ]



def test_state_accepts_delayed_oi_callback_with_reused_source_clocks():
    state = SharedIndexMarketDataState()
    now = time_ns()
    instrument = InstrumentKey("NFO", "NFO", "delayed-reused-oi-clock")

    def event(quote_ts, oi, received):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            received_at_wall_ns=received, ltp=100.0, oi=oi,
            underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
        )

    older_quote_ts = now - 20_000_000
    latest_quote_ts = now - 10_000_000
    first = event(older_quote_ts, 10000, now - 3_000_000)
    latest = event(latest_quote_ts, 9900, now - 2_000_000)
    delayed_oi = event(older_quote_ts, 9800, now - 1_000_000)

    assert state.on_record(first)
    assert state.on_record(latest)
    assert state.on_record(delayed_oi)
    assert state.latest(instrument.value) is latest
    rows = state.observation_history_for_tokens(
        ("delayed-reused-oi-clock",), exchange="NFO", segment="NFO",
    )
    assert [row["oi"] for row in rows] == [10000, 9800, 9900]
    assert [row["received_at_wall_ns"] for row in rows] == [
        now - 3_000_000, now - 1_000_000, now - 2_000_000,
    ]


def test_state_still_rejects_duplicate_same_quote_same_oi_event():
    state = SharedIndexMarketDataState()
    quote_ts = time_ns() - 5_000_000
    instrument = InstrumentKey("NFO", "NFO", "same-quote-duplicate")
    def event(oi):
        return MarketDataRecord(
            instrument=instrument, symbol="NIFTYCE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
            ltp=100.0, oi=oi, underlying="NIFTY", expiry="2026-11-26",
            strike=25000, option_type=OptionType.CALL, lot_size=25,
            payload={"oi_timestamp_ns": quote_ts + 1_000_000},
        )
    assert state.on_record(event(10000))
    assert not state.on_record(event(10000))
    assert state.snapshot()["accepted_ticks"] == 1
    assert state.snapshot()["out_of_order_ticks_dropped"] == 1

def test_state_accepts_first_receive_identified_oi_update_after_legacy_record():
    state = SharedIndexMarketDataState()
    now = time_ns()
    quote_ts = now - 10_000_000
    instrument = InstrumentKey("NFO", "NFO", "legacy-then-receive-oi")

    legacy = MarketDataRecord(
        instrument=instrument, symbol="NIFTYCE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
        ltp=100.0, oi=10000, underlying="NIFTY",
        expiry="2026-11-26", strike=25000,
        option_type=OptionType.CALL, lot_size=25,
        # Older persisted/adapter records may not carry receive identity.
    )
    updated = MarketDataRecord(
        instrument=instrument, symbol="NIFTYCE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=quote_ts,
        received_at_wall_ns=now - 1_000_000,
        ltp=100.0, oi=9700, underlying="NIFTY",
        expiry="2026-11-26", strike=25000,
        option_type=OptionType.CALL, lot_size=25,
    )

    assert state.on_record(legacy)
    assert state.on_record(updated)
    assert state.latest(instrument.value) is updated
    rows = state.observation_history_for_tokens(
        ("legacy-then-receive-oi",), exchange="NFO", segment="NFO",
    )
    assert len(rows) == 2
    assert [row["oi"] for row in rows] == [10000, 9700]
    assert rows[-1]["received_at_wall_ns"] == now - 1_000_000

