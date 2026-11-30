from time import time_ns

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def _record(token: str, timestamp_ns: int) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", token),
        symbol=f"NIFTY{token}",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=timestamp_ns,
        ltp=125.0,
        oi=1000,
        volume=500,
        underlying="NIFTY",
        expiry="2026-12-03",
        strike=25000.0,
        option_type=__import__("app.market_data.contracts", fromlist=["OptionType"]).OptionType.CALL,
        lot_size=65,
    )


def test_state_observer_receives_every_accepted_event_without_regressing_latest():
    observed = []
    state = SharedIndexMarketDataState(observe=observed.append)
    newest = _record("101", time_ns())
    delayed = _record("101", newest.timestamp_ns - 10_000_000_000)

    assert state.on_record(newest) is True
    assert state.on_record(delayed) is True

    assert observed == [newest, delayed]
    assert state.latest(newest.instrument.value) is newest
    assert state.snapshot()["delayed_ticks_processed"] == 1
    assert state.snapshot()["observation_callback_errors"] == 0


def test_shared_index_observation_journal_persists_delayed_and_current_ticks(tmp_path):
    path = tmp_path / "shared-observations.sqlite3"
    journal = SharedIndexObservationJournal(
        str(path),
        queue_capacity=8,
        batch_size=2,
        flush_seconds=0.02,
        put_timeout_seconds=0.5,
    )
    journal.start()
    newest = _record("202", time_ns())
    delayed = _record("202", newest.timestamp_ns - 20_000_000_000)

    assert journal.submit(newest) is True
    assert journal.submit(delayed) is True
    journal.close(timeout=2.0)

    catalog = DailyMarketDataShardCatalog(path)
    try:
        rows = catalog.records(
            source="shared-index-runner",
            instrument=newest.instrument.value,
            timeframe="tick",
        )
        assert [row.timestamp_ns for row in rows] == [
            delayed.timestamp_ns,
            newest.timestamp_ns,
        ]
        assert all(row.payload["journal_received_at_ns"] > 0 for row in rows)
        assert all(row.payload["oi"] == 1000 for row in rows)
    finally:
        catalog.close()
