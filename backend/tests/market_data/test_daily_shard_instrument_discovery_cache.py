from time import time_ns

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog


def _record(instrument: str, timestamp_ns: int) -> HistoricalRecord:
    return HistoricalRecord(
        source="shared-index-runner",
        instrument=instrument,
        timeframe="tick",
        timestamp_ns=timestamp_ns,
        payload={"ltp": 100.0},
        sequence=None,
    )


def test_unfiltered_instrument_discovery_is_cached_until_new_instrument(tmp_path):
    catalog = DailyMarketDataShardCatalog(
        str(tmp_path / "instrument-discovery.sqlite3")
    )
    base = time_ns()
    try:
        catalog.ingest(_record("NFO:OPTION-A", base))

        original_catalogs_for_read = catalog._catalogs_for_read
        discovery_calls = 0

        def counted_catalogs_for_read():
            nonlocal discovery_calls
            discovery_calls += 1
            return original_catalogs_for_read()

        catalog._catalogs_for_read = counted_catalogs_for_read

        expected = ("NFO:OPTION-A",)
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == expected
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == expected
        assert discovery_calls == 1

        # Ordinary ticks for an already-known instrument must not invalidate
        # the cache on the hot ingestion path.
        catalog.ingest(_record("NFO:OPTION-A", base + 1))
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == expected
        assert discovery_calls == 1

        # A genuinely new instrument invalidates the cached stream identity
        # set, and the next discovery sees it immediately.
        catalog.ingest(_record("NFO:OPTION-B", base + 2))
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == ("NFO:OPTION-A", "NFO:OPTION-B")
        assert discovery_calls == 2
    finally:
        catalog.close()


def test_pruning_old_shard_invalidates_cached_instrument_discovery(tmp_path):
    from datetime import date, datetime
    from zoneinfo import ZoneInfo

    from app.market_data.daily_shard_catalog import shard_path

    catalog = DailyMarketDataShardCatalog(
        str(tmp_path / "instrument-prune.sqlite3")
    )
    old_timestamp = int(
        datetime(2026, 11, 30, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
        * 1_000_000_000
    )
    try:
        catalog.ingest(_record("NFO:EXPIRED-OPTION", old_timestamp))
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == ("NFO:EXPIRED-OPTION",)

        removed = catalog.prune_shards_older_than(
            retention_days=1, today=date(2026, 12, 5)
        )

        assert shard_path(
            catalog.base_path, date(2026, 11, 30)
        ) in removed
        assert catalog.instruments(
            source="shared-index-runner", timeframe="tick"
        ) == ()
    finally:
        catalog.close()
