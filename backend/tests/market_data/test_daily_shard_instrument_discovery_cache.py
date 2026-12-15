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



def test_global_arrival_replay_queries_only_shards_with_instrument_presence(tmp_path):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    from app.market_data.daily_shard_catalog import _record_date, shard_path

    path = tmp_path / "arrival-presence-map.sqlite3"
    catalog = DailyMarketDataShardCatalog(str(path))
    day_one = datetime(2026, 12, 1, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    day_two = day_one + timedelta(days=1)

    def sequenced(instrument, moment, sequence):
        return HistoricalRecord(
            source="shared-index-runner",
            instrument=instrument,
            timeframe="tick",
            timestamp_ns=int(moment.timestamp() * 1_000_000_000),
            payload={"ltp": float(sequence)},
            sequence=sequence,
        )

    try:
        catalog.ingest((
            sequenced("NFO:A", day_one, 1),
            sequenced("NFO:B", day_one, 2),
            sequenced("NFO:A", day_two, 3),
            sequenced("NFO:C", day_two, 4),
        ))

        catalogs = catalog._catalogs_for_read()
        calls = []
        for shard in catalogs:
            original = shard.iter_records_by_sequence

            def counted(*, source, instrument, timeframe, after_sequence=0, limit=1000,
                        _original=original, _path=shard.path):
                calls.append((_path, instrument))
                return _original(
                    source=source, instrument=instrument, timeframe=timeframe,
                    after_sequence=after_sequence, limit=limit,
                )

            shard.iter_records_by_sequence = counted

        replay = tuple(catalog.iter_all_records_by_sequence(
            source="shared-index-runner", timeframe="tick", limit=10,
        ))
        assert [record.sequence for record in replay] == [1, 2, 3, 4]
        expected = {
            (str(shard_path(path, _record_date(int(day_one.timestamp() * 1_000_000_000)))), "NFO:A"),
            (str(shard_path(path, _record_date(int(day_one.timestamp() * 1_000_000_000)))), "NFO:B"),
            (str(shard_path(path, _record_date(int(day_two.timestamp() * 1_000_000_000)))), "NFO:A"),
            (str(shard_path(path, _record_date(int(day_two.timestamp() * 1_000_000_000)))), "NFO:C"),
        }
        assert set(calls) == expected
        assert len(calls) == len(expected)
    finally:
        catalog.close()


def test_instrument_shard_cache_invalidates_when_existing_instrument_enters_new_day(tmp_path):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    catalog = DailyMarketDataShardCatalog(
        str(tmp_path / "arrival-shard-rotation.sqlite3")
    )
    day_one = datetime(2026, 12, 1, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    day_two = day_one + timedelta(days=1)
    try:
        catalog.ingest(HistoricalRecord(
            "shared-index-runner", "NFO:ROTATING", "tick",
            int(day_one.timestamp() * 1_000_000_000), {"ltp": 100.0}, 1,
        ))
        assert [r.sequence for r in catalog.iter_all_records_by_sequence(
            source="shared-index-runner", timeframe="tick", limit=10,
        )] == [1]

        catalog.ingest(HistoricalRecord(
            "shared-index-runner", "NFO:ROTATING", "tick",
            int(day_two.timestamp() * 1_000_000_000), {"ltp": 101.0}, 2,
        ))
        assert [r.sequence for r in catalog.iter_all_records_by_sequence(
            source="shared-index-runner", timeframe="tick", limit=10,
        )] == [1, 2]
    finally:
        catalog.close()


def test_callback_batch_routes_coarse_timestamps_once_and_keeps_contiguous_order(tmp_path, monkeypatch):
    from app.market_data import daily_shard_catalog as module

    catalog = DailyMarketDataShardCatalog(tmp_path / "coarse.sqlite3", synchronous="FULL")
    first = 1796100000000000000
    second = first + 86400 * 10**9
    stamps = (first, first, second, first, second)
    records = [HistoricalRecord("shared", f"NFO:{n}", "tick", stamp, {"n": n}, n)
               for n, stamp in enumerate(stamps, 1)]
    calls = []
    original = module._record_date
    def counted(stamp):
        calls.append(stamp)
        return original(stamp)
    monkeypatch.setattr(module, "_record_date", counted)
    try:
        assert catalog.ingest_observations_if_identity_absent_batch(
            [(r, n, None, None, n) for n, r in enumerate(records, 1)]
        ) == (True,) * len(records)
        assert calls == [first, second]
        assert [r.sequence for r in catalog.iter_all_records_by_sequence(
            source="shared", timeframe="tick", limit=10
        )] == [1, 2, 3, 4, 5]
    finally:
        catalog.close()


def test_shard_presence_invalidation_covers_multiple_cached_streams(tmp_path):
    catalog = DailyMarketDataShardCatalog(tmp_path / "multi-stream.sqlite3")
    first = 1796100000000000000
    second = first + 86400 * 10**9
    sources = ("source-a", "source-b")
    def record(source, stamp, seq):
        return HistoricalRecord(source, "NFO:ROTATING", "tick", stamp, {"n": seq}, seq)
    try:
        catalog.ingest(tuple(record(source, first, 1) for source in sources))
        for source in sources:
            assert [r.sequence for r in catalog.iter_all_records_by_sequence(
                source=source, timeframe="tick", limit=10
            )] == [1]
        assert catalog.ingest_observations_if_identity_absent_batch(
            [(record(source, second, 2), n, None, None, n) for n, source in enumerate(sources, 1)]
        ) == (True, True)
        for source in sources:
            assert [r.sequence for r in catalog.iter_all_records_by_sequence(
                source=source, timeframe="tick", limit=10
            )] == [1, 2]
    finally:
        catalog.close()
