from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog, shard_path


def _ns(day: date, second: int) -> int:
    return int(datetime(day.year, day.month, day.day, 9, 15, second, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() * 1_000_000_000)


def test_shard_path_is_date_partitioned(tmp_path):
    base = tmp_path / "backtest_market_data.sqlite3"
    assert shard_path(base, date(2026, 9, 30)).name == "backtest_market_data_2026_09_30.sqlite3"


def test_live_records_are_split_by_trading_day_and_read_across_shards(tmp_path):
    base = tmp_path / "backtest_market_data.sqlite3"
    catalog = DailyMarketDataShardCatalog(base)
    try:
        records = [
            HistoricalRecord("angelone-live-1s", "NSE:ABC|1", "1s", _ns(date(2026, 9, 30), 1), {"close": 100}),
            HistoricalRecord("angelone-live-1s", "NSE:ABC|1", "1s", _ns(date(2026, 10, 1), 1), {"close": 101}),
        ]
        assert catalog.ingest_if_absent_batch(records) == 2
        assert catalog.ingest_if_absent_batch(records) == 0
        assert len(catalog.shard_paths()) == 2
        assert catalog.count(source="angelone-live-1s", timeframe="1s") == 2
        assert [r.payload["close"] for r in catalog.iter_records(source="angelone-live-1s", instrument="NSE:ABC|1", timeframe="1s")] == [100, 101]
    finally:
        catalog.close()


def test_legacy_base_data_remains_readable_with_new_shards(tmp_path):
    base = tmp_path / "backtest_market_data.sqlite3"
    from app.backtesting.historical_catalog import HistoricalCatalog
    legacy = HistoricalCatalog(str(base))
    legacy.ingest([HistoricalRecord("legacy", "ABC", "1m", 1_000_000_000, {"close": 99})])
    legacy.close()
    catalog = DailyMarketDataShardCatalog(base)
    try:
        catalog.ingest([HistoricalRecord("angelone-live-1s", "ABC", "1s", _ns(date(2026, 9, 30), 2), {"close": 100})])
        assert catalog.count() == 2
        assert catalog.watermark(source="legacy", instrument="ABC", timeframe="1m") == 1_000_000_000
    finally:
        catalog.close()


def test_prune_keeps_only_current_day_and_never_deletes_legacy_base(tmp_path):
    base = tmp_path / "backtest_market_data.sqlite3"
    from app.backtesting.historical_catalog import HistoricalCatalog
    legacy = HistoricalCatalog(str(base))
    legacy.ingest([HistoricalRecord("legacy", "ABC", "1m", 1_000_000_000, {"close": 99})])
    legacy.close()
    catalog = DailyMarketDataShardCatalog(base)
    try:
        for index, day in enumerate((date(2026, 9, 29), date(2026, 9, 30), date(2026, 10, 1))):
            catalog.ingest([HistoricalRecord("angelone-live-1s", "ABC", "1s", _ns(day, index + 1), {"close": 100 + index})])
        removed = catalog.prune_shards_older_than(retention_days=1, today=date(2026, 10, 1))
        assert [path.name for path in removed] == ["backtest_market_data_2026_09_29.sqlite3", "backtest_market_data_2026_09_30.sqlite3"]
        assert [path.name for path in catalog.shard_paths()] == ["backtest_market_data_2026_10_01.sqlite3"]
        assert base.exists()
        assert catalog.count(source="legacy", timeframe="1m") == 1
    finally:
        catalog.close()


def test_prune_rejects_invalid_retention(tmp_path):
    catalog = DailyMarketDataShardCatalog(tmp_path / "backtest_market_data.sqlite3")
    try:
        try:
            catalog.prune_shards_older_than(retention_days=0, today=date(2026, 10, 1))
        except ValueError:
            pass
        else:
            raise AssertionError("expected ValueError")
    finally:
        catalog.close()


@pytest.mark.parametrize("receipts", [False, True])
def test_managed_new_daily_shard_reduces_wal_bytes_without_changing_observations(tmp_path, receipts):
    """Measure logical WAL bytes, not noisy wall-time or weakened sync settings."""
    from app.market_data.daily_shard_catalog import _record_date
    from app.backtesting.historical_catalog import HistoricalCatalog

    source = "shared-index-runner"
    timeframe = "tick"
    stamp = 1_798_545_600_000_000_000
    items = []
    for i in range(8192):
        token = i % 52
        # Coarse exchange time, diverse keys, unique receive identities and
        # realistic mixed payload sizes, including a larger depth-style field.
        event = HistoricalRecord(
            source, f"NFO:NFO:{2000 + token}", timeframe,
            stamp + (i // 2000) * 1_000_000_000,
            {"ltp": 100 + token, "oi": 50_000 + i,
             "payload": {"depth": "x" * (700 if i % 2 else 1700)}},
            i + 1,
        )
        items.append((event, stamp + i, "socket-session", i + 1, stamp + i))

    baseline_dir = tmp_path / "baseline"
    managed_dir = tmp_path / "managed"
    baseline_dir.mkdir()
    managed_dir.mkdir()
    wal_bytes = []
    persisted = []
    for directory, page_size in ((baseline_dir, 4096), (managed_dir, 2048)):
        base = directory / "journal.sqlite3"
        manager = DailyMarketDataShardCatalog(
            base, synchronous="FULL", shared_replay_receipts=receipts,
            wal_autocheckpoint=0,
        )
        try:
            path = shard_path(base, _record_date(stamp))
            if page_size == 4096:
                # Emulate an existing default-layout shard; the managed
                # opener must preserve it instead of rebuilding historical DBs.
                seed = HistoricalCatalog(str(path), synchronous="FULL",
                                         shared_replay_receipts=receipts,
                                         wal_autocheckpoint=0,
                                         new_database_page_size=4096)
                seed.close()
            catalog = manager._open(path)
            db = catalog._db
            assert db.execute("PRAGMA page_size").fetchone() == (page_size,)
            assert db.execute("PRAGMA synchronous").fetchone() == (2,)
            assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert db.execute("PRAGMA wal_autocheckpoint").fetchone() == (0,)
            # Controlled disposable databases only: exclude schema creation
            # from the measurement, then compare identical transactions.
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            for offset in range(0, len(items), 128):
                result = manager.ingest_observations_if_identity_absent_batch(items[offset:offset + 128])
                assert result == (True,) * len(items[offset:offset + 128])
            assert db.execute("SELECT COUNT(*) FROM data_catalog").fetchone() == (len(items),)
            assert db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone() == (len(items),)
            assert manager.ingest_observations_if_identity_absent_batch(items[:64]) == (False,) * 64
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
            wal_bytes.append(path.with_name(path.name + "-wal").stat().st_size)
            persisted.append((
                db.execute("SELECT * FROM data_catalog ORDER BY sequence").fetchall(),
                db.execute("SELECT * FROM callback_observation_identity ORDER BY receive_identity_ns").fetchall(),
                db.execute("SELECT * FROM source_watermarks ORDER BY instrument").fetchall(),
                db.execute("SELECT * FROM shared_replay_receipts ORDER BY sequence").fetchall() if receipts else [],
            ))
        finally:
            manager.close()
        # Reopen with an alternate creation preference: no page-size rewrite
        # of a populated database and no lost observations.
        reopened = HistoricalCatalog(str(path), synchronous="FULL",
                                      new_database_page_size=1024)
        try:
            assert reopened._db.execute("PRAGMA page_size").fetchone() == (page_size,)
            assert reopened.count(source=source) == len(items)
        finally:
            reopened.close()
    assert persisted[0] == persisted[1]
    # This is deterministic WAL write amplification for equivalent rows
    # and FULL-sync transactions, not a host timing threshold.
    assert wal_bytes[1] < wal_bytes[0], wal_bytes
