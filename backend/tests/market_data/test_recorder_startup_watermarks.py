import sqlite3

import pytest

from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog
from app.market_data.recorder_startup_watermarks import read_shard_watermarks


def _schema(db, *, indexed=True):
    db.executescript("""
        CREATE TABLE data_catalog(source TEXT NOT NULL, instrument TEXT NOT NULL,
            timeframe TEXT NOT NULL, sequence INTEGER);
        CREATE TABLE callback_observation_identity(source TEXT, instrument TEXT, timeframe TEXT,
            timestamp_ns INTEGER, receive_identity_ns INTEGER,
            PRIMARY KEY(source,instrument,timeframe,timestamp_ns,receive_identity_ns));
        CREATE TABLE source_watermarks(source TEXT, instrument TEXT, timeframe TEXT);
    """)
    if indexed:
        db.execute("""CREATE INDEX idx_data_catalog_source_instrument_timeframe_sequence
                   ON data_catalog(source,instrument,timeframe,sequence)""")


@pytest.mark.parametrize("indexed", [False, True])
def test_exact_startup_floors_include_wal_and_ignore_partial_watermarks(tmp_path, indexed):
    path = tmp_path / "journal_2026_12_30.sqlite3"
    db = sqlite3.connect(path)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        _schema(db, indexed=indexed)
        db.executemany("INSERT INTO data_catalog VALUES(?,?,?,?)", [
            ("shared", "A", "tick", 5), ("shared", "A", "tick", 8),
            ("shared", "B", "tick", 97), ("shared", "C", "tick", None),
            ("shared", "B", "1m", 999), ("other", "A", "tick", 1111),
        ])
        db.execute("INSERT INTO source_watermarks VALUES('shared','A','tick')")
        db.executemany("INSERT INTO callback_observation_identity VALUES(?,?,?,?,?)", [
            ("shared", "A", "tick", 100, 51),
            ("shared", "B", "tick", 50, 103),
            ("other", "C", "1m", 1, 9999),
        ])
        db.commit()
        assert (tmp_path / (path.name + "-wal")).stat().st_size > 0
        assert read_shard_watermarks(path, source="shared", timeframe="tick") == (97, 9999)
        assert read_shard_watermarks(path, source="absent", timeframe="tick") == (0, 9999)
        db.execute("INSERT INTO data_catalog VALUES('shared','Z','tick',12345)")
        db.execute("INSERT INTO callback_observation_identity VALUES('shared','Z','tick',0,10000)")
        db.commit()
        assert read_shard_watermarks(path, source="shared", timeframe="tick") == (12345, 10000)
    finally:
        db.close()


def test_historical_shards_never_open_writable_catalogs(tmp_path, monkeypatch):
    base = tmp_path / "journal.sqlite3"
    paths = [tmp_path / f"journal_2026_12_{day}.sqlite3" for day in (29, 30, 31)]
    for n, path in enumerate(paths, start=1):
        with sqlite3.connect(path) as db:
            _schema(db)
            db.execute("INSERT INTO data_catalog VALUES('shared','A','tick',?)", (n * 100,))
            db.execute("INSERT INTO callback_observation_identity VALUES('shared','A','tick',1,?)", (n * 1000,))
    catalog = DailyMarketDataShardCatalog(base)
    before = [path.read_bytes() for path in paths]
    def fail_open(*args, **kwargs):
        pytest.fail("startup must not open a writable historical catalog")
    monkeypatch.setattr(catalog, "_open", fail_open)
    try:
        baseline, receive = catalog.read_live_startup_watermarks(source="shared", timeframe="tick")
        assert baseline == {path: n * 100 for n, path in enumerate(paths, start=1)}
        assert receive == 3000
        assert not catalog._catalogs
        assert [path.read_bytes() for path in paths] == before
    finally:
        catalog.close()


def test_legacy_missing_identity_and_corruption(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE data_catalog(source TEXT, instrument TEXT, timeframe TEXT, sequence INTEGER)")
        db.execute("INSERT INTO data_catalog VALUES('shared','A','tick',123)")
    assert read_shard_watermarks(path, source="shared", timeframe="tick") == (123, 0)
    bad = tmp_path / "corrupt.sqlite3"
    bad.write_bytes(b"not a SQLite database")
    with pytest.raises(sqlite3.DatabaseError):
        read_shard_watermarks(bad, source="shared", timeframe="tick")


def test_sequence_floor_timing_is_reported_without_changing_exact_result(tmp_path, caplog):
    """Production diagnosis must distinguish the sequence query from receive-ID lookup."""
    path = tmp_path / "journal_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        _schema(db)
        db.execute(
            "INSERT INTO data_catalog VALUES(?,?,?,?)",
            ("shared", "NIFTY", "tick", 42),
        )
        db.execute(
            "INSERT INTO callback_observation_identity VALUES(?,?,?,?,?)",
            ("shared", "NIFTY", "tick", 100, 99),
        )
    with caplog.at_level("WARNING", logger="app.market_data.recorder_startup_watermarks"):
        assert read_shard_watermarks(path, source="shared", timeframe="tick") == (42, 99)
    assert "sequence floor from journal_2027_01_01.sqlite3" in caplog.text
    assert "sequence=42" in caplog.text
    assert "receive floor from journal_2027_01_01.sqlite3" in caplog.text


@pytest.mark.parametrize("fast_index", [False, True])
def test_optional_fast_sequence_index_keeps_exact_wal_floor(tmp_path, caplog, fast_index):
    """A preprovisioned (source,timeframe,sequence) index is safe and exact."""
    path = tmp_path / "journal_2027_01_01.sqlite3"
    db = sqlite3.connect(path)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        _schema(db)
        if fast_index:
            db.execute(
                "CREATE INDEX idx_data_catalog_source_timeframe_sequence "
                "ON data_catalog(source,timeframe,sequence)"
            )
        db.executemany("INSERT INTO data_catalog VALUES(?,?,?,?)", [
            ("shared", "NIFTY", "tick", 12),
            ("shared", "BANKNIFTY", "tick", 87),
            ("shared", "NIFTY", "1m", 999),
            ("other", "NIFTY", "tick", 1001),
        ])
        db.commit()
        with caplog.at_level("WARNING", logger="app.market_data.recorder_startup_watermarks"):
            assert read_shard_watermarks(path, source="shared", timeframe="tick") == (87, 0)
        expected_strategy = "source_timeframe_sequence_index" if fast_index else "per_instrument_index"
        assert "strategy=" + expected_strategy in caplog.text
        db.execute("INSERT INTO data_catalog VALUES('shared','NIFTY','tick',123)")
        db.commit()
        assert read_shard_watermarks(path, source="shared", timeframe="tick") == (123, 0)
    finally:
        db.close()


def test_fast_sequence_index_is_explicit_offline_schema_only(tmp_path):
    """Startup must not mutate a live shard to provision the fast index."""
    from app.market_data.recorder_startup_watermarks import FAST_SEQUENCE_INDEX_SQL

    path = tmp_path / "journal_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        _schema(db)
        db.execute("INSERT INTO data_catalog VALUES('shared','NIFTY','tick',18)")
    with sqlite3.connect(path) as db:
        before = {row[1] for row in db.execute("PRAGMA index_list(data_catalog)")}
    assert read_shard_watermarks(path, source="shared", timeframe="tick") == (18, 0)
    with sqlite3.connect(path) as db:
        after = {row[1] for row in db.execute("PRAGMA index_list(data_catalog)")}
        assert after == before
        # Explicit offline maintenance may provision the optional covering index.
        db.execute(FAST_SEQUENCE_INDEX_SQL)
        plan = list(db.execute(
            "EXPLAIN QUERY PLAN SELECT MAX(sequence) FROM data_catalog "
            "INDEXED BY idx_data_catalog_source_timeframe_sequence "
            "WHERE source=? AND timeframe=?", ("shared", "tick"),
        ))
        assert any("idx_data_catalog_source_timeframe_sequence" in str(row) for row in plan)
    assert read_shard_watermarks(path, source="shared", timeframe="tick") == (18, 0)


def test_durable_ledger_audit_does_not_confuse_reserved_with_committed(tmp_path):
    from app.market_data.recorder_startup_watermarks import audit_durable_sequence_ledger

    ledger = tmp_path / "journal_arrival_sequence.sqlite3"
    with sqlite3.connect(ledger) as db:
        db.execute(
            "CREATE TABLE arrival_sequence (source TEXT, timeframe TEXT, last_sequence INTEGER, "
            "PRIMARY KEY(source,timeframe))"
        )
        db.execute("INSERT INTO arrival_sequence VALUES('shared','tick',100)")
    audit = audit_durable_sequence_ledger(
        ledger, source="shared", timeframe="tick", exact_shard_maximum=80,
    )
    assert audit == {
        "reserved_sequence": 100,
        "exact_shard_maximum": 80,
        "covers_committed_floor": True,
        "proves_committed_prefix": False,
    }
    assert not audit_durable_sequence_ledger(
        ledger, source="shared", timeframe="tick", exact_shard_maximum=101,
    )["covers_committed_floor"]
    with pytest.raises(ValueError):
        audit_durable_sequence_ledger(
            ledger, source="shared", timeframe="tick", exact_shard_maximum=-1,
        )


@pytest.mark.parametrize(
    ("checkpoint", "expected_reason"),
    [
        (None, "NO_VERIFIED_COMMITTED_CHECKPOINT"),
        (101, "CHECKPOINT_EXCEEDS_DURABLE_RESERVATION"),
        (90, "CHECKPOINT_EXCEEDS_EXACT_SHARD_FLOOR"),
        (79, "CHECKPOINT_BEHIND_EXACT_SHARD_FLOOR"),
        (80, "CHECKPOINT_MATCHES_FLOOR_BUT_COMMIT_PROOF_REQUIRED"),
    ],
)
def test_restart_checkpoint_preflight_never_skips_without_commit_proof(
    tmp_path, checkpoint, expected_reason,
):
    from app.market_data.recorder_startup_watermarks import inspect_restart_checkpoint

    ledger = tmp_path / "journal_arrival_sequence.sqlite3"
    with sqlite3.connect(ledger) as db:
        db.execute(
            "CREATE TABLE arrival_sequence (source TEXT, timeframe TEXT, last_sequence INTEGER, "
            "PRIMARY KEY(source,timeframe))"
        )
        db.execute("INSERT INTO arrival_sequence VALUES('shared','tick',100)")
    result = inspect_restart_checkpoint(
        ledger, source="shared", timeframe="tick",
        exact_shard_maximum=80, committed_checkpoint=checkpoint,
    )
    assert result["reason"] == expected_reason
    assert result["skip_historical_scan"] is False


def test_startup_rejects_checkpoint_ahead_of_exact_durable_shard_floor(tmp_path):
    from app.market_data.recorder_committed_checkpoint import CHECKPOINT_TABLE_SQL
    path = tmp_path / "journal_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        _schema(db)
        db.execute(CHECKPOINT_TABLE_SQL)
        db.execute("INSERT INTO data_catalog VALUES('shared','NIFTY','tick',10)")
        db.execute(
            "INSERT INTO recorder_committed_checkpoints(source,timeframe,committed_sequence,receive_identity_ns) "
            "VALUES('shared','tick',11,0)"
        )
    with pytest.raises(ValueError, match="checkpoint exceeds exact durable floors"):
        read_shard_watermarks(path, source="shared", timeframe="tick")


def test_startup_accepts_matching_checkpoint_without_skipping_exact_scan(tmp_path, caplog):
    from app.market_data.recorder_committed_checkpoint import CHECKPOINT_TABLE_SQL
    path = tmp_path / "journal_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        _schema(db)
        db.execute(CHECKPOINT_TABLE_SQL)
        db.execute("INSERT INTO data_catalog VALUES('shared','NIFTY','tick',10)")
        db.execute(
            "INSERT INTO recorder_committed_checkpoints(source,timeframe,committed_sequence,receive_identity_ns) "
            "VALUES('shared','tick',10,0)"
        )
    with caplog.at_level("WARNING", logger="app.market_data.recorder_startup_watermarks"):
        assert read_shard_watermarks(path, source="shared", timeframe="tick") == (10, 0)
    assert "verified_against_exact_floors=True" in caplog.text
    assert "skip_historical_scan=False" in caplog.text
