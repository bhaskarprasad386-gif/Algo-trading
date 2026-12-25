"""Regression tests for Native IV startup schema migration and persistence recovery."""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core import schema_migrations
from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.broker_iv import AngelOneBrokerIVCache
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
from app.scanner.iv_skew_flip.nse_fno_session import NSEFnoSessionPolicy
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.spool_destination import commit_iv_spool_batch
from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse

IST = ZoneInfo("Asia/Kolkata")


def _ts_ns(hh: int, mm: int, ss: int = 0) -> int:
    return int(datetime(2026, 12, 24, hh, mm, ss, tzinfo=IST).timestamp()) * 1_000_000_000


def _sqlite_engine():
    return create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def _create_pre_134ef7e_tables(engine, *, include_users: bool = True) -> None:
    with engine.begin() as conn:
        if include_users:
            conn.execute(text("CREATE TABLE users (id INTEGER PRIMARY KEY)"))
        conn.execute(text("""
            CREATE TABLE iv_option_observations (
                id INTEGER PRIMARY KEY,
                token VARCHAR(64) NOT NULL,
                underlying VARCHAR(32) NOT NULL,
                expiry VARCHAR(32) NOT NULL,
                strike FLOAT NOT NULL,
                option_type VARCHAR(2) NOT NULL,
                source_timestamp_ns BIGINT NOT NULL,
                spot_timestamp_ns BIGINT NOT NULL,
                spot_price FLOAT,
                sampled_at_ns BIGINT NOT NULL,
                iv FLOAT,
                iv_source VARCHAR(24) NOT NULL DEFAULT 'LOCAL_MODEL',
                observation_kind VARCHAR(24),
                iv_timestamp_ns BIGINT,
                oi BIGINT,
                oi_timestamp_ns BIGINT,
                bid FLOAT,
                ask FLOAT,
                ltp FLOAT,
                mark FLOAT,
                volume BIGINT
            )
        """))
        conn.execute(text(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations (token, source_timestamp_ns)"
        ))


def test_orm_columns_match_startup_schema_contract():
    orm_columns = {column.name for column in IVOptionObservation.__table__.columns}
    assert orm_columns == set(schema_migrations.REQUIRED_IV_OPTION_OBSERVATION_COLUMNS)


def test_schema_migrations_adds_native_iv_columns_to_legacy_db_preserving_rows(monkeypatch):
    engine = _sqlite_engine()
    try:
        monkeypatch.setattr(schema_migrations, "engine", engine)
        _create_pre_134ef7e_tables(engine, include_users=True)
        legacy_ts = _ts_ns(10, 0, 0)
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO iv_option_observations (
                    id, token, underlying, expiry, strike, option_type,
                    source_timestamp_ns, spot_timestamp_ns, spot_price, sampled_at_ns,
                    iv, iv_source, observation_kind, iv_timestamp_ns, oi, oi_timestamp_ns,
                    bid, ask, ltp, mark, volume
                ) VALUES (
                    1, 'NIFTY_CE_1', 'NIFTY', '2026-12-31', 24000.0, 'CE',
                    :ts, :ts, 24010.0, :ts,
                    14.25, 'ANGEL_ONE', 'WS_QUOTE', :ts, 12000, :ts,
                    100.0, 101.0, 100.5, 100.5, 5000
                )
            """), {"ts": legacy_ts})

        before = schema_migrations.verify_iv_option_observations_schema(engine)
        assert not before["ready"]
        assert before["missing_columns"] == [
            "native_iv_capture_digest",
            "iv_change_since_prev",
            "iv_interval_seconds",
        ]
        with pytest.raises(RuntimeError, match="IV_NATIVE_SCHEMA_NOT_READY"):
            schema_migrations.verify_iv_option_observations_schema(engine, raise_on_unready=True)

        schema_migrations.run_schema_migrations()
        # Idempotent second pass must succeed without altering existing rows.
        schema_migrations.run_schema_migrations()

        after = schema_migrations.verify_iv_option_observations_schema(engine, raise_on_unready=True)
        assert after["ready"]
        assert after["missing_columns"] == []

        Session = sessionmaker(bind=engine)
        with Session() as db:
            row = db.query(IVOptionObservation).one()
            assert row.token == "NIFTY_CE_1"
            assert row.iv == 14.25
            assert row.iv_source == "ANGEL_ONE"
            assert row.native_iv_capture_digest is None
            assert row.iv_change_since_prev is None
            assert row.iv_interval_seconds is None
    finally:
        engine.dispose()


def test_schema_migrations_upgrades_standalone_iv_db_without_users_table(monkeypatch):
    engine = _sqlite_engine()
    try:
        monkeypatch.setattr(schema_migrations, "engine", engine)
        _create_pre_134ef7e_tables(engine, include_users=False)

        schema_migrations.run_schema_migrations()

        after = schema_migrations.verify_iv_option_observations_schema(engine, raise_on_unready=True)
        assert after["ready"]
        assert "users" not in set(inspect(engine).get_table_names())
    finally:
        engine.dispose()


def test_sampler_recovers_after_startup_migration_and_acks_projection(monkeypatch, tmp_path):
    engine = _sqlite_engine()
    try:
        monkeypatch.setattr(schema_migrations, "engine", engine)
        _create_pre_134ef7e_tables(engine, include_users=True)
        Session = sessionmaker(bind=engine)

        t0 = _ts_ns(10, 0, 0)
        t1 = _ts_ns(10, 0, 30)
        clock = [t1]
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO iv_option_observations (
                    id, token, underlying, expiry, strike, option_type,
                    source_timestamp_ns, spot_timestamp_ns, spot_price, sampled_at_ns,
                    iv, iv_source, observation_kind, iv_timestamp_ns, oi, oi_timestamp_ns,
                    bid, ask, ltp, mark, volume
                ) VALUES (
                    1, 'CE_1', 'NIFTY', '2026-12-31', 24000.0, 'CE',
                    :ts, :ts, 24000.0, :ts,
                    14.0, 'ANGEL_ONE', 'WS_QUOTE', :ts, 1000, :ts,
                    100.0, 101.0, 100.5, 100.5, 500
                )
            """), {"ts": t0})

        universe = ResolvedOptionUniverse(
            underlying="NIFTY",
            expiry_type="WEEKLY",
            expiry="2026-12-31",
            spot_exchange="NSE",
            option_exchange="NFO",
            strike_step=50.0,
            atm_strike=24000.0,
            strikes=(24000.0,),
            contracts=(
                ResolvedOptionContract("NIFTY24000CE", "CE_1", "NFO", "2026-12-31", 24000.0, "CE", 75),
                ResolvedOptionContract("NIFTY24000PE", "PE_1", "NFO", "2026-12-31", 24000.0, "PE", 75),
            ),
        )

        class _QuoteSource:
            def __init__(self):
                self._universe = universe
                self.acked: list[int] = []

            def _build_quotes(self) -> tuple[OptionQuote, ...]:
                return tuple(
                    OptionQuote(
                        underlying="NIFTY",
                        expiry="2026-12-31",
                        strike=c.strike,
                        option_type=c.option_type,
                        timestamp_ns=clock[0],
                        ltp=100.5,
                        bid=100.0,
                        ask=101.0,
                        oi=1050,
                        volume=600,
                        token=c.token,
                        oi_timestamp_ns=clock[0],
                    )
                    for c in universe.contracts
                )

            def latest_quotes(self) -> tuple[OptionQuote, ...]:
                return self._build_quotes()

            def projection_batch(self):
                return 1, self._build_quotes()

            def acknowledge_projection(self, batch_id: int) -> None:
                self.acked.append(batch_id)

        class _Client:
            def option_greeks(self, _u, _e):
                return {
                    "data": [
                        {"name": "NIFTY", "expiry": "31DEC2026", "strikePrice": "24000", "optionType": "CE", "impliedVolatility": "14.5"},
                        {"name": "NIFTY", "expiry": "31DEC2026", "strikePrice": "24000", "optionType": "PE", "impliedVolatility": "15.1"},
                    ]
                }

        broker_cache = AngelOneBrokerIVCache(
            client=_Client(),
            max_age_seconds=90.0,
            clock_ns=lambda: clock[0],
            capture_sink=NativeIVCaptureStore(tmp_path),
            session_policy=NSEFnoSessionPolicy(),
            enforce_live_max_age=True,
        )
        broker_cache.set_universe("NIFTY_WEEKLY", universe)
        broker_cache._fetch("NIFTY_WEEKLY", universe, generation=1)

        quote_source = _QuoteSource()
        sampler = IVOneSecondSampler(
            config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
            quote_source=quote_source,
            spot_provider=lambda: SpotSnapshot(price=24020.0, timestamp_ns=clock[0]),
            history_session_factory=Session,
            quote_enricher=lambda quotes, now_ns: broker_cache.enrich_available(
                "NIFTY_WEEKLY", quotes, now_ns=now_ns
            ),
            clock_ns=lambda: clock[0],
            clock_datetime=lambda: datetime.fromtimestamp(clock[0] / 1_000_000_000, IST),
        )

        # Before migration: _restore_history raises OperationalError; _run() keeps sampler WAITING and withholds ACK.
        with pytest.raises(Exception, match="no such column"):
            sampler._sample_once_serialized(build_snapshot=False)
        assert quote_source.acked == []

        # Apply startup migration and retry: legacy row restores, new Native IV persists, projection ACK succeeds.
        schema_migrations.run_schema_migrations()
        snapshot = sampler.sample_once()
        assert snapshot["status"] == "LIVE"
        assert snapshot["history_persistence_error"] is None
        assert quote_source.acked == [1]

        with Session() as db:
            rows = (
                db.query(IVOptionObservation)
                .filter(IVOptionObservation.source_timestamp_ns == t1)
                .order_by(IVOptionObservation.token)
                .all()
            )
            assert [r.token for r in rows] == ["CE_1", "PE_1"]
            assert all(r.native_iv_capture_digest for r in rows)
            assert rows[0].iv == pytest.approx(14.5)
            assert rows[1].iv == pytest.approx(15.1)
    finally:
        engine.dispose()


def test_spool_commit_recovers_after_schema_migration(monkeypatch):
    engine = _sqlite_engine()
    try:
        monkeypatch.setattr(schema_migrations, "engine", engine)
        _create_pre_134ef7e_tables(engine, include_users=True)
        Session = sessionmaker(bind=engine)
        ts = _ts_ns(10, 1, 0)
        batch = [{
            "identity": f"CE_1:{ts}",
            "payload": {
                "token": "CE_1",
                "underlying": "NIFTY",
                "expiry": "2026-12-31",
                "strike": 24000.0,
                "option_type": "CE",
                "source_timestamp_ns": ts,
                "spot_timestamp_ns": ts,
                "spot_price": 24010.0,
                "sampled_at_ns": ts + 100,
                "observation_kind": "WS_QUOTE",
                "iv": 0.145,
                "iv_source": "ANGEL_ONE",
                "iv_timestamp_ns": ts,
                "oi": 1500,
                "oi_timestamp_ns": ts,
                "bid": 100.0,
                "ask": 101.0,
                "ltp": 100.5,
                "mark": 100.5,
                "volume": 750,
                "native_iv_capture_digest": "digest-xyz",
                "iv_change_since_prev": 0.005,
                "iv_interval_seconds": 30.0,
            },
        }]

        with pytest.raises(Exception, match="no column named native_iv_capture_digest"):
            commit_iv_spool_batch(Session, batch)

        schema_migrations.run_schema_migrations()
        commit_iv_spool_batch(Session, batch)
        # Idempotent conflict-ignore replay must not fail or duplicate rows.
        commit_iv_spool_batch(Session, batch)

        with Session() as db:
            row = db.query(IVOptionObservation).one()
            assert row.native_iv_capture_digest == "digest-xyz"
            assert row.iv_change_since_prev == pytest.approx(0.005)
            assert row.iv_interval_seconds == pytest.approx(30.0)
    finally:
        engine.dispose()


def test_sqlite_configuration_sets_bounded_wal_journal_size_limit(tmp_path):
    import sqlite3
    from app.core import database

    db_path = tmp_path / "bounded_wal.sqlite3"
    conn = sqlite3.connect(db_path)
    try:
        configure = getattr(database, "_configure_sqlite", None)
        assert callable(configure)
        configure(conn, None)
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        limit = conn.execute("PRAGMA journal_size_limit").fetchone()[0]
        assert str(mode).lower() == "wal"
        assert limit == 67108864
    finally:
        conn.close()

