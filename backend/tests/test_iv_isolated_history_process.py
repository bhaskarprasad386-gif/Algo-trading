"""Real subprocess + FULL-sync spool + locked destination qualification."""
from datetime import datetime
import sqlite3
from threading import Event
from time import monotonic, sleep, time_ns
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.models.iv_option_observation import IVOptionObservation
from app.models.iv_spot_observation import IVSpotObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.spool_integration import ProcessIVHistoryPipeline


def test_live_sampling_survives_locked_destination_and_worker_drains_every_tick(tmp_path):
    database = tmp_path / "history.db"
    engine = create_engine(f"sqlite:///{database}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    spool = DurableIVSpool(tmp_path / "private" / "pending.db")
    pipeline = ProcessIVHistoryPipeline(
        spool=spool, session_factory=factory, database=database,
        symbol="NIFTY", history_seconds=390 * 60,
    )
    base = time_ns()
    current = [base]
    now = datetime(2026, 11, 6, 10, tzinfo=ZoneInfo("Asia/Kolkata"))

    class Source:
        _universe = type("Universe", (), {"expiry": "2026-11-12"})()
        quotes = ()
        receipt = None

        def latest_quotes(self):
            return self.quotes

        def projection_batch(self):
            return self.receipt

        def acknowledge_projection(self, identity):
            # Destination is locked; source ACK is valid only because the
            # independent FULL-sync spool already committed every row.
            assert spool.pending_count() >= 1
            identity.set()
            return True

    source = Source()
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, current[0]),
        config=ScannerConfig("NIFTY", "WEEKLY", .8, -.8),
        clock_ns=lambda: current[0], clock_datetime=lambda: now,
        history_session_factory=factory, history_seconds=390 * 60,
    )
    sampler._history_loaded = True  # Startup restoration is a separate phase.
    sampler.configure_durable_history(pipeline)
    lock = sqlite3.connect(database, timeout=2)
    lock.execute("PRAGMA journal_mode=WAL")
    lock.execute("BEGIN IMMEDIATE")
    try:
        pipeline.start()
        durations = []
        for i in range(10):
            current[0] = base + i
            source.quotes = (OptionQuote(
                "NIFTY", "2026-11-12", 21950, "CE", current[0],
                100.0 + i, 99.5 + i, 100.5 + i, 12000 + i, 10, "iso-ce",
            ),)
            receipt = Event()
            source.receipt = (receipt, source.quotes)
            started = monotonic()
            status = sampler.sample_once()
            durations.append(monotonic() - started)
            assert receipt.is_set()
            assert status["sample_count"] == 1
            assert status["live_samples"][0].source_timestamp_ns == current[0]
            assert status["history_persistence_pending_count"] == 0
            assert status["history_persistence_dropped_count"] == 0
        assert max(durations) < .5
        assert spool.pending_count() == 10
        assert pipeline.worker_health()["worker_mode"] == "ISOLATED_PROCESS"
        # The source cursor may replay after staging but before delivery.
        # Re-derived sample-time metadata must not replace the first payload.
        first = spool.peek()[0][2]
        replay = dict(first, sampled_at_ns=first["sampled_at_ns"] + 1)
        staged = pipeline.stage([replay], acknowledge_source=lambda: None)
        assert (staged.staged, staged.already_staged) == (0, 1)
        assert spool.peek()[0][2] == first
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 0
        # Force a >500 ms storage outage without stalling the live sampler.
        sleep(.6)
        lock.rollback()
        deadline = monotonic() + 10
        while spool.pending_count() and monotonic() < deadline:
            sleep(.05)
        assert spool.pending_count() == 0
        with factory() as db:
            rows = db.query(IVOptionObservation).order_by(
                IVOptionObservation.source_timestamp_ns).all()
            assert [row.source_timestamp_ns for row in rows] == [base + i for i in range(10)]
            assert [row.ltp for row in rows] == [100.0 + i for i in range(10)]
            assert all(row.iv_source == "DISABLED" and row.iv is None for row in rows)
    finally:
        lock.close()
        assert pipeline.stop(timeout=10)
        engine.dispose()
