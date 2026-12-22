"""Failure-path qualification for opt-in native IV durable history."""
import pytest
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import sessionmaker

from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline


def _sample():
    return {
        "token": "BN-CE-1", "underlying": "BANKNIFTY",
        "expiry": "2026-12-29", "strike": 60000.0,
        "option_type": "CE", "source_timestamp_ns": 1797902100000000000,
        "spot_timestamp_ns": 1797902099999999000,
        "sampled_at_ns": 1797902100000000100,
        "observation_kind": "WS_QUOTE", "iv_source": "ANGEL_ONE",
        "iv": 18.7, "native_iv_capture_digest": "native-digest",
        "iv_change_since_prev": -0.2, "iv_interval_seconds": 1.0,
        "oi": 1000, "volume": 250,
    }


def test_destination_commit_failure_preserves_pending_rows_and_retries(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'history.db'}")
    IVOptionObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    spool = DurableIVSpool(tmp_path / "isolated-spool.db")
    pipeline = DurableIVHistoryPipeline(spool=spool, session_factory=factory)
    try:
        source_ack = []
        pipeline.stage([_sample()], acknowledge_source=lambda: source_ack.append(True))
        assert source_ack == [True]
        assert spool.pending_count() == 1

        # A real SQLAlchemy transaction fails before destination commit.
        def failing_factory():
            session = factory()
            session.execute(IVOptionObservation.__table__.insert().values(
                token="other", underlying="BANKNIFTY", expiry="2026-12-29",
                strike=60000.0, option_type="CE", source_timestamp_ns=1,
                spot_timestamp_ns=1, sampled_at_ns=1, iv_source="ANGEL_ONE",
            ))
            session.rollback()
            raise RuntimeError("INJECTED_DESTINATION_UNAVAILABLE")

        pipeline.drain.commit_batch = lambda batch: __import__(
            "app.scanner.iv_skew_flip.spool_destination", fromlist=["commit_iv_spool_batch"]
        ).commit_iv_spool_batch(failing_factory, batch)
        with pytest.raises(RuntimeError, match="INJECTED_DESTINATION_UNAVAILABLE"):
            pipeline.drain_once()
        assert spool.pending_count() == 1
        with factory() as session:
            assert session.scalar(select(func.count()).select_from(IVOptionObservation)) == 0

        # Recovery uses the normal destination writer and only then ACKs.
        recovered = DurableIVHistoryPipeline(
            spool=DurableIVSpool(tmp_path / "isolated-spool.db"),
            session_factory=factory,
        )
        result = recovered.drain_once()
        assert (result.attempted, result.acknowledged) == (1, 1)
        assert recovered.spool.pending_count() == 0
        with factory() as session:
            row = session.scalar(select(IVOptionObservation))
            assert row.iv_source == "ANGEL_ONE"
            assert row.native_iv_capture_digest == "native-digest"
            assert row.iv == 18.7
            assert row.iv_change_since_prev == -0.2
    finally:
        engine.dispose()
