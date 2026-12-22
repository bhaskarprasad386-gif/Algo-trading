"""Isolated end-to-end IV history durability qualification; never touches live DB."""
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import sessionmaker

from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline
from app.scanner.iv_skew_flip.spool_destination import commit_iv_spool_batch


def _quote(token, timestamp, option_type, iv):
    return {
        "token": token, "underlying": "NIFTY", "expiry": "2026-12-24",
        "strike": 26000.0, "option_type": option_type,
        "source_timestamp_ns": timestamp,
        "spot_timestamp_ns": timestamp - 100,
        "sampled_at_ns": timestamp + 100,
        "observation_kind": "WS_QUOTE",
        "iv": iv, "iv_source": "ANGEL_ONE",
        "iv_timestamp_ns": timestamp,
        "native_iv_capture_digest": "broker-native-capture",
        "iv_change_since_prev": 0.25,
        "iv_interval_seconds": 1.0,
        "oi": 1250, "oi_timestamp_ns": timestamp,
        "bid": 125.0, "ask": 126.0, "ltp": 125.5,
        "mark": 125.5, "volume": 200,
    }


def test_native_iv_spool_survives_restart_and_commit_before_ack(tmp_path):
    destination = tmp_path / "history.db"
    spool_path = tmp_path / "pending.db"
    engine = create_engine(f"sqlite:///{destination}")
    IVOptionObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    acked = []
    ce = _quote("CE123", 1797902100000000000, "CE", 14.25)
    pe = _quote("PE456", 1797902100000000000, "PE", 15.75)
    try:
        first = DurableIVHistoryPipeline(
            spool=DurableIVSpool(spool_path), session_factory=factory,
        )
        staged = first.stage([ce, pe], acknowledge_source=lambda: acked.append("source"))
        assert (staged.staged, staged.already_staged, staged.source_acknowledged) == (2, 0, True)
        assert acked == ["source"]
        assert first.spool.pending_count() == 2

        # Simulate process death after destination COMMIT, before spool ACK.
        envelopes = [
            {"identity": identity, "payload": payload}
            for _, identity, payload in first.spool.peek()
        ]
        commit_iv_spool_batch(factory, envelopes)
        assert first.spool.pending_count() == 2

        # New process reconstructs spool + drain from disk and replays safely.
        recovered = DurableIVHistoryPipeline(
            spool=DurableIVSpool(spool_path), session_factory=factory,
        )
        drained = recovered.drain_once()
        assert (drained.attempted, drained.acknowledged) == (2, 2)
        assert recovered.spool.pending_count() == 0
        assert recovered.drain_once().attempted == 0

        with factory() as session:
            rows = session.scalars(
                select(IVOptionObservation).order_by(IVOptionObservation.token)
            ).all()
            assert len(rows) == 2
            assert [(row.token, row.option_type, row.iv) for row in rows] == [
                ("CE123", "CE", 14.25), ("PE456", "PE", 15.75)
            ]
            for row in rows:
                assert row.iv_source == "ANGEL_ONE"
                assert row.native_iv_capture_digest == "broker-native-capture"
                assert row.iv_change_since_prev == 0.25
                assert row.iv_interval_seconds == 1.0
                assert row.oi == 1250
                assert row.volume == 200
                assert (row.bid, row.ask, row.ltp) == (125.0, 126.0, 125.5)

        # Replayed source cursor after recovery must not duplicate history.
        recovered.stage([ce, pe], acknowledge_source=lambda: acked.append("replayed"))
        assert recovered.drain_once().acknowledged == 2
        with factory() as session:
            assert session.scalar(select(func.count()).select_from(IVOptionObservation)) == 2
        assert acked == ["source", "replayed"]
    finally:
        engine.dispose()
