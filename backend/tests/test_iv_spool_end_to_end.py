"""Real SQLite integration tests for opt-in IV spool persistence."""
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_destination import commit_iv_spool_batch
from app.scanner.iv_skew_flip.spool_projection import stage_iv_projection
from app.scanner.iv_skew_flip.spool_worker import IVSpoolDrain


def observation(token, timestamp):
    return {
        "token": token, "underlying": "NIFTY", "expiry": "2026-12-24",
        "strike": 26000.0, "option_type": "CE",
        "source_timestamp_ns": timestamp, "spot_timestamp_ns": timestamp,
        "sampled_at_ns": timestamp, "spot_price": 26000.0,
        "iv": 12.4, "iv_source": "ANGEL_ONE",
        "iv_timestamp_ns": timestamp, "oi": 100, "oi_timestamp_ns": timestamp,
        "bid": 100.0, "ask": 101.0, "ltp": 100.5, "volume": 50,
    }


def test_spool_to_real_sqlite_restart_and_idempotent_commit(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'history.sqlite'}")
    IVOptionObservation.__table__.create(engine)
    spool_path = tmp_path / "spool.sqlite"
    spool = DurableIVSpool(spool_path)
    acks = []
    samples = [observation("CE1", 100), observation("PE1", 101)]
    stage_iv_projection(spool, samples, acknowledge_source=lambda: acks.append(True))
    assert acks == [True]
    assert spool.pending_count() == 2

    def commit(batch):
        commit_iv_spool_batch(lambda: Session(engine), batch)

    # Simulate a crash after destination commit, before source spool ACK.
    original_ack = spool.acknowledge
    def fail_ack(_ids):
        raise RuntimeError("simulated crash before ACK")
    monkeypatch.setattr(spool, "acknowledge", fail_ack)
    try:
        try:
            IVSpoolDrain(spool, commit).drain_once()
            assert False, "expected simulated crash"
        except RuntimeError as exc:
            assert "simulated crash" in str(exc)
    finally:
        monkeypatch.setattr(spool, "acknowledge", original_ack)

    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(IVOptionObservation)) == 2
    assert spool.pending_count() == 2

    # New process would reopen the same durable spool and replay both rows.
    reopened = DurableIVSpool(spool_path)
    assert IVSpoolDrain(reopened, commit).drain_once().acknowledged == 2
    assert reopened.pending_count() == 0
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(IVOptionObservation)) == 2
        row = session.scalar(select(IVOptionObservation).where(IVOptionObservation.token == "CE1"))
        assert row.iv == 12.4
        assert row.iv_source == "ANGEL_ONE"
        assert row.oi == 100
        assert row.bid == 100.0
        assert row.ask == 101.0
    engine.dispose()
