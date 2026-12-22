"""Real SQLite writer-lock recovery test for the opt-in IV persistence path."""
import sqlite3

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_destination import commit_iv_spool_batch
from app.scanner.iv_skew_flip.spool_worker import IVSpoolDrain


def test_writer_lock_preserves_spool_then_replays(tmp_path):
    db_path = tmp_path / "history.db"
    engine = create_engine(f"sqlite:///{db_path}", connect_args={"timeout": 0.1})
    IVOptionObservation.__table__.create(engine)
    spool = DurableIVSpool(tmp_path / "spool.db")
    payload = {
        "token": "CE1", "underlying": "NIFTY", "expiry": "2026-12-24",
        "strike": 26000.0, "option_type": "CE",
        "source_timestamp_ns": 100, "spot_timestamp_ns": 100,
        "sampled_at_ns": 100, "iv": 12.4, "iv_source": "ANGEL_ONE",
    }
    assert spool.append("CE1:100", payload)
    drain = IVSpoolDrain(spool, lambda batch: commit_iv_spool_batch(lambda: Session(engine), batch))
    blocker = sqlite3.connect(db_path, timeout=0.1)
    try:
        blocker.execute("BEGIN IMMEDIATE")
        with pytest.raises(Exception):
            drain.drain_once()
        assert spool.pending_count() == 1
    finally:
        blocker.rollback()
        blocker.close()
    assert drain.drain_once().acknowledged == 1
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(IVOptionObservation)) == 1
    assert spool.pending_count() == 0
    engine.dispose()
