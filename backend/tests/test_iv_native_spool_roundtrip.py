from sqlalchemy import create_engine, inspect, select
from sqlalchemy.orm import Session

from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.native_iv_schema import (
    ensure_native_iv_columns,
)
from app.scanner.iv_skew_flip.spool_destination import (
    commit_iv_spool_batch,
)


def test_native_iv_roundtrip(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'iv.db'}"
    )

    IVOptionObservation.__table__.create(engine)

    payload = {
        "token": "123",
        "underlying": "NIFTY",
        "expiry": "2026-12-24",
        "strike": 26000.0,
        "option_type": "CE",
        "source_timestamp_ns": 100,
        "spot_timestamp_ns": 100,
        "sampled_at_ns": 101,
        "spot_price": 26000.0,
        "iv": 14.5,
        "iv_source": "ANGEL_ONE",
        "native_iv_capture_digest": "test-capture-digest",
        "iv_change_since_prev": 0.75,
        "iv_interval_seconds": 60.0,
    }

    batch = [{
        "identity": "123:100",
        "payload": payload,
    }]

    factory = lambda: Session(engine)

    commit_iv_spool_batch(factory, batch)
    commit_iv_spool_batch(factory, batch)

    with Session(engine) as session:
        rows = session.scalars(
            select(IVOptionObservation)
        ).all()

        assert len(rows) == 1
        assert rows[0].native_iv_capture_digest == (
            "test-capture-digest"
        )
        assert rows[0].iv_change_since_prev == 0.75
        assert rows[0].iv_interval_seconds == 60.0

    engine.dispose()


def test_additive_migration_preserves_existing_rows(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'legacy.db'}"
    )

    from sqlalchemy import text

    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE iv_option_observations "
            "(id INTEGER PRIMARY KEY, token VARCHAR(64))"
        ))
        conn.execute(text(
            "INSERT INTO iv_option_observations "
            "(id, token) VALUES (1, 'legacy')"
        ))

    added = ensure_native_iv_columns(engine)

    assert len(added) == 3
    assert ensure_native_iv_columns(engine) == []

    columns = {
        col["name"]
        for col in inspect(engine).get_columns(
            "iv_option_observations"
        )
    }

    assert set((
        "native_iv_capture_digest",
        "iv_change_since_prev",
        "iv_interval_seconds",
    )) <= columns

    with engine.connect() as conn:
        assert conn.execute(
            text(
                "SELECT token FROM iv_option_observations "
                "WHERE id=1"
            )
        ).scalar_one() == "legacy"

    engine.dispose()
