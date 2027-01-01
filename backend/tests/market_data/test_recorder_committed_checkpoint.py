import sqlite3

import pytest

from app.market_data.recorder_committed_checkpoint import (
    CHECKPOINT_TABLE_SQL,
    advance_committed_checkpoint,
    read_committed_checkpoint,
)


def test_checkpoint_rolls_back_with_failed_event_transaction(tmp_path):
    with sqlite3.connect(tmp_path / "journal.sqlite3") as db:
        db.execute("CREATE TABLE events(sequence INTEGER PRIMARY KEY)")
        db.execute(CHECKPOINT_TABLE_SQL)
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO events VALUES (1)")
        advance_committed_checkpoint(
            db, source="shared", timeframe="tick",
            committed_sequence=1, receive_identity_ns=10,
        )
        db.rollback()
        assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
        assert read_committed_checkpoint(db, source="shared", timeframe="tick") is None


def test_checkpoint_advances_monotonically_and_survives_reopen(tmp_path):
    path = tmp_path / "journal.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute(CHECKPOINT_TABLE_SQL)
        db.commit()
        for sequence, receive in ((4, 20), (3, 18), (5, 25)):
            db.execute("BEGIN IMMEDIATE")
            advance_committed_checkpoint(
                db, source="shared", timeframe="tick",
                committed_sequence=sequence, receive_identity_ns=receive,
            )
            db.commit()
    with sqlite3.connect(path) as db:
        assert read_committed_checkpoint(db, source="shared", timeframe="tick") == (5, 25)


def test_missing_checkpoint_table_fails_closed_and_does_not_bootstrap(tmp_path):
    with sqlite3.connect(tmp_path / "legacy.sqlite3") as db:
        assert read_committed_checkpoint(db, source="shared", timeframe="tick") is None
        db.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError):
            advance_committed_checkpoint(
                db, source="shared", timeframe="tick",
                committed_sequence=1, receive_identity_ns=1,
            )
        db.rollback()
        assert db.execute(
            "SELECT name FROM sqlite_master WHERE name='recorder_committed_checkpoints'"
        ).fetchone() is None


def test_checkpoint_requires_event_transaction(tmp_path):
    with sqlite3.connect(tmp_path / "journal.sqlite3") as db:
        db.execute(CHECKPOINT_TABLE_SQL)
        db.commit()
        with pytest.raises(RuntimeError):
            advance_committed_checkpoint(
                db, source="shared", timeframe="tick",
                committed_sequence=1, receive_identity_ns=1,
            )
