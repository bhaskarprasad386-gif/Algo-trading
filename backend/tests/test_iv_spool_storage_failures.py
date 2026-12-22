import sqlite3
from unittest.mock import patch

import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import IVSpoolDrain


def sample():
    return (
        "123:100",
        {
            "token": "123",
            "source_timestamp_ns": 100,
            "iv": 15.5,
        },
    )


def test_disk_full_during_stage_does_not_ack(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "disk.db"))

    with patch.object(
        spool,
        "append_batch",
        side_effect=sqlite3.OperationalError(
            "database or disk is full"
        ),
    ):
        with pytest.raises(sqlite3.OperationalError):
            spool.append_batch([sample()])

    assert spool.pending_count() == 0


def test_destination_disk_full_preserves_pending(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "destination.db"))
    spool.append_batch([sample()])

    def failed_commit(batch):
        raise sqlite3.OperationalError(
            "database or disk is full"
        )

    drain = IVSpoolDrain(spool, failed_commit)

    with pytest.raises(sqlite3.OperationalError):
        drain.drain_once()

    assert spool.pending_count() == 1


def test_corrupt_payload_never_acknowledged(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "corrupt.db"))
    spool.append_batch([sample()])

    with sqlite3.connect(spool.path) as db:
        db.execute(
            "UPDATE pending SET payload=?",
            ("{invalid-json",),
        )

    committed = []
    drain = IVSpoolDrain(
        spool,
        lambda batch: committed.extend(batch),
    )

    with pytest.raises(ValueError):
        drain.drain_once()

    assert committed == []
    assert spool.pending_count() == 1


def test_ack_failure_retains_rows_for_replay(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "ack.db"))
    spool.append_batch([sample()])

    committed = []

    drain = IVSpoolDrain(
        spool,
        lambda batch: committed.extend(batch),
    )

    with patch.object(
        spool,
        "acknowledge",
        side_effect=sqlite3.OperationalError(
            "database or disk is full"
        ),
    ):
        with pytest.raises(sqlite3.OperationalError):
            drain.drain_once()

    assert len(committed) == 1
    assert spool.pending_count() == 1

    replay = drain.drain_once()
    assert replay.acknowledged == 1
    assert spool.pending_count() == 0
