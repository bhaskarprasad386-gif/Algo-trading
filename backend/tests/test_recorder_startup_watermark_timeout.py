"""Fail-closed regression for recorder-child startup identity-floor timeout."""

import sqlite3

import pytest

from app.market_data import recorder_startup_watermarks as module


def test_receive_floor_timeout_does_not_return_partial_watermark(tmp_path, monkeypatch):
    path = tmp_path / "shared_index_observations_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE callback_observation_identity ("
                   "source TEXT NOT NULL, instrument TEXT NOT NULL, "
                   "timeframe TEXT NOT NULL, timestamp_ns INTEGER NOT NULL, "
                   "receive_identity_ns INTEGER NOT NULL, "
                   "PRIMARY KEY (source, instrument, timeframe, timestamp_ns, receive_identity_ns))")
        db.executemany(
            "INSERT INTO callback_observation_identity VALUES ('source','instrument','tick',?,?)",
            ((i, i + 1) for i in range(10000)),
        )
    monkeypatch.setattr(module, "MAX_RECEIVE_QUERY_SECONDS", 0.0)
    with pytest.raises(TimeoutError, match="refusing unsafe partial startup"):
        module.read_shard_watermarks(path, source="source", timeframe="tick")


def test_receive_floor_success_preserves_exact_maximum(tmp_path):
    path = tmp_path / "shared_index_observations_2027_01_01.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE callback_observation_identity ("
                   "source TEXT, instrument TEXT, timeframe TEXT, timestamp_ns INTEGER, "
                   "receive_identity_ns INTEGER)")
        db.executemany("INSERT INTO callback_observation_identity VALUES ('s','i','tick',?,?)",
                       [(1, 91), (2, 18), (3, 100)])
    sequence, receive = module.read_shard_watermarks(path, source="s", timeframe="tick")
    assert sequence == 0
    assert receive == 100
