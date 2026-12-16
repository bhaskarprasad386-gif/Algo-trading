from unittest.mock import patch

import pytest
from app.market_data import drive_archive_roster_v2 as m


def _plan():
    return {"roster_count": 1, "roster_capacity": 100,
            "deletion_allowed": False,
            "shards": [{"shard": "day.sqlite3", "identity": (1, 2, 0),
                        "candidates": [{"sha256": "a" * 64}]}]}


def test_deterministic_snapshot_and_revalidation():
    with patch.object(m, "plan", return_value=_plan()):
        first = m.build_roster_v2_snapshot(None, None, "stream")
        second = m.build_roster_v2_snapshot(None, None, "stream")
        verified = m.verify_roster_v2_snapshot(None, None, "stream", first["snapshot"])
    assert first == second
    assert first["snapshot"]["schema_version"] == 2
    assert first["deletion_allowed"] is False
    assert verified["deletion_allowed"] is False


def test_stale_snapshot_rejected():
    old = _plan()
    changed = _plan()
    changed["shards"][0]["candidates"][0]["sha256"] = "b" * 64
    with patch.object(m, "plan", side_effect=[old, changed]):
        snapshot = m.build_roster_v2_snapshot(None, None, "stream")["snapshot"]
        with pytest.raises(ValueError, match="roster changed"):
            m.verify_roster_v2_snapshot(None, None, "stream", snapshot)


def test_ambiguous_candidate_rejected():
    roster = _plan()
    roster["shards"][0]["candidates"].append({"sha256": "b" * 64})
    with patch.object(m, "plan", return_value=roster):
        with pytest.raises(ValueError, match="exactly one"):
            m.build_roster_v2_snapshot(None, None, "stream")


def test_duplicate_shard_rejected():
    roster = _plan()
    roster["shards"].append(dict(roster["shards"][0]))
    roster["roster_count"] = 2
    with patch.object(m, "plan", return_value=roster):
        with pytest.raises(ValueError, match="duplicate"):
            m.build_roster_v2_snapshot(None, None, "stream")
