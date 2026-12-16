from unittest.mock import patch

import pytest

from app.market_data import drive_archive_recovery_drill as m


def _plan(digest="a" * 64):
    return {"shards": [{"shard": "day.sqlite3", "identity": (1, 2, 3),
                        "candidates": [{"sha256": digest, "logical_sha256": "b" * 64,
                                        "records": 3, "max_sequence": 3}]}]}


def _args(tmp_path):
    return dict(ledger=None, catalog=None, remote="drive", stream="s",
                shard="day.sqlite3", scratch=tmp_path, max_bytes=1000000)


def test_recovery_drill_is_isolated_and_read_only(tmp_path):
    with patch.object(m, "plan", return_value=_plan()), patch.object(
        m, "qualify", return_value={"state": "CLOUD_READBACK_QUALIFIED"}
    ) as qualify:
        result = m.drill_cloud_recovery(**_args(tmp_path))
    assert result["state"] == "ISOLATED_CLOUD_RECOVERY_VERIFIED"
    assert result["restored_to_live"] is False
    assert result["deletion_allowed"] is False
    qualify.assert_called_once()


def test_roster_mutation_during_download_rejected(tmp_path):
    with patch.object(m, "plan", side_effect=[_plan(), _plan("c" * 64)]), patch.object(
        m, "qualify", return_value={"state": "CLOUD_READBACK_QUALIFIED"}
    ):
        with pytest.raises(ValueError, match="roster changed"):
            m.drill_cloud_recovery(**_args(tmp_path))


def test_ambiguous_candidate_fails_before_network(tmp_path):
    roster = _plan()
    roster["shards"][0]["candidates"].append(dict(roster["shards"][0]["candidates"][0]))
    with patch.object(m, "plan", return_value=roster), patch.object(m, "qualify") as qualify:
        with pytest.raises(ValueError, match="ambiguous"):
            m.drill_cloud_recovery(**_args(tmp_path))
    qualify.assert_not_called()


def test_missing_scratch_directory_rejected(tmp_path):
    with pytest.raises(ValueError, match="scratch"):
        m.drill_cloud_recovery(**{**_args(tmp_path), "scratch": tmp_path / "missing"})
