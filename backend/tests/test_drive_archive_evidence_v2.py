import sqlite3
from unittest.mock import patch

from app.market_data import drive_archive_evidence_v2 as m


def _row():
    return {"shard": "day.sqlite3", "identity": [1, 2, 0],
            "candidates": [{"sha256": "a" * 64}]}


def test_evidence_missing_is_fail_closed(tmp_path):
    with patch.object(m, "plan", return_value={"shards": [_row()]}):
        result = m.inspect_qualification(None, None, "drive:archive", "s", "day.sqlite3",
                                         tmp_path / "missing.db")
    assert result["state"] == "EVIDENCE_MISSING"
    assert result["deletion_allowed"] is False


def test_matching_and_changed_evidence(tmp_path):
    dbpath = tmp_path / "evidence.db"
    with sqlite3.connect(dbpath) as db:
        db.execute("CREATE TABLE qualified_readbacks(stream TEXT, shard TEXT, remote TEXT, "
                   "evidence TEXT, checked_at TEXT)")
        db.execute("INSERT INTO qualified_readbacks VALUES(?,?,?,?,?)",
                   ("s", "day.sqlite3", "drive:archive", m.canonical_evidence(_row()), "now"))
    with patch.object(m, "plan", return_value={"shards": [_row()]}):
        result = m.inspect_qualification(None, None, "drive:archive/", "s", "day.sqlite3", dbpath)
    assert result["state"] == "EVIDENCE_MATCHED_READ_ONLY"
    assert len(result["fingerprint"]) == 64
    assert not result["deletion_allowed"]
    changed = _row()
    changed["candidates"][0]["sha256"] = "b" * 64
    with patch.object(m, "plan", return_value={"shards": [changed]}):
        result = m.inspect_qualification(None, None, "drive:archive", "s", "day.sqlite3", dbpath)
    assert result["state"] == "EVIDENCE_STALE"
    assert not result["deletion_allowed"]


def test_ambiguous_candidates_rejected(tmp_path):
    row = _row()
    row["candidates"].append(dict(row["candidates"][0]))
    with patch.object(m, "plan", return_value={"shards": [row]}):
        result = m.inspect_qualification(None, None, "drive:archive", "s", "day.sqlite3",
                                         tmp_path / "unused")
    assert result["state"] == "CANDIDATE_AMBIGUOUS"
    assert not result["deletion_allowed"]
