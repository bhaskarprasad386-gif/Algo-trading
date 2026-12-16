import sqlite3
from unittest.mock import patch
from app.market_data import drive_archive_retirement_plan as m
from app.market_data.drive_archive_catalog import ArchiveCatalog
from app.market_data.shared_replay_roster import initialize, ARCHIVES

def test_compressed_candidate_is_not_deletion_authority(tmp_path):
    ledger=tmp_path/"ledger"
    name="journal_2020_01_01.sqlite3"
    artifact=name+".archive.sqlite3"
    with sqlite3.connect(ledger) as db:
        initialize(db,"stream",{name:(10,(1,2,0))},valid=True)
        db.execute(f"CREATE TABLE {ARCHIVES}(shard_name,seal_sha256,artifact_sha256,logical_sha256,records,max_sequence)")
        db.execute(f"INSERT INTO {ARCHIVES} VALUES(?,?,?,?,?,?)",(name,"a"*64,"b"*64,"c"*64,10,10))
    catalog=ArchiveCatalog(tmp_path/"catalog")
    with catalog.connect() as db:
        db.executemany("INSERT INTO artifacts VALUES(?,?,?,?,?,1)",[
            ("2020-01-01",artifact+".gz","d"*64,100,""),
            ("2020-01-01",artifact+".seal.json","a"*64,100,"")])
    with patch.object(m,"_guard"):
        result=m.plan(ledger,catalog,"stream")
    assert result["shards"][0]["candidates"][0]["requires_decompression"]
    assert result["deletion_allowed"] is False
