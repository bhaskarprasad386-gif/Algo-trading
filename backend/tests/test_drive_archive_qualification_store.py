from unittest.mock import patch, Mock
import sqlite3
import pytest
from app.market_data import drive_archive_qualification_store as m

def test_persist_only_after_stable_readback(tmp_path):
    row={"shard":"day.sqlite3","identity":(1,2,0),"candidates":[{"sha256":"a"*64}]}
    catalog=Mock()
    db=tmp_path/"evidence"
    args=(None,catalog,"drive:archive","stream",row["shard"],db,tmp_path)
    with patch.object(m,"plan",return_value={"shards":[row]}),patch.object(m,"qualify",return_value={"state":"CLOUD_READBACK_QUALIFIED","deletion_allowed":False}):
        assert not m.qualify_and_record(*args,max_bytes=100)["deletion_allowed"]
        m.qualify_and_record(*args,max_bytes=100)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM qualified_readbacks").fetchone()[0]==1
    with patch.object(m,"plan",side_effect=[{"shards":[row]},{"shards":[]}]),patch.object(m,"qualify",return_value={"state":"CLOUD_READBACK_QUALIFIED"}):
        with pytest.raises(ValueError):
            m.qualify_and_record(*args,max_bytes=100)
