import pytest
from app.market_data.drive_archive_retirement_evidence import record_candidate

def test_candidate_is_idempotent_and_never_authorizes_deletion(tmp_path):
    args=dict(stream="a"*32,shard="journal_2020_01_01.sqlite3",identity=(1,2,0),artifact_sha256="b"*64,seal_sha256="c"*64,receipt_sha256="d"*64)
    db=tmp_path/"evidence.sqlite3"
    assert record_candidate(db,**args)["deletion_allowed"] is False
    assert record_candidate(db,**args)["state"]=="CANDIDATE_ONLY"
    args["identity"]=(1,3,0)
    with pytest.raises(ValueError):
        record_candidate(db,**args)
