from unittest.mock import patch
from app.market_data import drive_archive_enrollment as m
from app.market_data.drive_archive_catalog import ArchiveCatalog
import hashlib

def test_enroll_pair_idempotent(tmp_path):
    artifact=tmp_path/"journal_2020_01_01.sqlite3.archive.sqlite3"
    artifact.write_bytes(b"data")
    seal=artifact.with_suffix(artifact.suffix+".seal.json")
    seal.write_bytes(b"seal")
    catalog=ArchiveCatalog(tmp_path/"catalog")
    evidence={"source":"journal_2020_01_01.sqlite3","roster_verified":True,"sha256":hashlib.sha256(b"data").hexdigest(),"size":4}
    with patch.object(m,"_guard"),patch.object(m,"verify_archive",return_value=evidence):
        assert m.enroll_completed(catalog,tmp_path)==1
        assert m.enroll_completed(catalog,tmp_path)==0
    assert artifact.exists() and seal.exists()
