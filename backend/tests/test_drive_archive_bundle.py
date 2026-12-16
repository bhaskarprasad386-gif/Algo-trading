from unittest.mock import patch
import hashlib
from app.market_data import drive_archive_bundle as m
from app.market_data import drive_archive_compression as compression
from app.market_data.drive_archive_catalog import ArchiveCatalog

def test_compressed_enrollment(tmp_path):
    source=tmp_path/"journal_2020_01_01.sqlite3.archive.sqlite3"
    source.write_bytes(b"observations"*1000)
    source.with_suffix(source.suffix+".seal.json").write_bytes(b"seal")
    stage=tmp_path/"stage"
    stage.mkdir()
    catalog=ArchiveCatalog(tmp_path/"catalog")
    seal={"source":"journal_2020_01_01.sqlite3","roster_verified":True,"sha256":hashlib.sha256(source.read_bytes()).hexdigest(),"size":source.stat().st_size}
    with patch.object(m,"_guard"),patch.object(compression,"_guard"),patch.object(m,"verify_archive",return_value=seal):
        assert m.enroll_compressed(catalog,tmp_path,stage)==1
        assert m.enroll_compressed(catalog,tmp_path,stage)==0
    assert (stage/(source.name+".gz")).stat().st_size<source.stat().st_size
    assert source.exists()
