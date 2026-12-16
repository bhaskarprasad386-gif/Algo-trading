import hashlib
from unittest.mock import patch
import pytest
from app.market_data import drive_archive_catalog as m

def test_manifest_and_bounded_range(tmp_path):
    src=tmp_path/"source"
    src.write_bytes(b"abc")
    digest=hashlib.sha256(b"abc").hexdigest()
    catalog=m.ArchiveCatalog(tmp_path/"catalog")
    catalog.enqueue("2020-01-01","spot",src,digest,3)
    with patch.object(m,"_guard"), patch.object(m,"upload_verified") as upload:
        catalog.sync("drive:archive",tmp_path)
        receipt=catalog.export_manifest("drive:archive",tmp_path)
        assert receipt["records"]==1
        assert upload.call_count==2
        with pytest.raises(ValueError):
            catalog.fetch_range("drive:archive","2020-01-01","2020-01-02",tmp_path,max_bytes=2)
        with patch.object(m,"fetch_verified") as fetch:
            catalog.fetch_range("drive:archive","2020-01-01","2020-01-02",tmp_path,max_bytes=3)
            fetch.assert_called_once_with("drive:archive",digest,tmp_path/"2020-01-01"/"spot",3)
