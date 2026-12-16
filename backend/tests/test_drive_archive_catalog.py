import hashlib
from unittest.mock import patch
import pytest
from app.market_data import drive_archive_catalog as module

def test_retry_and_fetch(tmp_path):
    source = tmp_path / "sealed"
    source.write_bytes(b"abc")
    digest = hashlib.sha256(b"abc").hexdigest()
    catalog = module.ArchiveCatalog(tmp_path / "catalog.db")
    catalog.enqueue("2020-01-01","spot",source,digest,3)
    catalog.enqueue("2020-01-01","spot",source,digest,3)
    with patch.object(module,"_guard"), patch.object(module,"upload_verified",side_effect=OSError):
        with pytest.raises(OSError):
            catalog.sync("drive:archive",tmp_path)
        with pytest.raises(FileNotFoundError):
            catalog.fetch("drive:archive","2020-01-01","spot",tmp_path/"out")
    with patch.object(module,"_guard"), patch.object(module,"upload_verified"), patch.object(module,"fetch_verified") as fetch:
        assert catalog.sync("drive:archive",tmp_path)==1
        assert catalog.sync("drive:archive",tmp_path)==0
        catalog.fetch("drive:archive","2020-01-01","spot",tmp_path/"out")
        fetch.assert_called_once_with("drive:archive",digest,tmp_path/"out",3)
    assert source.exists()
