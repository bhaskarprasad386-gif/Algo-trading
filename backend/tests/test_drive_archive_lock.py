import pytest
from app.market_data.drive_archive_lock import archive_lock
from app.market_data.drive_archive_catalog import ArchiveCatalog

def test_lock_and_remote_binding(tmp_path):
    path=tmp_path/"catalog"
    with archive_lock(path):
        with pytest.raises(BlockingIOError):
            with archive_lock(path):
                pass
    with archive_lock(path):
        catalog=ArchiveCatalog(path)
        catalog.bind_remote("drive:archive")
        catalog.bind_remote("drive:archive/")
        with pytest.raises(ValueError):
            catalog.bind_remote("drive:other")
