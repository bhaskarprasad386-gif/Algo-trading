from app.market_data.drive_archive_catalog import ArchiveCatalog
from app.market_data.drive_archive_monitor import health

def test_empty_queue(tmp_path):
    result=health(ArchiveCatalog(tmp_path/"catalog"),tmp_path)
    assert result["pending"]==0
    assert result["verified"]==0
    assert result["deletion_allowed"] is False
