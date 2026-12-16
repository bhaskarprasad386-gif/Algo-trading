import sqlite3
from app.market_data.shared_replay_roster import initialize
from app.market_data.drive_archive_catalog import ArchiveCatalog
from app.market_data.drive_archive_retention import assess_retention

def test_roster_never_grants_deletion(tmp_path):
    ledger=tmp_path/"ledger"
    with sqlite3.connect(ledger) as db:
        initialize(db,"stream",{"journal_2020_01_01.sqlite3":(1,(1,2,0))},valid=True)
    catalog=ArchiveCatalog(tmp_path/"catalog")
    rows=assess_retention(ledger,catalog,"stream")
    assert len(rows)==1
    assert rows[0]["deletion_allowed"] is False
    assert rows[0]["catalog_copy_verified"] is False
