import json
from unittest.mock import patch
import pytest
from app.market_data import drive_archive_catalog as m

def test_recover_and_reject_conflict(tmp_path):
    catalog=m.ArchiveCatalog(tmp_path/"catalog")
    rows=[["2020-01-01","spot","a"*64,3]]
    def download(remote,digest,path,size):
        path.write_text(json.dumps({"version":1,"artifacts":rows}))
    with patch.object(m,"_guard"),patch.object(m,"fetch_verified",side_effect=download):
        assert catalog.recover_manifest("drive:archive","b"*64,100,tmp_path)==1
        assert catalog.recover_manifest("drive:archive","b"*64,100,tmp_path)==1
        rows[:]=[["2020-01-02","future","c"*64,4],["2020-01-01","spot","d"*64,3]]
        with pytest.raises(ValueError):
            catalog.recover_manifest("drive:archive","b"*64,100,tmp_path)
    with m.closing(catalog.connect()) as db:
        assert db.execute("SELECT day,name,digest FROM artifacts").fetchall()==[("2020-01-01","spot","a"*64)]
