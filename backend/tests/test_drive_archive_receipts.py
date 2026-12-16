from pathlib import Path
from unittest.mock import Mock
import pytest
from app.market_data import drive_archive_receipts as m

def test_receipt_roundtrip_and_corruption(tmp_path,monkeypatch):
    remote={}
    def run(*args):
        source,target=args[1:3]
        if source.startswith("drive:"):
            Path(target).write_bytes(remote[source])
        else:
            remote[target]=Path(source).read_bytes()
    monkeypatch.setattr(m,"_guard",lambda:None)
    monkeypatch.setattr(m,"_run",run)
    receipt={"sha256":"a"*64,"size":100,"records":1}
    key=m.publish_receipt("drive:archive",receipt,tmp_path)
    catalog=Mock()
    m.recover_receipt("drive:archive",key,catalog,tmp_path)
    catalog.recover_manifest.assert_called_once_with("drive:archive","a"*64,100,tmp_path)
    remote[next(iter(remote))]=b"corrupt"
    with pytest.raises(ValueError):
        m.recover_receipt("drive:archive",key,catalog,tmp_path)
