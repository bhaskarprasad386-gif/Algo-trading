from unittest.mock import patch
import pytest
from app.market_data import drive_archive_receipts as m

def test_discovery_validates_names():
    def listing(*args,**kwargs):
        kwargs["stdout"].write(("a"*64+".json\n").encode())
    with patch.object(m,"_guard"),patch("subprocess.run",side_effect=listing):
        assert m.discover_receipts("drive:archive")==["a"*64]
    def bad(*args,**kwargs):
        kwargs["stdout"].write(b"unexpected.json\n")
    with patch.object(m,"_guard"),patch("subprocess.run",side_effect=bad):
        with pytest.raises(ValueError):
            m.discover_receipts("drive:archive")
