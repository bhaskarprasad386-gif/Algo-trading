from unittest.mock import patch
import pytest
from app.market_data import drive_archive_qualification as m

def test_invalid_candidate_rejected_before_network(tmp_path):
    with patch.object(m,"_guard"):
        with pytest.raises(ValueError):
            m.qualify(None,"drive:archive","stream","journal.sqlite3",(1,2,0),{"name":"wrong","size":1},tmp_path,max_bytes=100)
