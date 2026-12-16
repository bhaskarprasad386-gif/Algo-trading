import hashlib
from unittest.mock import patch
import pytest
from app.market_data import drive_archive_compression as m

def test_roundtrip_and_budget(tmp_path):
    data=b"market observation\n"*10000
    source=tmp_path/"source"
    source.write_bytes(data)
    digest=hashlib.sha256(data).hexdigest()
    compressed=tmp_path/"compressed"
    with patch.object(m,"_guard"):
        result=m.transform(source,compressed,expected_sha256=digest,expected_size=len(data),max_output_bytes=len(data)+1024)
        assert result["size"]<len(data)
        restored=tmp_path/"restored"
        m.transform(compressed,restored,expected_sha256=digest,expected_size=len(data),max_output_bytes=len(data),decompress=True)
        assert restored.read_bytes()==data
        with pytest.raises(ValueError):
            m.transform(compressed,tmp_path/"bad",expected_sha256=digest,expected_size=len(data),max_output_bytes=10,decompress=True)
        assert not (tmp_path/"bad").exists()
        assert source.read_bytes()==data
