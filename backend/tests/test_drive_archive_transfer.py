import hashlib
from pathlib import Path
from unittest.mock import patch
import pytest
from app.market_data import drive_archive_transfer as transfer

def test_fetch_integrity_and_no_overwrite(tmp_path):
    payload = b"sealed historical data"
    digest = hashlib.sha256(payload).hexdigest()
    target = tmp_path / "result"
    def download(*args):
        Path(args[2]).write_bytes(payload)
    with patch.object(transfer, "_run", side_effect=download):
        assert transfer.fetch_verified("drive:archive", digest, target, len(payload)) == target
        with pytest.raises(FileExistsError):
            transfer.fetch_verified("drive:archive", digest, target, len(payload))
    assert target.read_bytes() == payload

def test_corrupt_fetch_is_not_published(tmp_path):
    target = tmp_path / "result"
    def download(*args):
        Path(args[2]).write_bytes(b"bad")
    with patch.object(transfer, "_run", side_effect=download):
        with pytest.raises(ValueError):
            transfer.fetch_verified("drive:archive", "0"*64, target, 3)
    assert not target.exists()
    assert not list(tmp_path.iterdir())

def test_upload_failure_preserves_source(tmp_path):
    source = tmp_path / "source"
    source.write_bytes(b"data")
    with patch.object(transfer, "_run", side_effect=RuntimeError("offline")):
        with pytest.raises(RuntimeError):
            transfer.upload_verified("drive:archive", source, hashlib.sha256(b"data").hexdigest(), 4, tmp_path)
    assert source.read_bytes() == b"data"
