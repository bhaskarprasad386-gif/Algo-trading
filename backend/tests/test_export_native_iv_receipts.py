"""Offline regression checks for native IV receipt archival."""
import gzip
import json
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import pytest

from scripts.export_native_iv_receipts import export_receipts

IST = ZoneInfo("Asia/Kolkata")


def _receipt(directory, day="2026-12-18"):
    ns = int(datetime.fromisoformat(day + "T10:00:00").replace(tzinfo=IST).timestamp() * 1e9)
    obj = {
        "version": 1, "scope": "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING",
        "source": "ANGEL_ONE_OPTION_GREEKS",
        "clock": "LOCAL_RESPONSE_CAPTURE", "iv_unit": "DECIMAL",
        "stream": "NIFTY_WEEKLY", "captured_at_ns": ns,
        "values": [{"token": "123", "value": 0.15}],
    }
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
    path = directory / (sha256(raw).hexdigest() + ".json")
    path.write_bytes(raw)
    return path


def test_export_and_verify():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root / "receipts"
        source.mkdir()
        _receipt(source)
        output = root / "archive" / "iv-2026-12-18.jsonl.gz"
        report = export_receipts(source, output, date(2026, 12, 18))
        assert report["receipts"] == 1
        assert sha256(output.read_bytes()).hexdigest() == report["sha256"]
        assert len(gzip.decompress(output.read_bytes()).splitlines()) == 1
        with pytest.raises(FileExistsError):
            export_receipts(source, output, date(2026, 12, 18))


def test_tampering_fails_closed():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root / "receipts"
        source.mkdir()
        receipt = _receipt(source)
        receipt.write_bytes(b'{"modified":true}')
        with pytest.raises(ValueError, match="SHA256"):
            export_receipts(source, root / "out.gz", date(2026, 12, 18))
        assert not (root / "out.gz").exists()


def test_day_partition():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root / "receipts"
        source.mkdir()
        _receipt(source, "2026-12-17")
        output = root / "out.gz"
        result = export_receipts(source, output, date(2026, 12, 18))
        assert result["receipts"] == 0

