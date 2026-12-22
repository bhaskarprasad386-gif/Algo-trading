"""Native IV historical archive readback tests."""
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
import json
from hashlib import sha256

import pytest

from scripts.export_native_iv_receipts import export_receipts
from scripts.verify_native_iv_archive import verify_archive


def _source(root):
    source = root / "source"
    source.mkdir()
    stamp = int(datetime(2026, 12, 18, 10, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() * 1e9)
    receipt = {"version": 1, "scope": "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING",
               "source": "ANGEL_ONE_OPTION_GREEKS", "clock": "LOCAL_RESPONSE_CAPTURE",
               "iv_unit": "DECIMAL", "stream": "NIFTY_WEEKLY",
               "captured_at_ns": stamp, "values": []}
    raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
    (source / (sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    return source


def test_export_readback():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        output = root / "out.gz"
        export_receipts(_source(root), output, date(2026, 12, 18))
        report = verify_archive(output, date(2026, 12, 18))
        assert report["receipts"] == 1
        assert report["by_stream"] == {"NIFTY_WEEKLY": 1}


def test_corrupted_archive_refused():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        output = root / "out.gz"
        export_receipts(_source(root), output, date(2026, 12, 18))
        output.write_bytes(output.read_bytes() + b"tamper")
        with pytest.raises(ValueError, match="SHA256"):
            verify_archive(output, date(2026, 12, 18))


def test_wrong_day_refused():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        output = root / "out.gz"
        export_receipts(_source(root), output, date(2026, 12, 18))
        with pytest.raises(ValueError, match="partition"):
            verify_archive(output, date(2026, 12, 17))



def test_rehashed_archive_with_changed_receipt_rejected(tmp_path):
    import gzip
    output = tmp_path / "out.gz"
    export_receipts(_source(tmp_path), output, date(2026, 12, 18))
    row = json.loads(gzip.decompress(output.read_bytes()))
    row["capture"]["stream"] = "BANKNIFTY_MONTHLY"
    output.write_bytes(gzip.compress(json.dumps(row).encode() + b"\n"))
    output.with_name(output.name + ".sha256").write_text(
        sha256(output.read_bytes()).hexdigest() + "  " + output.name + "\n")
    with pytest.raises(ValueError, match="receipt SHA256"):
        verify_archive(output, date(2026, 12, 18))
