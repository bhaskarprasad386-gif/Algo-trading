"""Coverage must distinguish valid REST IV history from complete replay."""
import json
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from scripts.export_native_iv_receipts import export_receipts
from scripts.report_native_iv_history_coverage import coverage


def test_native_iv_coverage_counts_and_nonqualification():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        receipts = root / "receipts"
        receipts.mkdir()
        stamp = int(datetime(2026, 12, 18, 10, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp() * 1e9)
        receipt = {
            "version": 1, "scope": "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING",
            "source": "ANGEL_ONE_OPTION_GREEKS",
            "clock": "LOCAL_RESPONSE_CAPTURE", "iv_unit": "DECIMAL",
            "stream": "NIFTY_WEEKLY", "captured_at_ns": stamp,
            "values": [
                {"underlying": "NIFTY", "option_type": "CE", "token": "100",
                 "expiry": "2026-12-24", "strike": 25000,
                 "value": .15, "source": "ANGEL_ONE", "captured_at_ns": stamp},
                {"underlying": "NIFTY", "option_type": "PE", "token": "101",
                 "expiry": "2026-12-24", "strike": 25000,
                 "value": .16, "source": "ANGEL_ONE", "captured_at_ns": stamp},
            ],
        }
        raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
        (receipts / (sha256(raw).hexdigest() + ".json")).write_bytes(raw)
        archive = root / "out.gz"
        export_receipts(receipts, archive, date(2026, 12, 18))
        report = coverage(archive, date(2026, 12, 18))
        assert report["invalid_native_values"] == 0
        assert report["streams"]["NIFTY_WEEKLY"]["ce_contracts"] == 1
        assert report["streams"]["NIFTY_WEEKLY"]["pe_contracts"] == 1
        assert report["research_qualified"] is False

