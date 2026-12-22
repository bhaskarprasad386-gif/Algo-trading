from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.native_iv_capture import configured_history_sink
from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse
from scripts.archive_native_iv_daily import archive_day


@dataclass
class NativeValue:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    token: str
    value: float
    captured_at_ns: int
    source: str = "ANGEL_ONE"


def _capture(root):
    day = date(2026, 12, 18)
    stamp = int(datetime(2026, 12, 18, 10, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 10**9
    expiry = "2026-12-22"
    contract = ResolvedOptionContract("TEST", "100", "NFO", expiry, 25000, "CE", 65)
    universe = ResolvedOptionUniverse("NIFTY", "WEEKLY", expiry, "NSE", "NFO", 50, 25000,
                                      (25000,), (contract,))
    value = NativeValue("NIFTY", expiry, 25000, "CE", "100", .15, stamp)
    digest = configured_history_sink(str(root))("a"*32, 1, "NIFTY_WEEKLY", 1,
                                               universe, stamp, stamp, (value,))
    path = root / day.isoformat() / (digest + ".json")
    assert sha256(path.read_bytes()).hexdigest() == digest
    return day, path


def test_capture_and_drive_roundtrip(tmp_path):
    root = tmp_path / "captures"
    root.mkdir(mode=0o700)
    day, path = _capture(root)
    before = path.read_bytes()
    cloud = {}

    def transfer(operation, local, remote):
        if operation == "upload":
            cloud[remote] = local.read_bytes()
        else:
            local.write_bytes(cloud[remote])

    result = archive_day(root, tmp_path, day, transfer)
    assert result["status"] == "DRIVE_READBACK_VERIFIED_REST_ONLY"
    assert result["receipts"] == 1
    assert path.read_bytes() == before
    assert configured_history_sink("") is None


def test_bad_readback_keeps_source(tmp_path):
    root = tmp_path / "captures"
    root.mkdir(mode=0o700)
    day, path = _capture(root)
    before = path.read_bytes()
    cloud = {}

    def transfer(operation, local, remote):
        if operation == "upload":
            cloud[remote] = local.read_bytes()
        else:
            local.write_bytes(cloud[remote] + (b"bad" if remote.endswith(".gz") else b""))

    with pytest.raises(ValueError, match="SHA256"):
        archive_day(root, tmp_path, day, transfer)
    assert path.read_bytes() == before
