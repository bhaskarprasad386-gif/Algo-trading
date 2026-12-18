import json

import pytest

from app.backtesting.controller_record_loader import load_controller_records


def record(day):
    return json.dumps({
        "version": 1, "session": day, "source": "drive",
        "manifest_sha256": "a" * 64, "finalized": True,
    }).encode()


def test_load_trusted_records_without_mutation(tmp_path):
    day = "2026-12-18"
    raw = record(day)
    path = tmp_path / (day + ".json")
    path.write_bytes(raw)
    assert load_controller_records(tmp_path, [day]) == {day: raw}
    assert path.read_bytes() == raw


def test_missing_record_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_controller_records(tmp_path, ["2026-12-18"])


def test_cross_day_record_fails_closed(tmp_path):
    (tmp_path / "2026-12-18.json").write_bytes(record("2026-12-17"))
    with pytest.raises(ValueError, match="mismatch"):
        load_controller_records(tmp_path, ["2026-12-18"])


def test_symlink_record_rejected(tmp_path):
    real = tmp_path / "actual.json"
    real.write_bytes(record("2026-12-18"))
    (tmp_path / "2026-12-18.json").symlink_to(real)
    with pytest.raises(OSError):
        load_controller_records(tmp_path, ["2026-12-18"])


def test_oversized_record_rejected(tmp_path):
    (tmp_path / "2026-12-18.json").write_bytes(b"x" * 4097)
    with pytest.raises(ValueError, match="oversized"):
        load_controller_records(tmp_path, ["2026-12-18"])


def test_duplicate_sessions_rejected(tmp_path):
    with pytest.raises(ValueError, match="duplicate"):
        load_controller_records(tmp_path, ["2026-12-18", "2026-12-18"])
