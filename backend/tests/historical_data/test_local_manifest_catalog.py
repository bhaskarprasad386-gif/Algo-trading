"""Catalog must not infer real archive integrity from metadata."""
import json

import pytest

from app.historical_data.local_manifest_catalog import catalog


def test_empty_catalog(tmp_path):
    assert catalog(tmp_path)["count"] == 0


def test_manifest_metadata_is_not_data_verification(tmp_path):
    (tmp_path / "a.json").write_text(json.dumps({
        "session_date": "2026-12-18", "sha256": "a" * 64}))
    result = catalog(tmp_path)
    assert result["count"] == 1
    assert result["data_integrity_verified"] is False
    assert result["sessions"][0]["verified"] is False


def test_duplicate_dates_fail_closed(tmp_path):
    for name in ("a", "b"):
        (tmp_path / (name + ".json")).write_text(json.dumps({
            "session_date": "2026-12-18", "sha256": "a" * 64}))
    with pytest.raises(ValueError, match="duplicate"):
        catalog(tmp_path)


def test_malformed_manifest_fails_closed(tmp_path):
    (tmp_path / "bad.json").write_text("{}")
    with pytest.raises(ValueError, match="invalid session date"):
        catalog(tmp_path)
