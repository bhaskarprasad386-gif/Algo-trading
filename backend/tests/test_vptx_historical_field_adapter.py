from app.scanner.vptx_historical_field_adapter import (
    map_historical_rows, SPOT_FIELDS, FUTURES_FIELDS,
)


def _rows():
    return [
        dict(source_timestamp_ns=1000000000, session_date="2026-12-18",
             underlying="NIFTY", price=25000, buy_volume=10,
             sell_volume=12, volume_delta=22),
        dict(source_timestamp_ns=2000000000, session_date="2026-12-18",
             underlying="NIFTY", price=25001, buy_volume=12,
             sell_volume=11, volume_delta=23),
    ]


def test_explicit_spot_mapping_success():
    result = map_historical_rows(_rows(), kind="spot",
                                 columns={k: k for k in SPOT_FIELDS})
    assert result["status"] == "OBSERVED"
    assert result["rows"][1]["price"] == 25001
    assert result["actionable"] is False


def test_missing_field_rejected_without_invention():
    rows = _rows()
    del rows[0]["volume_delta"]
    result = map_historical_rows(rows, kind="spot",
                                 columns={k: k for k in SPOT_FIELDS})
    assert result["reason"] == "ARCHIVE_COLUMNS_MISSING"
    assert result["rows"] == []


def test_cross_session_rejected():
    rows = _rows()
    rows[1]["session_date"] = "2026-12-17"
    result = map_historical_rows(rows, kind="spot",
                                 columns={k: k for k in SPOT_FIELDS})
    assert result["reason"] == "MIXED_INSTRUMENT_OR_SESSION"


def test_duplicate_mapping_rejected():
    import pytest
    mapping = {k: k for k in SPOT_FIELDS}
    mapping["sell_volume"] = "buy_volume"
    with pytest.raises(ValueError):
        map_historical_rows(_rows(), kind="spot", columns=mapping)


def test_futures_missing_oi_is_not_synthesized():
    rows = [{k: 1 for k in FUTURES_FIELDS} for _ in range(2)]
    rows[0].update(source_timestamp_ns=1000000000, underlying="NIFTY",
                   session_date="2026-12-18", contract_id="NIFTY_FUT")
    rows[1].update(source_timestamp_ns=2000000000, underlying="NIFTY",
                   session_date="2026-12-18", contract_id="NIFTY_FUT")
    rows[1]["futures_oi"] = None
    result = map_historical_rows(rows, kind="futures",
                                 columns={k: k for k in FUTURES_FIELDS})
    assert result["reason"] == "NULL_REQUIRED_FIELD"
