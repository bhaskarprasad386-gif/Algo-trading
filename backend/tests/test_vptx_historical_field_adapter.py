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



def _actual_schema_fixture(kind):
    import json
    base = 1797565500000000000
    inst = 'NSE:NSE:99926000' if kind == 'index' else 'NFO:NFO:58875'
    exchange, segment, token = inst.split(':')
    payload = dict(exchange=exchange, segment=segment, token=token, instrument_type=kind,
                   underlying='NIFTY', symbol='NIFTY' if kind == 'index' else 'NIFTY29DEC26FUT',
                   expiry=None if kind == 'index' else '2026-12-29', timestamp_ns=base,
                   exchange_timestamp_ns=base, journal_received_at_ns=base+100,
                   received_at_wall_ns=base+90, ltp=25000, volume=0 if kind=='index' else 2000,
                   oi=0 if kind=='index' else 1000, bid=24999, ask=25001, bid_qty=50, ask_qty=100)
    row = dict(source='shared-index-runner', instrument=inst, timeframe='tick', timestamp_ns=base,
               ingested_at_ns=base+100, payload_json=json.dumps(payload), sequence=1)
    kwargs = dict(expected_instrument=inst, expected_underlying='NIFTY', expected_kind=kind,
                  session_date='2026-12-18', session_start_ns=base, session_end_ns=base+375*60*10**9,
                  as_of_ns=base+100)
    return row, kwargs


def test_journal_v1_spot_never_fabricates_flow_and_futures_is_cumulative():
    from app.scanner.vptx_historical_field_adapter import map_journal_research_row
    spot, kw = _actual_schema_fixture('index')
    a = map_journal_research_row(spot, **kw)
    assert a['flow_provenance'] == 'SPOT_PRICE_ONLY'
    assert 'buy_volume' not in a and 'sell_volume' not in a and 'volume_delta' not in a
    fut, kw = _actual_schema_fixture('future')
    b = map_journal_research_row(fut, **kw)
    assert b['cumulative_volume'] == 2000 and b['futures_oi'] == 1000
    assert 'spot_price' not in b and 'buy_volume' not in b
    assert b['available_at_ns'] > b['source_timestamp_ns']


def test_journal_v1_event_cannot_be_used_before_receipt():
    import pytest
    from app.scanner.vptx_historical_field_adapter import map_journal_research_row
    row, kw = _actual_schema_fixture('future')
    kw['as_of_ns'] -= 1
    with pytest.raises(ValueError, match='unavailable'):
        map_journal_research_row(row, **kw)
    kw['as_of_ns'] += 1
    kw['expected_underlying'] = 'BANKNIFTY'
    with pytest.raises(ValueError, match='identity'):
        map_journal_research_row(row, **kw)
