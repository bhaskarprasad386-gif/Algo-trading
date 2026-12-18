"""Causal conversion from existing HistoricalRecord to universal replay."""
from datetime import datetime
from zoneinfo import ZoneInfo
import pytest

from app.backtesting.historical_catalog import HistoricalRecord
from app.backtesting.historical_event_converter import (
    HistoricalConversionError, convert_historical_records,
)


def record(sequence, received, underlying="NIFTY"):
    return HistoricalRecord(
        "shared-index-runner", "NSE:CM:123", "tick",
        received - 100, {"underlying": underlying,
                         "received_at_wall_ns": received}, sequence)


def ns(day, hour, minute):
    return int(datetime(2026, 12, day, hour, minute,
                        tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 10**9


def test_ist_session_and_arrival_order():
    rows = [record(1, ns(16, 9, 15)), record(2, ns(17, 9, 15))]
    events = list(convert_historical_records(rows))
    assert [e.session for e in events] == ["2026-12-16", "2026-12-17"]
    assert events[0].payload["_replay_arrival_sequence"] == 1


def test_missing_provenance_fails_closed():
    with pytest.raises(HistoricalConversionError, match="arrival sequence"):
        list(convert_historical_records([record(None, ns(16, 9, 15))]))


def test_sequence_regression_rejected():
    with pytest.raises(HistoricalConversionError, match="non-monotonic"):
        list(convert_historical_records([
            record(2, ns(16, 9, 15)), record(1, ns(16, 9, 16))]))


def test_unknown_instrument_rejected():
    with pytest.raises(HistoricalConversionError, match="underlying"):
        list(convert_historical_records([record(1, ns(16, 9, 15), "SENSEX")]))


def test_session_midnight_ist_not_utc():
    event = next(convert_historical_records([record(1, ns(17, 0, 15))]))
    assert event.session == "2026-12-17"
