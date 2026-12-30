"""Deterministic candle projections; not historical replay or backtesting."""
import pytest

from app.market_data.market_intelligence_observation import Observation
from app.market_data.market_intelligence_candles import MINUTE_NS, project_candles

BASE = 1_800_000_000_000_000_000


def test_completed_and_developing_candles_separate():
    rows = [
        Observation(BASE, 100, volume=100),
        Observation(BASE + 30_000_000_000, 103, volume=105),
        Observation(BASE + MINUTE_NS, 101, volume=110),
        Observation(BASE + 2 * MINUTE_NS, 104, volume=120),
    ]
    p = project_candles(rows, now_ns=BASE + 2 * MINUTE_NS,
                        interval_minutes=1)
    assert len(p.completed) == 2
    assert p.developing is not None
    assert (p.completed[0].open, p.completed[0].high,
            p.completed[0].low, p.completed[0].close) == (100, 103, 100, 103)
    assert p.completed[0].traded_volume is None
    assert p.completed[1].traded_volume == 5
    assert p.developing.complete is False


def test_five_minute_window_and_no_lookahead():
    rows = [Observation(BASE + minute * MINUTE_NS, 100 + minute)
            for minute in range(8)]
    p = project_candles(rows, now_ns=BASE + 6 * MINUTE_NS,
                        interval_minutes=5)
    assert len(p.completed) == 1
    assert p.developing is not None
    assert p.completed[0].close == 104
    assert p.developing.close == 106
    assert p.eligible_5m


def test_volume_counter_reset_never_negative_or_fabricated():
    rows = [Observation(BASE, 100, volume=500),
            Observation(BASE + 10_000_000_000, 101, volume=490),
            Observation(BASE + 20_000_000_000, 102, volume=495)]
    p = project_candles(rows, now_ns=BASE + MINUTE_NS, interval_minutes=1)
    assert p.completed[0].traded_volume is None
    assert p.volume_quality == "PARTIAL_OR_UNAVAILABLE"


def test_order_and_interval_guards():
    row = Observation(BASE, 100)
    with pytest.raises(ValueError):
        project_candles((row, row), now_ns=BASE, interval_minutes=1)
    with pytest.raises(ValueError):
        project_candles((row,), now_ns=BASE, interval_minutes=2)


def test_sparse_completed_candle_is_not_indicator_ready():
    rows = [Observation(BASE, 100), Observation(BASE + 4 * MINUTE_NS, 102)]
    five = project_candles(rows, now_ns=BASE + 5 * MINUTE_NS, interval_minutes=5)
    assert five.completed[0].complete
    assert five.completed[0].quality == "SPARSE"


def test_continuous_five_minute_candle_has_intraperiod_coverage():
    rows = [Observation(BASE + minute * MINUTE_NS, 100 + minute) for minute in range(5)]
    five = project_candles(rows, now_ns=BASE + 5 * MINUTE_NS, interval_minutes=5)
    assert five.completed[0].quality == "CONTINUOUS"
