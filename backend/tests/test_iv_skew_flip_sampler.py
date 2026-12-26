from datetime import datetime

import pytest
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig, black_scholes_price
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, OptionMetricSample, SpotSnapshot


class QuoteSource:
    def __init__(self):
        self._universe = type("Universe", (), {"expiry": "2026-11-12"})()
        self.quotes = ()

    def latest_quotes(self):
        return self.quotes


def _sampler(source, clock_ns):
    return IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950.0, clock_ns()),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=clock_ns,
    )


def test_one_second_sampler_waits_for_broker_iv_and_still_samples_oi_from_fresh_quotes():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    years = (datetime(2026, 11, 12, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata")) - now).total_seconds() / (365 * 24 * 60 * 60)
    rows = []
    for token, strike, side, oi in (
        ("ce-token", 21950.0, "CE", 12000),
        ("pe-token", 21950.0, "PE", 15000),
    ):
        premium = black_scholes_price(side, 21950.0, strike, years, 0.20)
        rows.append(OptionQuote(
            "NIFTY", "2026-11-12", strike, side, now_ns,
            premium, premium - 0.5, premium + 0.5, oi, 10, token,
            oi_timestamp_ns=now_ns,
        ))
    source.quotes = tuple(rows)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    assert result["cadence_seconds"] == 1
    assert result["status"] == "LIVE"
    assert result["sample_count"] == 2
    assert all(value is None for value in result["iv_values"].values())
    assert result["oi_values"] == {"ce-token": 12000, "pe-token": 15000}
    assert result["oi_live_count"] == 2
    assert result["iv_live_count"] == 0
    assert result["history_samples_by_token"] == {"ce-token": 1, "pe-token": 1}
    assert len(result["live_metrics"]) == 2
    assert {row["token"] for row in result["live_metrics"]} == {"ce-token", "pe-token"}
    assert all(row["oi_live"] and not row["iv_live"] for row in result["live_metrics"])
    assert all(row["iv_unit"] == "PERCENT" for row in result["live_metrics"])
    assert all(row["iv_input"] is None and row["iv_status"] == "BROKER_IV_WAITING" for row in result["live_metrics"])
    assert all(row["source_age_ms"] == 0.0 for row in result["live_metrics"])

    # A one-second UI refresh may reuse the same still-fresh broker quote,
    # but it must not pretend that OI changed or create duplicate history rows.
    result = sampler.sample_once(now_ns=now_ns + 1_000_000_000, now=now, spot=SpotSnapshot(21950, now_ns + 1_000_000_000))
    assert result["sample_count"] == 2
    assert result["history_samples_by_token"] == {"ce-token": 1, "pe-token": 1}
    assert all(row["oi_change_1s"] is None for row in result["live_metrics"])
    assert all(row["iv_change_1s"] is None for row in result["live_metrics"])
    assert all(row["ltp_change_1s"] is None for row in result["live_metrics"])


def test_one_second_sampler_publishes_only_fresh_angel_one_broker_iv():
    from dataclasses import replace

    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 12000, 100, "ce-token",
        oi_timestamp_ns=now_ns, broker_iv=0.1425, iv_source="ANGEL_ONE",
        iv_timestamp_ns=now_ns - 10_000_000_000,
        broker_iv_change_points=0.25, broker_iv_interval_seconds=30.0,
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    metric = result["live_metrics"][0]
    assert metric["iv"] == 14.25
    assert metric["iv_source"] == "ANGEL_ONE"
    assert metric["iv_live"] is True
    assert metric["iv_status"] == "LIVE"
    assert metric["iv_timestamp_ns"] == now_ns - 10_000_000_000
    assert metric["iv_change_since_prev"] == 0.25
    assert metric["iv_interval_seconds"] == 30.0
    assert result["iv_live_count"] == 1

    stale = replace(source.quotes[0], iv_timestamp_ns=now_ns - 91_000_000_000)
    source.quotes = (stale,)
    stale_result = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    stale_metric = stale_result["live_metrics"][0]
    # Capture age remains visible as diagnostic freshness, but the retained
    # broker IV value is still present for signal calculations.
    assert stale_metric["iv_live"] is False
    assert stale_metric["iv_status"] == "LAST"
    assert stale_metric["iv"] == 14.25
    assert stale_result["iv_live_count"] == 0


def test_one_second_sampler_records_new_oi_only_on_new_source_tick():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    premium = 100.0
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        premium, 99.5, 100.5, 10000, 100, "ce-token", oi_timestamp_ns=now_ns,
    ),)
    sampler = _sampler(source, lambda: now_ns + 1_000_000_000)
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns + 1_000_000_000,
        premium + 5, 104.5, 105.5, 9400, 150, "ce-token", oi_timestamp_ns=now_ns + 1_000_000_000,
    ),)
    result = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert result["oi_values"]["ce-token"] == 9400
    assert result["history_samples_by_token"]["ce-token"] == 2
    metric = result["live_metrics"][0]
    assert metric["change_interval_seconds"] == 1.0
    assert metric["oi_change_1s"] == -600
    assert metric["oi_change_pct_1s"] == -6.0
    assert metric["ltp_change_1s"] == 5.0
    assert metric["ltp_change_pct_1s"] == 5.0
    assert metric["volume"] == 150
    assert metric["volume_change_1s"] == 50
    assert metric["volume_change_pct_1s"] == 50.0
    assert metric["iv_change_1s"] is None


def test_one_second_sampler_uses_old_valid_spot_but_waits_for_option_observations():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950, now_ns - 10_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
    )
    result = sampler.sample_once(now_ns=now_ns, now=now)
    assert result["status"] == "WAITING"
    assert result["sample_count"] == 0
    assert result["reason"] == "no valid option observations available"


import pytest


@pytest.mark.parametrize("spot", [
    SpotSnapshot(float("nan"), 1_800_000_000_000_000_000),
    SpotSnapshot(float("inf"), 1_800_000_000_000_000_000),
    SpotSnapshot(float("-inf"), 1_800_000_000_000_000_000),
    SpotSnapshot(True, 1_800_000_000_000_000_000),
    SpotSnapshot(21950.0, True),
    SpotSnapshot(21950.0, 0),
])
def test_sampler_rejects_invalid_spot_snapshot_values(spot):
    source = QuoteSource()
    now_ns = 1_800_000_000_000_000_000
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(
        now_ns=now_ns,
        now=datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        spot=spot,
    )
    assert result["status"] == "WAITING"
    assert result["reason"] == "fresh spot snapshot unavailable"


@pytest.mark.parametrize("spot", [
    (True, 1_800_000_000_000_000_000),
    (21950.0, True),
    (21950.0, 1_800_000_000_000_000_000.0),
    (float("nan"), 1_800_000_000_000_000_000),
    (float("inf"), 1_800_000_000_000_000_000),
])
def test_sampler_rejects_invalid_spot_tuple_values(spot):
    source = QuoteSource()
    now_ns = 1_800_000_000_000_000_000
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(
        now_ns=now_ns,
        now=datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        spot=spot,
    )
    assert result["status"] == "WAITING"


@pytest.mark.parametrize("oi", [True, -1, 1.5, "1000"])
def test_sampler_does_not_publish_invalid_oi_values(oi):
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, oi, 10, "ce-token",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    assert result["oi_values"]["ce-token"] is None
    assert sampler.oi_reference("ce-token") is None


@pytest.mark.parametrize("timestamp_ns", [True, False, 0, -1])
def test_sampler_rejects_invalid_option_source_timestamps(timestamp_ns):
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", timestamp_ns,
        100.0, 99.5, 100.5, 1000, 10, "ce-token",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    assert result["sample_count"] == 0
    assert result["status"] == "WAITING"


def test_sampler_continues_using_last_known_spot_after_five_seconds():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "ce-token",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    live = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert live["status"] == "LIVE"
    assert live["sample_count"] == 1
    assert live["iv_values"]["ce-token"] is None
    waiting = sampler.sample_once(
        now_ns=now_ns + 10_000_000_000,
        now=now,
        spot=SpotSnapshot(21950, now_ns),
    )
    assert waiting["status"] == "LIVE"
    assert waiting["sample_count"] == 1
    assert waiting["iv_live_count"] == 0
    assert waiting["display_metric_count"] == 1
    assert waiting["live_metrics"][0]["iv"] is None
    assert waiting["live_metrics"][0]["iv_live"] is False
    assert waiting["live_metrics"][0]["iv_status"] == "BROKER_IV_WAITING"
    assert waiting["oi_values"] == {"ce-token": 10000}
    assert waiting["iv_values"] == {"ce-token": None}
    assert waiting["reason"] is None


def test_sampler_retains_last_iv_when_option_quote_disappears():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "vanished-ce",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    first = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert first["iv_values"]["vanished-ce"] is None
    source.quotes = ()
    second = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert second["sample_count"] == 0
    assert second["iv_live_count"] == 0
    assert second["display_metric_count"] == 1
    assert second["live_metrics"][0]["iv"] is None
    assert second["live_metrics"][0]["iv_status"] == "BROKER_IV_WAITING"



def test_sampler_inherits_recent_oi_history_only_for_same_selected_contracts():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns - 310_000_000_000,
                    100.0, 99.5, 100.5, 10000, 10, "shared-ce"),
        OptionQuote("NIFTY", "2026-11-12", 21950, "PE", now_ns - 310_000_000_000,
                    100.0, 99.5, 100.5, 12000, 10, "shared-pe"),
    )
    previous = _sampler(source, lambda: now_ns)
    previous.sample_once(
        now_ns=now_ns - 310_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns - 310_000_000_000),
    )
    current = _sampler(QuoteSource(), lambda: now_ns)
    universe = type("Universe", (), {
        "underlying": "NIFTY",
        "expiry": "2026-11-12",
        "contracts": (
            type("Contract", (), {"token": "shared-ce", "strike": 21950.0, "option_type": "CE"})(),
            type("Contract", (), {"token": "new-token", "strike": 22000.0, "option_type": "CE"})(),
        ),
    })()

    copied = current.inherit_history(previous, universe)
    assert copied == 1
    assert current.oi_reference("shared-ce") is not None
    assert current.oi_reference("shared-pe") is None
    assert current.oi_reference("new-token") is None


def test_sampler_does_not_inherit_history_across_expiry():
    now_ns = 1_800_000_000_000_000_000
    source = QuoteSource()
    previous = _sampler(source, lambda: now_ns)
    current = _sampler(QuoteSource(), lambda: now_ns)
    universe = type("Universe", (), {
        "underlying": "NIFTY",
        "expiry": "2026-11-19",
        "contracts": (),
    })()
    assert current.inherit_history(previous, universe) == 0


def test_sampler_persists_source_ticks_and_restores_history_after_restart():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (
        OptionQuote(
            "NIFTY", "2026-11-12", 21950, "CE", now_ns,
            100.0, 99.5, 100.5, 10000, 250, "durable-ce", oi_timestamp_ns=now_ns,
            broker_iv=0.14, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns,
            broker_iv_change_points=0.25, broker_iv_interval_seconds=30.0,
            native_iv_capture_digest="a" * 64,
        ),
        OptionQuote(
            "NIFTY", "2026-11-12", 22000, "PE", now_ns,
            100.0, 99.5, 100.5, None, 125, "durable-iv-only",
        ),
    )
    first = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=Session,
    )
    result = first.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert result["history_persistence"] == "ENABLED"
    assert result["history_persisted_count"] == 2

    # Concurrent refreshes of the same broker tick must remain idempotent.
    from concurrent.futures import ThreadPoolExecutor

    def repeat_refresh(_):
        return first.sample_once(
            now_ns=now_ns + 1_000_000_000, now=now,
            spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(repeat_refresh, range(8)))
    with Session() as session:
        rows = session.query(IVOptionObservation).all()
        assert len(rows) == 2
        durable = next(row for row in rows if row.token == "durable-ce")
        iv_only = next(row for row in rows if row.token == "durable-iv-only")
        assert durable.volume == 250
        assert durable.oi == 10000
        assert durable.oi_timestamp_ns == now_ns
        assert durable.bid == 99.5
        assert durable.ask == 100.5
        assert durable.spot_price == 21950.0
        assert durable.spot_timestamp_ns == now_ns
        assert iv_only.oi is None
        assert iv_only.spot_price == 21950.0

    # A fresh sampler instance recovers the source-time history from SQL.
    restarted = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: SpotSnapshot(21950, now_ns + 2_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns + 2_000_000_000,
        history_session_factory=Session,
    )
    restored = restarted.sample_once(
        now_ns=now_ns + 2_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 2_000_000_000),
    )
    assert restored["history_samples_by_token"] == {"durable-ce": 1, "durable-iv-only": 1}
    restored_ce = restarted.history_snapshot("durable-ce")[-1]
    assert restored_ce.oi_timestamp_ns == now_ns
    assert restored_ce.native_iv_capture_digest == "a" * 64
    assert restored_ce.iv_change_since_prev == 0.25
    assert restored_ce.iv_interval_seconds == 30.0
    assert not restarted.signal_snapshot()["live_samples"]
    assert restarted.history_snapshot("durable-iv-only")[-1].oi_timestamp_ns is None
    engine.dispose()


def test_sampler_keeps_live_metrics_and_retries_history_after_storage_failure():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "retry-ce",
    ),)
    attempts = []

    def unavailable_storage():
        attempts.append(True)
        raise RuntimeError("database temporarily unavailable")

    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=unavailable_storage,
    )
    # Skip restore so this test isolates the write path.
    sampler._history_loaded = True
    first = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert first["status"] == "LIVE"
    assert first["sample_count"] == 1
    assert first["history_samples_by_token"] == {"retry-ce": 1}
    assert first["history_persistence_error"] == "RuntimeError"

    second = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert second["sample_count"] == 1
    assert second["history_samples_by_token"] == {"retry-ce": 1}
    assert len(attempts) == 2
    assert second["history_persistence_error"] == "RuntimeError"


def test_sampler_does_not_label_wide_book_as_a_valid_iv_input():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 90.0, 110.0, 10000, 10, "wide-book",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    metric = result["live_metrics"][0]
    assert metric["iv"] is None
    assert metric["iv_live"] is False
    assert metric["iv_input"] is None


def test_sampler_accepts_last_known_spot_beyond_five_seconds_without_laundering_receive_time():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "five-second-ce",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    within_limit = sampler.sample_once(
        now_ns=now_ns, now=now,
        spot=SpotSnapshot(21950.0, now_ns - 4_500_000_000, now_ns),
    )
    assert within_limit["sample_count"] == 1
    assert within_limit["status"] == "LIVE"

    beyond_limit = sampler.sample_once(
        now_ns=now_ns + 5_100_000_000, now=now,
        spot=SpotSnapshot(21950.0, now_ns - 10_000_000_000, now_ns + 5_100_000_000),
    )
    assert beyond_limit["sample_count"] == 1
    assert beyond_limit["status"] == "LIVE"


def test_sampler_uses_old_source_spot_even_when_transport_frame_is_recent():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "receive-time-ce",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    # A recent transport frame does not rewrite the source timestamp. The
    # old-but-valid broker observation remains usable and age is diagnostic.
    spot = SpotSnapshot(21950.0, now_ns - 10_000_000_000, now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=spot)
    assert result["sample_count"] == 1
    assert len(result["live_metrics"]) == 1
    assert result["status"] == "LIVE"



def test_sampler_keeps_iv_live_when_oi_observation_is_five_minutes_old():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    premium = 100.0
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        premium, 99.5, 100.5, 10000, 10, "oi-age-ce",
        oi_timestamp_ns=now_ns - 301_000_000_000,
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    metric = result["live_metrics"][0]
    assert metric["oi"] == 10000
    assert metric["oi_live"] is False
    assert metric["oi_stale"] is True
    assert metric["oi_age_ms"] == 301_000.0
    assert metric["oi_status"] == "LAST"
    assert result["oi_live_count"] == 0
    assert result["oi_stale_count"] == 1
    assert result["oi_missing_count"] == 0
    # OI staleness is independent; no broker Greeks have been attached.
    assert metric["iv_live"] is False
    assert metric["iv"] is None
    assert metric["iv_status"] == "BROKER_IV_WAITING"


def test_sampler_reports_volume_change_only_on_new_monotonic_source_ticks():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 250, "volume-change-ce",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))

    next_ns = now_ns + 1_000_000_000
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", next_ns,
        101.0, 100.5, 101.5, 10100, 275, "volume-change-ce",
    ),)
    result = sampler.sample_once(
        now_ns=next_ns, now=now, spot=SpotSnapshot(21950, next_ns),
    )
    metric = result["live_metrics"][0]
    assert metric["volume"] == 275
    assert metric["volume_change_1s"] == 25
    assert metric["volume_change_pct_1s"] == 10.0

    # A cumulative-volume reset is not presented as a negative trade volume.
    reset_ns = next_ns + 1_000_000_000
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", reset_ns,
        101.0, 100.5, 101.5, 10100, 5, "volume-change-ce",
    ),)
    reset = sampler.sample_once(
        now_ns=reset_ns, now=now, spot=SpotSnapshot(21950, reset_ns),
    )
    assert reset["live_metrics"][0]["volume_change_1s"] is None
    assert reset["live_metrics"][0]["volume_change_pct_1s"] is None



def test_snapshot_separates_raw_live_samples_from_display_carried_iv():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "ce-token",
    ),)
    sampler = _sampler(source, lambda: now_ns + 1_000_000_000)
    first = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert first["live_samples"][0].iv is None

    # Local IV is disabled for both display and alert-facing live samples.
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns + 1_000_000_000,
        None, None, None, 10000, 10, "ce-token",
    ),)
    second = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert second["live_samples"][0].iv is None
    assert second["samples"][0].iv is None


def test_sampler_persists_and_restores_oi_source_timestamp_separately_from_price_tick():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 250, "oi-source-ce", oi_timestamp_ns=now_ns,
    ),)
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns, history_session_factory=Session,
    )
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))
    price_tick_ns = now_ns + 1_000_000_000
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", price_tick_ns,
        101.0, 100.5, 101.5, 10000, 275, "oi-source-ce", oi_timestamp_ns=now_ns,
    ),)
    sampler.sample_once(now_ns=price_tick_ns, now=now, spot=SpotSnapshot(21950, price_tick_ns))
    with Session() as session:
        rows = session.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns.asc()).all()
        assert len(rows) == 2
        assert rows[0].oi_timestamp_ns == now_ns
        assert rows[1].source_timestamp_ns == price_tick_ns
        assert rows[1].oi_timestamp_ns == now_ns

    restarted = IVOneSecondSampler(
        quote_source=QuoteSource(), spot_provider=lambda: SpotSnapshot(21950, price_tick_ns + 1_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: price_tick_ns + 1_000_000_000, history_session_factory=Session,
    )
    restarted.sample_once(
        now_ns=price_tick_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, price_tick_ns + 1_000_000_000),
    )
    restored = restarted.history_snapshot("oi-source-ce")[-1]
    assert restored.source_timestamp_ns == price_tick_ns
    assert restored.oi_timestamp_ns == now_ns
    engine.dispose()


def test_sampler_does_not_invent_oi_freshness_for_legacy_rows_without_oi_timestamp():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    with Session() as session:
        session.add(IVOptionObservation(
            token="legacy-oi", underlying="NIFTY", expiry="2026-11-12",
            strike=21950, option_type="CE", source_timestamp_ns=now_ns,
            spot_timestamp_ns=now_ns, spot_price=21950, sampled_at_ns=now_ns,
            iv=20, oi=10000, bid=99, ask=101, ltp=100, mark=100, volume=250,
        ))
        session.commit()
    restarted = IVOneSecondSampler(
        quote_source=QuoteSource(), spot_provider=lambda: SpotSnapshot(21950, now_ns + 1_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns + 1_000_000_000, history_session_factory=Session,
    )
    restarted.sample_once(
        now_ns=now_ns + 1_000_000_000,
        now=datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    restored = restarted.history_snapshot("legacy-oi")[-1]
    assert restored.oi == 10000
    assert restored.oi_timestamp_ns is None
    engine.dispose()



def test_sampler_does_not_infer_oi_timestamp_from_price_quote_timestamp():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 100, "ce-token",
        # Broker sent a price quote and OI value but no OI observation time.
        oi_timestamp_ns=None,
    ),)
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert result["oi_values"]["ce-token"] == 10000
    assert result["oi_live_count"] == 0
    assert result["live_metrics"][0]["oi_live"] is False
    assert sampler.history_snapshot("ce-token")[-1].oi_timestamp_ns is None


def test_sampler_source_key_persistence_uses_one_select_for_many_contracts():
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    statements = []

    def capture_sql(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "iv_option_observations" in statement:
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", capture_sql)
    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        history_session_factory=Session,
    )
    samples = [
        OptionMetricSample(
            token=f"token-{index}", underlying="NIFTY", expiry="2026-11-12",
            strike=21950.0 + index * 50, option_type="CE", sampled_at_ns=1_800_000_000_000_000_000,
            source_timestamp_ns=1_800_000_000_000_000_000 + index,
            spot_timestamp_ns=1_800_000_000_000_000_000, spot_price=21950.0,
            oi=1000 + index, mark=100.0, ltp=100.0, iv=20.0,
            iv_input="LTP", bid=99.5, ask=100.5, volume=100,
            oi_timestamp_ns=1_800_000_000_000_000_000,
        )
        for index in range(12)
    ]

    # Duplicate source keys inside a single batch and across retries are harmless.
    assert sampler._persist_history(samples + [samples[0]]) == 12
    assert sampler._persist_history(samples) == 0
    assert statements == [], "conflict-safe inserts must not require a preflight SELECT"

    with Session() as session:
        assert session.query(IVOptionObservation).count() == 12
    engine.dispose()


def test_sampler_restore_loads_only_recent_window_and_latest_per_contract():
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    with Session() as session:
        for seconds_ago, price in ((1000, 100.0), (700, 101.0), (100, 102.0)):
            timestamp = now_ns - seconds_ago * 1_000_000_000
            session.add(IVOptionObservation(
                token="restore-ce", underlying="NIFTY", expiry="2026-11-12",
                strike=21950.0, option_type="CE", source_timestamp_ns=timestamp,
                spot_timestamp_ns=timestamp, spot_price=21950.0, sampled_at_ns=timestamp,
                iv=20.0, oi=10000, oi_timestamp_ns=timestamp,
                bid=99.5, ask=100.5, ltp=100.0, mark=100.0, volume=100,
            ))
        session.commit()

    statements = []

    def capture_sql(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "iv_option_observations" in statement:
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", capture_sql)
    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=Session,
        history_seconds=600,
    )

    loaded = sampler._restore_history(now_ns)

    assert loaded == 1
    assert len(statements) == 2
    assert len(sampler.history_snapshot("restore-ce")) == 1
    assert sampler.history_snapshot("restore-ce")[0].source_timestamp_ns == now_ns - 100_000_000_000
    assert sampler._last_display["restore-ce"].source_timestamp_ns == now_ns - 100_000_000_000
    assert sampler._last_source_timestamp["restore-ce"] == now_ns - 100_000_000_000
    engine.dispose()


def test_sampler_state_lock_is_available_while_history_persistence_blocks(monkeypatch):
    from threading import Event, Thread

    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "lock-ce",
    ),)
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=lambda: None,
    )
    sampler._history_loaded = True
    persistence_entered = Event()
    release_persistence = Event()

    def blocked_persist(samples):
        persistence_entered.set()
        assert release_persistence.wait(timeout=2)
        return len(samples)

    monkeypatch.setattr(sampler, "_persist_history", blocked_persist)
    worker = Thread(target=lambda: sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    ))
    worker.start()
    assert persistence_entered.wait(timeout=1)

    # Snapshot readers must not wait for the database transaction.
    acquired = sampler._lock.acquire(timeout=0.2)
    assert acquired
    sampler._lock.release()
    release_persistence.set()
    worker.join(timeout=2)
    assert not worker.is_alive()
    assert sampler.snapshot()["sample_count"] == 1


def test_history_inheritance_waits_for_previous_sampler_cycle():
    from threading import Event, Thread

    now_ns = 1_800_000_000_000_000_000
    previous = _sampler(QuoteSource(), lambda: now_ns)
    current = _sampler(QuoteSource(), lambda: now_ns)
    universe = type("Universe", (), {
        "underlying": "NIFTY",
        "expiry": "2026-11-12",
        "contracts": (
            type("Contract", (), {"token": "shared-ce", "strike": 21950.0, "option_type": "CE"})(),
        ),
    })()
    sample = OptionMetricSample(
        token="shared-ce", underlying="NIFTY", expiry="2026-11-12",
        strike=21950.0, option_type="CE", sampled_at_ns=now_ns,
        source_timestamp_ns=now_ns, spot_timestamp_ns=now_ns,
        spot_price=21950.0, oi=12000, mark=100.0, ltp=100.0,
        iv=20.0, iv_input="LTP", oi_timestamp_ns=now_ns,
    )
    attempting = Event()
    finished = Event()
    result = []

    def inherit():
        attempting.set()
        result.append(current.inherit_history(previous, universe))
        finished.set()

    with previous._sample_lock:
        worker = Thread(target=inherit)
        worker.start()
        assert attempting.wait(timeout=1)
        # The in-flight source cycle publishes its final OI sample before
        # releasing its cycle lock. Inheritance must not snapshot mid-cycle.
        with previous._lock:
            previous._history["shared-ce"].append(sample)
            previous._pending_history[("shared-ce", now_ns)] = sample
            previous._last_source_timestamp["shared-ce"] = now_ns
        assert not finished.wait(timeout=0.05)

    worker.join(timeout=2)
    assert not worker.is_alive()
    assert result == [1]
    assert current.history_snapshot("shared-ce") == (sample,)
    assert current._last_source_timestamp["shared-ce"] == now_ns
    assert current._pending_history[("shared-ce", now_ns)] == sample


def test_empty_history_persistence_never_opens_a_database_session():
    calls = []

    def unexpected_session():
        calls.append(True)
        raise AssertionError("empty persistence batch must not checkout a connection")

    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        history_session_factory=unexpected_session,
    )
    assert sampler._persist_history([]) == 0
    assert calls == []


def test_sampler_persistence_chunks_large_source_key_batches_for_sqlite():
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool

    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    statements = []

    def capture_sql(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "iv_option_observations" in statement:
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", capture_sql)
    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        history_session_factory=Session,
    )
    base_ns = 1_800_000_000_000_000_000
    samples = [
        OptionMetricSample(
            token=f"large-token-{index}", underlying="NIFTY", expiry="2026-11-12",
            strike=18000.0 + index, option_type="CE", sampled_at_ns=base_ns,
            source_timestamp_ns=base_ns + index, spot_timestamp_ns=base_ns,
            spot_price=21950.0, oi=1000 + index, mark=100.0, ltp=100.0,
            iv=20.0, iv_input="LTP", oi_timestamp_ns=base_ns,
        )
        for index in range(405)
    ]

    assert sampler._persist_history(samples + [samples[0]]) == 405
    assert statements == [], "bulk conflict-safe insert should not issue source-key SELECTs"
    with Session() as session:
        assert session.query(IVOptionObservation).count() == 405
    engine.dispose()



def test_history_inheritance_in_opposite_directions_has_deterministic_lock_order():
    from threading import Barrier, Thread

    now_ns = 1_800_000_000_000_000_000
    left = _sampler(QuoteSource(), lambda: now_ns)
    right = _sampler(QuoteSource(), lambda: now_ns)
    universe = type("Universe", (), {
        "underlying": "NIFTY",
        "expiry": "2026-11-12",
        "contracts": (),
    })()
    start = Barrier(3)
    errors = []

    def inherit(target, source):
        try:
            start.wait(timeout=2)
            target.inherit_history(source, universe)
        except BaseException as exc:
            errors.append(exc)

    first = Thread(target=inherit, args=(left, right), daemon=True)
    second = Thread(target=inherit, args=(right, left), daemon=True)
    first.start()
    second.start()
    start.wait(timeout=2)
    first.join(timeout=2)
    second.join(timeout=2)

    assert not first.is_alive(), "left <- right inheritance deadlocked"
    assert not second.is_alive(), "right <- left inheritance deadlocked"
    assert errors == []



def test_sampler_retries_all_unpersisted_source_ticks_after_database_recovery(monkeypatch):
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "retry-history-ce",
        oi_timestamp_ns=now_ns,
    ),)
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=lambda: object(),
        history_seconds=600,
    )
    sampler._history_loaded = True
    attempts = []

    def fail_once_then_persist(samples):
        attempts.append(tuple(item.source_timestamp_ns for item in samples))
        if len(attempts) == 1:
            raise RuntimeError("temporary database outage")
        return len(samples)

    monkeypatch.setattr(sampler, "_persist_history", fail_once_then_persist)
    first = sampler.sample_once(
        now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns),
    )
    assert first["history_persistence_pending_count"] == 1
    assert first["history_persistence_dropped_count"] == 0

    second_ns = now_ns + 1_000_000_000
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", second_ns,
        101.0, 100.5, 101.5, 10100, 11, "retry-history-ce",
        oi_timestamp_ns=second_ns,
    ),)
    second = sampler.sample_once(
        now_ns=second_ns, now=now,
        spot=SpotSnapshot(21950, second_ns),
    )

    assert attempts == [
        (now_ns,),
        (now_ns, second_ns),
    ]
    assert second["history_persistence_pending_count"] == 0
    assert second["history_persistence_dropped_count"] == 0
    assert sampler._last_source_timestamp["retry-history-ce"] == second_ns
    assert [item.source_timestamp_ns for item in sampler.history_snapshot("retry-history-ce")] == [
        now_ns, second_ns,
    ]


def test_sampler_processes_delayed_source_history_without_live_freshness_leakage():
    from datetime import timedelta

    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    class HistoryQuoteSource(QuoteSource):
        def observation_history(self):
            return tuple(self.quotes)

    source = HistoryQuoteSource()
    source.quotes = (
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns - 8_000_000_000,
                    98.0, 97.5, 98.5, 9000, 10, "history-ce", oi_timestamp_ns=now_ns - 8_000_000_000),
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns - 3_000_000_000,
                    99.0, 98.5, 99.5, 9500, 20, "history-ce", oi_timestamp_ns=now_ns - 3_000_000_000),
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns,
                    100.0, 99.5, 100.5, 10000, 30, "history-ce", oi_timestamp_ns=now_ns),
    )
    sampler = _sampler(source, lambda: now_ns)
    result = sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))

    history = sampler.history_snapshot("history-ce")
    assert [item.source_timestamp_ns for item in history] == [
        now_ns - 8_000_000_000, now_ns - 3_000_000_000, now_ns,
    ]
    assert result["sample_count"] == 1
    assert result["live_samples"][0].source_timestamp_ns == now_ns

    # Re-reading the same event window must not duplicate history or invent deltas.
    repeated = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000,
        now=now + timedelta(seconds=1),
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert len(sampler.history_snapshot("history-ce")) == 3
    assert repeated["live_metrics"][0]["ltp_change_1s"] is None
    assert repeated["live_metrics"][0]["oi_change_1s"] is None


def test_sampler_uses_actual_irregular_source_interval_for_observation_deltas():
    from datetime import timedelta

    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    class HistoryQuoteSource(QuoteSource):
        def observation_history(self):
            return tuple(self.quotes)

    source = HistoryQuoteSource()
    first = OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "irregular-ce", oi_timestamp_ns=now_ns,
    )
    source.quotes = (first,)
    sampler = _sampler(source, lambda: now_ns)
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))

    later_ns = now_ns + 7_000_000_000
    source.quotes = (first, OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", later_ns,
        103.0, 102.5, 103.5, 11200, 15, "irregular-ce", oi_timestamp_ns=later_ns,
    ))
    result = sampler.sample_once(
        now_ns=later_ns, now=now + timedelta(seconds=7),
        spot=SpotSnapshot(21950, later_ns),
    )
    metric = result["live_metrics"][0]
    assert metric["change_interval_seconds"] == 7.0
    assert metric["ltp_change"] == 3.0
    assert metric["oi_change"] == 1200
    assert metric["ltp_change_1s"] is None
    assert metric["oi_change_1s"] is None
    assert [item.source_timestamp_ns for item in sampler.history_snapshot("irregular-ce")] == [
        now_ns, later_ns,
    ]

def test_sampler_prunes_only_out_of_window_durable_option_and_spot_rows():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation
    from app.models.iv_spot_observation import IVSpotObservation

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine, tables=[
        IVOptionObservation.__table__, IVSpotObservation.__table__,
    ])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    cutoff = now_ns - 390 * 60 * 1_000_000_000
    with Session() as db:
        for underlying, token in (("NIFTY", "old-nifty"), ("BANKNIFTY", "old-bank")):
            db.add(IVOptionObservation(
                token=token, underlying=underlying, expiry="2026-11-12",
                strike=22000.0, option_type="CE", source_timestamp_ns=cutoff - 1,
                spot_timestamp_ns=cutoff - 1, spot_price=22000.0,
                sampled_at_ns=cutoff - 1, iv_source="DISABLED",
            ))
        db.add_all([
            IVSpotObservation(underlying="NIFTY", source_timestamp_ns=cutoff - 1, price=22000.0, received_at_ns=cutoff - 1),
            IVSpotObservation(underlying="NIFTY", source_timestamp_ns=cutoff + 1, price=22001.0, received_at_ns=cutoff + 1),
            IVSpotObservation(underlying="BANKNIFTY", source_timestamp_ns=cutoff - 1, price=51000.0, received_at_ns=cutoff - 1),
        ])
        db.commit()

    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        history_seconds=390 * 60,
        history_session_factory=Session,
    )
    sampler._prune_durable_history(now_ns)

    with Session() as db:
        option_rows = db.query(IVOptionObservation).all()
        spot_rows = db.query(IVSpotObservation).all()
        assert [row.token for row in option_rows] == ["old-bank"]
        assert [(row.underlying, row.source_timestamp_ns) for row in spot_rows] == [
            ("NIFTY", cutoff + 1), ("BANKNIFTY", cutoff - 1),
        ]
    assert sampler._history_pruned_option_rows == 1
    assert sampler._history_pruned_spot_rows == 1
    assert sampler._history_prune_error is None
    engine.dispose()



def test_projection_page_ack_requires_real_sql_commit_and_preserves_source_identity(monkeypatch):
    from dataclasses import replace
    from threading import Event
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    stamps = [now_ns - 2_000_000_000, now_ns - 1_000_000_000, now_ns]
    quotes = tuple(
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", stamp,
                    100.0 + index, 99.5 + index, 100.5 + index, 12000 + index,
                    100 + index, "projection-ce", oi_timestamp_ns=stamp)
        for index, stamp in enumerate(stamps)
    )
    ack = Event()
    source.quotes = quotes[-1:]
    source.projection_batch = lambda: (ack, quotes)

    def acknowledge(identity):
        assert identity is ack
        # Query on a new session: acknowledgment must follow the real commit.
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 3
        ack.set()

    source.acknowledge_projection = acknowledge
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns, clock_datetime=lambda: now,
        history_session_factory=Session,
        quote_enricher=lambda items, sampled: tuple(
            replace(q, broker_iv=0.1425, iv_source="ANGEL_ONE", iv_timestamp_ns=sampled)
            for q in items
        ),
    )
    sampler._history_loaded = True
    monkeypatch.setattr(sampler, "_prune_durable_history", lambda _now: None)
    fail = [True]

    def fail_insert(conn, cursor, statement, parameters, context, executemany):
        if fail[0] and statement.lstrip().upper().startswith("INSERT"):
            raise OSError("injected storage outage")

    event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        sampler.sample_once()
        assert not ack.is_set()
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 0
        fail[0] = False
        sampler.sample_once()
        assert ack.is_set()
        with Session() as db:
            rows = db.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns).all()
            assert [r.source_timestamp_ns for r in rows] == stamps
            assert [r.ltp for r in rows] == [100.0, 101.0, 102.0]
            assert [r.iv for r in rows] == [None, None, 14.25]
        # Simulate a committed page replay after a lost checkpoint acknowledgement.
        ack.clear()
        sampler.sample_once()
        assert ack.is_set()
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 3
    finally:
        event.remove(engine, "before_cursor_execute", fail_insert)
        engine.dispose()


def test_large_projection_and_outage_backlog_commit_in_bounded_cycles(monkeypatch):
    from dataclasses import replace
    from threading import Event
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine, autoflush=False)
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    quotes = tuple(
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns - 1535 + index,
                    100.0, 99.5, 100.5, 12000 + index, 100 + index,
                    "projection-ce", oi_timestamp_ns=now_ns - 1535 + index)
        for index in range(1536)
    )
    ack = Event()
    source.quotes = quotes[-1:]
    source.projection_batch = lambda: None if ack.is_set() else (ack, quotes)
    committed_sizes = []

    def acknowledge(identity):
        assert identity is ack
        with Session() as db:
            assert db.query(IVOptionObservation).filter_by(token="projection-ce").count() == 1536
            committed_sizes.append(db.query(IVOptionObservation).count())
        ack.set()

    source.acknowledge_projection = acknowledge
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns, clock_datetime=lambda: now,
        history_session_factory=Session,
        quote_enricher=lambda items, sampled: tuple(
            replace(q, broker_iv=0.1425, iv_source="ANGEL_ONE", iv_timestamp_ns=sampled)
            for q in items
        ),
    )
    sampler._history_loaded = True
    monkeypatch.setattr(sampler, "_prune_durable_history", lambda _now: None)
    # Seed previously failed writes, all of which predate the current page.
    for index in range(2500):
        stamp = now_ns - 10000 + index
        sample = OptionMetricSample(
            token="old-ce", underlying="NIFTY", expiry="2026-11-12",
            strike=21950, option_type="CE", sampled_at_ns=now_ns,
            source_timestamp_ns=stamp, spot_timestamp_ns=now_ns,
            spot_price=21950, oi=1, mark=100.0, ltp=100.0, iv=None, iv_input=None,
        )
        sampler._pending_history[(sample.token, stamp)] = sample
    fail = [True]

    def fail_insert(conn, cursor, statement, parameters, context, executemany):
        if fail[0] and statement.lstrip().upper().startswith("INSERT"):
            raise OSError("injected storage outage")

    event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        result = sampler.sample_once()
        assert not ack.is_set()
        assert result["history_persistence_pending_count"] == 4036
        assert result["history_persistence_batch_size"] == 2048
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 0
        fail[0] = False
        result = sampler.sample_once()
        assert ack.is_set()
        assert committed_sizes == [2048]
        assert result["cadence_seconds"] == 1
        assert result["history_persistence_pending_count"] == 1988
        assert result["history_persistence_dropped_count"] == 0
        assert result["live_samples"][0].source_timestamp_ns == now_ns
        result = sampler.sample_once()
        assert result["history_persistence_pending_count"] == 0
        assert result["history_persistence_dropped_count"] == 0
        assert result["history_persistence_batch_size"] == 1988
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 4036
            rows = db.query(IVOptionObservation).filter_by(token="projection-ce").order_by(
                IVOptionObservation.source_timestamp_ns).all()
            assert [row.source_timestamp_ns for row in rows] == [q.timestamp_ns for q in quotes]
            assert all(row.iv is None for row in rows[:-1])
            assert rows[-1].iv == 14.25
    finally:
        event.remove(engine, "before_cursor_execute", fail_insert)
        engine.dispose()


def test_roster_restore_seeks_only_selected_identities_and_incremental_retained_history():
    from types import SimpleNamespace
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://", poolclass=StaticPool,
                           connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine)
    now_ns = 1_800_000_000_000_000_000
    expiry = "2026-11-12"
    def row(token, ago, strike, side="CE", selected_expiry=expiry):
        stamp = now_ns - ago * 1_000_000_000
        return IVOptionObservation(token=token, underlying="NIFTY", expiry=selected_expiry,
            strike=strike, option_type=side, source_timestamp_ns=stamp, spot_timestamp_ns=stamp,
            sampled_at_ns=stamp, oi=10000 + ago, oi_timestamp_ns=stamp, iv_source="DISABLED")
    with Session() as session:
        session.add_all([row("retained", i, 21950) for i in range(1, 21)]
                        + [row("entering", i, 22000) for i in range(1, 21)]
                        + [row("retired", i, 21900) for i in range(1, 21)]
                        + [row("retained", 0, 99999), row("entering", 0, 22000, "PE")]
                        + [row("old-display", 1000, 22050)])
        session.commit()
    def contract(token, strike):
        return SimpleNamespace(token=token, strike=strike, option_type="CE")
    source = QuoteSource()
    source._universe = SimpleNamespace(underlying="NIFTY", expiry=expiry, contracts=(
        contract("retained", 21950), contract("entering", 22000), contract("old-display", 22050)))
    previous = IVOneSecondSampler(quote_source=source, spot_provider=lambda: None,
        clock_ns=lambda: now_ns, config=ScannerConfig("NIFTY", "WEEKLY", .8, -.8),
        history_seconds=10)
    retained = OptionMetricSample("retained", "NIFTY", expiry, 21950, "CE", now_ns,
        now_ns - 3_000_000_000, now_ns, 21950, 123, 100, 100, None, None)
    previous._history["retained"].append(retained)
    current = IVOneSecondSampler(quote_source=source, spot_provider=lambda: None,
        clock_ns=lambda: now_ns, config=ScannerConfig("NIFTY", "WEEKLY", .8, -.8),
        history_session_factory=Session, history_seconds=10)
    assert current.inherit_history(previous, source._universe) == 1

    loaded = []
    @event.listens_for(Session.class_, "loaded_as_persistent")
    def observed(session, instance):
        if isinstance(instance, IVOptionObservation):
            loaded.append((instance.token, instance.source_timestamp_ns))
    try:
        assert current._restore_history(now_ns) == 12
        assert {token for token, _ in loaded} == {"retained", "entering", "old-display"}
        assert [sample.source_timestamp_ns for sample in current.history_snapshot("retained")] == [
            now_ns - 3_000_000_000, now_ns - 2_000_000_000, now_ns - 1_000_000_000]
        assert len(current.history_snapshot("entering")) == 10
        assert current.history_snapshot("retired") == ()
        assert current.history_snapshot("old-display") == ()
        assert current._last_display["old-display"].source_timestamp_ns == now_ns - 1_000_000_000_000
        assert current._last_display["retained"].strike == 21950
        assert current._last_display["entering"].option_type == "CE"
        assert not current._latest
        assert current.snapshot()["history_restore_rows"] == 12
    finally:
        event.remove(Session.class_, "loaded_as_persistent", observed)
        engine.dispose()


def test_handover_carries_lifetime_diagnostics_and_retired_pending_without_live_rows():
    from types import SimpleNamespace
    now_ns = 1_800_000_000_000_000_000
    previous = _sampler(QuoteSource(), lambda: now_ns)
    previous._sample_deadline_misses = 17
    previous._history_persisted_count = 50
    previous._history_persistence_dropped_count = 2
    previous._max_sample_duration_ms = 2120
    previous._last_history_prune_ns = now_ns - 1_000_000_000
    old = OptionMetricSample("retired", "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        now_ns - 800_000_000_000, now_ns, 21950, 123, 100, 100, None, None)
    previous._pending_history[(old.token, old.source_timestamp_ns)] = old
    source = QuoteSource()
    source._universe = SimpleNamespace(underlying="NIFTY", expiry="2026-11-19",
        contracts=(SimpleNamespace(token="new", strike=22000, option_type="CE"),))
    current = _sampler(source, lambda: now_ns)
    assert current.inherit_history(previous, source._universe) == 0
    snapshot = current.snapshot()
    assert snapshot["sampler_generation"] == 2
    assert snapshot["sample_count"] == 0
    assert snapshot["sample_timing"]["deadline_misses"] == 17
    assert snapshot["sample_timing"]["max_duration_ms"] == 2120
    assert snapshot["history_persisted_count"] == 50
    assert snapshot["history_persistence_dropped_count"] == 2
    assert snapshot["history_persistence_pending_count"] == 1
    assert current._pending_history[(old.token, old.source_timestamp_ns)] is old
    assert current.history_snapshot("retired") == ()
    assert not current._last_source_timestamp


def test_oi_reference_matches_previous_selection_without_full_history_copy():
    from collections import deque
    now_ns = 1_800_000_000_000_000_000
    sampler = _sampler(QuoteSource(), lambda: now_ns)
    rows = [
        OptionMetricSample("x", "NIFTY", "2026-11-12", 21950, "CE", now_ns,
            now_ns - seconds * 1_000_000_000, now_ns, 21950,
            None if seconds in (300, 301) else seconds, 100, 100, None, None)
        for seconds in range(1000, -1, -1)
    ]
    sampler._history["x"] = deque(rows)
    for lookback in (0, 5, 300, 500, 1500):
        target = now_ns - lookback * 1_000_000_000
        candidates = [row for row in rows if target - 60_000_000_000 <= row.source_timestamp_ns <= target
                      and row.oi is not None]
        expected = max(candidates, key=lambda row: row.source_timestamp_ns) if candidates else None
        assert sampler.oi_reference("x", lookback_seconds=lookback) is expected


def test_background_sampler_does_not_build_unused_snapshot_but_manual_sample_does(monkeypatch):
    from datetime import datetime
    now_ns = 1_800_000_000_000_000_000
    source = QuoteSource()
    sampler = _sampler(source, lambda: now_ns)
    snapshots = []
    original = sampler.snapshot
    def observed():
        snapshots.append(True)
        return original()
    monkeypatch.setattr(sampler, "snapshot", observed)
    original_cycle = sampler._sample_once_serialized
    def cycle(**kwargs):
        result = original_cycle(**kwargs)
        sampler._stop.set()
        return result
    monkeypatch.setattr(sampler, "_sample_once_serialized", cycle)
    sampler._run()
    assert snapshots == []
    assert sampler.sample_once()["sample_count"] == 0
    assert snapshots == [True]


def test_retired_pending_history_retry_cannot_advance_new_live_cursor(monkeypatch):
    from types import SimpleNamespace
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source._universe = SimpleNamespace(underlying="NIFTY", expiry="2026-11-19",
        contracts=(SimpleNamespace(token="reused", strike=22000, option_type="CE"),))
    previous = _sampler(QuoteSource(), lambda: now_ns)
    old = OptionMetricSample("reused", "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        now_ns - 1, now_ns, 21950, 123, 100, 100, None, None)
    previous._pending_history[(old.token, old.source_timestamp_ns)] = old
    current = IVOneSecondSampler(quote_source=source, spot_provider=lambda: SpotSnapshot(22000, now_ns),
        clock_ns=lambda: now_ns, config=ScannerConfig("NIFTY", "WEEKLY", .8, -.8),
        history_session_factory=lambda: None)
    current.inherit_history(previous, source._universe)
    current._history_loaded = True
    persisted = []
    monkeypatch.setattr(current, "_persist_history", lambda samples: persisted.extend(samples))
    monkeypatch.setattr(current, "_prune_durable_history", lambda *_: None)
    result = current.sample_once(now_ns=now_ns, now=now)
    assert persisted == [old]
    assert result["history_persistence_pending_count"] == 0
    assert not current._last_source_timestamp
    assert not current._latest
    assert current.history_snapshot("reused") == ()


@pytest.mark.parametrize("selected_roster", [False, True])
def test_rest_captures_are_display_only_and_cannot_poison_exchange_cursor(selected_roster):
    from sqlalchemy import create_engine, text
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[IVOptionObservation.__table__])
    Session = sessionmaker(bind=engine)
    now_ns = 1_800_000_000_000_000_000
    expiry = "2026-11-12"
    def row(token, stamp, kind, capture, source="ANGEL_ONE", iv=12.0, oi_stamp=None):
        return IVOptionObservation(token=token, underlying="NIFTY", expiry=expiry,
            strike=21950, option_type="CE", source_timestamp_ns=stamp,
            spot_timestamp_ns=stamp, spot_price=21950, sampled_at_ns=stamp,
            iv=iv, iv_source=source, iv_timestamp_ns=capture, oi=1000,
            oi_timestamp_ns=oi_stamp, observation_kind=kind)
    with Session() as db:
        db.add_all([
            row("ce", now_ns-20, "WS_QUOTE", now_ns-30, oi_stamp=now_ns-20),
            row("ce", now_ns-5, "REST_SNAPSHOT", now_ns-5),
            row("legacy", now_ns-4, "WS_QUOTE", now_ns-4),
            row("missing", now_ns-9, "WS_QUOTE", None),
            row("invalid", now_ns-9, "WS_QUOTE", now_ns-10, iv=501.0),
            row("future", now_ns-9, "WS_QUOTE", now_ns+1),
            row("model", now_ns-9, "WS_QUOTE", now_ns-10, source="LOCAL_MODEL"),
        ])
        db.commit()
        # Simulate ambiguous pre-migration REST provenance (NULL kind).
        db.execute(text("UPDATE iv_option_observations SET observation_kind=NULL WHERE token='legacy'"))
        db.commit()
    source = QuoteSource()
    if selected_roster:
        from types import SimpleNamespace
        source._universe = SimpleNamespace(expiry=expiry, contracts=tuple(
            SimpleNamespace(token=token, strike=21950, option_type="CE")
            for token in ("ce", "legacy", "missing", "invalid", "future", "model")))
    sampler = IVOneSecondSampler(quote_source=source, spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        history_session_factory=Session, clock_ns=lambda: now_ns)
    assert sampler._restore_history(now_ns) == 5
    assert sampler._last_display["ce"].source_timestamp_ns == now_ns-5
    assert sampler._last_source_timestamp["ce"] == now_ns-20
    assert "legacy" not in sampler._last_source_timestamp
    assert sampler.history_snapshot("legacy") == ()
    assert [item.source_timestamp_ns for item in sampler.history_snapshot("ce")] == [now_ns-20]
    for token in ("missing", "invalid", "future", "model"):
        item = sampler.history_snapshot(token)[0]
        assert item.iv is item.iv_timestamp_ns is item.iv_input is item.iv_source is None
    source.quotes = (OptionQuote("NIFTY", expiry, 21950, "CE", now_ns-10,
        100.0, 99.0, 101.0, 1200, 20, "ce", oi_timestamp_ns=now_ns-10,
        broker_iv=.13, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns-3),)
    result = sampler.sample_once(now_ns=now_ns, spot=SpotSnapshot(21950, now_ns),
        now=datetime(2026,11,6,10,0,tzinfo=ZoneInfo("Asia/Kolkata")))
    assert result["live_samples"][0].source_timestamp_ns == now_ns-10
    assert result["live_samples"][0].iv == 13.0
    engine.dispose()


def test_projection_commit_before_lost_ack_survives_sampler_recreation(tmp_path, monkeypatch):
    """Real file-backed SQL transaction; no claim of a killed OS process."""
    from threading import Event
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation

    url = "sqlite:///" + str(tmp_path / "iv-history.sqlite3")
    engine = create_engine(url)
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__])
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    stamps = (now_ns - 2_000_000_000, now_ns - 1_000_000_000, now_ns)
    quotes = tuple(
        OptionQuote("NIFTY", "2026-11-12", 21950, "CE", stamp,
                    100.0 + i, 99.5 + i, 100.5 + i, 12000 + i,
                    100 + i, "recreated-projection-ce", oi_timestamp_ns=stamp)
        for i, stamp in enumerate(stamps)
    )

    def build(db_engine, acknowledge):
        session_factory = sessionmaker(bind=db_engine, autoflush=False)
        source = QuoteSource()
        source.quotes = quotes[-1:]
        receipt = Event()
        source.projection_batch = lambda: (receipt, quotes)
        source.acknowledge_projection = lambda identity: acknowledge(identity, receipt, session_factory)
        sampler = IVOneSecondSampler(
            quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
            config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
            clock_ns=lambda: now_ns, clock_datetime=lambda: now,
            history_session_factory=session_factory,
        )
        monkeypatch.setattr(sampler, "_prune_durable_history", lambda _now: None)
        return sampler, receipt, session_factory

    def lost_ack(identity, receipt, session_factory):
        assert identity is receipt
        with session_factory() as db:
            assert db.query(IVOptionObservation).count() == 3
        raise OSError("injected loss after SQL commit, before ACK")

    def acknowledged(identity, receipt, session_factory):
        assert identity is receipt
        with session_factory() as db:
            assert db.query(IVOptionObservation).count() == 3
        receipt.set()

    try:
        first, receipt, Session = build(engine, lost_ack)
        first.sample_once()
        assert not receipt.is_set()
        with Session() as db:
            assert db.query(IVOptionObservation).count() == 3
    finally:
        engine.dispose()

    # Discard all sampler state and reopen the durable history database.
    engine = create_engine(url)
    try:
        second, receipt, Session = build(engine, acknowledged)
        second.sample_once()
        assert receipt.is_set()
        with Session() as db:
            rows = db.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns).all()
            assert [r.source_timestamp_ns for r in rows] == list(stamps)
            assert [r.ltp for r in rows] == [100.0, 101.0, 102.0]
    finally:
        engine.dispose()


def test_signal_change_notification_ignores_resample_clock_and_detects_native_updates():
    from dataclasses import replace
    source=QuoteSource()
    sampler=_sampler(source,lambda:100)
    calls=[]
    sampler._on_signal_change=lambda owner:calls.append(owner)
    row=OptionMetricSample(token="ce",underlying="NIFTY",expiry="2026-11-12",
        strike=21950,option_type="CE",sampled_at_ns=100,source_timestamp_ns=90,
        spot_timestamp_ns=80,spot_price=21950,oi=100,mark=10,ltp=10,iv=12,
        iv_input="BROKER_NATIVE",bid=9,ask=11,volume=10,
        oi_timestamp_ns=90,iv_source="ANGEL_ONE",iv_timestamp_ns=90)
    sampler._latest={"ce":row}
    sampler._notify_signal_change()
    sampler._latest={"ce":replace(row,sampled_at_ns=101)}
    sampler._notify_signal_change()
    assert calls==[sampler]
    sampler._latest={"ce":replace(row,iv_timestamp_ns=99)}
    sampler._notify_signal_change()
    assert calls==[sampler,sampler]


def test_history_prune_batches_are_paced_and_scoped(tmp_path, monkeypatch):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation
    from app.models.iv_spot_observation import IVSpotObservation

    engine = create_engine("sqlite:///" + str(tmp_path / "history.sqlite"))
    Base.metadata.create_all(bind=engine, tables=[
        IVOptionObservation.__table__, IVSpotObservation.__table__])
    Session = sessionmaker(bind=engine)
    now_ns = 1_800_000_000_000_000_000
    cutoff = now_ns - 600_000_000_000
    try:
        with Session.begin() as db:
            for index, (symbol, stamp) in enumerate([
                ("NIFTY", cutoff-3), ("NIFTY", cutoff-2), ("NIFTY", cutoff-1),
                ("NIFTY", cutoff), ("BANKNIFTY", cutoff-3),
            ]):
                db.add(IVOptionObservation(token=f"ce-{index}", underlying=symbol,
                    expiry="2026-11-12", strike=22000, option_type="CE",
                    source_timestamp_ns=stamp, spot_timestamp_ns=stamp, sampled_at_ns=stamp,
                    iv_source="DISABLED"))
                db.add(IVSpotObservation(underlying=symbol, source_timestamp_ns=stamp,
                    price=22000, received_at_ns=stamp))
        sampler = IVOneSecondSampler(quote_source=QuoteSource(), spot_provider=lambda: None,
                                     history_session_factory=Session)
        monkeypatch.setattr(sampler, "HISTORY_PRUNE_BATCH_SIZE", 2)
        sampler._prune_durable_history(now_ns)
        assert sampler._history_pruned_option_rows == 2
        assert sampler._history_pruned_spot_rows == 2
        assert sampler._history_prune_backlog
        sampler._prune_durable_history(now_ns + 1_000_000_000)
        assert sampler._history_pruned_option_rows == 2
        # Refill at the moving cutoff: a recent row stays outside retention.
        with Session.begin() as db:
            db.add(IVSpotObservation(underlying="NIFTY", source_timestamp_ns=now_ns,
                                     price=22000, received_at_ns=now_ns))
        sampler._prune_durable_history(now_ns + 5_000_000_000)
        assert sampler._history_pruned_option_rows == 4
        assert sampler._history_pruned_spot_rows == 4
        sampler._prune_durable_history(now_ns + 10_000_000_000)
        assert not sampler._history_prune_backlog
        with Session() as db:
            assert [row.underlying for row in db.query(IVOptionObservation).all()] == ["BANKNIFTY"]
            assert {(row.underlying, row.source_timestamp_ns) for row in db.query(IVSpotObservation)} == {
                ("NIFTY", now_ns), ("BANKNIFTY", cutoff-3)}
    finally:
        engine.dispose()


def test_non_projection_history_retry_backlog_is_bounded(monkeypatch):
    now_ns = 1_800_000_000_000_000_000
    source = QuoteSource()
    sampler = _sampler(source, lambda: now_ns)
    sampler.history_session_factory = lambda: None
    sampler._history_loaded = True
    monkeypatch.setattr(sampler, "HISTORY_WRITE_BATCH_SIZE", 2)
    source.quotes = (OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 12000, 100, "current-ce"),)
    for index in range(5):
        stamp = now_ns - 10 + index
        sample = OptionMetricSample(token="old-ce", underlying="NIFTY",
            expiry="2026-11-12", strike=21950, option_type="CE",
            sampled_at_ns=now_ns, source_timestamp_ns=stamp, spot_timestamp_ns=now_ns,
            spot_price=21950, oi=1, mark=100, ltp=100, iv=None, iv_input=None)
        sampler._pending_history[(sample.token, stamp)] = sample
    writes = []
    monkeypatch.setattr(sampler, "_persist_history", lambda rows: writes.append(tuple(rows)))
    monkeypatch.setattr(sampler, "_prune_durable_history", lambda now: None)
    result = sampler.sample_once(now_ns=now_ns, now=datetime(2026, 11, 6, 10, tzinfo=ZoneInfo('Asia/Kolkata')),
                                 spot=SpotSnapshot(21950, now_ns))
    assert len(writes[0]) == 2
    assert result["history_persistence_pending_count"] >= 3
    assert result["history_persistence_dropped_count"] == 0
    assert "write" in result["sample_timing"]["history_stage_max_ms"]



def test_batched_delayed_history_merge_preserves_order_identity_and_window():
    from collections import deque
    from dataclasses import replace

    now_ns = 1_800_000_000_000_000_000
    sampler = _sampler(QuoteSource(), lambda: now_ns)
    sampler.history_limit = 5
    base = OptionMetricSample("ce", "NIFTY", "2026-11-12", 21950, "CE",
        now_ns, now_ns, now_ns, 21950, 100, 10, 10, None, None)
    def row(token, seconds, oi):
        return replace(base, token=token, source_timestamp_ns=now_ns + seconds * 10**9, oi=oi)
    existing = [row("ce", -6, 1), row("ce", -4, 2), row("ce", -2, 3)]
    sampler._history["ce"] = deque(existing)
    sampler._history_source_ids["ce"] = {sample.source_timestamp_ns for sample in existing}
    arrivals = [
        row("ce", -7, 4), row("ce", -5, 5), row("ce", -4, 999),
        row("pe", -3, 6), row("ce", -3, 7), row("ce", -1, 8),
        row("ce", 0, 9), row("pe", 0, 10),
    ]
    pending = sorted(((sample.token, sample) for sample in arrivals),
                     key=lambda pair: (pair[1].source_timestamp_ns, pair[0]))
    with sampler._lock:
        sampler._merge_pending_history_locked(pending, now_ns)
    merged = sampler.history_snapshot("ce")
    assert [sample.oi for sample in merged] == [2, 7, 3, 8, 9]
    assert [sample.oi for sample in sampler.history_snapshot("pe")] == [6, 10]
    for token in ("ce", "pe"):
        stamps = [sample.source_timestamp_ns for sample in sampler.history_snapshot(token)]
        assert stamps == sorted(set(stamps))
        assert sampler._history_source_ids[token] == set(stamps)
    assert not sampler._pending_history
    assert not sampler._latest


def test_empty_retention_probe_avoids_sqlite_writer_lock(tmp_path):
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    from app.models.iv_option_observation import IVOptionObservation
    from app.models.iv_spot_observation import IVSpotObservation

    engine = create_engine("sqlite:///" + str(tmp_path / "empty-prune.sqlite"))
    Base.metadata.create_all(bind=engine, tables=[IVOptionObservation.__table__, IVSpotObservation.__table__])
    Session = sessionmaker(bind=engine)
    now_ns = 1_800_000_000_000_000_000
    sampler = IVOneSecondSampler(quote_source=QuoteSource(),
        spot_provider=lambda: None, history_session_factory=Session)
    statements = []
    @event.listens_for(engine, "before_cursor_execute")
    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement.strip().upper())
    try:
        sampler._prune_durable_history(now_ns)
        assert len([s for s in statements if s.startswith("SELECT")]) == 2
        assert not any(s.startswith(("DELETE", "UPDATE", "INSERT")) for s in statements)
        assert sampler._last_history_prune_ns == now_ns
        assert not sampler._history_prune_backlog
        assert sampler._history_prune_error is None
    finally:
        event.remove(engine, "before_cursor_execute", capture)
        engine.dispose()


def test_signal_wakeup_tracks_receipt_and_momentum_and_retries_transient_callback():
    from dataclasses import replace
    sampler = _sampler(QuoteSource(), lambda: 100)
    calls = []
    def wake(owner):
        calls.append(owner)
        if len(calls) == 1:
            raise RuntimeError("transient callback failure")
    sampler._on_signal_change = wake
    row = OptionMetricSample(token="ce", underlying="NIFTY", expiry="2026-11-12",
        strike=21950, option_type="CE", sampled_at_ns=100, source_timestamp_ns=90,
        spot_timestamp_ns=80, spot_price=21950, oi=100, mark=10, ltp=10, iv=12,
        iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE", iv_timestamp_ns=90)
    sampler._latest = {"ce": row}
    sampler._notify_signal_change()
    sampler._notify_signal_change()
    sampler._notify_signal_change()
    assert len(calls) == 2
    for changed in (replace(row, native_iv_capture_digest="a" * 64),
                    replace(row, native_iv_capture_digest="a" * 64, iv_change_since_prev=0.1),
                    replace(row, native_iv_capture_digest="a" * 64, iv_change_since_prev=0.1,
                            iv_interval_seconds=30.0)):
        sampler._latest = {"ce": changed}
        sampler._notify_signal_change()
        sampler._notify_signal_change()
    assert len(calls) == 5


def test_superseded_projection_ack_is_visible_without_losing_committed_rows(monkeypatch):
    from threading import Event
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote("NIFTY", "2026-11-12", 21950, "CE", now_ns,
                                 100.0, 99.5, 100.5, 12000, 100, "ce"),)
    ack = Event()
    source.projection_batch = lambda: (ack, source.quotes)
    source.acknowledge_projection = lambda identity: False
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns, clock_datetime=lambda: now,
        history_session_factory=lambda: None,
    )
    sampler._history_loaded = True
    writes = []
    monkeypatch.setattr(sampler, "_persist_history", lambda items: writes.extend(items) or len(items))
    monkeypatch.setattr(sampler, "_prune_durable_history", lambda _now: None)
    status = sampler.sample_once()
    assert len(writes) == 1
    assert not ack.is_set()
    assert status["history_persistence_pending_count"] == 0
    assert status["history_persistence_error"] == "IV_PROJECTION_ACK_SUPERSEDED"
    progress = status["history_persistence_progress"]
    assert progress["last_nonempty_durable_batch_rows"] == 1
    assert progress["last_nonempty_durable_batch_at_ns"] == now_ns
    assert progress["last_nonempty_durable_batch_destination"] == "SQL_COMMITTED"
    assert progress["projection_ack_rejections"] == 1
