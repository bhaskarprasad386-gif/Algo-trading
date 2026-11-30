from datetime import datetime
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
    assert stale_metric["iv_live"] is False
    assert stale_metric["iv_status"] == "LAST"
    assert stale_metric["iv"] == 14.25
    assert stale_result["iv_live_count"] == 0


def test_sampler_accepts_new_oi_event_when_quote_timestamp_is_unchanged():
    from dataclasses import replace

    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    first = OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 100, "same-quote-time",
        oi_timestamp_ns=now_ns, received_at_wall_ns=now_ns,
    )
    source.quotes = (first,)
    sampler = _sampler(source, lambda: now_ns)
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))

    updated = replace(first, oi=9400, oi_timestamp_ns=now_ns + 8_000_000_000)
    source.quotes = (updated,)
    result = sampler.sample_once(
        now_ns=now_ns + 8_000_000_000, now=now,
        spot=SpotSnapshot(21950, now_ns + 8_000_000_000),
    )
    assert result["sample_count"] == 1
    assert result["live_samples"][0].oi == 9400
    assert result["live_samples"][0].source_timestamp_ns == now_ns
    assert result["live_samples"][0].oi_timestamp_ns == now_ns + 8_000_000_000
    assert result["live_metrics"][0]["oi_change_1s"] is None
    assert result["live_metrics"][0]["oi_change"] == -600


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


def test_one_second_sampler_fails_closed_without_fresh_spot():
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
    assert result["reason"] == "fresh spot snapshot unavailable"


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


def test_sampler_continues_using_valid_spot_without_fixed_age_cutoff():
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


def test_sampler_accepts_valid_spot_without_fixed_age_cutoff():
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
        spot=SpotSnapshot(21950.0, now_ns, now_ns + 5_100_000_000),
    )
    assert beyond_limit["sample_count"] == 1
    assert beyond_limit["status"] == "LIVE"


def test_sampler_accepts_old_source_spot_when_timestamps_are_valid():
    now_ns = 1_800_000_000_000_000_000
    now = datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 10, "receive-time-ce",
    ),)
    sampler = _sampler(source, lambda: now_ns)
    # Receive/source age is diagnostic only; valid, non-future source data
    # must not be discarded by an arbitrary five-second eligibility window.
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


def test_sampler_persists_and_restores_multiple_oi_events_for_one_quote_timestamp():
    from dataclasses import replace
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
    first = OptionQuote(
        "NIFTY", "2026-11-12", 21950, "CE", now_ns,
        100.0, 99.5, 100.5, 10000, 100, "oi-same-quote",
        oi_timestamp_ns=now_ns,
    )
    source.quotes = (first,)
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(21950, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns, history_session_factory=Session,
    )
    sampler.sample_once(now_ns=now_ns, now=now, spot=SpotSnapshot(21950, now_ns))

    second_oi_ns = now_ns + 7_000_000_000
    source.quotes = (replace(first, oi=9400, oi_timestamp_ns=second_oi_ns, received_at_wall_ns=second_oi_ns),)
    sampler.sample_once(
        now_ns=second_oi_ns, now=now,
        spot=SpotSnapshot(21950, second_oi_ns),
    )
    # Angel One may provide no separate OI source timestamp. A second
    # broker callback with the same quote/OI clocks still has a distinct
    # local receive identity and must survive durable storage.
    third_receive_ns = second_oi_ns + 1_000_000_000
    source.quotes = (replace(
        first, oi=9300, oi_timestamp_ns=second_oi_ns,
        received_at_wall_ns=third_receive_ns,
    ),)
    sampler.sample_once(
        now_ns=third_receive_ns, now=now,
        spot=SpotSnapshot(21950, third_receive_ns),
    )
    with Session() as session:
        rows = session.query(IVOptionObservation).order_by(
            IVOptionObservation.received_at_wall_ns.asc(),
        ).all()
        assert len(rows) == 3
        assert [row.source_timestamp_ns for row in rows] == [now_ns] * 3
        assert [row.oi_timestamp_ns for row in rows] == [now_ns, second_oi_ns, second_oi_ns]
        assert [row.event_timestamp_ns for row in rows] == [now_ns, second_oi_ns, second_oi_ns]
        assert [row.received_at_wall_ns for row in rows] == [now_ns, second_oi_ns, third_receive_ns]

    restarted = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: SpotSnapshot(21950, third_receive_ns + 1_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: third_receive_ns + 1_000_000_000,
        history_session_factory=Session,
    )
    restarted.sample_once(
        now_ns=third_receive_ns + 1_000_000_000, now=now,
        spot=SpotSnapshot(21950, third_receive_ns + 1_000_000_000),
    )
    restored = restarted.history_snapshot("oi-same-quote")
    assert len(restored) == 3
    assert [item.oi_timestamp_ns for item in restored] == [now_ns, second_oi_ns, second_oi_ns]
    assert restarted._last_display["oi-same-quote"].oi == 9300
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


def test_sampler_restore_bounds_repeated_receive_events_per_contract():
    from sqlalchemy import create_engine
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
    source_ns = now_ns - 1_000_000_000
    with Session() as db:
        for index, oi in enumerate((10000, 9900, 9800, 9700), start=1):
            db.add(IVOptionObservation(
                token="restore-repeated-ce", underlying="NIFTY",
                expiry="2026-11-12", strike=21950.0, option_type="CE",
                source_timestamp_ns=source_ns, spot_timestamp_ns=source_ns,
                sampled_at_ns=source_ns, received_at_wall_ns=now_ns - (5-index)*1_000_000,
                oi=oi, oi_timestamp_ns=source_ns, iv_source="DISABLED",
            ))
        db.commit()

    sampler = IVOneSecondSampler(
        quote_source=QuoteSource(),
        spot_provider=lambda: None,
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=Session,
        history_seconds=2,
    )

    loaded = sampler._restore_history(now_ns)

    history = sampler.history_snapshot("restore-repeated-ce")
    assert loaded == 4
    assert len(history) == 2
    assert [item.oi for item in history] == [9800, 9700]
    assert [item.received_at_wall_ns for item in history] == [
        now_ns - 2_000_000, now_ns - 1_000_000,
    ]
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
            previous._pending_history[("shared-ce", now_ns, now_ns)] = sample
            previous._last_source_timestamp["shared-ce"] = now_ns
        assert not finished.wait(timeout=0.05)

    worker.join(timeout=2)
    assert not worker.is_alive()
    assert result == [1]
    assert current.history_snapshot("shared-ce") == (sample,)
    assert current._last_source_timestamp["shared-ce"] == now_ns
    assert current._pending_history[("shared-ce", now_ns, now_ns)] == sample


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
    ingestion = result["oi_ingestion"]
    assert ingestion["observed_oi_events"] == 3
    assert ingestion["accepted_oi_events"] == 3
    assert ingestion["duplicate_oi_events"] == 0
    assert [item["oi"] for item in ingestion["trace"]] == [9000, 9500, 10000]
    assert all(item["status"] == "ACCEPTED" for item in ingestion["trace"])

    # Re-reading the same event window must not duplicate history or invent deltas.
    repeated = sampler.sample_once(
        now_ns=now_ns + 1_000_000_000,
        now=now + timedelta(seconds=1),
        spot=SpotSnapshot(21950, now_ns + 1_000_000_000),
    )
    assert len(sampler.history_snapshot("history-ce")) == 3
    assert repeated["live_metrics"][0]["ltp_change_1s"] is None
    assert repeated["live_metrics"][0]["oi_change_1s"] is None
    assert repeated["oi_ingestion"]["observed_oi_events"] == 6
    assert repeated["oi_ingestion"]["accepted_oi_events"] == 3
    assert repeated["oi_ingestion"]["duplicate_oi_events"] == 3
    assert len(repeated["oi_ingestion"]["trace"]) == 3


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
        for underlying, token, timestamp in (
            ("NIFTY", "old-nifty", cutoff - 1),
            ("NIFTY", "boundary-nifty", cutoff),
            ("BANKNIFTY", "old-bank", cutoff - 1),
        ):
            db.add(IVOptionObservation(
                token=token, underlying=underlying, expiry="2026-11-12",
                strike=22000.0, option_type="CE", source_timestamp_ns=timestamp,
                spot_timestamp_ns=timestamp, spot_price=22000.0,
                sampled_at_ns=timestamp, iv_source="DISABLED",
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
        assert {row.token for row in option_rows} == {"boundary-nifty", "old-bank"}
        assert [(row.underlying, row.source_timestamp_ns) for row in spot_rows] == [
            ("NIFTY", cutoff + 1), ("BANKNIFTY", cutoff - 1),
        ]
    assert sampler._history_pruned_option_rows == 1
    assert sampler._history_pruned_spot_rows == 1
    assert sampler._history_prune_error is None
    engine.dispose()

def test_sampler_restore_deduplicates_exact_live_callback_after_restart():
    from sqlalchemy import create_engine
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
    source_ns = now_ns - 1_000_000_000
    receive_ns = now_ns - 500_000_000
    with Session() as db:
        db.add(IVOptionObservation(
            token="restore-live-duplicate", underlying="NIFTY",
            expiry="2026-11-12", strike=21950.0, option_type="CE",
            source_timestamp_ns=source_ns, spot_timestamp_ns=source_ns,
            spot_price=21950.0, sampled_at_ns=receive_ns,
            received_at_wall_ns=receive_ns, oi=10000,
            oi_timestamp_ns=source_ns, iv_source="DISABLED",
        ))
        db.commit()

    source = QuoteSource()
    source.quotes = (OptionQuote(
        "NIFTY", "2026-11-12", 21950.0, "CE", source_ns,
        100.0, 99.5, 100.5, 10000, 100, "restore-live-duplicate",
        oi_timestamp_ns=source_ns, received_at_wall_ns=receive_ns,
    ),)
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(21950.0, now_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ns,
        history_session_factory=Session,
        history_seconds=600,
    )

    result = sampler.sample_once(
        now_ns=now_ns,
        now=datetime(2026, 11, 6, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        spot=SpotSnapshot(21950.0, now_ns),
    )

    history = sampler.history_snapshot("restore-live-duplicate")
    assert result["history_samples_by_token"] == {"restore-live-duplicate": 1}
    assert len(history) == 1
    assert history[0].received_at_wall_ns == receive_ns
    assert sampler._oi_ingestion_diagnostics["observed_oi_events"] == 1
    assert sampler._oi_ingestion_diagnostics["accepted_oi_events"] == 0
    assert sampler._oi_ingestion_diagnostics["duplicate_oi_events"] == 1
    with Session() as db:
        assert db.query(IVOptionObservation).filter(
            IVOptionObservation.token == "restore-live-duplicate",
        ).count() == 1
    engine.dispose()

