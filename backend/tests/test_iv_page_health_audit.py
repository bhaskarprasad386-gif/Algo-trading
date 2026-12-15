from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import settings
from app.core.database import Base
from app.models.iv_option_observation import IVOptionObservation
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine


@pytest.mark.parametrize("symbol,expected", [("NIFTY",26),("BANKNIFTY",22)])
def test_chart_keeps_real_spot_and_never_leaks_local_iv(monkeypatch, symbol, expected):
    from app import main
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[IVOptionObservation.__table__])
    factory = sessionmaker(bind=engine)
    now = int(datetime(2026,12,6,15,0,tzinfo=timezone.utc).timestamp()*1e9)
    monkeypatch.setattr(main, "SessionLocal", factory)
    monkeypatch.setattr(main.time_module, "time_ns", lambda: now)
    with factory() as db:
        for token, source, expiry in [("valid","LOCAL_MODEL","2026-12-29"),("other","ANGEL_ONE","2027-01-26")]:
            db.add(IVOptionObservation(token=token, underlying=symbol, expiry=expiry, strike=25000,
                option_type="CE", source_timestamp_ns=now-1000000000, sampled_at_ns=now,
                spot_timestamp_ns=now-1000000000, spot_price=25001, iv=17.5, iv_source=source))
        db.commit()
    result = main.iv_skew_flip_option_timeseries(symbol,"2026-12-29")
    assert result["iv_expected_contracts"] == expected
    assert result["data_status"] == "SPOT_ONLY"
    assert result["iv_live_contracts"] == 0
    assert result["count"] == 1
    assert result["observations"][0]["spot_price"] == 25001
    assert result["observations"][0]["iv"] is None
    assert result["observations"][0]["iv_timestamp_ns"] is None
    engine.dispose()


def test_telegram_idle_ready_and_delivery_isolated_by_underlying(monkeypatch):
    monkeypatch.setattr(settings,"TELEGRAM_BOT_TOKEN","mock")
    monkeypatch.setattr(settings,"TELEGRAM_CHAT_ID","mock")
    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._telegram_delivery = {"status":"STARTING","last_attempt_ns":None}
    runtime._telegram_delivery_by_underlying = {}
    runtime._telegram_pause_until_ns = 0
    runtime._telegram_outbox = SimpleNamespace(process_one=lambda **kw: {"processed":False})
    runtime._process_telegram_outbox(100)
    assert runtime._telegram_delivery["status"] == "READY"
    for symbol, status in [("NIFTY","SENT"),("BANKNIFTY","RETRY")]:
        runtime._telegram_outbox = SimpleNamespace(process_one=lambda **kw: {"processed":True,"status":status,"underlying":symbol,"event_id":1})
        runtime._process_telegram_outbox(200)
    assert runtime._telegram_delivery_by_underlying["NIFTY"]["status"] == "SENT"
    assert runtime._telegram_delivery_by_underlying["BANKNIFTY"]["status"] == "RETRY"


def test_failed_feed_gate_clears_only_affected_index_and_retains_history():
    engine = IVEarlyEntryAlertEngine(None)
    for key in ("NIFTY_WEEKLY","BANKNIFTY_MONTHLY"):
        engine._last_results[key] = {"state":"EARLY_ENTRY","signals_allowed":True,"alerts":[{"id":1}]}
    result = engine.watch("NIFTY","INCOMPLETE_OPTION_COVERAGE",123)
    assert result["state"] == "WATCH" and result["signals_allowed"] is False
    assert result["alerts"] == [{"id":1}]
    assert engine._last_results["BANKNIFTY_MONTHLY"]["state"] == "EARLY_ENTRY"

@pytest.mark.parametrize("symbol,expected", [("NIFTY",26),("BANKNIFTY",22)])
def test_chart_counts_only_exact_active_tokens_and_real_capture_time(monkeypatch, symbol, expected):
    from app import main
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[IVOptionObservation.__table__])
    factory = sessionmaker(bind=engine)
    now = 1_800_000_000_000_000_000
    expiry = "2027-02-23"
    active = frozenset(str(i) for i in range(expected))
    monkeypatch.setattr(main, "SessionLocal", factory)
    monkeypatch.setattr(main.time_module, "time_ns", lambda: now)
    monkeypatch.setattr(main, "_nse_market_is_open", lambda *_: True)
    monkeypatch.setattr(main, "iv_skew_flip_runtime", SimpleNamespace(active_option_tokens=lambda stream, exp: active if exp == expiry else frozenset()))
    with factory() as db:
        for token, stamp in [(str(i), now-1_000_000_000) for i in range(expected-1)] + [("rotated", now-1_000_000_000), (str(expected-1), None), ("future", now+1_000_000_000)]:
            db.add(IVOptionObservation(token=token, underlying=symbol, expiry=expiry, strike=25000,
                option_type="CE", source_timestamp_ns=now-1_000_000_000, sampled_at_ns=now,
                spot_timestamp_ns=now-1_000_000_000, spot_price=25001, iv=17.5, iv_source="ANGEL_ONE", iv_timestamp_ns=stamp))
        db.commit()
    result = main.iv_skew_flip_option_timeseries(symbol,expiry)
    assert result["iv_live_contracts"] == expected-1
    assert result["data_status"] == "PARTIAL"
    assert all(row["iv"] is None and row["iv_timestamp_ns"] is None for row in result["observations"] if row["token"] in {str(expected-1), "future"})
    engine.dispose()


def test_durable_history_uses_real_capture_clocks_and_never_infers_oi(monkeypatch):
    from app import main
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[IVOptionObservation.__table__])
    factory = sessionmaker(bind=engine)
    now = 1_800_000_000_000_000_000
    expiry = "2027-02-23"
    monkeypatch.setattr(main, "SessionLocal", factory)
    monkeypatch.setattr(main.time_module, "time_ns", lambda: now)
    with factory() as db:
        for offset, iv, stamp, source in [
            (100, 15.0, now-100, "ANGEL_ONE"),
            (90, 15.0, now-100, "ANGEL_ONE"),  # same capture: no synthetic delta
            (70, 17.0, now-80, "ANGEL_ONE"),
            (60, 98.0, None, "ANGEL_ONE"),
            (50, 90.0, now+1, "ANGEL_ONE"),
            (40, 700.0, now-40, "ANGEL_ONE"),
            (30, 30.0, now-30, "LOCAL_MODEL"),
            (20, None, None, "DISABLED"),
        ]:
            db.add(IVOptionObservation(token="ce", underlying="NIFTY", expiry=expiry,
                strike=25000, option_type="CE", source_timestamp_ns=now-offset,
                sampled_at_ns=now-offset, spot_timestamp_ns=now-offset, spot_price=25000,
                oi=1000+offset, iv=iv, iv_source=source, iv_timestamp_ns=stamp))
        # A reused token with another strike must not conceal or replace the
        # latest valid capture for the actual displayed contract.
        db.add(IVOptionObservation(token="ce", underlying="NIFTY", expiry=expiry,
            strike=25100, option_type="PE", source_timestamp_ns=now-25,
            sampled_at_ns=now-25, spot_timestamp_ns=now-25, iv=48,
            iv_source="ANGEL_ONE", iv_timestamp_ns=now-26))
        db.commit()
    result = main.iv_skew_flip_option_history("NIFTY", expiry)
    metric = result["metrics"][0]
    assert metric["iv"] == 17.0 and metric["iv_source"] == "ANGEL_ONE"
    assert metric["iv_timestamp_ns"] == now-80 and metric["iv_change_since_prev"] == 2.0
    assert metric["oi"] == 1020 and metric["oi_timestamp_ns"] is None
    assert metric["iv_live"] is False
    engine.dispose()


@pytest.mark.parametrize("symbol,expected", [("NIFTY",26),("BANKNIFTY",22)])
def test_eod_completion_requires_exact_active_roster_and_actual_captures(monkeypatch, symbol, expected):
    from app import main
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[IVOptionObservation.__table__])
    factory = sessionmaker(bind=engine)
    day = datetime(2026,12,8).date()
    now = int(datetime(2026,12,8,15,29,tzinfo=main.IST).timestamp()*1e9)
    expiry = "2026-12-29"
    active = frozenset(str(i) for i in range(expected))
    monkeypatch.setattr(main, "SessionLocal", factory)
    monkeypatch.setattr(main.time_module, "time_ns", lambda: now)
    monkeypatch.setattr(main, "iv_skew_flip_runtime", SimpleNamespace(
        broker_snapshot_context=lambda stream: (SimpleNamespace(expiry=expiry), None),
        active_option_tokens=lambda stream, exp: active if exp == expiry else frozenset()))
    def record(db, token, exp, stamp):
        db.add(IVOptionObservation(token=token, underlying=symbol, expiry=exp,
            strike=25000, option_type="CE", source_timestamp_ns=now-(1 if exp == expiry else 2),
            sampled_at_ns=now-1, spot_timestamp_ns=now-1, iv=16,
            iv_source="ANGEL_ONE", iv_timestamp_ns=stamp))
    with factory() as db:
        for token in active - {str(expected-1)}:
            record(db, token, expiry, now-10)
        record(db,"retired",expiry,now-10)
        record(db,str(expected-1),"2027-01-26",now-10)
        db.commit()
    assert main._iv_snapshot_saved_today(day,symbol) is False
    with factory() as db:
        record(db,str(expected-1),expiry,now-10)
        db.commit()
    assert main._iv_snapshot_saved_today(day,symbol) is True
    engine.dispose()
