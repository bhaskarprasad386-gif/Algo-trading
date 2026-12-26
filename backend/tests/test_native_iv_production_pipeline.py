"""Consolidated regression tests for the Angel One Native IV production pipeline."""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, time
from hashlib import sha256
import json
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.alerts.conditions import NS, evaluate_strategy_a, evaluate_strategy_b
from app.scanner.iv_skew_flip.alerts.models import AlertState, OptionObservation, SpotBar
from app.scanner.iv_skew_flip.broker_iv import (
    AngelOneBrokerIVCache,
    LIVE_SIGNAL_POLICY,
    RESEARCH_POLICY,
)
from app.scanner.iv_skew_flip.engine import OptionQuote
from app.scanner.iv_skew_flip.iv_provenance import valid_alert_iv_input, valid_native_iv
from app.scanner.iv_skew_flip.native_iv_capture import (
    NativeIVCaptureStore,
    encode_capture,
    verify_native_sample_receipt,
)
from app.scanner.iv_skew_flip.native_iv_qualification import (
    qualify_native_capture,
    qualify_observation_pair,
)
from app.scanner.iv_skew_flip.nse_fno_session import NSEFnoSessionPolicy, same_ist_session
from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse

IST = ZoneInfo("Asia/Kolkata")


def _ts_ist(y: int, m: int, d: int, hh: int, mm: int, ss: int = 0) -> int:
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=IST).timestamp()) * 1_000_000_000


def _universe(expiry: str = "2026-12-31", strike: float = 24000.0) -> ResolvedOptionUniverse:
    return ResolvedOptionUniverse(
        underlying="NIFTY",
        expiry_type="WEEKLY",
        expiry=expiry,
        spot_exchange="NSE",
        option_exchange="NFO",
        strike_step=50.0,
        atm_strike=strike,
        strikes=(strike,),
        contracts=(
            ResolvedOptionContract(f"NIFTY{int(strike)}CE", f"CE_{expiry}_{int(strike)}", "NFO", expiry, strike, "CE", 75),
            ResolvedOptionContract(f"NIFTY{int(strike)}PE", f"PE_{expiry}_{int(strike)}", "NFO", expiry, strike, "PE", 75),
        ),
    )


def _greek_rows(universe: ResolvedOptionUniverse, ce_iv: float = 14.5, pe_iv: float = 15.0) -> list[dict]:
    exp_str = datetime.strptime(universe.expiry, "%Y-%m-%d").strftime("%d%b%Y").upper()
    return [
        {"name": universe.underlying, "expiry": exp_str, "strikePrice": str(c.strike),
         "optionType": c.option_type, "impliedVolatility": str(ce_iv if c.option_type == "CE" else pe_iv)}
        for c in universe.contracts
    ]


def _quotes(universe: ResolvedOptionUniverse, ts_ns: int) -> tuple[OptionQuote, ...]:
    return tuple(
        OptionQuote(
            underlying=universe.underlying, expiry=c.expiry, strike=c.strike,
            option_type=c.option_type, timestamp_ns=ts_ns, ltp=100.0,
            bid=99.5, ask=100.5, oi=1000, volume=500, token=c.token,
        )
        for c in universe.contracts
    )


def test_live_freshness_enforced_in_enrich_and_enrich_available_while_research_is_age_neutral():
    t0 = _ts_ist(2026, 12, 24, 10, 0, 0)
    clock = [t0]
    u = _universe()

    class _Client:
        def option_greeks(self, _u, _e):
            return {"data": _greek_rows(u)}

    cache = AngelOneBrokerIVCache(
        client=_Client(), max_age_seconds=90.0, clock_ns=lambda: clock[0],
        enforce_live_max_age=True,
    )
    cache.set_universe("NIFTY_WEEKLY", u)
    cache._fetch("NIFTY_WEEKLY", u, generation=1)

    # 1. Valid age (30s <= 90s) accepted
    clock[0] = t0 + 30 * NS
    q_fresh = cache.enrich("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert q_fresh is not None and all(q.broker_iv is not None for q in q_fresh)
    q_avail = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert all(q.broker_iv is not None for q in q_avail)

    # 2. Stale (>90s) rejected for LIVE_SIGNAL in both enrich() and enrich_available()
    clock[0] = t0 + 91 * NS
    assert cache.enrich("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0]) is None
    q_stale = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0], policy=LIVE_SIGNAL_POLICY)
    assert all(q.broker_iv is None for q in q_stale)
    assert cache.snapshot()["diagnostics"]["age_rejected"] >= 3

    # 3. Research access remains age-neutral
    q_research = cache.enrich_research("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert all(q.broker_iv is not None for q in q_research)
    assert len(cache.research_values("NIFTY_WEEKLY", now_ns=clock[0])) == 2
    assert valid_native_iv(14.5, "ANGEL_ONE", t0, clock[0]) is True

    # 4. Future-dated IV rejected everywhere
    assert cache.enrich("NIFTY_WEEKLY", _quotes(u, t0 - NS), now_ns=t0 - NS) is None
    q_future = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, t0 - NS), now_ns=t0 - NS)
    assert all(q.broker_iv is None for q in q_future)


def test_session_aware_momentum_rejects_overnight_and_long_intervals():
    t_day1_close = _ts_ist(2026, 12, 23, 15, 29, 0)
    t_day2_open = _ts_ist(2026, 12, 24, 9, 15, 30)
    t_day2_30s = _ts_ist(2026, 12, 24, 9, 16, 0)
    t_day2_late = _ts_ist(2026, 12, 24, 9, 19, 0)  # 180s > 120s
    clock = [t_day1_close]
    u = _universe()
    iv_seq = iter([14.0, 16.0, 16.5, 17.0])

    class _Client:
        def option_greeks(self, _u, _e):
            iv = next(iv_seq)
            return {"data": _greek_rows(u, ce_iv=iv, pe_iv=15.0)}

    cache = AngelOneBrokerIVCache(
        client=_Client(), interval_seconds=30.0, max_age_seconds=90.0,
        max_momentum_interval_seconds=120.0, clock_ns=lambda: clock[0],
    )
    cache.set_universe("NIFTY_WEEKLY", u)

    # Day 1 close
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    # Day 2 open -> cross-session gap must NOT become change_points
    clock[0] = t_day2_open
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    q_open = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert all(q.broker_iv_change_points is None for q in q_open)
    assert cache.snapshot()["diagnostics"]["cross_session_comparisons_rejected"] == 2

    # Same-session 30s delta accepted
    clock[0] = t_day2_30s
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    q_30s = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    ce_30s = next(q for q in q_30s if q.option_type == "CE")
    assert ce_30s.broker_iv_change_points == pytest.approx(0.5)

    # Same-session 180s (>120s) rejected for short-term momentum
    clock[0] = t_day2_late
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    q_late = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert all(q.broker_iv_change_points is None for q in q_late)
    assert cache.snapshot()["diagnostics"]["excessive_interval_comparisons_rejected"] == 2


def test_final_signal_boundary_enforces_freshness_and_same_session_momentum():
    day2 = _ts_ist(2026, 12, 24, 10, 0, 0)
    day1 = _ts_ist(2026, 12, 23, 15, 29, 0)
    bars = [SpotBar(day2 - (15 - i) * 60 * NS, 24000, 24010, 23990, 24000) for i in range(15)]

    def _obs(opt: str, ts: int, iv: float, vol: int, iv_ts: int | None = None) -> OptionObservation:
        return OptionObservation(
            f"{opt}1", "NIFTY", "2026-12-31", 24000.0, opt, ts, ts, ts,
            24000.0, iv, "BROKER_NATIVE", 99.5, 100.0, 100.0, 1000, ts, vol,
            iv_source="ANGEL_ONE", iv_timestamp_ns=ts if iv_ts is None else iv_ts,
        )

    ce_hist = [_obs("CE", day2 - (4 - i) * 60 * NS, 14.0 + i * 0.1, 100 + i * 10) for i in range(4)]
    pe_hist = [_obs("PE", day2 - (2 - i) * 60 * NS, 15.0, 100 + i * 10) for i in range(2)]
    live_ce_stale = _obs("CE", day2, 14.8, 500, iv_ts=day2 - 95 * NS)
    live_pe_fresh = _obs("PE", day2, 15.0, 130, iv_ts=day2)

    # Stale IV rejected at final boundary when max_iv_age_ns=90s
    res_stale = evaluate_strategy_a(
        now_ns=day2, expiry="2026-12-31", bars=bars,
        ce=ce_hist[-2:], pe=pe_hist, target=ce_hist, direction="BULLISH",
        live_ce=live_ce_stale, live_pe=live_pe_fresh, live_target=live_ce_stale,
        max_iv_age_ns=90 * NS,
    )
    assert res_stale.state == AlertState.WATCH
    assert "STALE_LIVE_IV" in res_stale.reasons

    # Overnight prior IV rejected at final boundary
    ce_overnight = [_obs("CE", day1, 14.0, 100), *ce_hist[1:]]
    live_ce_fresh = _obs("CE", day2, 14.8, 500, iv_ts=day2)
    res_cross = evaluate_strategy_a(
        now_ns=day2, expiry="2026-12-31", bars=bars,
        ce=(ce_overnight[0], replace(ce_hist[-1], iv_timestamp_ns=day1)), pe=pe_hist, target=ce_hist, direction="BULLISH",
        live_ce=live_ce_fresh, live_pe=live_pe_fresh, live_target=live_ce_fresh,
        max_iv_age_ns=90 * NS,
    )
    assert res_cross.state == AlertState.WATCH
    assert "CROSS_SESSION_IV_COMPARISON" in res_cross.reasons

    # Strategy B (OI wall) also rejects stale live IV when max_iv_age_ns is set
    wall_pe = [_obs("PE", day2 - (3 - i) * 60 * NS, 15.0, 100 + i * 10) for i in range(3)]
    res_b = evaluate_strategy_b(
        now_ns=day2, expiry="2026-12-31", spot_bars=bars[-2:],
        ce_wall_history=(), pe_wall_history=wall_pe,
        entry_quote=live_ce_stale, direction="BULLISH", max_iv_age_ns=90 * NS,
    )
    assert res_b.state == AlertState.WATCH
    assert "STALE_LIVE_IV" in res_b.reasons

    # Replay without max_iv_age_ns remains age-neutral on same-session historical data
    assert valid_alert_iv_input("BROKER_NATIVE", "ANGEL_ONE", day2 - 95 * NS, day2) is True


def test_market_session_calendar_weekend_holiday_special_session_and_2027_rollover(tmp_path):
    # Default version-controlled policy includes verified 2026 & 2027 F&O calendars
    default_policy = NSEFnoSessionPolicy()
    assert 2026 in default_policy.verified_years and 2027 in default_policy.verified_years

    # Valid January 2027 sessions remain OPEN and do not suspend Native IV polling
    for jan_day in (1, 4, 25):
        dec = default_policy.evaluate(_ts_ist(2027, 1, jan_day, 10, 0))
        assert dec.is_open is True and dec.calendar_verified is True and dec.reason == "IN_SESSION"

    # Official 2027 F&O holidays (NSE/FAOP/78112) are CLOSED
    assert default_policy.evaluate(_ts_ist(2027, 1, 26, 11, 0)).reason == "EXCHANGE_HOLIDAY"
    assert default_policy.evaluate(_ts_ist(2027, 3, 22, 11, 0)).reason == "EXCHANGE_HOLIDAY"
    assert default_policy.evaluate(_ts_ist(2027, 10, 29, 11, 0)).reason == "EXCHANGE_HOLIDAY"

    # Unverified future year (2028 without circular) fails closed
    yr_2028 = default_policy.evaluate(_ts_ist(2028, 1, 3, 10, 0))
    assert yr_2028.is_open is False and yr_2028.calendar_verified is False
    assert yr_2028.reason == "CALENDAR_UNVERIFIED_YEAR"

    # JSON calendar loading (holidays_by_year + special_sessions)
    cal_file = tmp_path / "nse_fno_calendar.json"
    cal_file.write_text(json.dumps({
        "holidays_by_year": {"2026": ["2026-12-25"]},
        "special_sessions": {"2027-10-29": {"open": "18:15", "close": "19:15"}},
    }), encoding="utf-8")
    policy = NSEFnoSessionPolicy(calendar_path=str(cal_file))
    # Regular session open
    assert policy.evaluate(_ts_ist(2026, 12, 24, 10, 0)).is_open is True
    # After market close
    assert policy.evaluate(_ts_ist(2026, 12, 24, 15, 31)).reason == "OUTSIDE_MARKET_HOURS"
    # Weekend
    assert policy.evaluate(_ts_ist(2026, 12, 26, 11, 0)).reason == "WEEKEND"
    # Verified holiday (Christmas)
    assert policy.evaluate(_ts_ist(2026, 12, 25, 11, 0)).reason == "EXCHANGE_HOLIDAY"
    # Special session (2027 Diwali Muhurat)
    assert policy.evaluate(_ts_ist(2027, 10, 29, 18, 30)).is_open is True
    assert policy.evaluate(_ts_ist(2027, 10, 29, 11, 0)).reason == "OUTSIDE_SPECIAL_SESSION"

    # Scheduler suspends REST polling outside session without tight loops,
    # and resumes immediately on valid Jan 2027 trading session
    clock = [_ts_ist(2026, 12, 25, 11, 0)]
    u = _universe()
    cache = AngelOneBrokerIVCache(client=SimpleNamespace(), clock_ns=lambda: clock[0], session_policy=default_policy)
    cache.set_universe("NIFTY_WEEKLY", u)
    req, delay = cache._reserve_next_request()
    assert req is None and 0.5 <= delay <= 60.0
    assert cache.snapshot()["diagnostics"]["outside_session_polls_suspended"] == 1

    clock[0] = _ts_ist(2027, 1, 4, 10, 0)
    req_jan, delay_jan = cache._reserve_next_request()
    assert req_jan is not None and delay_jan == 0.0


def test_rest_failure_recovery_roster_concurrency_and_capture_integrity(tmp_path):
    t0 = _ts_ist(2026, 12, 24, 11, 0, 0)
    clock = [t0]
    u1 = _universe("2026-12-31", 24000.0)
    u2 = _universe("2027-01-07", 24100.0)

    class _FlakyClient:
        def __init__(self):
            self.calls = 0

        def option_greeks(self, _u, _e):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("AB9019 No Data Available")
            if self.calls == 2:
                raise TimeoutError("timed out")
            return {"data": _greek_rows(u1)}

    store = NativeIVCaptureStore(tmp_path)
    cache = AngelOneBrokerIVCache(client=_FlakyClient(), clock_ns=lambda: clock[0], capture_sink=store)
    cache.set_universe("NIFTY_WEEKLY", u1)

    cache._fetch("NIFTY_WEEKLY", u1, generation=1)
    assert cache.snapshot()["diagnostics"]["broker_no_data"] == 1
    cache._fetch("NIFTY_WEEKLY", u1, generation=1)
    assert cache.snapshot()["diagnostics"]["network_errors"] == 1
    # Recovery succeeds & writes immutable capture
    clock[0] += 5 * NS
    cache._fetch("NIFTY_WEEKLY", u1, generation=1)
    snap = cache.snapshot()
    assert snap["chains"]["NIFTY_WEEKLY"]["status"] == "LIVE"
    assert snap["historical_capture"]["saved"] == 1
    digest = snap["historical_capture"]["last_digest"]
    raw_bytes = (tmp_path / f"{digest}.json").read_bytes()
    assert sha256(raw_bytes).hexdigest() == digest
    decoded = json.loads(raw_bytes)
    assert decoded["authorizes_signals"] is False and decoded["orders_enabled"] is False

    # Stale-generation in-flight response cannot overwrite rotated universe u2
    cache.set_universe("NIFTY_WEEKLY", u2)
    cache._fetch("NIFTY_WEEKLY", u1, generation=1)
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["expiry"] == "2027-01-07"


def test_historical_qualification_layer_preserves_backward_compatibility():
    t_in = _ts_ist(2026, 12, 24, 11, 0, 0)
    t_out = _ts_ist(2026, 12, 24, 16, 30, 0)
    u = _universe()
    raw_in = json.loads(encode_capture("a" * 32, 1, "NIFTY_WEEKLY", 1, u, t_in, t_in, ()).decode("ascii"))
    q_partial = qualify_native_capture(raw_in)
    assert "IN_SESSION" in q_partial["flags"]
    assert "PARTIAL_CHAIN" in q_partial["flags"]
    assert "BROKER_SOURCE_TIME_UNVERIFIED" in q_partial["flags"]
    assert q_partial["signal_qualified"] is False

    q_pair_overnight = qualify_observation_pair(
        14.0, _ts_ist(2026, 12, 23, 15, 29, 0), 15.5, t_in,
    )
    assert q_pair_overnight["raw_diff"] == pytest.approx(1.5)
    assert q_pair_overnight["momentum_qualified"] is False
    assert "CROSS_SESSION_GAP" in q_pair_overnight["flags"]

    q_pair_after_hours = qualify_observation_pair(14.0, t_out - 30 * NS, 14.5, t_out)
    assert q_pair_after_hours["momentum_qualified"] is False
    assert "OUTSIDE_MARKET_SESSION" in q_pair_after_hours["flags"]


@pytest.mark.parametrize("now,expected", [
    (datetime(2026, 12, 24, 10, 0, tzinfo=IST), True),
    (datetime(2026, 12, 25, 10, 0, tzinfo=IST), False),
    (datetime(2026, 12, 26, 10, 0, tzinfo=IST), False),
    (datetime(2026, 12, 28, 9, 14, tzinfo=IST), False),
    (datetime(2026, 12, 28, 9, 15, tzinfo=IST), True),
    (datetime(2026, 12, 28, 15, 30, tzinfo=IST), False),
])
def test_socket_silence_recovery_respects_exchange_calendar(monkeypatch, now, expected):
    from app.market_data.common_websocket import _is_regular_trading_window

    monkeypatch.delenv("ALGO_NSE_FNO_CALENDAR_PATH", raising=False)
    assert _is_regular_trading_window(now) is expected


def test_socket_silence_recovery_respects_special_session(tmp_path, monkeypatch):
    from app.market_data.common_websocket import _is_regular_trading_window

    calendar = tmp_path / "calendar.json"
    calendar.write_text(json.dumps({
        "special_sessions": {"2026-12-26": {"open": "18:00", "close": "19:00"}}
    }))
    monkeypatch.setenv("ALGO_NSE_FNO_CALENDAR_PATH", str(calendar))
    assert _is_regular_trading_window(datetime(2026, 12, 26, 18, 30, tzinfo=IST))
    assert not _is_regular_trading_window(datetime(2026, 12, 26, 10, 0, tzinfo=IST))


def test_historical_qualification_rejects_invalid_identities_and_nonadvancing_prior():
    t = _ts_ist(2026, 12, 24, 10, 0)
    assert not qualify_native_capture(None)["raw_evidence_valid"]

    def row(side, token, expiry="2026-12-31"):
        return {"underlying": "NIFTY", "expiry": expiry, "strike": 24000.0,
                "option_type": side, "token": token, "value": 0.15,
                "source": "ANGEL_ONE", "captured_at_ns": t}

    capture = {"captured_at_ns": t, "expected_contracts": 2,
               "values": [row("CE", "a"), row("PE", "b")]}
    assert qualify_native_capture(capture)["signal_qualified"]
    assert not qualify_native_capture(capture, prior_capture=capture)["signal_qualified"]
    for invalid_rows in (
        [row("CE", "a"), row("PE", "a")],
        [row("CE", "a"), row("PE", "b", "2027-01-05")],
        [row("CE", "a"), dict(row("PE", "b"), strike=None)],
    ):
        result = qualify_native_capture(dict(capture, values=invalid_rows))
        assert result["raw_evidence_valid"]
        assert not result["signal_qualified"]
        assert "CE_PE_PAIR_INCOMPLETE" in result["flags"]


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1.0, 0.0, True, "14.0"])
def test_historical_pair_rejects_invalid_iv(bad):
    t = _ts_ist(2026, 12, 24, 10, 0)
    result = qualify_observation_pair(bad, t - 30 * NS, 15.0, t)
    assert result["raw_diff"] is None
    assert not result["momentum_qualified"]


def test_historical_pair_requires_both_timestamps_inside_session_and_unrounded_interval():
    opening = _ts_ist(2026, 12, 24, 9, 15)
    result = qualify_observation_pair(14.0, opening - 1 * NS, 15.0, opening + 1 * NS)
    assert not result["momentum_qualified"]
    active = opening + 5 * 60 * NS
    result = qualify_observation_pair(14.0, active, 15.0, active + 120 * NS + 1)
    assert not result["momentum_qualified"]
    assert "LONG_IV_INTERVAL" in result["flags"]


def test_live_broker_iv_rejects_premarket_comparison_when_session_policy_configured():
    opening = _ts_ist(2026, 12, 24, 9, 15)
    clock = [opening - 10 * NS]
    u = _universe()
    iv_seq = iter([14.0, 15.0, 15.5])

    class Client:
        def option_greeks(self, _u, _e):
            return {"data": _greek_rows(u, ce_iv=next(iv_seq), pe_iv=15.0)}

    cache = AngelOneBrokerIVCache(
        client=Client(), clock_ns=lambda: clock[0],
        session_policy=NSEFnoSessionPolicy(),
    )
    cache.set_universe("NIFTY_WEEKLY", u)
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    clock[0] = opening + 10 * NS
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    current = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert all(q.broker_iv_change_points is None for q in current)
    clock[0] += 30 * NS
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    current = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]), now_ns=clock[0])
    assert next(q for q in current if q.option_type == "CE").broker_iv_change_points == pytest.approx(0.5)


def test_live_enrichment_does_not_passthrough_previously_attached_invalid_iv():
    from dataclasses import replace

    t = _ts_ist(2026, 12, 24, 10, 0)
    u = _universe()

    class Client:
        def option_greeks(self, _u, _e):
            return {"data": _greek_rows(u)}

    cache = AngelOneBrokerIVCache(client=Client(), clock_ns=lambda: t, enforce_live_max_age=True)
    cache.set_universe("NIFTY_WEEKLY", u)
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    # A prior adapter may already have set all IV fields. None of those
    # fields can survive a failed authoritative live cache lookup.
    enriched = tuple(replace(q, broker_iv=0.15, iv_source="ANGEL_ONE",
                             iv_timestamp_ns=t, broker_iv_change_points=1.0,
                             broker_iv_interval_seconds=30.0,
                             native_iv_capture_digest="a" * 64)
                     for q in _quotes(u, t))

    def assert_cleared(result):
        assert all(q.broker_iv is None and q.iv_source is None and q.iv_timestamp_ns is None
                   and q.broker_iv_change_points is None and q.broker_iv_interval_seconds is None
                   and q.native_iv_capture_digest is None for q in result)
        assert all(q.ltp == 100.0 and q.oi == 1000 and q.volume == 500 for q in result)

    assert_cleared(cache.enrich_available("NIFTY_WEEKLY", enriched, now_ns=t + 91 * NS))
    assert_cleared(cache.enrich_available("NIFTY_WEEKLY", enriched, now_ns=t - NS))
    assert_cleared(cache.enrich_available("MISSING_STREAM", enriched, now_ns=t))
    wrong = tuple(replace(q, token="retired-" + q.token) for q in enriched)
    assert_cleared(cache.enrich_available("NIFTY_WEEKLY", wrong, now_ns=t))
    assert all(q.broker_iv is not None for q in cache.enrich_available(
        "NIFTY_WEEKLY", enriched, now_ns=t + NS))
    # Existing offline research semantics are unchanged.
    assert all(q.broker_iv is not None for q in cache.enrich_research(
        "NIFTY_WEEKLY", enriched, now_ns=t + 91 * NS))


def test_live_iv_cache_session_gate_and_receipt_coverage():
    opening = _ts_ist(2026, 12, 24, 9, 15)
    closing = _ts_ist(2026, 12, 24, 15, 30)
    clock = [opening - 10 * NS]
    u = _universe()

    class Client:
        def option_greeks(self, _u, _e):
            return {"data": _greek_rows(u)}

    cache = AngelOneBrokerIVCache(
        client=Client(), clock_ns=lambda: clock[0], session_policy=NSEFnoSessionPolicy(),
        enforce_live_max_age=True, capture_sink=lambda *args: "a" * 64,
    )
    cache.set_universe("NIFTY_WEEKLY", u)
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    clock[0] = opening + 10 * NS
    quotes = _quotes(u, clock[0])
    assert cache.enrich("NIFTY_WEEKLY", quotes) is None
    assert all(q.broker_iv is None for q in cache.enrich_available("NIFTY_WEEKLY", quotes))
    assert all(q.broker_iv is not None for q in cache.enrich_research("NIFTY_WEEKLY", quotes))
    chain = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert chain["fresh_contracts"] == 2
    assert chain["live_eligible_contracts"] == 0
    assert chain["capture_receipt_contracts"] == 2

    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    assert all(q.broker_iv is not None for q in cache.enrich_available("NIFTY_WEEKLY", quotes))
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["live_eligible_contracts"] == 2

    clock[0] = closing - 10 * NS
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    clock[0] = closing
    quotes = _quotes(u, clock[0])
    assert cache.enrich("NIFTY_WEEKLY", quotes) is None
    assert all(q.broker_iv is None for q in cache.enrich_available("NIFTY_WEEKLY", quotes))
    chain = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert chain["fresh_contracts"] == 2
    assert chain["live_eligible_contracts"] == 0
    assert chain["capture_receipt_contracts"] == 2
    assert cache.snapshot()["diagnostics"]["live_session_rejected"] >= 6


def test_new_capture_failure_is_visible_per_chain_without_blocking_live_iv():
    clock = [_ts_ist(2026, 12, 24, 10, 0)]
    u = _universe()
    iv_values = iter([14.0, 15.0])
    attempts = []

    class Client:
        def option_greeks(self, _u, _e):
            return {"data": _greek_rows(u, ce_iv=next(iv_values))}

    def capture_sink(*capture):
        attempts.append(capture[6])
        if len(attempts) > 1:
            raise OSError("disk reserve reached")
        return "a" * 64

    cache = AngelOneBrokerIVCache(
        client=Client(), clock_ns=lambda: clock[0], session_policy=NSEFnoSessionPolicy(),
        enforce_live_max_age=True, capture_sink=capture_sink,
    )
    cache.set_universe("NIFTY_WEEKLY", u)
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    chain = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    first = clock[0]
    assert chain["capture_persistence_status"] == "SAVED"
    assert chain["last_durable_capture_at_ns"] == first
    assert chain["capture_receipt_contracts"] == 2

    clock[0] += 30 * NS
    cache._fetch("NIFTY_WEEKLY", u, generation=1)
    chain = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert chain["capture_persistence_status"] == "FAILED"
    assert chain["last_durable_capture_at_ns"] == first
    assert chain["last_durable_capture_digest"] == "a" * 64
    assert chain["capture_receipt_contracts"] == 0
    assert chain["live_eligible_contracts"] == 2
    quotes = cache.enrich_available("NIFTY_WEEKLY", _quotes(u, clock[0]))
    assert all(q.broker_iv is not None and q.native_iv_capture_digest is None for q in quotes)
    assert len(attempts) == 2

