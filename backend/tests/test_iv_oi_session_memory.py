from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.alerts.models import OptionObservation
from app.scanner.iv_skew_flip.alerts.oi_memory import OISessionMemory, MINUTE_NS

IST = ZoneInfo("Asia/Kolkata")


def ns(day, h, m, s=0):
    return int(datetime.fromisoformat(day).replace(hour=h, minute=m, second=s, tzinfo=IST).timestamp()) * 10**9


def window(day):
    return day, ns(day, 9, 15), ns(day, 15, 30)


def quote(stamp, oi, **kwargs):
    base = OptionObservation("ce", "NIFTY", "2026-12-29", 26000., "CE",
        stamp, stamp, stamp, 26000, 20., "BROKER_NATIVE", 99., 101., 100.,
        oi, stamp, 1000, "ANGEL_ONE", stamp)
    return replace(base, **kwargs)


def sample(memory, day, stamp, oi, **kwargs):
    return memory.observe("NIFTY", [quote(stamp, oi, **kwargs)],
        window=window(day), now_ns=stamp)["contracts"][0]


def test_previous_session_exact_contract_and_near_close_baseline():
    memory = OISessionMemory()
    friday, monday = "2026-12-18", "2026-12-21"
    sample(memory, friday, ns(friday, 15, 29), 100000)
    today = sample(memory, monday, ns(monday, 9, 15), 130000)
    assert today["previous_session_oi"] == 100000
    assert today["change_from_previous_session_pct"] == 30
    assert today["previous_session_status"] == "NEAR_CLOSE_OBSERVED"
    rotated = sample(memory, monday, ns(monday, 9, 16), 50000, expiry="2027-01-05")
    assert rotated["previous_session_oi"] is None
    assert rotated["previous_session_status"] == "UNKNOWN"


def test_missing_previous_session_and_early_last_observation_are_unknown():
    memory = OISessionMemory()
    day = "2026-12-18"
    sample(memory, day, ns(day, 12, 0), 100000)
    next_day = "2026-12-21"
    assert sample(memory, next_day, ns(next_day, 9, 15), 110000)["previous_session_oi"] is None
    sample(memory, next_day, ns(next_day, 15, 29), 120000)
    # Tuesday not observed at all: Monday must not masquerade as T-1.
    day = "2026-12-23"
    assert sample(memory, day, ns(day, 9, 15), 130000)["previous_session_oi"] is None


def test_intraday_change_peak_velocity_and_duplicate_quote_clock():
    memory = OISessionMemory()
    day = "2026-12-21"
    t = ns(day, 9, 15)
    sample(memory, day, t, 100000)
    rise = sample(memory, day, t+MINUTE_NS, 150000)
    assert rise["windows"]["1m"]["observed_velocity_per_minute"] == 50000
    flat = sample(memory, day, t+2*MINUTE_NS, 150000)
    assert flat["oi_changed_observed_at_ns"] == t+MINUTE_NS
    assert flat["windows"]["1m"]["status"] == "NO_OBSERVED_CHANGE"
    falling = sample(memory, day, t+3*MINUTE_NS, 130000)
    assert falling["intraday_peak_oi"] == 150000
    assert falling["change_from_peak"] == -20000
    assert falling["windows"]["3m"]["change"] == 30000
    conflict = sample(memory, day, t+3*MINUTE_NS, 999999)
    assert conflict["current_oi"] == 130000
    assert conflict["observation_status"] == "CONFLICTING_TIMESTAMP"
    carried = sample(memory, day, t+4*MINUTE_NS, 130000, oi_timestamp_ns=t+3*MINUTE_NS)
    assert carried["oi_observed_at_ns"] == t+3*MINUTE_NS


def test_memory_process_restart_has_unknown_baseline_not_fabricated_data():
    day = "2026-12-21"
    new_memory = OISessionMemory()
    result = sample(new_memory, day, ns(day, 9, 30), 120000)
    assert result["previous_session_status"] == "UNKNOWN"
    assert result["windows"]["15m"]["change"] is None


def test_rank_observed_five_minute_build_and_unwind_not_uncovered_contract():
    memory = OISessionMemory()
    day = "2026-12-21"
    first = ns(day, 9, 15)
    memory.observe("NIFTY", [quote(first, 100000),
        quote(first, 300000, token="ce2", strike=26050)], window=window(day), now_ns=first)
    now = first+5*MINUTE_NS
    result = memory.observe("NIFTY", [quote(now, 150000),
        quote(now, 200000, token="ce2", strike=26050),
        quote(now, 999999, token="ce3", strike=26100)], window=window(day), now_ns=now)
    ranking = result["rankings"]["CE"]
    assert ranking["highest_current_oi"]["token"] == "ce3"
    assert ranking["largest_observed_buildup_5m"][0]["token"] == "ce"
    assert ranking["largest_observed_unwinding_5m"][0]["token"] == "ce2"


def test_conflicting_close_is_not_a_previous_session_baseline():
    memory = OISessionMemory()
    friday, monday = "2026-12-18", "2026-12-21"
    close = ns(friday, 15, 29)
    sample(memory, friday, close, 100000)
    sample(memory, friday, close, 999999)
    today = sample(memory, monday, ns(monday, 9, 15), 130000)
    assert today["previous_session_status"] == "UNKNOWN"
