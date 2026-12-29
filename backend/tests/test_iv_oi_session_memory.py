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


def test_state_roundtrip_retains_same_session_extremes_and_previous_close():
    import json
    memory = OISessionMemory()
    friday, monday = "2026-12-18", "2026-12-21"
    sample(memory, friday, ns(friday, 15, 29), 100000)
    restored = OISessionMemory()
    restored.restore_state(json.loads(json.dumps(memory.export_state())),
                           now_ns=ns(monday, 9, 15))
    first = sample(restored, monday, ns(monday, 9, 15), 110000)
    assert first["previous_session_oi"] == 100000
    sample(restored, monday, ns(monday, 9, 18), 150000)
    second_restart = OISessionMemory()
    second_restart.restore_state(json.loads(json.dumps(restored.export_state())),
                                 now_ns=ns(monday, 9, 19))
    falling = sample(second_restart, monday, ns(monday, 9, 20), 130000)
    assert falling["first_observed_oi"] == 110000
    assert falling["intraday_peak_oi"] == 150000
    assert falling["change_from_peak"] == -20000
    assert falling["previous_session_oi"] == 100000
    assert falling["windows"]["5m"]["change"] == 20000


def test_state_restore_rejects_future_duplicate_and_invalid_data_atomically():
    import copy
    import pytest
    memory = OISessionMemory()
    day = "2026-12-21"
    stamp = ns(day, 10, 0)
    sample(memory, day, stamp, 100000)
    good = memory.export_state()
    broken = copy.deepcopy(good)
    broken["sessions"][0]["contracts"][0][1]["peak_oi"] = -1
    with pytest.raises(ValueError):
        memory.restore_state(broken, now_ns=stamp)
    assert memory.export_state() == good
    with pytest.raises(ValueError):
        memory.restore_state(good, now_ns=stamp-1)
    duplicate = copy.deepcopy(good)
    duplicate["sessions"][0]["contracts"].append(duplicate["sessions"][0]["contracts"][0])
    with pytest.raises(ValueError):
        memory.restore_state(duplicate, now_ns=stamp)
    assert memory.export_state() == good


def test_wall_migration_requires_stable_full_same_roster_and_unique_winners():
    memory = OISessionMemory()
    day = "2026-12-21"
    t = ns(day, 9, 15)
    def rows(stamp, first, second):
        return [quote(stamp, first), quote(stamp, second, token="ce2", strike=26050)]
    memory.observe("NIFTY", rows(t, 150000, 100000), window=window(day), now_ns=t)
    for minute in range(1, 5):
        stamp = t+minute*MINUTE_NS
        memory.observe("NIFTY", rows(stamp, 150000, 100000), window=window(day), now_ns=stamp)
    end = t+5*MINUTE_NS
    shift = memory.observe("NIFTY", rows(end, 120000, 180000), window=window(day), now_ns=end)
    migration = shift["wall_migration_5m"]["CE"]
    assert migration["status"] == "SHIFT_OBSERVED"
    assert migration["from_strike"] == 26000
    assert migration["to_strike"] == 26050
    assert migration["from_strike_oi_change"] == -30000
    assert migration["to_strike_oi_change"] == 80000
    partial = memory.observe("NIFTY", rows(end+1, 120000, 180000),
                             window=window(day), now_ns=end+1, roster_complete=False)
    assert partial["wall_migration_5m"]["CE"]["status"] == "PARTIAL_ROSTER"
    resumed = memory.observe("NIFTY", rows(end+2, 120000, 180000),
                             window=window(day), now_ns=end+2)
    assert resumed["wall_migration_5m"]["CE"]["status"] == "ROSTER_WARMING"


def test_wall_migration_not_created_by_atm_rotation_or_tied_walls():
    memory = OISessionMemory()
    day = "2026-12-21"
    t = ns(day, 9, 15)
    memory.observe("NIFTY", [quote(t, 100000), quote(t, 100000, token="ce2", strike=26050)],
                   window=window(day), now_ns=t)
    for minute in range(1, 5):
        stamp = t+minute*MINUTE_NS
        memory.observe("NIFTY", [quote(stamp, 100000), quote(stamp, 100000, token="ce2", strike=26050)],
                       window=window(day), now_ns=stamp)
    end = t+5*MINUTE_NS
    tie = memory.observe("NIFTY", [quote(end, 80000), quote(end, 180000, token="ce2", strike=26050)],
                         window=window(day), now_ns=end)
    assert tie["wall_migration_5m"]["CE"]["status"] == "AMBIGUOUS_TIE"
    rotation = memory.observe("NIFTY", [quote(end+1, 180000, token="ce2", strike=26050),
                              quote(end+1, 900000, token="ce3", strike=26100)],
                              window=window(day), now_ns=end+1)
    assert rotation["wall_migration_5m"]["CE"]["status"] == "ROSTER_WARMING"


def test_conflicted_historical_oi_window_remains_unknown_after_later_quote():
    memory = OISessionMemory()
    day = "2026-12-21"
    start = ns(day, 9, 15)
    sample(memory, day, start, 100000)
    sample(memory, day, start, 200000)
    result = sample(memory, day, start+MINUTE_NS, 150000)
    assert result["windows"]["1m"]["status"] == "AMBIGUOUS_OBSERVATION_HISTORY"


def test_migration_does_not_claim_roster_continuity_over_unobserved_gap():
    memory = OISessionMemory()
    day = "2026-12-21"
    t = ns(day, 9, 15)
    memory.observe("NIFTY", [quote(t, 150000), quote(t, 100000, token="ce2", strike=26050)],
                   window=window(day), now_ns=t)
    end = t+5*MINUTE_NS
    later = memory.observe("NIFTY", [quote(end, 100000), quote(end, 170000, token="ce2", strike=26050)],
                           window=window(day), now_ns=end)
    assert later["wall_migration_5m"]["CE"]["status"] == "ROSTER_WARMING"


def test_current_oi_ranking_excludes_stale_carried_values():
    memory = OISessionMemory()
    day = "2026-12-21"
    first = ns(day, 9, 15)
    memory.observe("NIFTY", [quote(first, 900000)],
                   window=window(day), now_ns=first)
    now = first + 2*MINUTE_NS
    result = memory.observe("NIFTY", [
        quote(now, 900000, oi_timestamp_ns=first),
        quote(now, 100000, token="ce2", strike=26050),
    ], window=window(day), now_ns=now)
    assert result["contracts"][0]["current_oi"] == 900000
    assert result["contracts"][0]["windows"]["1m"]["change"] is None
    assert result["rankings"]["CE"]["highest_current_oi"]["token"] == "ce2"
    # Keep the exact existing one-minute coverage tolerance inclusive.
    boundary = now + MINUTE_NS
    result = memory.observe("NIFTY", [
        quote(boundary, 100000, token="ce2", strike=26050, oi_timestamp_ns=now),
    ], window=window(day), now_ns=boundary)
    assert result["rankings"]["CE"]["highest_current_oi"]["token"] == "ce2"
    result = memory.observe("NIFTY", [
        quote(boundary+1, 100000, token="ce2", strike=26050, oi_timestamp_ns=now),
    ], window=window(day), now_ns=boundary+1)
    assert result["rankings"]["CE"]["highest_current_oi"] is None
