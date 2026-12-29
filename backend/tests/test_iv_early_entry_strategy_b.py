from app.scanner.iv_skew_flip.alerts.conditions import evaluate_strategy_b, NS
from app.scanner.iv_skew_flip.alerts.models import AlertState, OptionObservation, SpotBar


def wall_observation(*, token, option_type, ts, strike, iv, oi):
    return OptionObservation(token, "NIFTY", "2026-11-19", strike, option_type,
        ts, ts, ts, 25000.0, iv, "BID_ASK_MIDPOINT", 90.0, 91.0,
        90.5, oi, ts, 1000)


def test_strategy_b_early_support_bounce_before_second_candle_confirmation():
    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    bars = [
        SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
        SpotBar(now, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = OptionObservation(entry.token, entry.underlying, entry.expiry, entry.strike,
        entry.option_type, entry.source_timestamp_ns, entry.sampled_at_ns,
        entry.spot_timestamp_ns, entry.spot_price, entry.iv, entry.iv_input,
        99.0, 101.0, 100.0, entry.oi, entry.oi_timestamp_ns, entry.volume)
    result = evaluate_strategy_b(now_ns=now, expiry="2026-11-19",
        spot_bars=bars, ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH")
    assert result.state == AlertState.EARLY_ENTRY
    assert result.candidate is not None
    assert result.candidate.option_type == "CE"
    assert result.candidate.premium == 101.0
    change_times = result.candidate.metadata["checks"]["change_timestamps_ns"]
    assert change_times["wall_source"] == wall[-1].source_timestamp_ns
    assert change_times["entry_quote"] == entry.source_timestamp_ns


def test_strategy_b_rejects_wall_that_shifts_strike():
    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000+i*50, iv=11.0-i*.1, oi=10000+i*100) for i in range(3)]
    bars = [SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
            SpotBar(now, 24990, 25010, 24988, 25005)]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    result = evaluate_strategy_b(now_ns=now, expiry="2026-11-19",
        spot_bars=bars, ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH")
    assert result.state == AlertState.WATCH
    assert "WALL_CONTRACT_SHIFTED" in result.reasons


def test_strategy_b_rejects_repeated_oi_observation_timestamps():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    wall[-1] = replace(wall[-1], oi_timestamp_ns=wall[-2].oi_timestamp_ns)
    bars = [
        SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
        SpotBar(now, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(now_ns=now, expiry="2026-11-19",
        spot_bars=bars, ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH")
    assert result.state == AlertState.WATCH
    assert "WALL_OI_TIMESTAMP_NOT_ADVANCING" in result.reasons



def test_strategy_b_accepts_fresh_completed_wall_bucket_older_than_live_quote_window():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    # The newest completed minute observation is 30 seconds old. It is valid
    # history, but must not be subjected to the <=5s live-quote freshness gate.
    wall[-1] = replace(
        wall[-1],
        source_timestamp_ns=now-30*NS,
        sampled_at_ns=now-30*NS,
        spot_timestamp_ns=now-30*NS,
        oi_timestamp_ns=now-30*NS,
    )
    bars = [
        SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
        SpotBar(now, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )
    assert result.state == AlertState.EARLY_ENTRY



def test_strategy_b_accepts_valid_wall_oi_older_than_five_minutes():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    # Keep wall quote/spot events recent and ordered, but make the historical
    # OI snapshots older than five minutes. OI freshness is independent of
    # quote freshness and must prevent a stale wall from authorizing an alert.
    wall = [
        replace(row, source_timestamp_ns=now-(60-15*i)*NS,
                spot_timestamp_ns=now-(60-15*i)*NS,
                oi_timestamp_ns=now-(600-10*i)*NS)
        for i, row in enumerate(wall)
    ]
    bars = [
        SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
        SpotBar(now, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )
    assert result.state == AlertState.EARLY_ENTRY



def test_strategy_b_accepts_valid_price_bars_older_than_two_minutes():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    bars = [
        SpotBar(now-240*NS, 24990, 25002, 24980, 24995),
        SpotBar(now-180*NS, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )
    assert result.state == AlertState.EARLY_ENTRY



def test_strategy_b_accepts_old_prior_bar_when_latest_bar_is_fresh():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    # The latest completed bar is fresh, but the comparison candle is stale.
    bars = [
        SpotBar(now-240*NS, 24990, 25002, 24980, 24995),
        SpotBar(now-60*NS, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_banknifty_strategy_b_emits_positive_support_rejection_on_100_point_grid():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [replace(
        wall_observation(
            token="BANK-PE-58000", option_type="PE", ts=now-(2-i)*60*NS,
            strike=58000, iv=[12.0, 11.95, 11.80][i],
            oi=[10000, 10100, 10300][i],
        ),
        underlying="BANKNIFTY", expiry="2026-11-26", spot_price=58030.0,
    ) for i in range(3)]
    bars = [
        SpotBar(now-60*NS, 58010, 58020, 58000, 58015),
        SpotBar(now, 58010, 58040, 58000, 58035),
    ]
    entry = replace(
        wall_observation(
            token="BANK-CE-58000", option_type="CE", ts=now,
            strike=58000, iv=12.1, oi=9000,
        ),
        underlying="BANKNIFTY", expiry="2026-11-26", spot_price=58030.0,
        bid=99.0, ask=101.0, ltp=100.0,
    )

    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-26", spot_bars=bars,
        underlying="BANKNIFTY", wall_tolerance_points=30.0,
        spot_sync_tolerance_points=10.0,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )

    assert result.state == AlertState.EARLY_ENTRY
    assert result.candidate is not None
    assert result.candidate.underlying == "BANKNIFTY"
    assert result.candidate.expiry == "2026-11-26"
    assert result.candidate.strike == 58000.0
    assert result.candidate.option_type == "CE"


def test_strategy_b_accepts_delayed_but_ordered_entry_quote():
    from dataclasses import replace

    now = 1_800_000_000 * NS
    wall = [wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i]) for i in range(3)]
    bars = [
        SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
        SpotBar(now, 24990, 25010, 24988, 25005),
    ]
    entry = wall_observation(token="CE25000", option_type="CE", ts=now-30*NS,
        strike=25000, iv=12.1, oi=9000)
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(
        now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall,
        entry_quote=entry, direction="BULLISH",
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_strategy_b_accepts_native_iv_with_independent_capture_time():
    from dataclasses import replace
    now = 1_800_000_000 * NS
    def native(row):
        return replace(row, iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE",
                       iv_timestamp_ns=row.source_timestamp_ns-120*NS)
    wall = [native(wall_observation(token="PE25000", option_type="PE", ts=now-(2-i)*60*NS,
        strike=25000, iv=[12.0, 11.95, 11.80][i], oi=[10000, 10100, 10300][i])) for i in range(3)]
    bars = [SpotBar(now-60*NS, 24990, 25002, 24980, 24995),
            SpotBar(now, 24990, 25010, 24988, 25005)]
    entry = native(wall_observation(token="CE25000", option_type="CE", ts=now,
        strike=25000, iv=12.1, oi=9000))
    entry = replace(entry, bid=99.0, ask=101.0, ltp=100.0)
    result = evaluate_strategy_b(now_ns=now, expiry="2026-11-19", spot_bars=bars,
        ce_wall_history=[], pe_wall_history=wall, entry_quote=entry, direction="BULLISH")
    assert result.state == AlertState.EARLY_ENTRY


def _native_b_case(oi_values=(100000, 150000, 150000)):
    from dataclasses import replace
    from datetime import datetime
    from zoneinfo import ZoneInfo

    now = int(datetime(2026, 12, 29, 11, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * NS
    wall = [replace(wall_observation(token="PE25000", option_type="PE",
                ts=now-(2-i)*NS, strike=25000, iv=iv, oi=oi),
                expiry="2026-12-29", iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE",
                sampled_at_ns=now, iv_timestamp_ns=now-(30 if i == 0 else 0)*NS)
            for i, (iv, oi) in enumerate(zip((20.2, 19.9, 19.9), oi_values))]
    entry = replace(wall[-1], token="CE25000", option_type="CE", oi=90000)
    bars = [SpotBar(now-120*NS, 24990, 25002, 24980, 24995),
            SpotBar(now-60*NS, 24990, 25010, 24988, 25005)]
    return wall, dict(now_ns=now, expiry="2026-12-29", spot_bars=bars,
        ce_wall_history=(), entry_quote=entry, direction="BULLISH",
        max_iv_age_ns=90*NS, max_iv_comparison_interval_ns=120*NS,
        current_spot=25005, current_spot_timestamp_ns=now)


def test_native_wall_retained_buildup_and_repeated_capture_use_distinct_baseline():
    wall, kwargs = _native_b_case()
    result = evaluate_strategy_b(pe_wall_history=wall, **kwargs)
    assert result.state == AlertState.EARLY_ENTRY
    checks = result.candidate.metadata["checks"]
    assert checks["wall_oi_rising"]["net_change"] == 50000
    assert checks["wall_oi_rising"]["relative_change_pct"] == 50
    assert checks["wall_iv_cooling"]["previous_iv_timestamp_ns"] == wall[0].iv_timestamp_ns
    assert abs(result.candidate.iv_change_points + 0.3) < 1e-8


def test_native_wall_rejects_conflicting_value_with_identical_capture():
    from dataclasses import replace
    wall, kwargs = _native_b_case()
    wall[-2] = replace(wall[-2], iv=20.2)
    assert evaluate_strategy_b(pe_wall_history=wall, **kwargs).reasons == ("AMBIGUOUS_WALL_CAPTURE",)


def test_native_wall_uses_explicit_distinct_capture_outside_oi_tail():
    from dataclasses import replace
    wall, kwargs = _native_b_case()
    prior = wall[0]
    wall[0] = replace(wall[0], iv=19.9, iv_timestamp_ns=wall[-1].iv_timestamp_ns)
    assert evaluate_strategy_b(pe_wall_history=wall, **kwargs).reasons == ("DISTINCT_NATIVE_IV_BASELINE_MISSING",)
    result = evaluate_strategy_b(pe_wall_history=wall, wall_iv_previous=prior, **kwargs)
    assert result.state == AlertState.EARLY_ENTRY


def test_native_wall_rejects_outdated_comparison_and_current_breach():
    from dataclasses import replace
    wall, kwargs = _native_b_case()
    older = replace(wall[0], iv_timestamp_ns=kwargs["now_ns"]-121*NS)
    assert evaluate_strategy_b(pe_wall_history=[older, *wall[1:]], **kwargs).reasons == ("EXCESSIVE_IV_COMPARISON_INTERVAL",)
    assert evaluate_strategy_b(pe_wall_history=wall, **{**kwargs, "current_spot": 24999}).reasons == ("WALL_ALREADY_BREACHED",)
    stale = [replace(row, timestamp_ns=row.timestamp_ns-60*NS) for row in kwargs["spot_bars"]]
    assert evaluate_strategy_b(pe_wall_history=wall, **{**kwargs, "spot_bars": stale}).reasons == ("WALL_REJECTION_BAR_NOT_CURRENT",)


def test_native_wall_does_not_authorize_flat_or_unwinding_oi():
    for oi in ((100000, 100000, 100000), (100000, 150000, 140000)):
        wall, kwargs = _native_b_case(oi)
        assert evaluate_strategy_b(pe_wall_history=wall, **kwargs).reasons == ("WALL_OI_NOT_RISING",)
