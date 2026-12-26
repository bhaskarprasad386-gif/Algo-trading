from dataclasses import replace
from app.scanner.iv_skew_flip.alerts.conditions import evaluate_strategy_a, even_strikes, NS
from app.scanner.iv_skew_flip.alerts.models import AlertState, OptionObservation, SpotBar


def observation(*, token, option_type, ts, iv, volume, oi=1000, premium=100.0):
    return OptionObservation(token, "NIFTY", "2026-11-19", 25000.0, option_type,
        ts, ts, ts, 25000.0, iv, "BID_ASK_MIDPOINT", premium-0.5, premium,
        premium, oi, ts, volume)


def setup():
    now = 1_800_000_000 * NS
    bars = [SpotBar(now-(15-i)*60*NS, 25000, 25010, 24990, 25000) for i in range(15)]
    ce_all = [observation(token="CE1", option_type="CE", ts=now-(4-i)*60*NS,
        iv=[10.0, 10.1, 10.15, 10.3, 10.4][i], volume=[100,110,120,130,500][i],
        oi=1000-i*10, premium=100+i) for i in range(5)]
    pe_all = [observation(token="PE1", option_type="PE", ts=now-(2-i)*60*NS,
        iv=[10.0,10.01,10.02][i], volume=100+i*10, premium=90) for i in range(3)]
    return now, bars, ce_all, pe_all


def test_strategy_a_emits_early_entry_without_breakout_close():
    now, bars, ce, pe = setup()
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY
    assert result.candidate is not None
    assert result.candidate.direction == "BULLISH"
    assert result.candidate.volume_ratio == 37.0


def test_strategy_a_uses_fresh_live_quote_not_stale_completed_minute_close():
    now, bars, ce, pe = setup()
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_strategy_a_accepts_valid_live_observation_after_six_second_delay():
    now, bars, ce, pe = setup()
    stale_live = observation(
        token="CE1", option_type="CE", ts=now-6*NS,
        iv=10.4, volume=500, oi=960, premium=105,
    )
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=stale_live, live_pe=pe[-1], live_target=stale_live,
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_strategy_a_rejects_live_leg_that_reuses_last_completed_quote():
    now, bars, ce, pe = setup()
    # A repeated source observation is not a new change, even though no age
    # threshold is imposed. The source timestamp must advance to count as change.
    ce_history = (
        replace(ce[-3], source_timestamp_ns=now-62*NS),
        replace(ce[-2], source_timestamp_ns=now-2*NS, spot_timestamp_ns=now,
                oi_timestamp_ns=now-2*NS),
    )
    repeated_live_ce = replace(
        ce[-2], source_timestamp_ns=now-2*NS, spot_timestamp_ns=now,
        oi_timestamp_ns=now-2*NS,
    )
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce_history, pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=repeated_live_ce, live_pe=pe[-1], live_target=ce[-1],
    )
    assert result.state == AlertState.WATCH
    assert "LIVE_OBSERVATION_NOT_ADVANCED" in result.reasons


def test_even_strikes_includes_full_nifty_50_point_grid():
    assert even_strikes([24950, 25000, 25050, 25100, 25100, 25125]) == (
        24950.0, 25000.0, 25050.0, 25100.0,
    )


def test_strategy_a_rejects_oi_decline_without_a_new_broker_oi_observation():
    now, bars, ce, pe = setup()
    stale_oi_live = replace(ce[-1], oi_timestamp_ns=ce[-2].oi_timestamp_ns)
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=stale_oi_live,
    )
    assert result.state == AlertState.WATCH
    assert "LIVE_OI_NOT_UPDATED" in result.reasons


def test_strategy_a_accepts_valid_spot_history_outside_two_minute_age_window():
    now, bars, ce, pe = setup()
    stale_bars = [
        replace(bar, timestamp_ns=bar.timestamp_ns-3*60*NS)
        for bar in bars
    ]
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=stale_bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_strategy_a_accepts_asynchronous_ce_pe_observations():
    now, bars, ce, pe = setup()
    shifted_pe = [
        replace(
            row,
            source_timestamp_ns=row.source_timestamp_ns-60*NS,
            oi_timestamp_ns=row.oi_timestamp_ns-60*NS,
        )
        for row in pe[-3:-1]
    ]
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=shifted_pe, target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY



def test_strategy_a_accepts_valid_historical_oi_older_than_five_minutes():
    now, bars, ce, pe = setup()
    stale_target = [
        replace(row, oi_timestamp_ns=now-301*NS)
        for row in ce[:4]
    ]
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=stale_target,
        direction="BULLISH", live_ce=ce[-1], live_pe=pe[-1],
        live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_strategy_a_records_independent_oi_timestamp_without_quote_time_alignment():
    now, bars, ce, pe = setup()
    # OI is an independently timestamped market field; it need not share
    # the option quote's exact source timestamp.
    future_oi = replace(ce[2], oi_timestamp_ns=ce[2].source_timestamp_ns+1)
    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-19", bars=bars,
        ce=(future_oi, ce[3]), pe=pe[-3:-1], target=ce[:4],
        direction="BULLISH", live_ce=ce[-1], live_pe=pe[-1],
        live_target=ce[-1],
    )
    assert result.state == AlertState.EARLY_ENTRY


def test_banknifty_strategy_a_emits_positive_path_on_100_point_grid():
    now, bars, ce, pe = setup()
    bank = lambda row: replace(
        row, underlying="BANKNIFTY", expiry="2026-11-26",
        strike=58000.0, spot_price=58100.0,
    )
    bank_ce = [bank(row) for row in ce]
    bank_pe = [bank(row) for row in pe]
    bank_bars = [replace(
        bar, open=bar.open+33100, high=bar.high+33100,
        low=bar.low+33100, close=bar.close+33100,
    ) for bar in bars]

    result = evaluate_strategy_a(
        now_ns=now, expiry="2026-11-26", bars=bank_bars,
        underlying="BANKNIFTY", max_consolidation_points=110.0,
        spot_sync_tolerance_points=10.0,
        ce=bank_ce[-3:-1], pe=bank_pe[-3:-1], target=bank_ce[:4],
        direction="BULLISH", live_ce=bank_ce[-1],
        live_pe=bank_pe[-1], live_target=bank_ce[-1],
    )

    assert result.state == AlertState.EARLY_ENTRY
    assert result.candidate is not None
    assert result.candidate.underlying == "BANKNIFTY"
    assert result.candidate.expiry == "2026-11-26"
    assert result.candidate.strike == 58000.0
    assert result.candidate.option_type == "CE"


def test_strategy_a_accepts_real_broker_native_iv_and_rejects_invalid_provenance():
    now, bars, ce, pe = setup()
    def native(row):
        return replace(row, iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE",
                       iv_timestamp_ns=row.source_timestamp_ns-120*NS)
    ce, pe = list(map(native, ce)), list(map(native, pe))
    ce[-1] = replace(ce[-1], iv=10.5)  # distinct capture gain .20, above .18
    def evaluate(live):
        return evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
            ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
            live_ce=live, live_pe=pe[-1], live_target=live)
    assert evaluate(ce[-1]).state == AlertState.EARLY_ENTRY
    for invalid in (replace(ce[-1], iv_source="LOCAL_MODEL"),
                    replace(ce[-1], iv_timestamp_ns=None),
                    replace(ce[-1], iv_timestamp_ns=now+1),
                    replace(ce[-1], iv_timestamp_ns=True)):
        assert evaluate(invalid).state == AlertState.WATCH


def test_cached_oi_does_not_hide_qualified_pressure_warning():
    now, bars, ce, pe = setup()
    live = replace(ce[-1], oi_timestamp_ns=ce[-2].oi_timestamp_ns, oi=ce[-2].oi)
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=live, live_pe=pe[-1], live_target=live)
    assert result.state == AlertState.WATCH and result.candidate is None
    assert result.reasons == ("LIVE_OI_NOT_UPDATED",)
    assert result.pressure_warning["state"] == "PRE_MOVE"
    assert result.pressure_warning["signals_allowed"] is False
    assert result.pressure_warning["volume_ratio"] == 37.0


def test_cached_oi_does_not_create_warning_without_volume_pressure():
    now, bars, ce, pe = setup()
    live = replace(ce[-1], oi_timestamp_ns=ce[-2].oi_timestamp_ns, oi=ce[-2].oi,
                   volume=ce[-2].volume+1)
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=live, live_pe=pe[-1], live_target=live)
    assert result.state == AlertState.WATCH
    assert result.candidate is None and result.pressure_warning is None
    assert "VOLUME_EXPANSION_MISSING" in result.reasons


def test_new_falling_oi_keeps_original_entry_not_warning():
    now, bars, ce, pe = setup()
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1])
    assert result.state == AlertState.EARLY_ENTRY and result.candidate is not None
    assert result.pressure_warning is None


def test_established_breakout_is_continuation_not_new_early_entry():
    now, bars, ce, pe = setup()
    bars[-2] = replace(bars[-2], high=25022, close=25020)
    bars[-1] = replace(bars[-1], high=25025, close=25023)
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
        current_spot=25024, current_spot_timestamp_ns=now)
    assert result.state == AlertState.WATCH and result.candidate is None
    assert result.reasons == ("BREAKOUT_ALREADY_ESTABLISHED",)
    assert result.pressure_warning["state"] == "CONTINUATION"
    assert result.pressure_warning["signals_allowed"] is False
    assert result.pressure_warning["structure"]["reference_high"] == 25010


def test_first_breakout_close_does_not_block_early_entry():
    now, bars, ce, pe = setup()
    bars[-1] = replace(bars[-1], high=25022, close=25020)
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
        current_spot=25021, current_spot_timestamp_ns=now)
    assert result.state == AlertState.EARLY_ENTRY
    assert result.candidate is not None


def test_bearish_continuation_and_reclaim_are_mirrored():
    from app.scanner.iv_skew_flip.alerts.conditions import _established_breakout
    now, bars, _, _ = setup()
    bars[-2] = replace(bars[-2], low=24978, close=24980)
    bars[-1] = replace(bars[-1], low=24975, close=24977)
    assert _established_breakout(bars, "BEARISH", 24976, now)["reference_low"] == 24990
    assert _established_breakout(bars, "BEARISH", 25000, now) is None
    assert _established_breakout(bars, "BEARISH", 24976, bars[-3].timestamp_ns) is None


def test_banknifty_shadow_calibration_uses_disjoint_prior_windows_and_bounded_limit():
    from app.scanner.iv_skew_flip.alerts.conditions import consolidation_shadow
    start = 1_800_000_000 * NS
    ranges = (140, 180, 160, 150)
    bars = [SpotBar(start+i*60*NS, 64600, 64600+ranges[i//15]/2,
                    64600-ranges[i//15]/2, 64600) for i in range(60)]
    result = consolidation_shadow(bars, fixed_limit=110,
        session_start_ns=start, now_ns=bars[-1].timestamp_ns)
    assert result["status"] == "READY"
    assert result["prior_ranges"] == [140, 180, 160]
    assert result["shadow_limit"] == 160
    assert result["fixed_pass"] is False and result["shadow_pass"] is True
    assert result["authorization"] == "OBSERVATION_ONLY"
    assert result["reference_end_ns"] < bars[-15].timestamp_ns
    wider = [replace(b, high=64700, low=64500) for b in bars]
    capped = consolidation_shadow(wider, fixed_limit=110, session_start_ns=start,
                                 now_ns=bars[-1].timestamp_ns)
    assert capped["shadow_limit"] == 165
    assert capped["shadow_pass"] is False


def test_shadow_calibration_refuses_previous_session_and_bad_bar_order():
    from app.scanner.iv_skew_flip.alerts.conditions import consolidation_shadow
    start = 1_800_000_000 * NS
    bars = [SpotBar(start+i*60*NS, 25000, 25010, 24990, 25000) for i in range(60)]
    assert consolidation_shadow(bars, fixed_limit=55, session_start_ns=start+NS,
                                now_ns=bars[-1].timestamp_ns)["status"] == "WARMING"
    bars[20] = replace(bars[20], timestamp_ns=bars[19].timestamp_ns)
    assert consolidation_shadow(bars, fixed_limit=55, session_start_ns=start,
                                now_ns=bars[-1].timestamp_ns)["status"] == "INVALID_BAR_ORDER"


def test_shadow_calibration_does_not_relax_live_consolidation_gate():
    from app.scanner.iv_skew_flip.alerts.conditions import consolidation_shadow
    now, bars, ce, pe = setup()
    bars = [replace(b, high=25040, low=24960) for b in bars]
    prior = [SpotBar(bars[0].timestamp_ns-(45-i)*60*NS,25000,25050,24950,25000)
             for i in range(45)]
    calibration = consolidation_shadow(prior+bars, fixed_limit=55,
        session_start_ns=prior[0].timestamp_ns, now_ns=now)
    inputs = dict(now_ns=now, expiry="2026-11-19", bars=bars, ce=ce[-3:-1],
        pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1],live_pe=pe[-1],live_target=ce[-1])
    assert evaluate_strategy_a(**inputs, max_consolidation_points=55).reasons == ("NOT_CONSOLIDATING",)
    assert evaluate_strategy_a(**inputs, max_consolidation_points=calibration["shadow_limit"]).state == AlertState.EARLY_ENTRY


def test_completely_missing_oi_allows_pressure_warning_not_entry():
    now, bars, ce, pe = setup()
    ce = [replace(row, oi=None, oi_timestamp_ns=None) for row in ce]
    pe = [replace(row, oi=None, oi_timestamp_ns=None) for row in pe]
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1])
    assert result.state == AlertState.WATCH and result.candidate is None
    assert result.reasons == ("OI_MISSING",)
    assert result.pressure_warning["reason"] == "OI_MISSING"
    assert result.pressure_warning["signals_allowed"] is False


def test_missing_oi_with_invalid_price_pressure_never_creates_warning():
    now, bars, ce, pe = setup()
    live = replace(ce[-1], oi=None, oi_timestamp_ns=None, ask=ce[-2].ask, bid=ce[-2].bid)
    result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
        ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
        live_ce=live, live_pe=pe[-1], live_target=live)
    assert result.candidate is None and result.pressure_warning is None
    assert result.reasons == ("PREMIUM_NOT_RISING",)


def test_malformed_oi_is_not_promoted_to_missing_oi_warning():
    now, bars, ce, pe = setup()
    for live in (replace(ce[-1], oi=-1, oi_timestamp_ns=None),
                 replace(ce[-1], oi=None, oi_timestamp_ns=now),
                 replace(ce[-1], oi_timestamp_ns=now+1)):
        result = evaluate_strategy_a(now_ns=now, expiry="2026-11-19", bars=bars,
            ce=ce[-3:-1], pe=pe[-3:-1], target=ce[:4], direction="BULLISH",
            live_ce=live, live_pe=pe[-1], live_target=live)
        assert result.candidate is None and result.pressure_warning is None


def test_distinct_quote_history_cannot_be_manufactured_by_oi_changes():
    now, bars, ce, pe = setup()
    only_two_quotes = [ce[0], replace(ce[0], oi_timestamp_ns=ce[0].oi_timestamp_ns+1),
                       replace(ce[0], oi_timestamp_ns=ce[0].oi_timestamp_ns+2), ce[3]]
    result = evaluate_strategy_a(now_ns=now, expiry=ce[-1].expiry, bars=bars,
        ce=ce[-3:-1], pe=pe[:-1], target=only_two_quotes, direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1])
    assert result.reasons == ("INSUFFICIENT_DISTINCT_QUOTE_HISTORY",)


def test_strict_live_combined_native_iv_with_missing_oi_and_two_futures_lanes():
    now, bars, ce, pe = setup()
    def native(row):
        return replace(row, iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE",
                       iv_timestamp_ns=row.source_timestamp_ns, oi=None, oi_timestamp_ns=None)
    ce, pe = list(map(native, ce)), list(map(native, pe))
    # Native change is from its independent prior capture, so go beyond
    # both the 0.18-point threshold and the previous ask.
    ce[-1] = replace(ce[-1], iv=10.6)
    kwargs = dict(now_ns=now, expiry=ce[-1].expiry, bars=bars,
        ce=ce[-3:-1], pe=pe[:-1], target=ce[:4], direction="BULLISH",
        live_ce=ce[-1], live_pe=pe[-1], live_target=ce[-1],
        require_joint_futures=True)
    assert evaluate_strategy_a(**kwargs).reasons == ("FUTURES_CONFIRMATION_REQUIRED",)
    for evidence in ({"early_futures": {"label":"EARLY_PRESSURE", "direction":"BULLISH"}},
                     {"confirmed_futures": {"label":"STRONG", "direction":"BULLISH"}}):
        result = evaluate_strategy_a(**kwargs, **evidence)
        assert result.state == AlertState.EARLY_ENTRY, result.reasons
        assert result.candidate.metadata["checks"]["oi_falling"]["required"] is False
        assert result.candidate.metadata["checks"]["oi_falling"]["fresh"] is False
    opposed = {"label":"STRONG", "direction":"BEARISH"}
    assert evaluate_strategy_a(**kwargs, confirmed_futures=opposed).candidate is None
    untraded = replace(ce[-1], ltp=ce[-2].ltp)
    assert evaluate_strategy_a(**{**kwargs,"live_ce":untraded,"live_target":untraded},
        confirmed_futures={"label":"STRONG","direction":"BULLISH"}).candidate is None
