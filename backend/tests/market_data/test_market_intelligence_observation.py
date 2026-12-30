"""Pure deterministic tests: no live market, backtest, replay or sockets."""
from app.market_data.market_intelligence_observation import (
    MAX_WINDOW_NS, MIN_WINDOW_NS, Observation, RollingMarketObservation,
)

SECOND = 1_000_000_000
START = 1_800_000_000 * SECOND


def test_five_minute_eligibility_and_one_hour_cutoff():
    state = RollingMarketObservation()
    for minute in range(61):
        assert state.observe(Observation(START + minute * 60 * SECOND, 100.0 + minute))
    assert state.snapshot(START + 60 * 60 * SECOND).eligible
    assert state.observe(Observation(START + MAX_WINDOW_NS + SECOND, 200.0))
    snapshot = state.snapshot(START + MAX_WINDOW_NS + SECOND)
    assert snapshot.observations[0].timestamp_ns == START + 60 * SECOND
    assert snapshot.eligible


def test_sparse_five_minute_span_does_not_count_as_continuous():
    state = RollingMarketObservation()
    assert state.observe(Observation(START, 100.0))
    assert state.observe(Observation(START + MIN_WINDOW_NS, 101.0))
    snapshot = state.snapshot(START + MIN_WINDOW_NS)
    assert not snapshot.eligible
    assert snapshot.status == "OBSERVATION_DISCONTINUITY"


def test_continuity_rebuilds_after_missing_interval_without_erasing_history():
    state = RollingMarketObservation()
    for minute in range(6):
        assert state.observe(Observation(START + minute * 60 * SECOND, 100.0))
    assert state.snapshot(START + 5 * 60 * SECOND).eligible
    assert state.observe(Observation(START + 20 * 60 * SECOND, 101.0))
    assert state.snapshot(START + 20 * 60 * SECOND).status == "OBSERVATION_DISCONTINUITY"
    for minute in range(21, 26):
        assert state.observe(Observation(START + minute * 60 * SECOND, 101.0))
    recovered = state.snapshot(START + 25 * 60 * SECOND)
    assert recovered.eligible
    assert recovered.coverage_ns == 25 * 60 * SECOND


def test_oi_delta_only_on_new_provenance_and_value():
    state = RollingMarketObservation()
    assert state.observe(Observation(START, 100, oi=1000, oi_timestamp_ns=START))
    assert state.observe(Observation(START + SECOND, 100, oi=1000, oi_timestamp_ns=START))
    assert state.observe(Observation(START + 2 * SECOND, 100, oi=1000,
                                     oi_timestamp_ns=START + 2 * SECOND))
    assert state.observe(Observation(START + 3 * SECOND, 101, oi=1100,
                                     oi_timestamp_ns=START + 3 * SECOND))
    assert len(state.snapshot(START + 3 * SECOND).oi_changes) == 1
    assert state.snapshot(START + 3 * SECOND).oi_changes[0].delta == 100


def test_out_of_order_and_conflicting_oi_fail_closed():
    state = RollingMarketObservation()
    assert state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    assert not state.observe(Observation(START, 100, oi=200, oi_timestamp_ns=START))
    assert state.observe(Observation(START + SECOND, 100, oi=200, oi_timestamp_ns=START))
    assert state.snapshot(START + SECOND).status == "OBSERVATION_GAP"
    assert not state.snapshot(START + SECOND).oi_changes


def test_invalid_inputs_and_staleness():
    state = RollingMarketObservation()
    assert not state.observe(Observation(START, float("nan")))
    assert not state.observe(Observation(START, 100, oi=True))
    assert not state.observe(Observation(START, 100, oi=10, oi_timestamp_ns=START + 1))
    assert state.observe(Observation(START, 100))
    assert state.snapshot(START + 61 * SECOND).status == "STALE"


def test_bounded_overflow_never_authorizes_signal():
    state = RollingMarketObservation(max_events=2)
    for offset in (0, 60, 120):
        assert state.observe(Observation(START + offset * SECOND, 100))
    assert state.snapshot(START + 120 * SECOND).status == "OBSERVATION_GAP"


def test_invalid_price_types_are_rejected_without_exception():
    rolling = RollingMarketObservation()
    assert not rolling.observe(Observation(1_800_000_000_000_000_000, "100"))
    assert not rolling.observe(Observation(1_800_000_000_000_000_000, True))


def test_stale_carried_oi_never_becomes_fresh_baseline():
    base = 1_800_000_000_000_000_000
    rolling = RollingMarketObservation()
    assert rolling.observe(Observation(base+120_000_000_000, 100,
                                      oi=100, oi_timestamp_ns=base))
    assert rolling.snapshot(base+120_000_000_000).last_oi_timestamp_ns is None
    assert rolling.observe(Observation(base+121_000_000_000, 101,
                                      oi=110, oi_timestamp_ns=base+121_000_000_000))
    assert not rolling.snapshot(base+121_000_000_000).oi_changes


def test_stale_intermediate_oi_cannot_move_trusted_baseline():
    state = RollingMarketObservation()
    assert state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    assert state.observe(Observation(START + 120 * SECOND, 101,
                                     oi=200, oi_timestamp_ns=START + 30 * SECOND))
    assert state.snapshot(START + 120 * SECOND).last_oi_timestamp_ns is None
    assert state.observe(Observation(START + 121 * SECOND, 102,
                                     oi=220, oi_timestamp_ns=START + 121 * SECOND))
    assert not state.snapshot(START + 121 * SECOND).oi_changes
    assert state.observe(Observation(START + 122 * SECOND, 103,
                                     oi=230, oi_timestamp_ns=START + 122 * SECOND))
    changes = state.snapshot(START + 122 * SECOND).oi_changes
    assert len(changes) == 1
    assert changes[0].delta == 10
    assert changes[0].previous_timestamp_ns == START + 121 * SECOND


def test_repeated_quotes_do_not_evict_oi_journal_or_create_false_gap():
    state = RollingMarketObservation(max_events=4)
    assert state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    assert state.observe(Observation(START + SECOND, 101, oi=110,
                                     oi_timestamp_ns=START + SECOND))
    assert state.observe(Observation(START + 2 * SECOND, 102, oi=120,
                                     oi_timestamp_ns=START + 2 * SECOND))
    assert state.observe(Observation(START + 3 * SECOND, 103, oi=120,
                                     oi_timestamp_ns=START + 2 * SECOND))
    snapshot = state.snapshot(START + 3 * SECOND)
    assert snapshot.status != "OBSERVATION_GAP"
    assert [change.delta for change in snapshot.oi_changes] == [10, 10]


def test_oi_journal_overflow_marks_gap_without_unbounded_growth():
    state = RollingMarketObservation(max_events=2)
    for i in range(3):
        assert state.observe(Observation(START + i * SECOND, 100 + i,
                                         oi=100 + i * 10,
                                         oi_timestamp_ns=START + i * SECOND))
    snapshot = state.snapshot(START + 2 * SECOND)
    assert snapshot.status == "OBSERVATION_GAP"
    assert len(snapshot.oi_changes) <= 2


def test_explicit_session_reset_clears_intraday_state_and_oi_baseline():
    state = RollingMarketObservation(max_events=2)
    assert state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    assert state.observe(Observation(START + SECOND, 101, oi=110,
                                     oi_timestamp_ns=START + SECOND))
    assert state.observe(Observation(START + 2 * SECOND, 102, oi=120,
                                     oi_timestamp_ns=START + 2 * SECOND))
    assert state.snapshot(START + 2 * SECOND).status == "OBSERVATION_GAP"
    state.reset_session()
    after = state.snapshot(START + 2 * SECOND)
    assert after.status == "WARMING"
    assert not after.observations
    assert not after.oi_changes
    assert after.last_oi_timestamp_ns is None
    assert state.observe(Observation(START + 3 * SECOND, 103,
                                     oi=500, oi_timestamp_ns=START + 3 * SECOND))
    assert not state.snapshot(START + 3 * SECOND).oi_changes


def test_session_reset_does_not_infer_cross_session_oi_velocity():
    state = RollingMarketObservation()
    assert state.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    state.reset_session()
    assert state.observe(Observation(START + MAX_WINDOW_NS + SECOND, 101,
                                     oi=900, oi_timestamp_ns=START + MAX_WINDOW_NS + SECOND))
    assert not state.snapshot(START + MAX_WINDOW_NS + SECOND).oi_changes
