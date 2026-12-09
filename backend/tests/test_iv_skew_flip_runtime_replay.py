from datetime import datetime
from threading import Event
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.engine import OptionQuote
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner import page_push_websocket as page_push


IST = ZoneInfo("Asia/Kolkata")
NOW = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
NOW_NS = 1_800_000_000_000_000_000
EXPIRY = "2026-11-12"
PAGE = "iv-skew-flip"


class ReplaySpotFeed:
    def __init__(self):
        self.value = SpotSnapshot(100.0, NOW_NS)

    def spot_snapshot(self, _symbol):
        return self.value

    def last_spot_snapshot(self, _symbol):
        return self.value

    def snapshot(self):
        return {"status": "LIVE", "spot": {"NIFTY": self.value.price}}

    def stop(self):
        return None


class ReplayOptionFeed:
    def __init__(self, quotes):
        self.quotes = tuple(quotes)
        self._universe = SimpleNamespace(expiry=EXPIRY)

    def latest_quotes(self):
        return self.quotes

    def snapshot(self, now_ns=None):
        return {
            "status": "LIVE",
            "expected_contracts": len(self.quotes),
            "available_contracts": len(self.quotes),
            "fresh_contracts": len(self.quotes),
            "missing_contracts": 0,
        }

    def resolved_universe(self):
        return None

    def stop(self):
        return None


class ReplayBrokerIVCache:
    def snapshot(self):
        return {"status": "READY"}

    def enrich_available(self, _stream_id, quotes, now_ns=None):
        return tuple(quotes)


def _quotes(source_ns, *, premium, oi):
    rows = []
    # The evaluator pairs CE at ATM/+1/+2 with PE at ATM/-1/-2.
    # Include both wings so all three symmetric skew pairs are represented.
    for strike, ce_iv, pe_iv in (
        (0.0, 0.24, 0.22),
        (50.0, 0.23, 0.21),
        (100.0, 0.20, 0.18),
        (150.0, 0.22, 0.20),
        (200.0, 0.24, 0.22),
    ):
        for side, iv in (("CE", ce_iv), ("PE", pe_iv)):
            token = f"NIFTY-{strike:g}-{side}"
            is_atm_call = strike == 100.0 and side == "CE"
            rows.append(OptionQuote(
                underlying="NIFTY",
                expiry=EXPIRY,
                strike=strike,
                option_type=side,
                timestamp_ns=source_ns,
                ltp=premium if is_atm_call else 100.0,
                bid=(premium if is_atm_call else 100.0) - 0.5,
                ask=(premium if is_atm_call else 100.0) + 0.5,
                oi=oi if is_atm_call else 1_000,
                volume=10_000,
                token=token,
                oi_timestamp_ns=source_ns,
                broker_iv=iv,
                iv_source="ANGEL_ONE",
                iv_timestamp_ns=source_ns,
            ))
    return tuple(rows)


def test_real_sampler_runtime_signal_and_page_push_replay(monkeypatch):
    """Replay source observations through the real sampler and runtime, then the bounded page publisher."""
    prior_ns = NOW_NS - 300_000_000_000
    prior_quotes = _quotes(prior_ns, premium=100.0, oi=1_000)
    current_quotes = _quotes(NOW_NS, premium=110.0, oi=900)
    source = ReplayOptionFeed(prior_quotes)
    spot = ReplaySpotFeed()

    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: spot.spot_snapshot("NIFTY"),
        config=None,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
    )
    # The first real sample seeds the source-timestamped OI reference.
    first_sample = sampler.sample_once(
        now_ns=prior_ns,
        now=NOW,
        spot=SpotSnapshot(100.0, prior_ns),
    )
    assert first_sample["sampled_at_ns"] == prior_ns

    source.quotes = current_quotes
    second_sample = sampler.sample_once(
        now_ns=NOW_NS,
        now=NOW,
        spot=SpotSnapshot(100.0, NOW_NS),
    )
    assert second_sample["sampled_at_ns"] == NOW_NS
    assert sampler.oi_reference("NIFTY-100-CE", lookback_seconds=300) is not None

    runtime = IVSkewFlipRuntime(
        instrument_master=SimpleNamespace(),
        spot_feed=spot,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
        broker_iv_cache=ReplayBrokerIVCache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = source
    runtime._samplers["NIFTY_WEEKLY"] = sampler

    persisted = []
    persisted_event = Event()

    def persist(page, event, data):
        persisted.append((page, event, data))
        persisted_event.set()
        return True

    publisher = page_push._PagePushPublisher(persist, capacity=8)
    runtime.set_page_update_callback(
        lambda snapshot: publisher.publish(PAGE, "PATCH", {"runtime": snapshot})
    )
    # Keep the real runtime evaluation and refresh callback path, while bypassing
    # universe rotation: this replay already owns a fixed, complete contract set.
    monkeypatch.setattr(runtime, "_refresh_stream", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_equity_pressure", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_evaluate_early_move", lambda *_args, **_kwargs: ({}, {}))
    monkeypatch.setattr(runtime, "_rows_by_stream", {"NIFTY_WEEKLY": (), "BANKNIFTY_MONTHLY": ()})

    snapshot = runtime.refresh_once()
    assert persisted_event.wait(timeout=2.0)
    publisher.close(timeout_seconds=2.0)

    assert len(persisted) == 1
    page, event, data = persisted[0]
    assert (page, event) == (PAGE, "PATCH")
    signal = data["runtime"]["signals"]["NIFTY_WEEKLY"]
    assert signal["evaluated_at_ns"] == NOW_NS
    assert signal["evaluation_interval_seconds"] == 60.0
    assert signal["strategies"][0]["strategy"] == "IV_SKEW"
    assert signal["strategies"][0]["status"] == "SIGNAL"
    assert signal["strategies"][2]["strategy"] == "GAMMA_BLAST"
    assert signal["strategies"][2]["status"] == "SIGNAL"
    assert signal["strategies"][2]["direction"] == "BULLISH"
    assert signal["confluence"]["status"] == "SIGNAL"
    assert signal["confluence"]["direction"] == "BULLISH"
    assert signal["signals_allowed"] is True
    assert data["runtime"]["signals"]["NIFTY_WEEKLY"] == snapshot["signals"]["NIFTY_WEEKLY"]


def _continuous_cpu_pressure_analytics_handler(payload):
    """Stay CPU-bound until the supervisor terminates the isolated child."""
    value = 0
    for index in range(int(payload.get("iterations", 1_000_000_000_000))):
        value = (value + index) % 1_000_000_007
    return {"value": value}


class _TimedSamplerQuoteSource:
    def __init__(self):
        from threading import Lock
        import time

        self._lock = Lock()
        self.sample_calls = []
        self._time = time
        self._universe = SimpleNamespace(expiry="2030-01-31")

    def latest_quotes(self):
        now_ns = self._time.time_ns() - 1_000_000_000
        with self._lock:
            self.sample_calls.append(self._time.monotonic())
        return (OptionQuote(
            underlying="NIFTY",
            expiry=self._universe.expiry,
            strike=22000.0,
            option_type="CE",
            timestamp_ns=now_ns,
            ltp=100.0,
            bid=99.5,
            ask=100.5,
            oi=1000,
            volume=10000,
            token="NIFTY-22000-CE",
            oi_timestamp_ns=now_ns,
            broker_iv=0.20,
            iv_source="ANGEL_ONE",
            iv_timestamp_ns=now_ns,
        ),)


def test_real_one_second_sampler_keeps_cadence_during_isolated_analytics_cpu_pressure():
    """A CPU-bound analytics child must not starve the real IV sampler thread."""
    import time

    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    source = _TimedSamplerQuoteSource()
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: SpotSnapshot(22000.0, time.time_ns() - 1_000_000_000),
        config=None,
        interval_seconds=1.0,
        clock_ns=time.time_ns,
        clock_datetime=lambda: datetime.now(IST),
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_continuous_cpu_pressure_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=1,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=20,
            restart_limit=0,
            startup_timeout_seconds=8,
            shutdown_timeout_seconds=0.1,
            max_payload_bytes=1024,
            max_result_bytes=1024,
        ),
    )
    try:
        assert supervisor.start() is True
        job_id = supervisor.submit({"iterations": 1_000_000_000_000})
        assert job_id is not None
        # Give the spawned child time to enter its CPU loop before measuring
        # the real sampler's periodic worker.
        time.sleep(0.2)
        assert supervisor.snapshot()["worker_alive"] is True

        sampler.start()
        deadline = time.monotonic() + 5.5
        while time.monotonic() < deadline:
            with source._lock:
                if len(source.sample_calls) >= 5:
                    break
            time.sleep(0.02)
        sampler.stop(timeout_seconds=2.0)

        with source._lock:
            sample_times = tuple(source.sample_calls)
        assert len(sample_times) >= 5
        gaps = [
            sample_times[index] - sample_times[index - 1]
            for index in range(1, len(sample_times))
        ]
        # This is a scheduling guard, not a microbenchmark: allow CI jitter,
        # while still detecting multi-second starvation of the one-second loop.
        assert max(gaps) < 2.5
        assert supervisor.snapshot()["worker_alive"] is True
        assert sampler.snapshot()["status"] == "LIVE"
    finally:
        sampler.stop(timeout_seconds=2.0)
        supervisor.stop(timeout=0.1)


def test_iv_signal_evaluation_cadence_remains_fixed_at_sixty_seconds(monkeypatch):
    """Keep the existing 60-second strategy cadence independent of refresh calls."""
    runtime = IVSkewFlipRuntime(
        instrument_master=SimpleNamespace(),
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
    )
    evaluations = []
    monkeypatch.setattr(
        runtime,
        "_evaluate_symbol",
        lambda stream_id, _config, _now, now_ns: evaluations.append((stream_id, now_ns)) or True,
    )

    runtime._maybe_evaluate(NOW, NOW_NS)
    assert len(evaluations) == 2

    runtime._maybe_evaluate(NOW, NOW_NS + 59_999_999_999)
    assert len(evaluations) == 2

    runtime._maybe_evaluate(NOW, NOW_NS + 60_000_000_000)
    assert len(evaluations) == 4



def test_real_sampler_and_sixty_second_signal_evaluator_survive_analytics_cpu_pressure(monkeypatch):
    """Exercise the real sampler and real IV evaluator while the isolated worker saturates a CPU."""
    import time

    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    class CountingReplayOptionFeed(ReplayOptionFeed):
        def __init__(self, quotes):
            super().__init__(quotes)
            from threading import Lock
            self.read_lock = Lock()
            self.read_count = 0

        def latest_quotes(self):
            with self.read_lock:
                self.read_count += 1
            return super().latest_quotes()

    prior_ns = NOW_NS - 300_000_000_000
    source = CountingReplayOptionFeed(_quotes(prior_ns, premium=100.0, oi=1_000))
    spot = ReplaySpotFeed()
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: spot.spot_snapshot("NIFTY"),
        config=None,
        interval_seconds=1.0,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
    )
    sampler.sample_once(
        now_ns=prior_ns,
        now=NOW,
        spot=SpotSnapshot(100.0, prior_ns),
    )
    source.quotes = _quotes(NOW_NS, premium=110.0, oi=900)
    sampler.sample_once(
        now_ns=NOW_NS,
        now=NOW,
        spot=SpotSnapshot(100.0, NOW_NS),
    )
    assert sampler.oi_reference("NIFTY-100-CE", lookback_seconds=300) is not None

    runtime = IVSkewFlipRuntime(
        instrument_master=SimpleNamespace(),
        spot_feed=spot,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
        broker_iv_cache=ReplayBrokerIVCache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = source
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._rows_by_stream = {"NIFTY_WEEKLY": (), "BANKNIFTY_MONTHLY": ()}

    # Preserve the real _maybe_evaluate -> _evaluate_symbol -> strategy-engine
    # path. Only unrelated universe rotation / persistence side paths are held
    # constant so this test measures scanner continuity, not DB or HTTP latency.
    monkeypatch.setattr(runtime, "_refresh_stream", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_equity_pressure", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_evaluate_early_move", lambda *_args, **_kwargs: ({}, {}))

    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_continuous_cpu_pressure_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=1,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=20,
            restart_limit=0,
            startup_timeout_seconds=8,
            shutdown_timeout_seconds=0.1,
            max_payload_bytes=1024,
            max_result_bytes=1024,
        ),
    )
    try:
        assert supervisor.start() is True
        assert supervisor.submit({"iterations": 1_000_000_000_000}) is not None
        time.sleep(0.2)
        assert supervisor.snapshot()["worker_alive"] is True

        sampler.start()

        started = time.monotonic()
        runtime._maybe_evaluate(NOW, NOW_NS)
        evaluation_duration = time.monotonic() - started
        assert evaluation_duration < 2.5
        assert supervisor.snapshot()["worker_alive"] is True

        first = runtime._signals["NIFTY_WEEKLY"]
        assert first["evaluated_at_ns"] == NOW_NS
        assert first["evaluation_interval_seconds"] == 60.0
        assert len(first["strategies"]) == 3

        reads_after_evaluation = source.read_count
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline and source.read_count <= reads_after_evaluation:
            time.sleep(0.02)
        assert source.read_count > reads_after_evaluation
        assert sampler.snapshot()["status"] == "LIVE"

        # The real cadence gate must still suppress a premature evaluation.
        runtime._maybe_evaluate(NOW, NOW_NS + 59_999_999_999)
        assert runtime._signals["NIFTY_WEEKLY"]["evaluated_at_ns"] == NOW_NS

        # At the existing 60-second boundary, the real strategy evaluator runs
        # again; no test-only shortcut or cadence change is introduced.
        runtime._maybe_evaluate(NOW, NOW_NS + 60_000_000_000)
        assert runtime._signals["NIFTY_WEEKLY"]["evaluated_at_ns"] == NOW_NS + 60_000_000_000
        assert supervisor.snapshot()["worker_alive"] is True

    finally:
        sampler.stop(timeout_seconds=2.0)
        supervisor.stop(timeout=0.1)


def _memory_and_crash_analytics_handler(payload):
    """Inject bounded memory pressure or a killable in-flight analytics job."""
    if "allocation_bytes" in payload:
        try:
            allocation = bytearray(int(payload["allocation_bytes"]))
        except MemoryError:
            return {"memory_limit_enforced": True}
        return {"memory_limit_enforced": False, "allocated_bytes": len(allocation)}
    if payload.get("hold") is True:
        import time
        while True:
            time.sleep(0.05)
    return {"accepted": True}


def test_iv_sampler_and_evaluator_continue_through_analytics_memory_failure_crash_and_restart(monkeypatch):
    """Scanner progress must survive analytics RLIMIT_AS pressure and worker recovery."""
    import time
    from threading import Lock

    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    class CountingReplayOptionFeed(ReplayOptionFeed):
        def __init__(self, quotes):
            super().__init__(quotes)
            self.read_lock = Lock()
            self.read_count = 0

        def latest_quotes(self):
            with self.read_lock:
                self.read_count += 1
            return super().latest_quotes()

    prior_ns = NOW_NS - 300_000_000_000
    source = CountingReplayOptionFeed(_quotes(prior_ns, premium=100.0, oi=1_000))
    spot = ReplaySpotFeed()
    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: spot.spot_snapshot("NIFTY"),
        config=None,
        interval_seconds=1.0,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
    )
    sampler.sample_once(now_ns=prior_ns, now=NOW, spot=SpotSnapshot(100.0, prior_ns))
    source.quotes = _quotes(NOW_NS, premium=110.0, oi=900)
    sampler.sample_once(now_ns=NOW_NS, now=NOW, spot=SpotSnapshot(100.0, NOW_NS))
    assert sampler.oi_reference("NIFTY-100-CE", lookback_seconds=300) is not None

    runtime = IVSkewFlipRuntime(
        instrument_master=SimpleNamespace(),
        spot_feed=spot,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
        broker_iv_cache=ReplayBrokerIVCache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = source
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._rows_by_stream = {"NIFTY_WEEKLY": (), "BANKNIFTY_MONTHLY": ()}
    monkeypatch.setattr(runtime, "_refresh_stream", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_equity_pressure", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_evaluate_early_move", lambda *_args, **_kwargs: ({}, {}))

    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_memory_and_crash_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=20,
            restart_limit=1,
            restart_backoff_seconds=0,
            startup_timeout_seconds=8,
            shutdown_timeout_seconds=0.1,
            max_payload_bytes=1024,
            max_result_bytes=1024,
        ),
    )
    try:
        assert supervisor.start() is True

        # Exceed the worker's address-space ceiling. The child must catch the
        # allocation failure and remain isolated/alive; the parent stays usable.
        memory_job = supervisor.submit({"allocation_bytes": 2 * 1024 * 1024 * 1024})
        assert memory_job is not None
        deadline = time.monotonic() + 8
        memory_results = []
        while time.monotonic() < deadline and not memory_results:
            memory_results = supervisor.poll_results()
            if not memory_results:
                time.sleep(0.01)
        assert len(memory_results) == 1
        assert memory_results[0]["job_id"] == memory_job
        assert memory_results[0]["ok"] is True
        assert memory_results[0]["value"] == {"memory_limit_enforced": True}
        assert supervisor.snapshot()["worker_alive"] is True

        sampler.start()
        first_eval_started = time.monotonic()
        runtime._maybe_evaluate(NOW, NOW_NS)
        assert time.monotonic() - first_eval_started < 2.5
        assert runtime._signals["NIFTY_WEEKLY"]["evaluated_at_ns"] == NOW_NS

        # Kill the analytics worker with an accepted in-flight job. Recovery
        # must fence it as unknown, consume one restart, and never replay it.
        crash_job = supervisor.submit({"hold": True})
        assert crash_job is not None
        time.sleep(0.2)
        crashed_process = supervisor._process
        assert crashed_process is not None
        crashed_process.terminate()
        crashed_process.join(timeout=2)
        assert not crashed_process.is_alive()
        assert supervisor.recover_if_needed() is True
        assert supervisor.snapshot()["restart_count"] == 1
        assert supervisor.snapshot()["worker_alive"] is True

        outcomes = supervisor.poll_results()
        assert len(outcomes) == 1
        assert outcomes[0]["job_id"] == crash_job
        assert outcomes[0]["ok"] is False
        assert outcomes[0]["outcome"] == "unknown"
        assert "not replayed" in outcomes[0]["error"]

        reads_before = source.read_count
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline and source.read_count <= reads_before:
            time.sleep(0.02)
        assert source.read_count > reads_before
        assert sampler.snapshot()["status"] == "LIVE"

        # Scanner evaluates again after analytics restart; its own lifecycle and
        # fixed 60-second evaluation gate are independent of worker recovery.
        runtime._maybe_evaluate(NOW, NOW_NS + 60_000_000_000)
        assert runtime._signals["NIFTY_WEEKLY"]["evaluated_at_ns"] == NOW_NS + 60_000_000_000
        assert supervisor.snapshot()["worker_alive"] is True

        # Graceful analytics shutdown is also isolated: the scanner's sampler
        # and evaluator must continue without waiting for or restarting analytics.
        reads_before_shutdown = source.read_count
        supervisor.stop(timeout=1.0)
        assert supervisor.snapshot()["worker_alive"] is False
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline and source.read_count <= reads_before_shutdown:
            time.sleep(0.02)
        assert source.read_count > reads_before_shutdown
        assert sampler.snapshot()["status"] == "LIVE"
        runtime._maybe_evaluate(NOW, NOW_NS + 120_000_000_000)
        assert runtime._signals["NIFTY_WEEKLY"]["evaluated_at_ns"] == NOW_NS + 120_000_000_000
        assert supervisor.snapshot()["worker_alive"] is False
    finally:
        sampler.stop(timeout_seconds=2.0)
        supervisor.stop(timeout=0.1)



def test_early_move_out_of_order_tick_cannot_regress_cumulative_volume_baseline():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()

    def observe(timestamp_ns, volume):
        quote = SimpleNamespace(
            token="NIFTY-25000-CE",
            timestamp_ns=timestamp_ns,
            volume=volume,
            option_type="CE",
            bid=99.5,
            ask=100.5,
        )
        metric = {
            "token": "NIFTY-25000-CE",
            "source_timestamp_ns": timestamp_ns,
            "spot_timestamp_ns": timestamp_ns,
            "iv_input": "BID_ASK_MIDPOINT",
            "iv": 0.22,
        }
        detector.update(
            quotes=(quote,),
            metrics=(metric,),
            spot_price=25000.0,
            now_ns=timestamp_ns,
            spot_timestamp_ns=timestamp_ns,
        )

    observe(200_000_000_000, 100)
    observe(150_000_000_000, 80)  # delayed packet must be ignored, not made the baseline
    assert detector._last["NIFTY-25000-CE"].timestamp_ns == 200_000_000_000

    observe(250_000_000_000, 120)
    assert detector._last["NIFTY-25000-CE"].timestamp_ns == 250_000_000_000
    assert sum(detector._volume_buckets["NIFTY-25000-CE"].values()) == 20



def test_early_move_stale_spot_tick_cannot_invalidate_pre_move_state():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()
    detector._spot.extend([
        (100_000_000_000, 25000.0),
        (110_000_000_000, 25000.0),
    ])
    detector._state = {
        "state": "PRE_MOVE",
        "direction": "BULLISH",
        "score": 3,
        "evidence_at_ns": 110_000_000_000,
        "updated_at_ns": 110_000_000_000,
        "signals_allowed": True,
    }
    quotes = [
        SimpleNamespace(token=f"token-{index}", timestamp_ns=115_000_000_000 + index,
                        volume=100, option_type="CE", bid=99.5, ask=100.5)
        for index in range(2)
    ]

    result = detector.update(
        quotes=quotes,
        metrics=(),
        spot_price=24000.0,
        now_ns=120_000_000_000,
        spot_timestamp_ns=105_000_000_000,
    )

    assert result["state"] == "PRE_MOVE"
    assert result["direction"] == "BULLISH"
    assert result["signals_allowed"] is True
    assert detector._spot[-1] == (110_000_000_000, 25000.0)



def test_early_move_duplicate_timestamp_cannot_inflate_cumulative_volume_delta():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()

    def observe(timestamp_ns, volume):
        quote = SimpleNamespace(
            token="NIFTY-25000-CE",
            timestamp_ns=timestamp_ns,
            volume=volume,
            option_type="CE",
            bid=99.5,
            ask=100.5,
        )
        metric = {
            "token": "NIFTY-25000-CE",
            "source_timestamp_ns": timestamp_ns,
            "spot_timestamp_ns": timestamp_ns,
            "iv_input": "BID_ASK_MIDPOINT",
            "iv": 0.22,
        }
        detector.update(
            quotes=(quote,),
            metrics=(metric,),
            spot_price=25000.0,
            now_ns=timestamp_ns,
            spot_timestamp_ns=timestamp_ns,
        )

    observe(200_000_000_000, 100)
    observe(200_000_000_000, 50_000)  # duplicate source identity is not a new volume baseline
    assert detector._last["NIFTY-25000-CE"].volume == 100
    observe(250_000_000_000, 120)
    assert detector._last["NIFTY-25000-CE"].volume == 120
    assert sum(detector._volume_buckets["NIFTY-25000-CE"].values()) == 20



def test_early_move_matches_iv_metric_to_exact_quote_source_identity():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()
    quote_timestamp = 200_000_000_000
    quote = SimpleNamespace(
        token="NIFTY-25000-CE",
        timestamp_ns=quote_timestamp,
        volume=100,
        option_type="CE",
        bid=99.5,
        ask=100.5,
    )
    matching_metric = {
        "token": "NIFTY-25000-CE",
        "source_timestamp_ns": quote_timestamp,
        "spot_timestamp_ns": quote_timestamp,
        "iv_input": "BID_ASK_MIDPOINT",
        "iv": 0.22,
    }
    delayed_metric = {
        **matching_metric,
        "source_timestamp_ns": quote_timestamp - 10_000_000_000,
        "iv": 0.35,
    }

    detector.update(
        quotes=(quote,),
        # A delayed metric arriving last must not shadow the exact match.
        metrics=(matching_metric, delayed_metric),
        spot_price=25000.0,
        now_ns=quote_timestamp,
        spot_timestamp_ns=quote_timestamp,
    )

    assert detector._last["NIFTY-25000-CE"].timestamp_ns == quote_timestamp
    assert detector._last["NIFTY-25000-CE"].iv == 0.22


def test_early_move_suppresses_conflicting_duplicate_iv_provenance():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()
    timestamp = 200_000_000_000
    quote = SimpleNamespace(
        token="NIFTY-25000-CE",
        timestamp_ns=timestamp,
        volume=100,
        option_type="CE",
        bid=99.5,
        ask=100.5,
    )
    metric = {
        "token": "NIFTY-25000-CE",
        "source_timestamp_ns": timestamp,
        "spot_timestamp_ns": timestamp,
        "iv_input": "BID_ASK_MIDPOINT",
        "iv": 0.22,
    }
    conflicting = {**metric, "iv": 0.28}

    detector.update(
        quotes=(quote,),
        metrics=(metric, conflicting),
        spot_price=25000.0,
        now_ns=timestamp,
        spot_timestamp_ns=timestamp,
    )

    assert "NIFTY-25000-CE" not in detector._last


def test_early_move_held_alert_counts_one_shot_quote_iterables():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()
    detector._spot.extend([
        (50_000_000_000, 25000.0),
        (100_000_000_000, 25000.0),
    ])
    detector._state = {
        "state": "PRE_MOVE",
        "direction": "BULLISH",
        "score": 3,
        "evidence_at_ns": 100_000_000_000,
        "updated_at_ns": 100_000_000_000,
        "signals_allowed": True,
    }
    quotes = [
        SimpleNamespace(
            token=f"NIFTY-{strike}-CE",
            timestamp_ns=120_000_000_000,
            volume=100,
            option_type="CE",
            bid=99.5,
            ask=100.5,
        )
        for strike in (25000, 25100)
    ]

    result = detector.update(
        quotes=(quote for quote in quotes),
        metrics=(),
        spot_price=25000.0,
        now_ns=120_000_000_000,
        spot_timestamp_ns=120_000_000_000,
    )

    assert result["state"] == "PRE_MOVE"
    assert result["signals_allowed"] is True
    assert result["reason"] == (
        "holding last valid alert state; waiting for a newer broker observation"
    )



def test_early_move_ignores_unhashable_quote_timestamp_without_aborting_refresh():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    detector = IVEarlyMoveDetector()
    malformed = SimpleNamespace(
        token="NIFTY-25000-CE",
        timestamp_ns={"malformed": "timestamp"},
        volume=100,
        option_type="CE",
        bid=99.5,
        ask=100.5,
    )
    valid = SimpleNamespace(
        token="NIFTY-25100-CE",
        timestamp_ns=200_000_000_000,
        volume=100,
        option_type="CE",
        bid=99.5,
        ask=100.5,
    )
    metric = {
        "token": "NIFTY-25100-CE",
        "source_timestamp_ns": 200_000_000_000,
        "spot_timestamp_ns": 200_000_000_000,
        "iv_input": "BID_ASK_MIDPOINT",
        "iv": 0.22,
    }

    result = detector.update(
        quotes=(malformed, valid),
        metrics=(metric,),
        spot_price=25000.0,
        now_ns=200_000_000_000,
        spot_timestamp_ns=200_000_000_000,
    )

    assert result["state"] in {"WATCH", "PRE_MOVE", "CONFIRMED", "INVALIDATED"}
    assert "NIFTY-25000-CE" not in detector._last
    assert detector._last["NIFTY-25100-CE"].timestamp_ns == 200_000_000_000


def test_early_move_rejects_invalid_evaluation_timestamp_without_raising():
    from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

    for now_ns in (True, "200000000000", [], 0, -1):
        result = IVEarlyMoveDetector().update(
            quotes=(),
            metrics=(),
            spot_price=25000.0,
            now_ns=now_ns,
        )

        assert result["state"] == "WATCH"
        assert result["signals_allowed"] is False
        assert result["reason"] == "valid spot and timestamp required"
