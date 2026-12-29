"""Synthetic OI state tests only; no live feed, history replay or backtest."""
from datetime import datetime
from threading import Event, Thread
from time import monotonic, sleep
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.alerts import oi_memory_lane as module
from app.scanner.iv_skew_flip.alerts.oi_memory_lane import OIMemoryLane, OIQuoteObservation

IST = ZoneInfo("Asia/Kolkata")


def ns(day, h, m, s=0):
    return int(datetime.fromisoformat(day).replace(hour=h, minute=m, second=s, tzinfo=IST).timestamp()) * 10**9


def window(day):
    return day, ns(day, 9, 15), ns(day, 15, 30)


def row(stamp, value, *, token="ce", strike=26000, side="CE"):
    return OIQuoteObservation(token, "NIFTY", "2026-12-29", strike, side, stamp, value, stamp)


def wait_for(predicate, timeout=3):
    end = monotonic()+timeout
    while not predicate():
        assert monotonic() < end, "advisory worker did not reach expected state"
        sleep(.01)


def test_restart_durable_previous_session_and_no_native_iv_dependency(tmp_path):
    path = tmp_path/"state.json"
    friday, monday = "2026-12-18", "2026-12-21"
    close = ns(friday, 15, 29)
    lane = OIMemoryLane(path, clock_ns=lambda: close, checkpoint_seconds=.05)
    lane.start()
    try:
        assert lane.offer("NIFTY", [row(close, 100000)], window=window(friday), now_ns=close)
        wait_for(lambda: lane.health()["checkpointed_batches"] == 1)
    finally:
        assert lane.stop()
    assert path.is_file()
    assert path.stat().st_mode & 0o777 == 0o600
    opening = ns(monday, 9, 15)
    restarted = OIMemoryLane(path, clock_ns=lambda: opening, checkpoint_seconds=.05)
    restarted.start()
    try:
        assert restarted.offer("NIFTY", [row(opening, 140000)], window=window(monday), now_ns=opening)
        wait_for(lambda: restarted.health()["processed_batches"] == 1)
        result = restarted.snapshot("NIFTY", window=window(monday), now_ns=opening)
        assert result["authorization"] == "OBSERVATION_ONLY"
        assert result["contracts"][0]["previous_session_oi"] == 100000
        assert result["contracts"][0]["change_from_previous_session_pct"] == 40
    finally:
        assert restarted.stop()


def test_corrupt_checkpoint_preserved_no_fabricated_prior_baseline(tmp_path):
    path = tmp_path/"state.json"
    path.write_bytes(b"corrupt previous checkpoint")
    day = "2026-12-21"
    t = ns(day, 9, 15)
    lane = OIMemoryLane(path, clock_ns=lambda: t, checkpoint_seconds=.05)
    lane.start()
    try:
        assert lane.offer("NIFTY", [row(t, 120000)], window=window(day), now_ns=t)
        wait_for(lambda: lane.health()["processed_batches"] == 1)
        result = lane.snapshot("NIFTY", window=window(day), now_ns=t)
        assert result["lane"]["checkpoint_status"] == "CHECKPOINT_UNAVAILABLE"
        assert result["contracts"][0]["previous_session_status"] == "UNKNOWN"
    finally:
        assert lane.stop()
    assert path.read_bytes() == b"corrupt previous checkpoint"


def test_blocked_disk_never_waits_in_live_offer_and_queue_gaps_are_explicit(tmp_path, monkeypatch):
    day = "2026-12-21"
    t = ns(day, 9, 15)
    entered, release = Event(), Event()
    real_write = module._write_checkpoint

    def slow_write(*args):
        entered.set()
        assert release.wait(3)
        return real_write(*args)

    monkeypatch.setattr(module, "_write_checkpoint", slow_write)
    lane = OIMemoryLane(tmp_path/"state.json", clock_ns=lambda: t+10**9,
                        checkpoint_seconds=.05, queue_capacity=1)
    lane.start()
    try:
        assert lane.offer("NIFTY", [row(t, 100000)], window=window(day), now_ns=t)
        assert entered.wait(2)
        # Filesystem remains deliberately blocked. Offer is independent of
        # disk ACK and accepts exactly one still-queued advisory frame.
        admitted = []
        offered = Event()
        def producer():
            admitted.append(lane.offer("NIFTY", [row(t+1, 110000)], window=window(day), now_ns=t+1))
            admitted.append(lane.offer("NIFTY", [row(t+2, 120000)], window=window(day), now_ns=t+2))
            offered.set()
        thread = Thread(target=producer, daemon=True)
        thread.start()
        assert offered.wait(2), "producer waited for a blocked filesystem write"
        thread.join(timeout=1)
        assert admitted == [True, False]
        assert lane.health()["dropped_advisory_batches"] == 1
        assert lane.health()["checkpointed_batches"] == 0
        release.set()
        wait_for(lambda: lane.health()["processed_batches"] == 2)
        assert lane.offer("NIFTY", [row(t+3, 130000)], window=window(day), now_ns=t+3)
        wait_for(lambda: lane.health()["processed_batches"] == 3)
        result = lane.snapshot("NIFTY", window=window(day), now_ns=t+3)
        assert result["coverage_gap_batches"] == 1
        assert result["wall_migration_5m"]["CE"]["status"] == "OBSERVATION_GAP"
    finally:
        release.set()
        assert lane.stop()


def test_second_worker_cannot_replace_first_owners_checkpoint(tmp_path):
    day = "2026-12-21"
    t = ns(day, 9, 15)
    path = tmp_path/"state.json"
    first = OIMemoryLane(path, clock_ns=lambda: t, checkpoint_seconds=.05)
    second = OIMemoryLane(path, clock_ns=lambda: t, checkpoint_seconds=.05)
    first.start()
    try:
        assert first.offer("NIFTY", [row(t, 100000)], window=window(day), now_ns=t)
        wait_for(lambda: first.health()["checkpointed_batches"] == 1)
        saved = path.read_bytes()
        second.start()
        try:
            assert second.offer("NIFTY", [row(t, 999999)], window=window(day), now_ns=t)
            wait_for(lambda: second.health()["processed_batches"] == 1)
            assert second.health()["checkpoint_status"] == "CHECKPOINT_UNAVAILABLE"
        finally:
            assert second.stop()
        assert path.read_bytes() == saved
    finally:
        assert first.stop()


def test_runtime_raw_quote_offer_does_not_require_native_iv_or_order_access(tmp_path):
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
    from app.scanner.iv_skew_flip.engine import OptionQuote
    day = "2026-12-21"
    stamp = ns(day, 9, 15)
    runtime = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda: stamp,
                                oi_memory_path=str(tmp_path/"state.json"))
    lane = runtime._oi_memory_lane
    contracts = tuple(SimpleNamespace(token=f"{side}{strike}", expiry="2026-12-29",
                                      strike=strike, option_type=side)
                      for strike in range(25700, 26301, 50) for side in ("CE", "PE"))
    universe = SimpleNamespace(underlying="NIFTY", expiry_type="WEEKLY", expiry="2026-12-29",
                               contracts=contracts)
    feed = SimpleNamespace(resolved_universe=lambda: universe)
    quotes = tuple(OptionQuote("NIFTY", c.expiry, c.strike, c.option_type, stamp,
                         100., bid=99., ask=101., bid_qty=900., ask_qty=100., volume=5000,
                         oi=100000, token=c.token, oi_timestamp_ns=stamp,
                         depth_same_level_verified=True, day_volume_counter_verified=True)
                   for c in contracts)
    lane.start()
    try:
        assert runtime._offer_oi_memory_quotes("NIFTY", feed, {"status": "LIVE"}, quotes,
                                               window=window(day), now_ns=stamp)
        wait_for(lambda: lane.health()["processed_batches"] == 1)
        data = lane.snapshot("NIFTY", window=window(day), now_ns=stamp)
        assert len(data["contracts"]) == 26
        assert data["roster_complete"]
        assert data["quant_observation"]["authorization"] == "OBSERVATION_ONLY"
        assert len(data["quant_observation"]["contracts"]) == 26
        assert data["quant_observation"]["summary"]["CE"]["valid_books"] == 13
        assert all(q.broker_iv is None for q in quotes)
        assert not runtime._offer_oi_memory_quotes("NIFTY", feed, {"status": "LIVE"},
                  (*quotes, quotes[0]), window=window(day), now_ns=stamp)
    finally:
        assert lane.stop()


def test_write_failure_preserves_existing_checkpoint_and_stop_flushes(tmp_path, monkeypatch):
    day = "2026-12-21"
    stamp = ns(day, 10, 0)
    path = tmp_path/"state.json"
    first = OIMemoryLane(path, clock_ns=lambda: stamp, checkpoint_seconds=.05)
    first.start()
    try:
        assert first.offer("NIFTY", [row(stamp, 100000)], window=window(day), now_ns=stamp)
        wait_for(lambda: first.health()["checkpointed_batches"] == 1)
    finally:
        assert first.stop()
    original = path.read_bytes()
    real_write = module._write_checkpoint
    faults = []
    def fail_once(*args):
        if not faults:
            faults.append(True)
            raise OSError("synthetic disk failure")
        return real_write(*args)
    monkeypatch.setattr(module, "_write_checkpoint", fail_once)
    restarted = OIMemoryLane(path, clock_ns=lambda: stamp+1, checkpoint_seconds=.05)
    restarted.start()
    try:
        assert restarted.offer("NIFTY", [row(stamp+1, 150000)], window=window(day), now_ns=stamp+1)
        wait_for(lambda: restarted.health()["checkpoint_status"] == "CHECKPOINT_WRITE_FAILED")
        assert path.read_bytes() == original
        assert restarted.snapshot("NIFTY", window=window(day), now_ns=stamp+1)["contracts"][0]["current_oi"] == 150000
    finally:
        assert restarted.stop()
    assert path.read_bytes() != original
    assert restarted.health()["checkpointed_batches"] == 1


def test_quant_research_failure_cannot_suppress_valid_oi_memory(tmp_path, monkeypatch):
    from app.scanner.iv_skew_flip.alerts.quant_observation import QuantObservation
    day = "2026-12-21"
    t = ns(day, 9, 15)
    def broken(*args, **kwargs):
        raise ValueError("synthetic research failure")
    monkeypatch.setattr(QuantObservation, "observe", broken)
    lane = OIMemoryLane(tmp_path/"state.json", clock_ns=lambda: t, checkpoint_seconds=.05)
    lane.start()
    try:
        assert lane.offer("NIFTY", [row(t, 123456)], window=window(day), now_ns=t)
        wait_for(lambda: lane.health()["processed_batches"] == 1)
        result = lane.snapshot("NIFTY", window=window(day), now_ns=t)
        assert result["contracts"][0]["current_oi"] == 123456
        assert result["quant_observation"]["status"] == "UNAVAILABLE"
        assert result["quant_observation"]["authorization"] == "OBSERVATION_ONLY"
    finally:
        assert lane.stop()
