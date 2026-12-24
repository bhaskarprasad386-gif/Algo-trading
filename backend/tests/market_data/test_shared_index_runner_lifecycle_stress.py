"""Full lifecycle stress coverage for the shared market-data runner.

These tests exercise the real runner ingress and SQLite admission path. They
intentionally avoid a throughput SLA: correctness, lane isolation, durable
ordering, and bounded shutdown are the contract.
"""
from __future__ import annotations

import time
from datetime import datetime as RealDateTime
from threading import Event

import app.market_data.shared_index_market_data_runner as runner_module
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.contracts import (
    InstrumentKey, InstrumentType, MarketDataRecord, OptionType,
)


class _Master:
    def download(self, *, force=False):
        return self.rows

    def resolve_index_instrument(self, symbol, exchange="NSE"):
        token = "99001" if symbol == "NIFTY" else "99002"
        return {"token": token, "symbol": symbol}

    def __init__(self):
        self.rows = []
        token = 1000
        for underlying, base, expiries in (
            ("NIFTY", 22000, ("03DEC2026", "10DEC2026")),
            ("BANKNIFTY", 48000, ("24DEC2026", "27JAN2027")),
        ):
            for expiry in expiries:
                for offset in range(-15, 16):
                    strike = base + offset * 50
                    for side in ("CE", "PE"):
                        self.rows.append({
                            "exch_seg": "NFO", "name": underlying,
                            "instrumenttype": "OPTIDX", "expiry": expiry,
                            "strike": strike * 100,
                            "symbol": f"{underlying}{expiry}{strike}{side}",
                            "token": str(token), "lotsize": "25",
                        })
                        token += 1
            future_expiry = "31DEC2026" if underlying == "NIFTY" else "24DEC2026"
            self.rows.append({
                "exch_seg": "NFO", "name": underlying,
                "instrumenttype": "FUTIDX", "expiry": future_expiry,
                "symbol": f"{underlying}{future_expiry}FUT",
                "token": str(token), "lotsize": "25",
            })
            token += 1


class _Manager:
    def __init__(self):
        from app.market_data.registry import InstrumentRegistry
        self.registry = InstrumentRegistry()
        self.callbacks = {}

    def register_normalized_callback(self, consumer, callback):
        self.callbacks[consumer] = callback

    def subscribe(self, consumer, keys, mode=1):
        for key in keys:
            self.registry.subscribe(consumer, key, mode)

    def unsubscribe(self, consumer, keys=None):
        for key in list(keys or self.registry.active_keys()):
            self.registry.unsubscribe(consumer, key)

    def clear_consumer(self, consumer):
        self.registry.clear_consumer(consumer)
        self.callbacks.pop(consumer, None)

    def snapshot(self):
        return {"active_subscriptions": len(self.registry.subscriptions())}


def _record(lane: str, offset: int, timestamp_ns: int) -> MarketDataRecord:
    if lane == "spot":
        return MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "SPOT-STRESS"),
            symbol="INDEX-STRESS", instrument_type=InstrumentType.INDEX,
            timestamp_ns=timestamp_ns, ltp=22000.0 + offset,
            # No underlying: keep this stress event out of the runner control
            # plane so the test isolates transport/state lanes only.
            underlying=None,
        )
    if lane == "futures":
        return MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", "FUT-STRESS"),
            symbol="NIFTY-FUT-STRESS", instrument_type=InstrumentType.FUTURE,
            timestamp_ns=timestamp_ns, ltp=22000.0 + offset,
            underlying=None, expiry="2026-11-26",
        )
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "OPT-STRESS"),
        symbol="NIFTY-OPT-STRESS", instrument_type=InstrumentType.OPTION,
        timestamp_ns=timestamp_ns, ltp=100.0 + offset,
        underlying=None, expiry="2026-12-03", strike=22000.0,
        option_type=OptionType.CALL, lot_size=25,
    )


def _wait(predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class _FrozenDateTime(RealDateTime):
    @classmethod
    def now(cls, tz=None):
        fixed = RealDateTime(2026, 12, 1, 10, 0)
        return fixed.replace(tzinfo=tz) if tz is not None else fixed


def test_runner_three_lane_load_isolation_and_durable_order_survive_release(tmp_path, monkeypatch):
    monkeypatch.setattr(runner_module, "datetime", _FrozenDateTime)
    master = _Master()
    manager = _Manager()
    journal = SharedIndexObservationJournal(
        str(tmp_path / "runner-three-lane-lifecycle.sqlite3"),
        queue_capacity=256,
        admission_batch_size=16,
        admission_batch_wait_seconds=0.001,
    )
    runner = SharedIndexMarketDataRunner(
        instrument_master=master,
        manager=manager,
        admit=journal.admit_with_sequence,
    )
    option_entered = Event()
    release_options = Event()
    original_on_record = runner.state.on_record

    def hold_options(record):
        if record.instrument_type == InstrumentType.OPTION:
            option_entered.set()
            if not release_options.wait(timeout=10.0):
                raise TimeoutError("test did not release options lane")
        return original_on_record(record)

    monkeypatch.setattr(runner.state, "on_record", hold_options)
    count_per_lane = 30
    base_ns = time.time_ns()

    try:
        assert runner.start(master.rows)["enabled"] is True
        # This test injects synthetic lane identities rather than the broker
        # instrument-master contracts above. Explicitly make those three test
        # identities the state fixture's owned universe so the production
        # retired-instrument guard remains enabled and the test still measures
        # transport isolation rather than accidental universe rejection.
        runner.state.retain_instruments(tuple(
            _record(lane, 0, time.time_ns()).instrument
            for lane in ("spot", "options", "futures")
        ))

        # Saturate the options processing lane with an intentionally blocked
        # handler. Spot and futures must continue to make durable progress.
        for offset in range(count_per_lane):
            runner._on_record(_record("options", offset, base_ns + offset))
        assert option_entered.wait(timeout=2.0)

        for offset in range(count_per_lane):
            runner._on_record(_record("spot", offset, base_ns + 1000 + offset))
            runner._on_record(_record("futures", offset, base_ns + 2000 + offset))

        assert _wait(lambda: (
            runner.health_snapshot()["event_transport"]["lanes"]["spot"]["processed"]
            == count_per_lane
            and runner.health_snapshot()["event_transport"]["lanes"]["futures"]["processed"]
            == count_per_lane
            and journal.snapshot()["admission"]["inserted"] == count_per_lane * 2
        ))
        blocked_snapshot = runner.health_snapshot()["event_transport"]["lanes"]
        assert blocked_snapshot["options"]["in_flight"] >= 1
        assert blocked_snapshot["spot"]["handler_errors"] == 0
        assert blocked_snapshot["futures"]["handler_errors"] == 0
        assert blocked_snapshot["spot"]["overflow_events"] == 0
        assert blocked_snapshot["futures"]["overflow_events"] == 0

        release_options.set()
        expected = count_per_lane * 3
        assert _wait(lambda: (
            runner.health_snapshot()["event_transport"]["lanes"]["options"]["processed"]
            == count_per_lane
            and journal.snapshot()["admission"]["inserted"] == expected
        ))

        replay = journal.replay_all_arrivals_page(limit=expected + 1)
        events = replay["events"]
        sequences = [item.sequence for item in events]
        assert len(events) == expected
        assert len(set(sequences)) == expected
        assert sequences == sorted(sequences)
        assert sequences == list(range(min(sequences), min(sequences) + expected))

        lanes = runner.health_snapshot()["event_transport"]["lanes"]
        assert lanes["spot"]["accepted"] == count_per_lane
        assert lanes["futures"]["accepted"] == count_per_lane
        assert lanes["options"]["accepted"] == count_per_lane
        assert all(lanes[name]["handler_errors"] == 0 for name in ("spot", "options", "futures"))
        assert all(lanes[name]["overflow_events"] == 0 for name in ("spot", "options", "futures"))
        assert runner.health_snapshot()["pipeline_observability"]["status"] == "RUNNING"

        # OFF is a full drain barrier. No event or worker may survive into the
        # next ON epoch, and the next generation starts with empty live state.
        stopped = runner.stop()
        assert stopped["enabled"] is False
        assert runner.health_snapshot()["event_transport"]["total_worker_count"] == 0
        assert runner.snapshot()["state"]["instrument_count"] == 0

        restarted = runner.start(master.rows)
        assert restarted["enabled"] is True
        assert runner.snapshot()["state"]["instrument_count"] == 0
        assert runner.health_snapshot()["event_transport"]["total_worker_count"] > 0
        runner.stop()
    finally:
        release_options.set()
        if runner.readiness_snapshot()["enabled"]:
            runner.stop()
        journal.close(timeout=10.0)
