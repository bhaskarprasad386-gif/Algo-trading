from types import SimpleNamespace

from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerFutureFeedAdapter


class FakeState:
    def __init__(self, rows):
        self.rows = rows

    def latest_records_for_tokens(self, expected, *, exchange, segment):
        assert exchange == "NFO"
        assert segment == "NFO"
        return [row for row in self.rows if row["token"] in expected]


class FakeLifecycle:
    def __init__(self, descriptors):
        self.descriptors = descriptors

    def snapshot(self):
        return {"futures_active": True, "futures_instruments": len(self.descriptors)}

    def future_descriptors(self):
        return tuple(self.descriptors)


class FakeSharedRunner:
    def __init__(self, rows, descriptors):
        self.state = FakeState(rows)
        self.lifecycle = FakeLifecycle(descriptors)

    def readiness_snapshot(self):
        return {"enabled": True}


def _descriptor(underlying, token, expiry="2026-12-31"):
    return SimpleNamespace(
        key=SimpleNamespace(token=token),
        underlying=underlying,
        instrument_type="future",
        exchange="NFO",
        segment="NFO",
        expiry=expiry,
        symbol=f"{underlying}{expiry.replace('-', '')}FUT",
    )


def _row(underlying, token, timestamp_ns, price=26000.0, expiry="2026-12-31"):
    return {
        "underlying": underlying,
        "token": token,
        "instrument_type": "future",
        "expiry": expiry,
        "timestamp_ns": timestamp_ns,
        "exchange_timestamp_ns": timestamp_ns,
        "ltp": price,
    }


def test_future_adapter_reads_existing_shared_runner_ticks_without_subscribing():
    now = 1_800_000_000_000_000_000
    descriptors = [_descriptor("NIFTY", "101"), _descriptor("BANKNIFTY", "202")]
    rows = [_row("NIFTY", "101", now), _row("BANKNIFTY", "202", now, 58000.0)]
    runner = FakeSharedRunner(rows, descriptors)
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)

    result = adapter.start()
    assert result["status"] == "ATTACHED"
    assert result["owns_subscriptions"] is False
    assert len(adapter.contracts()) == 2
    snapshot = adapter.snapshot(now_ns=now)
    assert snapshot["status"] == "LIVE"
    assert snapshot["fresh_contracts"] == 2
    assert snapshot["quotes"]["101"]["price"] == 26000.0
    assert snapshot["quotes"]["202"]["price"] == 58000.0


def test_future_adapter_withholds_stale_or_mismatched_exchange_timestamps():
    now = 1_800_000_000_000_000_000
    descriptors = [_descriptor("NIFTY", "101"), _descriptor("BANKNIFTY", "202")]
    rows = [
        _row("NIFTY", "101", now - 6_000_000_000),
        {**_row("BANKNIFTY", "202", now), "exchange_timestamp_ns": now - 10_000_000},
    ]
    runner = FakeSharedRunner(rows, descriptors)
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start()
    snapshot = adapter.snapshot(now_ns=now)
    assert snapshot["status"] == "LAST_KNOWN"
    assert snapshot["fresh_contracts"] == 0
    assert snapshot["quotes"]["101"]["fresh"] is False
    assert snapshot["quotes"]["101"]["status"] == "LAST_KNOWN"
    assert "202" not in snapshot["quotes"]


def test_future_adapter_does_not_fail_iv_start_when_shared_futures_are_unavailable():
    now = 1_800_000_000_000_000_000
    runner = FakeSharedRunner([], [])
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    result = adapter.start()
    assert result["status"] == "WAITING_FOR_SHARED_FUTURES"
    assert adapter.contracts() == ()
    assert adapter.snapshot(now_ns=now)["status"] == "WAITING_FOR_TICKS"

def test_future_adapter_tracks_shared_runner_expiry_rollover_read_only():
    now = 1_800_000_000_000_000_000
    descriptors = [_descriptor("NIFTY", "101"), _descriptor("BANKNIFTY", "202")]
    runner = FakeSharedRunner([], descriptors)
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start()
    assert {item.token for item in adapter.contracts()} == {"101", "202"}

    runner.lifecycle.descriptors = [
        _descriptor("NIFTY", "303", expiry="2027-01-28"),
        _descriptor("BANKNIFTY", "404", expiry="2027-01-28"),
    ]
    assert {item.token for item in adapter.contracts()} == {"303", "404"}
    assert all(item.expiry.isoformat() == "2027-01-28" for item in adapter.contracts())

def test_future_adapter_clears_retired_contracts_when_shared_roster_is_empty():
    now = 1_800_000_000_000_000_000
    descriptors = [_descriptor("NIFTY", "101"), _descriptor("BANKNIFTY", "202")]
    rows = [_row("NIFTY", "101", now), _row("BANKNIFTY", "202", now, 58000.0)]
    runner = FakeSharedRunner(rows, descriptors)
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start()
    assert len(adapter.contracts()) == 2

    # During expiry rollover the lifecycle may temporarily expose no futures.
    # The adapter must not retain the previous expiry's tokens as active.
    runner.lifecycle.descriptors = []
    runner.lifecycle.snapshot = lambda: {"futures_active": False, "futures_instruments": 0}

    assert adapter.contracts() == ()
    snapshot = adapter.snapshot(now_ns=now)
    assert snapshot["expected_contracts"] == 0
    assert snapshot["quotes"] == {}
    assert snapshot["status"] == "WAITING_FOR_TICKS"
    assert runner.state.rows



def test_future_adapter_preserves_real_oi_without_inventing_oi_timestamp():
    now=1_800_000_000_000_000_000
    runner=FakeSharedRunner([{**_row("NIFTY","101",now),"oi":123456},
                            {**_row("BANKNIFTY","202",now),"oi":0}],
                            [_descriptor("NIFTY","101"),_descriptor("BANKNIFTY","202")])
    adapter=IVSharedRunnerFutureFeedAdapter(shared_runner=runner,clock_ns=lambda:now)
    adapter.start()
    quotes=adapter.snapshot()["quotes"]
    assert quotes["101"]["oi"]==123456
    assert quotes["101"]["oi_timestamp_provenance"]=="QUOTE_SOURCE_ONLY"
    assert "oi_timestamp_ns" not in quotes["101"]
    assert quotes["202"]["oi"] is None


def test_future_adapter_preserves_volume_and_displayed_depth_without_new_subscription():
    now = 1_800_000_000_000_000_000
    rows = [{**_row("NIFTY", "101", now - 10_000_000_000),
             "oi": 1000, "volume": 123456, "bid": 25999.95, "ask": 26000.05,
             "bid_qty": 75.0, "ask_qty": 25.0},
            {**_row("BANKNIFTY", "202", now), "volume": True}]
    runner = FakeSharedRunner(rows, [_descriptor("NIFTY", "101"),
                                     _descriptor("BANKNIFTY", "202")])
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start()
    snapshot = adapter.snapshot()
    q = snapshot["quotes"]["101"]
    assert q["volume"] == 123456 and q["bid"] == 25999.95 and q["ask"] == 26000.05
    assert q["bid_qty"] == 75.0 and q["ask_qty"] == 25.0
    assert q["status"] == "LAST_KNOWN"
    assert snapshot["quotes"]["202"]["volume"] is None
    assert snapshot["quotes"]["202"]["bid"] is None
    assert snapshot["owns_subscriptions"] is False


def test_pressure_history_reads_bounded_shared_tape_with_causal_spot():
    now = 1_800_000_000_000_000_000
    runner = FakeSharedRunner([_row("NIFTY", "101", now)],
                              [_descriptor("NIFTY", "101")])
    def event(stamp, kind, token, price, volume=10):
        venue = "NSE" if kind == "index" else "NFO"
        return SimpleNamespace(timestamp_ns=stamp, exchange_timestamp_ns=stamp,
            underlying="NIFTY", instrument_type=SimpleNamespace(value=kind),
            instrument=SimpleNamespace(token=token, exchange=venue, segment=venue),
            expiry="2026-12-31", ltp=price, volume=volume, oi=None,
            bid=price-1, ask=price+1, bid_qty=75, ask_qty=25)
    calls = []
    runner.state.strategy_tape_snapshot = lambda **kw: calls.append(kw) or {
        ("NIFTY","index"): [event(now-9,"index","999",25999),
                             event(now-3,"index","999",26000),
                             event(now-1,"index","999",26001)],
        ("NIFTY","future"): [event(now-i,"future","101",26010,100-i) for i in (8,7,6,5,4,2,1)]
                           + [event(now,"future","101",26010),
                              event(now-1,"future","wrong",26020)],
    }
    adapter = IVSharedRunnerFutureFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start()
    snapshot = adapter.snapshot()
    rows = adapter.pressure_history(contracts=adapter.contracts(), quotes=snapshot["quotes"], now_ns=now)["101"]
    assert calls == [{"limit":16}]
    assert [q["timestamp_ns"] for q, _ in rows] == [now-4, now-2, now-1]
    assert [spot.timestamp_ns for _, spot in rows] == [now-9, now-3, now-1]
    runner.state.strategy_tape_snapshot = lambda **kw: None
    assert adapter.pressure_history(contracts=adapter.contracts(), quotes=snapshot["quotes"], now_ns=now) == {}
