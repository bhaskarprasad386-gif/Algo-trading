"""End-to-end synthetic market records, real runner/pressure/lifecycle/store.

No injected scores, no broker or external notification. Source lag is deliberate.
"""
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_alerts import alert_text
from tests.test_early_impulse_confirmation import structure,SOURCE_NS

NS=1_000_000_000
IDS={role:InstrumentKey("NFO" if role=="future" else "NSE",
                        "NFO" if role=="future" else "NSE",role)
     for role in ("spot","future","cross")}

def test_live_runner_confirmation_without_age_gate_and_regression_fencing(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("legacy scoring must never run in confirmation mode")
    monkeypatch.setattr("app.scanner.early_impulse_signal_runner.evaluate_market_features", forbidden)
    monkeypatch.setattr("app.scanner.early_impulse_engine.evaluate_early_impulse", forbidden)
    clocks=[1,SOURCE_NS+12*NS]
    runner=EarlyImpulseLiveRunner(elapsed_time_windows=True,latest_available=True,
        impulse_lifecycle=True,confirmation_only=True,monotonic_clock=lambda:clocks[0],
        wall_clock=lambda:clocks[1])
    runner.set_confirmation_structure(structure())
    runner.configure_roles({key.value:role for role,key in IDS.items()})
    runner.set_option_underlying("NIFTY")
    runner.on_session("LIVE",1,True,True)
    runner.set_consumer_generation(1)
    runner.enable()
    seq=0
    volume=1000
    failures=set()
    admitted=None

    def send(role,price,volume,oi,source_override=None):
        nonlocal seq
        seq+=1
        received=seq*100_000_000
        source=SOURCE_NS+received if source_override is None else source_override
        clocks[:]=[received,SOURCE_NS+received+12*NS]
        record=MarketDataRecord(IDS[role],role,
            InstrumentType.FUTURE if role=="future" else InstrumentType.INDEX,
            source,exchange_timestamp_ns=source,received_at_monotonic_ns=received,
            received_at_wall_ns=clocks[1],provider_sequence_number=seq,
            provider_session_id="synthetic-session",underlying="BANKNIFTY" if role=="cross" else "NIFTY",
            expiry="2026-12-29" if role=="future" else None,
            ltp=price,volume=volume,oi=oi,bid=price-.05,ask=price+.05,bid_qty=120,ask_qty=30)
        return runner.on_tick(record,1,True,received,1,publish=False)

    for n in range(19):
        volume+=10 if n<5 else 10*2**(n-4)
        for role,price in (("spot",25000+1.5*n),("cross",64000+n),("future",25050+2*n)):
            result=send(role,price,volume,500+n)
            if result is None:
                continue
            failures.update(result.get("rejection_reasons",[]))
            if runner.commit_candidate(result):
                admitted=result
                break
        if admitted is not None:
            break
    assert admitted is not None, (failures,runner.snapshot().get("last_result"))
    assert admitted["decision_policy"]=="CONFIRMATION_ONLY_V1"
    assert admitted["score"] is None and "components" not in admitted
    assert runner.snapshot()["impulse_lifecycle"]["active"]["entry_score"] is None
    assert admitted["direction"]=="BUY" and all(admitted["confirmation_gates"].values())
    assert "CONFIRMED BUY" in alert_text(admitted)
    assert runner.snapshot()["impulse_lifecycle"]["admitted"]==1
    assert runner.store.snapshot(now=clocks[0]/NS)["signals"][0]["order_routing_enabled"] is False
    # Historical correction arrives now, but is not a real adverse movement.
    result=send("spot",24900,volume,500+n,source_override=SOURCE_NS)
    assert result is None or not result["eligible"]
    state=runner.snapshot()["impulse_lifecycle"]
    assert state["active"] is not None and state["invalidation_observations"]==0
    assert state["boundary_uncertain"] is True
