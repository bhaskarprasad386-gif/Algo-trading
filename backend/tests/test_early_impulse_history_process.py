import json
import pytest
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.scanner.early_impulse_history_process import HistoryEngine, HistoryProcess, MAX_RECORDS

BASE = 1796620000000000000
IDS = {r: InstrumentKey("NFO" if r == "future" else "NSE", "NFO" if r == "future" else "NSE", r)
       for r in ("spot","future","cross")}
SETUP = dict(roles={k.value:r for r,k in IDS.items()}, underlying="NIFTY",
             epoch=1,generation=1,mono=1,wall=BASE)


def events():
    rows = []
    for n in range(96):
        for role in IDS:
            seq = len(rows)+1
            mono = seq*1000000
            stamp = BASE+seq*100000000
            price = 26000.+n*.1+(20 if role=="future" else 0)
            rec = MarketDataRecord(IDS[role],role,
                InstrumentType.FUTURE if role=="future" else InstrumentType.INDEX,
                stamp,exchange_timestamp_ns=stamp,received_at_monotonic_ns=mono,
                received_at_wall_ns=stamp,provider_sequence_number=n+1,
                provider_session_id="s1" if n<48 else "s2",
                underlying="BANKNIFTY" if role=="cross" else "NIFTY",
                expiry="2026-12-29" if role=="future" else None,
                ltp=price,volume=1000+n*10,oi=500+n//10,bid=price-.05,ask=price+.05,
                bid_qty=100,ask_qty=50)
            rows.append(dict(sequence=seq,generation=1 if n<48 else 2,mono=mono,
                             wall=stamp,record=rec.as_dict()))
    return rows


def test_detached_core_history_actual_runner_parity():
    local, remote = HistoryEngine(), HistoryProcess(timeout=1.)
    try:
        assert remote.request("setup",**SETUP)==local.setup(**SETUP)
        rows=events()
        evaluated=0
        for offset in range(0,len(rows),MAX_RECORDS):
            batch=rows[offset:offset+MAX_RECORDS]
            expected=local.consume(batch)
            actual=remote.request("consume",events=batch)
            assert actual==json.loads(json.dumps(expected,allow_nan=False))
            evaluated+=sum(x["decision"] is not None for x in actual)
        assert evaluated>0
        snap=remote.request("snapshot")
        assert snap==local.snapshot()
        assert snap["generation"]==2 and snap["sequence"]==len(rows)
        assert all(n<=120 for n in snap["history_sizes"].values())
        assert snap["basis_computations"]>0
        assert not snap["live_alert_authority"]
    finally:
        remote.close()


def test_detached_history_gap_fences_and_never_restarts():
    remote=HistoryProcess(timeout=1.)
    try:
        remote.request("setup",**SETUP)
        with pytest.raises(RuntimeError,match="fenced"):
            remote.request("consume",events=events()[1:2])
        with pytest.raises(RuntimeError,match="fenced"):
            remote.request("consume",events=events()[:1])
        assert remote.starts==1 and remote.failures==1
    finally:
        remote.close()


def test_detached_history_rejects_oversize_before_mutation():
    local=HistoryEngine()
    local.setup(**SETUP)
    with pytest.raises(ValueError,match="batch"):
        local.consume(events()[:MAX_RECORDS+1])
    assert local.snapshot()["sequence"]==0
