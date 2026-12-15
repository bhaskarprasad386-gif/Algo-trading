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


def test_selected_option_pair_history_parity_and_generation_reset():
    from app.market_data.contracts import OptionType
    from app.scanner.early_impulse_option_record import option_row
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
    from app.scanner.early_impulse_history_process import DECISION_KEYS, _decode_record
    ce, pe = InstrumentKey("NFO","NFO","ce"), InstrumentKey("NFO","NFO","pe")
    pair = dict(underlying="NIFTY",strike=26000.,expiry="2026-12-15",
                expiry_type="WEEKLY",ce_key=ce.value,pe_key=pe.value)
    clocks = [SETUP["mono"], SETUP["wall"]]
    local = EarlyImpulseLiveRunner(elapsed_time_windows=True,latest_available=True,
        impulse_lifecycle=True,futures_intelligence=True,
        monotonic_clock=lambda:clocks[0],wall_clock=lambda:clocks[1])
    local.configure_roles(SETUP["roles"])
    local.set_option_underlying("NIFTY")
    local.set_option_pair_selection(pair)
    local.on_session("LIVE",1,True,True)
    local.set_consumer_generation(1)
    local.enable()
    remote = HistoryProcess(timeout=1.)
    try:
        remote.request("setup",**SETUP,selection=pair)
        rows=events()[:30]
        for n, side in enumerate((OptionType.CALL,OptionType.PUT,OptionType.CALL,OptionType.PUT),31):
            mono=n*1000000
            stamp=BASE+n*100000000
            rec=MarketDataRecord(ce if side is OptionType.CALL else pe,side.value,
                InstrumentType.OPTION,stamp,exchange_timestamp_ns=stamp,
                received_at_monotonic_ns=mono,received_at_wall_ns=stamp,
                provider_session_id="option",provider_sequence_number=n,
                underlying="NIFTY",strike=26000.,expiry=pair["expiry"],expiry_type="WEEKLY",
                option_type=side,ltp=100.,bid=99.95,ask=100.05,bid_qty=100,ask_qty=90,
                volume=1000+n*10,oi=100+n)
            rows.append(dict(sequence=n,generation=1 if n<33 else 2,
                             mono=mono,wall=stamp,record=rec.as_dict()))
        gen=1
        for e in rows:
            clocks[:]=[e["mono"],e["wall"]]
            if e["generation"] != gen:
                gen=e["generation"]
                local.set_consumer_generation(gen)
            r=_decode_record(e["record"])
            if r.instrument_type is InstrumentType.OPTION:
                previous=local.accepted_option_quotes().get(r.instrument.value,{})
                accepted=local.on_option_quote(option_row(r,previous,epoch=1,generation=gen),1)
                result=local.evaluate_latest_option(1,e["mono"],publish=False) if accepted else None
            else:
                result=local.on_tick(r,1,True,e["mono"],gen,publish=False)
            entry=local.commit_candidate(result) if result is not None else False
            warning=not entry and local.commit_warning(result) if result is not None else False
            expected=dict(sequence=e["sequence"],decision={k:result.get(k) for k in DECISION_KEYS}
                          if result is not None else None,shadow_entry=bool(entry),shadow_warning=bool(warning))
            assert remote.request("consume",events=[e]) == [json.loads(json.dumps(expected,allow_nan=False))]
            if e["sequence"] >= 31:
                snap=remote.request("snapshot")
                assert snap["option_quotes"]==json.loads(json.dumps(local.accepted_option_quotes()))
                assert snap["option_pair_ready"]==local.snapshot()["option_pair_ready"]
                if e["sequence"]==32:
                    assert len(snap["option_quotes"])==2
                if e["sequence"]==33:
                    assert set(snap["option_quotes"])=={ce.value}
        assert remote.request("snapshot")["option_records"]==4
        bad=dict(rows[-1],sequence=35,record={**rows[-1]["record"],"strike":26100.})
        with pytest.raises(RuntimeError,match="fenced"):
            remote.request("consume",events=[bad])
    finally:
        remote.close()
