from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext, directional_alignment

START=int(datetime(2026,12,11,10,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
NS=10**9


def update(engine,offset,price,oi,spot,*,token="101",symbol="NIFTY",expiry="2026-12-29",lag=0):
    stamp=START+offset*NS
    return engine.update(underlying=symbol,token=token,expiry=expiry,
        quote={"underlying":symbol,"expiry":expiry,"timestamp_ns":stamp,"price":price,"oi":oi},
        spot=SimpleNamespace(price=spot,timestamp_ns=stamp),
        now_ns=stamp+lag*NS)


def test_positioning_and_basis_observed_on_oi_change_even_when_delayed():
    engine=FuturesPositioningContext()
    assert update(engine,0,25010,1000,25000)["status"]=="WARMING"
    context=update(engine,5,25020,900,25005,lag=10)
    assert context["positioning"]=="SHORT_COVERING"
    assert context["basis_change_points"]==5
    assert directional_alignment(context,"BULLISH")["label"]=="ALIGNED"
    assert directional_alignment(context,"BEARISH")["label"]=="OPPOSED"
    assert not directional_alignment(context,"BULLISH")["signals_allowed"]
    repeat=update(engine,6,25021,900,25006)
    assert repeat["status"]=="OI_UNCHANGED_SINCE_OBSERVATION"
    assert repeat["evidence"]==context["evidence"]


def test_all_four_positioning_quadrants():
    for price,oi,label in [(25020,1100,"LONG_BUILD_UP"),(25020,900,"SHORT_COVERING"),
                            (25000,1100,"SHORT_BUILD_UP"),(25000,900,"LONG_UNWINDING")]:
        engine=FuturesPositioningContext()
        update(engine,0,25010,1000,25000)
        assert update(engine,5,price,oi,25000)["positioning"]==label


def test_rollover_regression_missing_oi_and_index_isolation():
    engine=FuturesPositioningContext()
    update(engine,0,25010,1000,25000)
    update(engine,5,25020,900,25005)
    assert update(engine,4,25019,800,25005)["status"]=="FUTURE_SOURCE_ORDER_REGRESSION"
    assert update(engine,6,25021,900,25005,symbol="BANKNIFTY")["status"]=="WARMING"
    assert update(engine,7,25021,900,25005,token="202")["status"]=="WARMING"
    assert update(engine,8,25021,None,25005,token="202")["status"]=="FUTURES_OI_UNAVAILABLE"
    assert update(engine,9,25021,800,25005,token="202")["status"]=="WARMING"


def flow_update(engine, offset, *, volume=100, price=25010, oi=1000,
                bid=25009, ask=25011, bq=75, aq=25, token="101",
                symbol="NIFTY", lag=0):
    stamp = START + offset * NS
    return engine.update(underlying=symbol, token=token, expiry="2026-12-29",
        quote={"underlying":symbol, "expiry":"2026-12-29", "timestamp_ns":stamp,
               "price":price, "oi":oi, "volume":volume, "bid":bid, "ask":ask,
               "bid_qty":bq, "ask_qty":aq},
        spot=SimpleNamespace(price=25000, timestamp_ns=stamp),
        now_ns=stamp+lag*NS)


def test_flow_advances_independently_of_oi_and_keeps_native_authority_off():
    engine = FuturesPositioningContext()
    first = flow_update(engine, 0)
    assert first["market_flow"]["volume_increment"] is None
    assert first["market_flow"]["book_imbalance"] == .5
    assert first["market_flow"]["microprice"] == 25010.5
    assert first["market_flow"]["spread_points"] == 2
    second = flow_update(engine, 2, volume=140, price=25012)
    assert second["status"] == "WARMING"
    assert second["market_flow"]["volume_increment"] == 40
    assert second["market_flow"]["volume_rate_per_second"] == 20
    third = flow_update(engine, 6, volume=300, price=25015, lag=20)
    assert third["market_flow"]["volume_rate_ratio_to_previous_interval"] == 2
    assert third["market_flow"]["price_change_points"] == 3
    assert third["signals_allowed"] is False
    assert directional_alignment(third, "BULLISH")["label"] == "UNAVAILABLE"


def test_flow_duplicate_conflicting_and_regressed_source_does_not_advance():
    engine = FuturesPositioningContext()
    flow_update(engine, 0)
    second = flow_update(engine, 2, volume=140)
    assert flow_update(engine, 2, volume=140)["market_flow"] == second["market_flow"]
    assert flow_update(engine, 2, volume=150)["market_flow"]["status"] == "AMBIGUOUS_SOURCE_OBSERVATION"
    assert flow_update(engine, 1)["status"] == "FUTURE_SOURCE_ORDER_REGRESSION"
    assert flow_update(engine, 3, volume=160)["market_flow"]["volume_increment"] == 20


def test_flow_volume_reset_missing_oi_and_invalid_depth_are_nonblocking():
    engine = FuturesPositioningContext()
    flow_update(engine, 0)
    reset = flow_update(engine, 1, volume=10, oi=None, bid=25012, ask=25011)
    assert reset["status"] == "FUTURES_OI_UNAVAILABLE"
    assert reset["market_flow"]["volume_status"] == "CUMULATIVE_RESET"
    assert reset["market_flow"]["volume_increment"] is None
    assert reset["market_flow"]["spread_points"] is None
    assert reset["market_flow"]["book_imbalance"] is None
    missing = flow_update(engine, 2, volume=None, bq=float("nan"), aq=-1)
    assert missing["market_flow"]["volume_status"] == "MISSING"
    assert missing["market_flow"]["book_imbalance"] is None
    assert flow_update(engine, 3, volume=200)["market_flow"]["volume_increment"] is None


def test_flow_rollover_and_index_isolation():
    engine = FuturesPositioningContext()
    flow_update(engine, 0)
    assert flow_update(engine, 1, volume=200, symbol="BANKNIFTY")["market_flow"]["volume_increment"] is None
    assert flow_update(engine, 2, volume=250, token="202")["market_flow"]["volume_increment"] is None
    assert flow_update(engine, 3, volume=270, token="202")["market_flow"]["volume_increment"] == 20


def consensus(engine, *, sign=1, symbol="NIFTY", oi_missing=False, small=False,
              wide=False, bad_volume=False, mixed_book=False):
    base = 64600 if symbol == "BANKNIFTY" else 25900
    move = 5 if small else (16 if symbol == "BANKNIFTY" else 7)
    for i, volume in enumerate((100, 110, 140, 180)):
        price = base+sign*move*i
        stamp = START+i*NS
        result = engine.update(underlying=symbol, token="101", expiry="2026-12-29",
            quote={"underlying":symbol, "expiry":"2026-12-29", "timestamp_ns":stamp,
                   "price":price, "volume":100 if bad_volume else volume,
                   "oi":None if oi_missing else 1000-i*10,
                   "bid":price-(10 if wide and i==3 else 1),
                   "ask":price+(10 if wide and i==3 else 1),
                   "bid_qty":75 if sign>0 and not mixed_book or sign<0 and mixed_book else 25,
                   "ask_qty":25 if sign>0 and not mixed_book or sign<0 and mixed_book else 75},
            spot=SimpleNamespace(price=base, timestamp_ns=stamp), now_ns=stamp)
    return result, base


def test_combined_futures_active_decision_both_indices_and_missing_oi():
    from app.scanner.iv_skew_flip.futures_context import combined_alert_decision
    for symbol in ("NIFTY", "BANKNIFTY"):
        for sign in (-1, 1):
            for missing in (False, True):
                context, base = consensus(FuturesPositioningContext(), sign=sign,
                                          symbol=symbol, oi_missing=missing)
                args=dict(underlying=symbol, now_ns=START+100*NS,
                          spot_price=base, spot_stamp=START+3*NS)
                direction="BULLISH" if sign>0 else "BEARISH"
                aligned=combined_alert_decision(context, direction=direction, **args)
                opposed=combined_alert_decision(context, direction="BEARISH" if sign>0 else "BULLISH", **args)
                assert aligned["label"]=="ALIGNED" and not aligned["blocks_alert"]
                assert opposed["label"]=="OPPOSED" and opposed["blocks_alert"]
                assert aligned["positioning"] == (None if missing else "SHORT_COVERING" if sign>0 else "LONG_UNWINDING")


def test_combined_futures_noise_liquidity_and_mixed_fallback():
    from app.scanner.iv_skew_flip.futures_context import combined_alert_decision
    for variant in ({"small":True}, {"wide":True}, {"bad_volume":True}, {"mixed_book":True}):
        context, base = consensus(FuturesPositioningContext(), **variant)
        result=combined_alert_decision(context, underlying="NIFTY", now_ns=START+3*NS,
                                      spot_price=base, spot_stamp=START+3*NS, direction="BEARISH")
        assert not result["blocks_alert"] and result["label"] == "MIXED"
    context, base = consensus(FuturesPositioningContext())
    context["market_flow"]["decision_points"][-1]["observed_at_ns"]=START+10*NS
    result=combined_alert_decision(context, underlying="NIFTY", now_ns=START+3*NS,
                                  spot_price=base, spot_stamp=START+3*NS, direction="BEARISH")
    assert result["label"] == "UNAVAILABLE" and not result["blocks_alert"]


def test_advance_history_seeds_three_distinct_buckets_and_never_replays_old():
    from types import SimpleNamespace
    engine = FuturesPositioningContext()
    now = START+4*NS
    observations = []
    for i in range(3):
        stamp=START+i*NS
        quote={"underlying":"NIFTY","expiry":"2026-12-29","timestamp_ns":stamp,
               "price":25010+i,"volume":100+i*10,"oi":None,
               "bid":25009+i,"ask":25011+i,"bid_qty":75,"ask_qty":25}
        observations.append((quote,SimpleNamespace(price=25000,timestamp_ns=stamp)))
    args=dict(underlying="NIFTY",token="101",expiry="2026-12-29",
              observations=observations,now_ns=now,latest_stamp=START+3*NS,
              latest_spot_stamp=START+3*NS)
    assert engine.advance_history(**args)==3
    assert engine.advance_history(**args)==0
    result=flow_update(engine,3,volume=150,price=25013,oi=None,lag=1)
    points=result["market_flow"]["decision_points"]
    assert [p["source_timestamp_ns"] for p in points]==[START+i*NS for i in range(4)]
    assert [p["observed_at_ns"] for p in points[:3]]==[now]*3


def test_sampled_liquidity_refill_and_release_are_symmetric_and_do_not_override_gates():
    from app.scanner.iv_skew_flip.futures_context import combined_directional_evidence
    for sign in (1, -1):
        for symbol, base in (("NIFTY", 25000), ("BANKNIFTY", 64600)):
            engine = FuturesPositioningContext()
            direction = "BULLISH" if sign > 0 else "BEARISH"
            touch = base + sign
            for i, (volume, depth) in enumerate(((100, 40), (110, 60), (150, 80), (210, 20))):
                stamp = START + i * NS
                context = engine.update(underlying=symbol, token="101", expiry="2026-12-29",
                    quote={"underlying":symbol,"expiry":"2026-12-29","timestamp_ns":stamp,
                           "price":touch,"volume":volume,"oi":None,"bid":base-1,"ask":base+1,
                           "bid_qty":100 if sign>0 else depth,
                           "ask_qty":depth if sign>0 else 100},
                    spot=SimpleNamespace(price=base,timestamp_ns=stamp),now_ns=stamp)
                if i >= 2:
                    result = combined_directional_evidence(context,underlying=symbol,
                        now_ns=stamp,spot_price=base,spot_stamp=stamp,early_only=True)
                    liquidity = result["liquidity_by_direction"][direction]
                    assert liquidity["authorization"] == "DIAGNOSTIC_ONLY"
                    assert liquidity["refill_intervals"] == 2
                    if i == 2:
                        assert liquidity["latest_status"] == "REFILL_WITH_STALLED_TRADE"
                        assert result["label"] == "MIXED"
                        assert not result["checks_by_direction"][direction]["opposing_depth_depletion"]
                    else:
                        assert liquidity["latest_status"] == "SAME_LEVEL_DEPLETION_WITH_TRADE"
                        assert liquidity["possible_absorption_release"]
                        assert result["label"] == "EARLY_PRESSURE" and result["direction"] == direction


def test_liquidity_diagnostics_do_not_compare_size_at_different_prices_or_infer_trade_without_volume():
    from app.scanner.iv_skew_flip.futures_context import combined_directional_evidence
    engine = FuturesPositioningContext()
    flow_update(engine,0,price=25011,volume=100,aq=50)
    flow_update(engine,1,price=25011,volume=100,aq=75)
    context = flow_update(engine,2,price=25012,volume=150,ask=25012,aq=20)
    evidence = combined_directional_evidence(context,underlying="NIFTY",
        now_ns=START+2*NS,spot_price=25000,spot_stamp=START+2*NS,early_only=True)
    liquidity = evidence["liquidity_by_direction"]["BULLISH"]
    assert [row["status"] for row in liquidity["intervals"]] == [
        "BOOK_ONLY_CHANGE","LEVEL_CHANGED_DEPTH_NOT_COMPARABLE"]
    assert liquidity["intervals"][-1]["same_level_depth_change"] is None
    assert not liquidity["possible_absorption_release"]
    assert evidence["label"] == "MIXED"


def test_early_pressure_transition_mirrors_both_indices_without_waiting_for_price_breakout():
    from app.scanner.iv_skew_flip.futures_context import combined_directional_evidence
    for symbol,base in (("NIFTY",25900),("BANKNIFTY",64600)):
        for sign in (1,-1):
            engine = FuturesPositioningContext()
            for i,(volume,price) in enumerate(zip((100,110,130,170),
                    (base,base,base-sign,base+sign))):
                stamp=START+i*NS
                bq,aq=(75,75) if i<2 else ((25,75) if sign>0 else (75,25)) if i==2 else ((75,25) if sign>0 else (25,75))
                context=engine.update(underlying=symbol,token="101",expiry="2026-12-29",
                    quote={"underlying":symbol,"expiry":"2026-12-29","timestamp_ns":stamp,
                           "price":price,"volume":volume,"oi":None,"bid":base-1,"ask":base+1,
                           "bid_qty":bq,"ask_qty":aq},
                    spot=SimpleNamespace(price=base,timestamp_ns=stamp),now_ns=stamp)
            result=combined_directional_evidence(context,underlying=symbol,now_ns=stamp,
                spot_price=base,spot_stamp=stamp,early_only=True)
            current="BULLISH" if sign>0 else "BEARISH"
            previous="BEARISH" if sign>0 else "BULLISH"
            assert result["label"]=="EARLY_PRESSURE" and result["direction"]==current
            transition=result["pressure_transition"]
            assert transition["status"]=="OPPOSITE_TO_CURRENT"
            assert transition["previous_direction"]==previous
            assert transition["current_direction"]==current
            assert transition["authorization"]=="DIAGNOSTIC_ONLY"
            assert transition["previous_source_timestamp_ns"]==START+2*NS


def test_early_pressure_rejects_latest_interval_chase_hidden_by_net_reversal():
    from app.scanner.iv_skew_flip.futures_context import combined_directional_evidence
    for symbol,base in (("NIFTY",25900),("BANKNIFTY",64600)):
        for sign in (1,-1):
            engine=FuturesPositioningContext()
            large=base*0.0008
            for i,(volume,price) in enumerate(zip((100,110,150),
                    (base,base-sign*large,base+sign))):
                stamp=START+i*NS
                bq,aq=(75,75) if i<2 else ((75,25) if sign>0 else (25,75))
                context=engine.update(underlying=symbol,token="101",expiry="2026-12-29",
                    quote={"underlying":symbol,"expiry":"2026-12-29","timestamp_ns":stamp,
                           "price":price,"volume":volume,"oi":None,"bid":price-1,"ask":price+1,
                           "bid_qty":bq,"ask_qty":aq},
                    spot=SimpleNamespace(price=base,timestamp_ns=stamp),now_ns=stamp)
            evidence=combined_directional_evidence(context,underlying=symbol,now_ns=stamp,
                spot_price=base,spot_stamp=stamp,early_only=True)
            direction="BULLISH" if sign>0 else "BEARISH"
            checks=evidence["checks_by_direction"][direction]
            assert checks["no_chase"] and not checks["no_latest_interval_chase"]
            assert all(v for k,v in checks.items() if k!="no_latest_interval_chase")
            assert evidence["label"]=="MIXED" and evidence["direction"] is None
            assert evidence["pressure_transition"]["status"]=="PRIOR_WINDOW_UNAVAILABLE"
