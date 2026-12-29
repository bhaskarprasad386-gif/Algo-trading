from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine


def test_alert_engine_has_no_time_of_day_strategy_window():
    # Strategy conditions, not clock windows, decide when an alert is emitted.
    assert not hasattr(IVEarlyEntryAlertEngine, "_in_window")



from datetime import datetime, timezone
from types import SimpleNamespace


class _LifecycleStore:
    def __init__(self):
        self.invalidations = []
        self.expirations = []

    def expire_session_alerts(self, *, now):
        self.expirations.append(now)
        return 0

    def invalidate_breached_oi_walls(self, *, spot, observed_at_ns, underlying=None):
        self.invalidations.append((spot, observed_at_ns, underlying))
        return 0


class _NotLiveSampler:
    def snapshot(self):
        return {"status": "DEGRADED", "live_samples": []}


def test_last_known_spot_can_invalidate_once_without_age_cutoff():
    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _LifecycleStore()
    engine = IVEarlyEntryAlertEngine(store)
    stale_spot = SimpleNamespace(
        timestamp_ns=now_ns - 10_000_000_000,
        price=24900.0,
    )

    result = engine.evaluate(
        sampler=_NotLiveSampler(), spot=stale_spot, expiry="2026-11-19",
        now=now, now_ns=now_ns,
    )

    assert result["reason"] == "SAMPLER_NOT_AVAILABLE"
    assert store.invalidations == [(24900.0, stale_spot.timestamp_ns, "NIFTY")]
    # Repeated evaluation of the same cached source tick is not a new event.
    engine.evaluate(
        sampler=_NotLiveSampler(), spot=stale_spot, expiry="2026-11-19",
        now=now, now_ns=now_ns,
    )
    assert len(store.invalidations) == 1


def test_new_spot_source_tick_can_invalidate_oi_wall_alert():
    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _LifecycleStore()
    engine = IVEarlyEntryAlertEngine(store)
    fresh_spot = SimpleNamespace(
        timestamp_ns=now_ns - 2_000_000_000,
        price=24900.0,
    )

    engine.evaluate(
        sampler=_NotLiveSampler(), spot=fresh_spot, expiry="2026-11-19",
        now=now, now_ns=now_ns,
    )

    assert store.invalidations == [(24900.0, fresh_spot.timestamp_ns, "NIFTY")]

def test_alert_engine_keeps_nifty_and_banknifty_histories_isolated():
    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _LifecycleStore()
    engine = IVEarlyEntryAlertEngine(store)
    nifty_spot = SimpleNamespace(timestamp_ns=now_ns, price=24900.0)
    bank_spot = SimpleNamespace(timestamp_ns=now_ns, price=58100.0)

    nifty = engine.evaluate(
        sampler=_NotLiveSampler(), spot=nifty_spot, expiry="2026-11-19",
        now=now, now_ns=now_ns, underlying="NIFTY", strike_step=50.0,
    )
    bank = engine.evaluate(
        sampler=_NotLiveSampler(), spot=bank_spot, expiry="2026-11-26",
        now=now, now_ns=now_ns, underlying="BANKNIFTY", strike_step=100.0,
        max_consolidation_points=110.0, wall_tolerance_points=30.0,
    )

    assert nifty["reason"] == bank["reason"] == "SAMPLER_NOT_AVAILABLE"
    assert engine.snapshot("NIFTY")["underlying"] == "NIFTY"
    assert engine.snapshot("BANKNIFTY")["underlying"] == "BANKNIFTY"
    assert engine.snapshot_all().keys() == {"NIFTY", "BANKNIFTY"}
    assert store.invalidations == [
        (24900.0, nifty_spot.timestamp_ns, "NIFTY"),
        (58100.0, bank_spot.timestamp_ns, "BANKNIFTY"),
    ]


def test_alert_strike_grid_supports_banknifty_hundred_point_contracts():
    from app.scanner.iv_skew_flip.alerts.conditions import even_strikes

    assert even_strikes([58000, 58050, 58100, 58150, 58200], 100.0) == (58000.0, 58100.0, 58200.0)
    assert even_strikes([24900, 24950, 25000], 50.0) == (24900.0, 24950.0, 25000.0)

def test_banknifty_early_entry_structural_guard_accepts_bank_contract_identity():
    from types import SimpleNamespace
    from app.scanner.iv_skew_flip.alerts.conditions import _structurally_valid

    bank_observation = SimpleNamespace(
        token="BANK-58000-CE", expiry="2026-11-26", underlying="BANKNIFTY",
        option_type="CE", source_timestamp_ns=100, spot_timestamp_ns=100,
        spot_price=58100.0, iv=18.5, iv_input="BID_ASK_MIDPOINT",
        bid=120.0, ask=121.0, oi=50000, oi_timestamp_ns=100, volume=1000,
    )

    assert _structurally_valid(bank_observation, "BANKNIFTY") == ()
    assert "WRONG_UNIVERSE" in _structurally_valid(bank_observation, "NIFTY")

def test_lifecycle_transition_refreshes_cached_history_even_when_sampler_is_degraded():
    class _LifecycleHistoryStore(_LifecycleStore):
        def __init__(self):
            super().__init__()
            self.latest_calls = []
            self.expirations_result = 1

        def expire_session_alerts(self, *, now):
            self.expirations.append(now)
            return self.expirations_result

        def latest(self, *, limit=20, underlying=None):
            self.latest_calls.append((limit, underlying))
            return [{
                "id": 41, "underlying": underlying, "state": "EXPIRED",
                "reason": "PRIOR_SESSION_ALERT",
            }]

    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _LifecycleHistoryStore()
    engine = IVEarlyEntryAlertEngine(store)
    engine._history_loaded.add("BANKNIFTY")
    engine._last_results["BANKNIFTY_MONTHLY"] = {
        "state": "WATCH", "underlying": "BANKNIFTY",
        "alerts": [{"id": 41, "underlying": "BANKNIFTY", "state": "EARLY_ENTRY"}],
    }

    result = engine.evaluate(
        sampler=_NotLiveSampler(),
        spot=SimpleNamespace(timestamp_ns=now_ns - 10_000_000_000, price=58100.0),
        expiry="2026-11-26", now=now, now_ns=now_ns,
        underlying="BANKNIFTY", strike_step=100.0,
    )

    assert result["reason"] == "SAMPLER_NOT_AVAILABLE"
    assert store.latest_calls == [(30, "BANKNIFTY")]
    assert engine.snapshot("BANKNIFTY")["alerts"][0]["state"] == "EXPIRED"
    assert engine.snapshot("NIFTY")["underlying"] == "NIFTY"



def test_expiry_lifecycle_sweep_is_throttled_per_underlying_and_retries_after_interval():
    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _LifecycleStore()
    engine = IVEarlyEntryAlertEngine(store)
    stale_spot = SimpleNamespace(
        timestamp_ns=now_ns - 10_000_000_000,
        price=24900.0,
    )

    for offset, underlying in (
        (0, "NIFTY"), (1_000_000_000, "BANKNIFTY"),
        (30_000_000_000, "NIFTY"), (30_000_000_000, "BANKNIFTY"),
    ):
        sample_ns = now_ns + offset
        engine.evaluate(
            sampler=_NotLiveSampler(), spot=stale_spot,
            expiry="2026-11-19" if underlying == "NIFTY" else "2026-11-26",
            now=datetime.fromtimestamp(sample_ns / 1_000_000_000, tz=timezone.utc),
            now_ns=sample_ns, underlying=underlying,
        )

    # The store sweep spans both indices; the second underlying must not
    # trigger an identical full-table expiry query in the same minute.
    assert len(store.expirations) == 1

    next_ns = now_ns + 60_000_000_000
    engine.evaluate(
        sampler=_NotLiveSampler(), spot=stale_spot, expiry="2026-11-19",
        now=datetime.fromtimestamp(next_ns / 1_000_000_000, tz=timezone.utc),
        now_ns=next_ns,
    )
    assert len(store.expirations) == 2


def test_expiry_sweep_failure_is_retried_without_advancing_watermark():
    class _FailOnceStore(_LifecycleStore):
        def __init__(self):
            super().__init__()
            self.fail = True

        def expire_session_alerts(self, *, now):
            self.expirations.append(now)
            if self.fail:
                self.fail = False
                raise RuntimeError("temporary database outage")
            return 0

    now_ns = 1_800_000_000 * 1_000_000_000
    now = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    store = _FailOnceStore()
    engine = IVEarlyEntryAlertEngine(store)
    spot = SimpleNamespace(timestamp_ns=now_ns - 10_000_000_000, price=24900.0)

    import pytest
    with pytest.raises(RuntimeError, match="temporary database outage"):
        engine.evaluate(
            sampler=_NotLiveSampler(), spot=spot, expiry="2026-11-19",
            now=now, now_ns=now_ns,
        )

    result = engine.evaluate(
        sampler=_NotLiveSampler(), spot=spot, expiry="2026-11-19",
        now=now, now_ns=now_ns,
    )
    assert result["reason"] == "SAMPLER_NOT_AVAILABLE"
    assert len(store.expirations) == 2


def test_wall_selection_never_uses_retired_atm_contract(monkeypatch):
    from app.scanner.iv_skew_flip.alerts import orchestrator
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation, StrategyEvaluation, AlertState
    now_ns = 1_800_000_000_000_000_000
    now = datetime.fromtimestamp(now_ns / 1e9, tz=timezone.utc)
    expiry = "2027-02-11"
    def row(token, side, strike, stamp, oi):
        return OptionObservation(token,"NIFTY",expiry,strike,side,stamp,stamp,stamp,25000.0,
                                 12.0,"BROKER_NATIVE",99,101,100,oi,stamp,1000,"ANGEL_ONE",stamp)
    engine = IVEarlyEntryAlertEngine(_LifecycleStore())
    engine._sampler_history_loaded.add("NIFTY")
    history = [row(token, side, strike, now_ns-i*1_000_000_000, oi)
               for token, side, strike, oi in [("ce","CE",25000,100),("pe","PE",25000,200),("retired","PE",24950,100000)]
               for i in (3,2,1)]
    engine.aggregators["NIFTY"].ingest(history, None, now_ns=now_ns)
    current = [row("ce","CE",25000,now_ns,100),row("pe","PE",25000,now_ns,200)]
    sampler = SimpleNamespace(snapshot=lambda:{"status":"LIVE","live_samples":current})
    walls = []
    monkeypatch.setattr(orchestrator,"evaluate_strategy_a",lambda **kw: StrategyEvaluation(AlertState.WATCH))
    def strategy_b(**kw):
        walls.extend(kw["pe_wall_history"])
        return StrategyEvaluation(AlertState.WATCH)
    monkeypatch.setattr(orchestrator,"evaluate_strategy_b",strategy_b)
    engine.evaluate(sampler=sampler,spot=SimpleNamespace(price=25000,timestamp_ns=now_ns),
                    expiry=expiry,now=now,now_ns=now_ns)
    assert walls and {item.token for item in walls} == {"pe"}
    assert walls[-1].source_timestamp_ns == now_ns
    assert engine.aggregators["NIFTY"].option_history("retired", now_ns=now_ns)


def test_new_roster_and_partial_snapshot_restore_only_new_contract_identities(monkeypatch):
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts import orchestrator
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation, StrategyEvaluation, AlertState
    now_ns = 1_800_000_000_000_000_000
    now = datetime.fromtimestamp(now_ns/1e9, tz=timezone.utc)
    expiry = "2027-02-11"
    def row(token, side, strike, stamp, exp=expiry):
        return OptionObservation(token, "NIFTY", exp, strike, side, stamp, stamp,
            stamp, 25000.0, 12.0, "BROKER_NATIVE", 99, 101, 100, 200, stamp,
            1000, "ANGEL_ONE", stamp)
    class Sampler:
        def __init__(self, current, historical):
            self.current = current
            self.historical = historical
            self.calls = []
            self.spot_calls = 0
        def snapshot(self):
            return {"status": "LIVE", "live_samples": self.current}
        def history_snapshot(self, token):
            self.calls.append(token)
            return [item for item in self.historical if item.token == token]
        def spot_history_snapshot(self, **kw):
            self.spot_calls += 1
            return ()
    engine = IVEarlyEntryAlertEngine(_LifecycleStore())
    evaluations = []
    def strategy_a(**kw):
        evaluations.append(kw)
        return StrategyEvaluation(AlertState.WATCH)
    monkeypatch.setattr(orchestrator, "evaluate_strategy_a", strategy_a)
    monkeypatch.setattr(orchestrator, "evaluate_strategy_b", lambda **kw: StrategyEvaluation(AlertState.WATCH))
    ce, pe = row("ce", "CE", 25000, now_ns), row("pe", "PE", 25000, now_ns)
    def prior(item):
        return replace(item, source_timestamp_ns=now_ns-1_000_000_000,
                       oi_timestamp_ns=now_ns-1_000_000_000)
    def evaluate(sampler, exp=expiry):
        return engine.evaluate(sampler=sampler,spot=SimpleNamespace(price=25000,timestamp_ns=now_ns),
                               expiry=exp,now=now,now_ns=now_ns)
    first = Sampler([ce], [prior(ce), prior(pe)])
    evaluate(first)
    first.current = [ce, pe]
    evaluate(first)
    evaluate(first)
    assert first.calls == ["ce", "pe"]
    assert first.spot_calls == 1
    assert all(item["ce"] and item["pe"] for item in evaluations)
    entering = row("new", "CE", 25050, now_ns)
    second = Sampler([ce, entering], [prior(ce), prior(entering)])
    evaluate(second)
    evaluate(second)
    assert second.calls == ["new"]
    assert second.spot_calls == 0
    returning = Sampler([ce, pe], [prior(pe)])
    evaluate(returning)
    assert returning.calls == ["pe"]
    # Same token reused under a new expiry: old identity history cannot
    # enter Strategy A, and the restore adapter filters bad rows.
    new_exp = "2027-02-18"
    new_ce = row("ce", "CE", 25000, now_ns, new_exp)
    new_pe = row("pe", "PE", 25000, now_ns, new_exp)
    rollover = Sampler([new_ce, new_pe], [prior(ce), prior(pe), prior(new_ce), prior(new_pe)])
    evaluations.clear()
    evaluate(rollover, new_exp)
    assert rollover.calls == ["ce", "pe"]
    assert evaluations
    assert all(len(item["ce"]) == len(item["pe"]) == 1
               and all(obs.expiry == new_exp for obs in (*item["ce"], *item["pe"])) for item in evaluations)


def test_publication_closed_session_preserves_computation_but_admits_no_candidates():
    from zoneinfo import ZoneInfo
    from app.scanner.iv_skew_flip.alerts.orchestrator import _publication_candidates
    from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
    now = datetime(2026, 12, 11, 15, 40, tzinfo=ZoneInfo("Asia/Kolkata"))
    stamp = int(now.timestamp()) * 10**9
    candidate = AlertCandidate("IV_VOLUME_MOMENTUM", "NIFTY", "2026-12-15",
        25900, "BULLISH", "CE", AlertState.EARLY_ENTRY, stamp,
        25920, 100, .3, 3, "qualified")
    result, reason = _publication_candidates([candidate], now=now, now_ns=stamp, spot_price=25920)
    assert result == []
    assert reason == "MARKET_CLOSED"


def test_same_evaluation_volume_strikes_are_grouped_without_losing_evidence():
    from zoneinfo import ZoneInfo
    from app.scanner.iv_skew_flip.alerts.orchestrator import _publication_candidates
    from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
    now = datetime(2026, 12, 11, 14, 31, tzinfo=ZoneInfo("Asia/Kolkata"))
    stamp = int(now.timestamp()) * 10**9
    candidates = [
        AlertCandidate("IV_VOLUME_MOMENTUM", "BANKNIFTY", "2026-12-29",
            strike, "BULLISH", "CE", AlertState.EARLY_ENTRY, stamp,
            64620, 100, .3, 3, "qualified")
        for strike in (64500, 64600, 64700)
    ]
    result, reason = _publication_candidates(candidates, now=now, now_ns=stamp, spot_price=64620)
    assert reason is None
    assert len(result) == 1 and result[0].strike == 64600
    assert result[0].metadata["qualified_momentum_count"] == 3
    assert {item["strike"] for item in result[0].metadata["qualified_momentum_strikes"]} == {64500, 64600, 64700}


def test_conflicting_directions_are_not_arbitrarily_grouped_into_entry():
    from dataclasses import replace
    from zoneinfo import ZoneInfo
    from app.scanner.iv_skew_flip.alerts.orchestrator import _publication_candidates
    from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
    now = datetime(2026, 12, 11, 12, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    stamp = int(now.timestamp()) * 10**9
    buy = AlertCandidate("IV_VOLUME_MOMENTUM", "BANKNIFTY", "2026-12-29",
        64600, "BULLISH", "CE", AlertState.EARLY_ENTRY, stamp,
        64620, 100, .3, 3, "qualified")
    sell = replace(buy, direction="BEARISH", option_type="PE")
    result, reason = _publication_candidates([buy, sell], now=now, now_ns=stamp, spot_price=64620)
    assert result == [buy, sell] and reason is None


def test_banknifty_qualified_wall_is_not_hidden_by_higher_oi_wall(monkeypatch):
    from zoneinfo import ZoneInfo
    from app.scanner.iv_skew_flip.alerts import orchestrator
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation, StrategyEvaluation, AlertState, AlertCandidate

    now = datetime(2026, 12, 11, 12, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    now_ns = int(now.timestamp()) * 10**9
    expiry = "2026-12-29"
    def row(side, strike, stamp, oi):
        return OptionObservation(f"{side}-{strike}", "BANKNIFTY", expiry,
            strike, side, stamp, stamp, stamp, 64610.0, 12.0, "BROKER_NATIVE",
            99, 101, 100, oi, stamp, 1000, "ANGEL_ONE", stamp)

    class Store(_LifecycleStore):
        def __init__(self):
            super().__init__()
            self.recorded = []
        def record(self, candidate):
            self.recorded.append(candidate)
            return {"accepted": True}
        def latest(self, **kwargs):
            return []

    store = Store()
    engine = IVEarlyEntryAlertEngine(store)
    engine._sampler_history_loaded.add("BANKNIFTY")
    specs = [("PE", 64200, 90000), ("PE", 64600, 20000),
             ("CE", 64200, 10000), ("CE", 64600, 10000)]
    history = [row(side, strike, now_ns-i*10**9, oi)
               for side, strike, oi in specs for i in (3, 2, 1)]
    engine.aggregators["BANKNIFTY"].ingest(history, None, now_ns=now_ns)
    current = [row(side, strike, now_ns, oi) for side, strike, oi in specs]
    sampler = SimpleNamespace(snapshot=lambda: {"status": "LIVE", "live_samples": current})
    monkeypatch.setattr(orchestrator, "evaluate_strategy_a", lambda **kw: StrategyEvaluation(AlertState.WATCH))
    tried = []
    def strategy_b(**kw):
        if kw["direction"] != "BULLISH":
            return StrategyEvaluation(AlertState.WATCH)
        strike = kw["pe_wall_history"][-1].strike
        tried.append(strike)
        if strike == 64200:
            return StrategyEvaluation(AlertState.WATCH, reasons=("SPOT_NOT_AT_WALL",))
        return StrategyEvaluation(AlertState.EARLY_ENTRY,
            AlertCandidate("OI_WALL_REJECTION", "BANKNIFTY", expiry, strike,
                "BULLISH", "CE", AlertState.EARLY_ENTRY, now_ns, 64610.0,
                101, -.2, None, "qualified wall"))
    monkeypatch.setattr(orchestrator, "evaluate_strategy_b", strategy_b)
    result = engine.evaluate(sampler=sampler, spot=SimpleNamespace(price=64610.0, timestamp_ns=now_ns),
        expiry=expiry, now=now, now_ns=now_ns, underlying="BANKNIFTY", strike_step=100.0)
    assert tried == [64200, 64600]
    assert len(store.recorded) == 1 and store.recorded[0].strike == 64600
    assert result["state"] == "EARLY_ENTRY"
    assert result["evaluation_diagnostics"]["wall_evaluations"]["BULLISH"] == 2
    assert result["reason_counts"]["OI_WALL_REJECTION"]["SPOT_NOT_AT_WALL"] == 1


def test_adjacent_strike_participation_is_symmetric_and_missing_is_unknown():
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation, AlertCandidate, AlertState
    from app.scanner.iv_skew_flip.alerts.strike_participation import adjacent_strike_evidence
    from zoneinfo import ZoneInfo
    stamp = int(datetime(2026,12,11,12,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    for symbol,base,step,expiry in (("NIFTY",25900.,50.,"2026-12-15"),("BANKNIFTY",64600.,100.,"2026-12-29")):
        for side in ("CE","PE"):
            direction = "BULLISH" if side=="CE" else "BEARISH"
            candidate = AlertCandidate("IV_VOLUME_MOMENTUM",symbol,expiry,base,direction,
                side,AlertState.EARLY_ENTRY,stamp,base,105.,.5,4.,"joint")
            roster, live, history = {}, {}, {}
            for strike in (base,base+step):
                roster[strike] = {}
                for leg in ("CE","PE"):
                    token = f"{strike}-{leg}"
                    roster[strike][leg] = token
                    observations = []
                    for i in range(3):
                        ts = stamp-(2-i)*10**9
                        rising = i==2 and leg==side
                        observations.append(OptionObservation(token,symbol,expiry,strike,leg,
                            ts,ts,ts,base,10.5 if rising else 10.,"BROKER_NATIVE",
                            104. if rising else 99.,105. if rising else 100.,
                            105. if rising else 100.,None,None,
                            150 if rising else 100+i*10,"ANGEL_ONE",ts))
                    history[token] = tuple(observations[:2])
                    live[token] = observations[-1]
            evidence = adjacent_strike_evidence(candidate,strike_step=step,by_strike=roster,
                         live_rows=live,token_rows=history,now_ns=stamp)
            assert evidence["authorization"]=="DIAGNOSTIC_ONLY"
            assert evidence["aligned_strikes"]==[base+step]
            assert evidence["opposing_strikes"]==[]
            assert evidence["neighbors"][0]["aligned"]["status"]=="UNAVAILABLE"
            assert evidence["neighbors"][1]["aligned"]["volume_rate_ratio"]==4.0
            # An earlier, nonoverlapping neighbor cannot corroborate the move.
            from dataclasses import replace
            token = roster[base+step][side]
            live[token] = replace(live[token],source_timestamp_ns=stamp-10**9)
            evidence = adjacent_strike_evidence(candidate,strike_step=step,by_strike=roster,
                         live_rows=live,token_rows=history,now_ns=stamp)
            assert evidence["aligned_strikes"]==[]


def test_strike_migration_uses_actual_participation_changes_not_roster_or_atm():
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation, AlertCandidate, AlertState
    from app.scanner.iv_skew_flip.alerts.strike_participation import strike_migration_evidence
    from zoneinfo import ZoneInfo
    stamp = int(datetime(2026,12,11,12,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    ns = 10**9
    for symbol,base,step,expiry in (("NIFTY",25900.,50.,"2026-12-15"),
                                    ("BANKNIFTY",64600.,100.,"2026-12-29")):
        for side in ("CE","PE"):
            direction = "BULLISH" if side=="CE" else "BEARISH"
            old_strike = base-step if side=="CE" else base+step
            candidate = AlertCandidate("IV_VOLUME_MOMENTUM",symbol,expiry,base,direction,
                side,AlertState.EARLY_ENTRY,stamp,base,105.,.5,4.,"joint")
            roster,live,history = {},{},{}
            for strike in (old_strike,base):
                token = f"{strike}-{side}"
                roster[strike] = {side:token}
                rows=[]
                volumes = (100,110,150,160) if strike==old_strike else (100,110,120,160)
                for i,volume in enumerate(volumes):
                    ts=stamp-(3-i)*ns
                    premium = 105. if (i>=2 if strike==old_strike else i==3) else 100.
                    rows.append(OptionObservation(token,symbol,expiry,strike,side,
                        ts,ts,ts,base,10.5 if premium>100 else 10.,"BROKER_NATIVE",
                        premium-1,premium,premium,None,None,volume,"ANGEL_ONE",ts))
                history[token]=tuple(rows[:3])
                live[token]=rows[-1]
            kw=dict(strike_step=step,by_strike=roster,live_rows=live,token_rows=history,
                    now_ns=stamp,session_start_ns=stamp-60*ns,reference_spot=base)
            result=strike_migration_evidence(candidate,**kw)
            assert result["status"]=="OBSERVED_PARTICIPATION_SHIFT"
            shift=result["transitions"][0]
            assert (shift["from_strike"],shift["to_strike"])==(old_strike,base)
            assert (shift["from_moneyness_at_reference"],shift["to_moneyness_at_reference"])==("ITM","NEAR_ATM")
            assert result["authorization"]=="DIAGNOSTIC_ONLY"
            # Repeated evaluation clock or a changed spot reference does not
            # invent a different absolute strike transfer.
            changed=strike_migration_evidence(candidate,**{**kw,"reference_spot":base+step,"now_ns":stamp+ns})
            assert [(x["from_strike"],x["to_strike"]) for x in changed["transitions"]]==[(old_strike,base)]
            # Missing retired leg and cross-session history are unknown.
            missing=strike_migration_evidence(candidate,**{**kw,"by_strike":{base:roster[base]}})
            assert missing["status"]=="UNAVAILABLE" and not missing["transitions"]
            assert strike_migration_evidence(candidate,**{**kw,"session_start_ns":stamp-2*ns})["status"]=="UNAVAILABLE"
            token=roster[old_strike][side]
            mismatched={**live,token:replace(live[token],expiry="2027-01-26")}
            assert not strike_migration_evidence(candidate,**{**kw,"live_rows":mismatched})["transitions"]


def test_ambiguous_option_pair_isolated_without_discarding_other_strikes():
    from types import SimpleNamespace
    from app.scanner.iv_skew_flip.alerts.orchestrator import _unambiguous_current_samples
    def leg(token,strike,side):
        return SimpleNamespace(token=token,strike=strike,option_type=side,
                               underlying="NIFTY",expiry="2026-12-15")
    rows=[leg("a",25900,"CE"),leg("b",25900,"PE"),
          leg("c",25950,"CE"),leg("d",25950,"CE"),leg("e",25950,"PE"),
          leg("f",26000,"CE"),leg("f",26050,"PE")]
    current,ambiguous=_unambiguous_current_samples(rows,"NIFTY","2026-12-15")
    assert set(current)=={"a","b"}
    assert ambiguous==[25950,26000,26050]
