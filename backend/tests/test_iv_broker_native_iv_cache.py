from types import SimpleNamespace

from app.scanner.iv_skew_flip.broker_iv import AngelOneBrokerIVCache
from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse


class FakeGreeksClient:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def option_greeks(self, underlying, expiry):
        self.calls.append((underlying, expiry))
        return {"status": True, "data": self.rows}


def make_universe():
    contracts = tuple(
        ResolvedOptionContract(
            symbol=f"NIFTY-{strike}-{side}", token=f"{strike}-{side}",
            exchange="NFO", expiry="2026-11-26", strike=float(strike),
            option_type=side, lot_size=75,
        )
        for strike in (26000, 26050, 26100)
        for side in ("CE", "PE")
    )
    return ResolvedOptionUniverse(
        underlying="NIFTY", expiry_type="WEEKLY", expiry="2026-11-26",
        spot_exchange="NSE", option_exchange="NFO", strike_step=50.0,
        atm_strike=26050.0, strikes=(26000.0, 26050.0, 26100.0),
        contracts=contracts,
    )


def greek_rows(universe):
    return [
        {
            "expiry": "26NOV2026", "strikePrice": str(item.strike),
            "optionType": item.option_type, "impliedVolatility": "14.25",
        }
        for item in universe.contracts
    ]


def live_quotes(universe, timestamp):
    from app.scanner.iv_skew_flip.engine import OptionQuote
    return tuple(
        OptionQuote(
            underlying=universe.underlying, expiry=universe.expiry,
            strike=item.strike, option_type=item.option_type,
            timestamp_ns=timestamp, ltp=100.0, token=item.token,
        )
        for item in universe.contracts
    )


def test_broker_iv_cache_joins_exact_expiry_strike_side_and_token():
    now = 1_000_000_000_000
    universe = make_universe()
    client = FakeGreeksClient(greek_rows(universe))
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)

    enriched = cache.enrich("NIFTY_WEEKLY", live_quotes(universe, now), now)
    assert enriched is not None
    assert all(item.broker_iv == 0.1425 for item in enriched)
    assert all(item.iv_source == "ANGEL_ONE" for item in enriched)
    assert all(item.iv_timestamp_ns == now for item in enriched)
    assert client.calls == [("NIFTY", "26NOV2026")]


def test_broker_iv_cache_rejects_wrong_expiry_duplicate_and_missing_iv():
    now = 1_000_000_000_000
    universe = make_universe()
    rows = greek_rows(universe)
    rows[0]["expiry"] = "03DEC2026"
    rows[1]["impliedVolatility"] = "0"
    rows.append(dict(greek_rows(universe)[2]))
    cache = AngelOneBrokerIVCache(client=FakeGreeksClient(rows), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(universe, now), now) is None
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["status"] == "PARTIAL"


def test_broker_iv_cache_keeps_last_valid_capture_but_rejects_future_capture():
    now = 1_000_000_000_000
    universe = make_universe()
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient(greek_rows(universe)),
        clock_ns=lambda: now, max_age_seconds=60.0,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    quotes = live_quotes(universe, now)
    retained = cache.enrich("NIFTY_WEEKLY", quotes, now + 61_000_000_000)
    assert retained is not None
    assert len(retained) == len(universe.contracts)
    assert cache.enrich("NIFTY_WEEKLY", quotes, now - 1) is None


def test_broker_iv_cache_expiry_rotation_drops_old_contracts():
    now = 1_000_000_000_000
    old = make_universe()
    cache = AngelOneBrokerIVCache(client=FakeGreeksClient(greek_rows(old)), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", old)
    cache._fetch("NIFTY_WEEKLY", old)
    new = ResolvedOptionUniverse(
        underlying="NIFTY", expiry_type="WEEKLY", expiry="2026-12-03",
        spot_exchange="NSE", option_exchange="NFO", strike_step=50.0,
        atm_strike=26050.0, strikes=old.strikes,
        contracts=tuple(
            ResolvedOptionContract(
                symbol=item.symbol, token=item.token, exchange="NFO",
                expiry="2026-12-03", strike=item.strike,
                option_type=item.option_type, lot_size=item.lot_size,
            ) for item in old.contracts
        ),
    )
    cache.set_universe("NIFTY_WEEKLY", new)
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(old, now), now) is None

def test_partial_broker_iv_cache_enriches_available_contracts_for_display_only():
    from app.scanner.iv_skew_flip.engine import OptionQuote

    now = 1_000_000_000_000
    universe = make_universe()
    rows = [greek_rows(universe)[0]]
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient(rows), clock_ns=lambda: now,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)

    quotes = live_quotes(universe, now)
    partial = cache.enrich_available("NIFTY_WEEKLY", quotes, now_ns=now)
    assert len(partial) == len(universe.contracts)
    enriched = [item for item in partial if item.iv_source == "ANGEL_ONE"]
    assert len(enriched) == 1
    assert enriched[0].broker_iv == 0.1425
    assert all(item.broker_iv is None for item in partial if item.iv_source is None)
    # Signal path still fails closed when the selected chain is incomplete.
    assert cache.enrich("NIFTY_WEEKLY", quotes, now_ns=now) is None


def test_partial_broker_iv_cache_keeps_last_valid_greeks_available_to_sampler():
    now = 1_000_000_000_000
    universe = make_universe()
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient([greek_rows(universe)[0]]),
        clock_ns=lambda: now, max_age_seconds=60.0,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    partial = cache.enrich_available(
        "NIFTY_WEEKLY", live_quotes(universe, now),
        now_ns=now + 61_000_000_000,
    )
    assert sum(item.iv_source == "ANGEL_ONE" for item in partial) == 1

def test_broker_iv_snapshot_reports_last_known_capture_without_rejecting_it():
    clock = [1_000_000_000_000]
    universe = make_universe()
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient(greek_rows(universe)),
        clock_ns=lambda: clock[0], max_age_seconds=60.0,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["status"] == "LIVE"

    clock[0] += 61_000_000_000
    snapshot = cache.snapshot()
    assert snapshot["chains"]["NIFTY_WEEKLY"]["status"] == "LAST_KNOWN"
    assert snapshot["chains"]["NIFTY_WEEKLY"]["fresh_contracts"] == 0
    assert snapshot["chains"]["NIFTY_WEEKLY"]["available_contracts"] == len(universe.contracts)
    assert snapshot["chains"]["NIFTY_WEEKLY"]["missing_contracts"] == 0

def test_sampler_enrichment_preserves_exchange_quote_timestamp_separately():
    now = 1_000_000_000_000
    universe = make_universe()
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient(greek_rows(universe)), clock_ns=lambda: now,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    quote_time = now - 2_000_000_000
    quotes = live_quotes(universe, quote_time)
    enriched = cache.enrich_available("NIFTY_WEEKLY", quotes, now_ns=now)

    assert all(item.timestamp_ns == quote_time for item in enriched)
    assert all(item.iv_timestamp_ns == now for item in enriched)
    assert all(item.iv_source == "ANGEL_ONE" for item in enriched)

def test_broker_iv_delta_uses_two_actual_greeks_capture_timestamps():
    clock = [1_000_000_000_000]
    universe = make_universe()
    client = FakeGreeksClient(greek_rows(universe))
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: clock[0])
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)

    first = cache.enrich_available(
        "NIFTY_WEEKLY", live_quotes(universe, clock[0]), now_ns=clock[0],
    )
    assert all(item.broker_iv_change_points is None for item in first)
    assert all(item.broker_iv_interval_seconds is None for item in first)

    clock[0] += 30_000_000_000
    client.rows = [
        {**row, "impliedVolatility": "14.50"}
        for row in greek_rows(universe)
    ]
    cache._fetch("NIFTY_WEEKLY", universe)
    second = cache.enrich_available(
        "NIFTY_WEEKLY", live_quotes(universe, clock[0]), now_ns=clock[0],
    )
    assert all(item.broker_iv_change_points == 0.25 for item in second)
    assert all(item.broker_iv_interval_seconds == 30.0 for item in second)



def test_broker_iv_cache_prunes_removed_contracts_on_same_expiry_universe_rotation():
    now = 1_000_000_000_000
    universe = make_universe()
    cache = AngelOneBrokerIVCache(
        client=FakeGreeksClient(greek_rows(universe)), clock_ns=lambda: now,
    )
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["fresh_contracts"] == len(universe.contracts)

    # Same expiry, but the active strike/token universe has narrowed/rotated.
    active_contracts = tuple(
        contract for contract in universe.contracts
        if contract.strike == 26050.0
    )
    rotated = ResolvedOptionUniverse(
        underlying=universe.underlying, expiry_type=universe.expiry_type,
        expiry=universe.expiry, spot_exchange=universe.spot_exchange,
        option_exchange=universe.option_exchange, strike_step=universe.strike_step,
        atm_strike=universe.atm_strike, strikes=(26050.0,),
        contracts=active_contracts,
    )
    cache.set_universe("NIFTY_WEEKLY", rotated)

    snapshot = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert snapshot["expected_contracts"] == len(active_contracts)
    assert snapshot["fresh_contracts"] == len(active_contracts)
    assert snapshot["missing_contracts"] == 0
    assert snapshot["status"] == "LIVE"
    assert len(cache._cache) == len(active_contracts)


def test_broker_iv_cache_classifies_ab9019_and_preserves_last_success_diagnostics():
    now = 1_000_000_000_000
    universe = make_universe()

    class NoDataClient:
        def option_greeks(self, underlying, expiry):
            error = RuntimeError("AB9019 No Data Available")
            error.name = "OptionGreeksRequestFailed"
            error.message = "AB9019 No Data Available"
            raise error

    cache = AngelOneBrokerIVCache(client=NoDataClient(), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    status = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert status["status"] == "ERROR"
    assert status["error_category"] == "BROKER_NO_DATA"
    assert status["broker_error_code"] == "AB9019"
    assert status["error_name"] == "OptionGreeksRequestFailed"
    assert status["last_attempt_at_ns"] == now
    assert status["consecutive_failures"] == 1


def test_broker_iv_cache_clears_failure_streak_after_successful_recovery():
    now = 1_000_000_000_000
    universe = make_universe()

    class RecoveringClient:
        def __init__(self):
            self.fail = True

        def option_greeks(self, underlying, expiry):
            if self.fail:
                error = RuntimeError("read timed out")
                error.name = "OptionGreeksRequestError"
                error.message = "read timed out"
                raise error
            return {"status": True, "data": greek_rows(universe)}

    client = RecoveringClient()
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    failed = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert failed["error_category"] == "NETWORK_ERROR"
    assert failed["consecutive_failures"] == 1

    client.fail = False
    cache._fetch("NIFTY_WEEKLY", universe)
    recovered = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert recovered["status"] == "LIVE"
    assert recovered["consecutive_failures"] == 0
    assert recovered["error_category"] is None
    assert recovered["last_success_at_ns"] == now
    assert recovered["fresh_contracts"] == len(universe.contracts)


def test_inflight_broker_iv_response_cannot_restore_retired_atm_contracts():
    from dataclasses import replace

    now = 1_000_000_000_000
    old = make_universe()
    rotated = replace(
        old, strikes=(26050.0,),
        contracts=tuple(c for c in old.contracts if c.strike == 26050.0),
    )

    class RotatingClient:
        def option_greeks(self, underlying, expiry):
            cache.set_universe("NIFTY_WEEKLY", rotated)
            return {"status": True, "data": greek_rows(old)}

    cache = AngelOneBrokerIVCache(client=RotatingClient(), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", old)
    cache._fetch("NIFTY_WEEKLY", old)
    assert not cache._cache
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(rotated, now), now) is None
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["expected_contracts"] == 2


def test_inflight_failure_cannot_overwrite_rotated_universe_status():
    from dataclasses import replace

    now = 1_000_000_000_000
    old = make_universe()
    rotated = replace(
        old, strikes=(26050.0,),
        contracts=tuple(c for c in old.contracts if c.strike == 26050.0),
    )

    class RotatingClient:
        def option_greeks(self, underlying, expiry):
            cache.set_universe("NIFTY_WEEKLY", rotated)
            raise TimeoutError("retired request")

    cache = AngelOneBrokerIVCache(client=RotatingClient(), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", old)
    cache._fetch("NIFTY_WEEKLY", old)
    status = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert status["expected_contracts"] == 2
    assert status["status"] == "WAITING"
    assert status["error"] is None


def test_wrapped_transport_error_classification():
    from app.core.exceptions import TradingAppException

    for cause in (TimeoutError("read timed out"), ConnectionError("DNS failure")):
        try:
            try:
                raise cause
            except Exception as exc:
                raise TradingAppException(
                    "OptionGreeksRequestError", "Angel One option-Greeks request failed", 502
                ) from exc
        except TradingAppException as exc:
            details = AngelOneBrokerIVCache._failure_details(exc)
        assert details["error_category"] == "NETWORK_ERROR"
        assert details["error_message"] == "Angel One option-Greeks request failed"


def test_two_index_full_coverage_and_partial_chain_isolation():
    from datetime import date

    now = 1_000_000_000_000

    def universe(name, expiry_type, expiry, atm, step, radius):
        strikes = tuple(float(atm + i * step) for i in range(-radius, radius + 1))
        return ResolvedOptionUniverse(
            underlying=name, expiry_type=expiry_type, expiry=expiry,
            spot_exchange="NSE", option_exchange="NFO", strike_step=float(step),
            atm_strike=float(atm), strikes=strikes,
            contracts=tuple(
                ResolvedOptionContract(
                    symbol=f"{name}-{strike}-{side}", token=f"{name}-{strike}-{side}",
                    exchange="NFO", expiry=expiry, strike=strike,
                    option_type=side, lot_size=75,
                ) for strike in strikes for side in ("CE", "PE")
            ),
        )

    nifty = universe("NIFTY", "WEEKLY", "2026-12-08", 26000, 50, 6)
    bank = universe("BANKNIFTY", "MONTHLY", "2026-12-29", 60000, 100, 5)
    rows = {
        u.underlying: [
            {**row, "expiry": date.fromisoformat(u.expiry).strftime("%d%b%Y").upper()}
            for row in greek_rows(u)
        ] for u in (nifty, bank)
    }

    class TwoIndexClient:
        def option_greeks(self, underlying, expiry):
            return {"status": True, "data": rows[underlying]}

    cache = AngelOneBrokerIVCache(client=TwoIndexClient(), clock_ns=lambda: now)
    for stream, u, count in (("NIFTY_WEEKLY", nifty, 26), ("BANKNIFTY_MONTHLY", bank, 22)):
        cache.set_universe(stream, u)
        cache._fetch(stream, u)
        enriched = cache.enrich(stream, live_quotes(u, now), now)
        assert enriched is not None and len(enriched) == count
        assert cache.snapshot()["chains"][stream]["fresh_contracts"] == count
    assert cache.snapshot()["fresh_cached_contracts"] == 48

    rows["BANKNIFTY"] = rows["BANKNIFTY"][:-1]
    rows["BANKNIFTY"][0]["expiry"] = "08DEC2026"
    cache._fetch("BANKNIFTY_MONTHLY", bank)
    assert cache.enrich("BANKNIFTY_MONTHLY", live_quotes(bank, now), now) is None
    assert cache.snapshot()["chains"]["BANKNIFTY_MONTHLY"]["missing_contracts"] == 2
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["fresh_contracts"] == 26
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(nifty, now), now) is not None


def test_broker_iv_reports_waiting_before_first_request():
    now = 1_000_000_000_000
    universe = make_universe()
    cache = AngelOneBrokerIVCache(client=FakeGreeksClient([]), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    status = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert status["status"] == "WAITING"
    assert status["expected_contracts"] == len(universe.contracts)
    assert status["missing_contracts"] == len(universe.contracts)
    assert status["available_contracts"] == 0
    assert status["request_in_flight"] is False


def test_zero_usable_iv_rows_do_not_report_false_capture_or_recovery():
    clock = [1_000_000_000_000]
    universe = make_universe()
    client = FakeGreeksClient(greek_rows(universe))
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: clock[0])
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    last_good = clock[0]

    for failures, rows in enumerate((
        [],
        [{**row, "expiry": "03DEC2026"} for row in greek_rows(universe)],
        [{**row, "impliedVolatility": "0"} for row in greek_rows(universe)],
    ), start=1):
        clock[0] += 30_000_000_000
        client.rows = rows
        cache._fetch("NIFTY_WEEKLY", universe)
        status = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
        assert status["status"] == "ERROR"
        assert status["error_category"] == "INCOMPLETE_BROKER_CHAIN"
        assert status["error"] == "NoUsableBrokerIV"
        assert status["last_success_at_ns"] == last_good
        assert status["captured_at_ns"] is None
        assert status["consecutive_failures"] == failures
        assert status["response_rows"] == len(rows)
        assert status["fresh_contracts"] == status["available_contracts"] == 0
        assert status["missing_contracts"] == len(universe.contracts)
        assert status["request_in_flight"] is False
        assert cache.enrich("NIFTY_WEEKLY", live_quotes(universe, clock[0]), clock[0]) is None

    clock[0] += 30_000_000_000
    client.rows = greek_rows(universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    status = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert status["status"] == "LIVE"
    assert status["last_success_at_ns"] == clock[0]
    assert status["consecutive_failures"] == 0
    assert status["error_category"] is None


def test_retry_keeps_last_failed_outcome_visible_until_response():
    clock = [1_000_000_000_000]
    universe = make_universe()

    class RetryingClient:
        fail = True

        def option_greeks(self, underlying, expiry):
            if self.fail:
                raise TimeoutError("read timed out")
            during = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
            assert during["request_in_flight"] is True
            assert during["status"] == "ERROR"
            assert during["error_category"] == "NETWORK_ERROR"
            assert during["consecutive_failures"] == 1
            assert during["last_attempt_at_ns"] == clock[0]
            return {"status": True, "data": greek_rows(universe)}

    client = RetryingClient()
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: clock[0])
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    clock[0] += 30_000_000_000
    client.fail = False
    cache._fetch("NIFTY_WEEKLY", universe)
    recovered = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert recovered["request_in_flight"] is False
    assert recovered["status"] == "LIVE"
    assert recovered["error_category"] is None
    assert recovered["consecutive_failures"] == 0


def test_broker_response_started_before_aba_roster_rotation_cannot_publish():
    from dataclasses import replace
    now = 1_000_000_000_000
    universe = make_universe()
    rotated = replace(universe, contracts=universe.contracts[2:4], strikes=(26050.0,))
    class RotatingClient(FakeGreeksClient):
        rotate = True
        def option_greeks(self, underlying, expiry):
            if self.rotate:
                cache.set_universe("NIFTY_WEEKLY", rotated)
                cache.set_universe("NIFTY_WEEKLY", universe)
            return super().option_greeks(underlying, expiry)
    client = RotatingClient(greek_rows(universe))
    cache = AngelOneBrokerIVCache(client=client, clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(universe, now), now) is None
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["available_contracts"] == 0
    client.rotate = False
    cache._fetch("NIFTY_WEEKLY", universe)
    assert cache.enrich("NIFTY_WEEKLY", live_quotes(universe, now), now) is not None
    generation = cache._roster_generation["NIFTY_WEEKLY"]
    same_cache = cache._cache
    cache.set_universe("NIFTY_WEEKLY", replace(universe))
    assert cache._roster_generation["NIFTY_WEEKLY"] == generation
    assert cache._cache is same_cache


def test_greeks_conflicting_duplicate_and_echoed_wrong_identity_are_rejected():
    now = 1_000_000_000_000
    universe = make_universe()
    rows = greek_rows(universe)
    rows[0]["name"] = "BANKNIFTY"
    rows[1]["symbolToken"] = "incorrect"
    rows.append({**rows[2], "impliedVolatility": "42"})
    rows.append(dict(rows[3]))  # identical duplicate is harmless.
    cache = AngelOneBrokerIVCache(client=FakeGreeksClient(rows), clock_ns=lambda: now)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    enriched = cache.enrich_available("NIFTY_WEEKLY", live_quotes(universe, now), now_ns=now)
    assert all(row.broker_iv is None for row in enriched[:3])
    assert all(row.broker_iv == .1425 for row in enriched[3:])


def test_opt_in_native_capture_persists_exact_response_and_partial_coverage(tmp_path):
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    clock=[1_000_000_000_000]
    universe=make_universe()
    client=FakeGreeksClient(greek_rows(universe))
    store=NativeIVCaptureStore(tmp_path)
    cache=AngelOneBrokerIVCache(client=client,clock_ns=lambda:clock[0],capture_sink=store)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    status=cache.snapshot()["historical_capture"]
    assert status["attempted"]==status["saved"]==1 and status["failed"]==0
    first=store.read(status["last_digest"])
    assert first["clock"]=="LOCAL_RESPONSE_CAPTURE" and first["iv_unit"]=="DECIMAL"
    assert first["available_contracts"]==first["expected_contracts"]==6
    assert all(row["value"]==.1425 for row in first["values"])
    clock[0]+=30_000_000_000
    client.rows=greek_rows(universe)[:1]
    cache._fetch("NIFTY_WEEKLY",universe)
    second=NativeIVCaptureStore(tmp_path).read(cache.snapshot()["historical_capture"]["last_digest"])
    assert second["session"]==first["session"] and second["sequence"]==2
    assert second["available_contracts"]==1 and second["expected_contracts"]==6
    assert not second["authorizes_signals"] and len(list(tmp_path.glob("*.json")))==2


def test_capture_sink_failure_is_not_broker_failure_or_extra_request():
    now=1_000_000_000_000
    universe=make_universe()
    client=FakeGreeksClient(greek_rows(universe))
    def fail(*args):
        raise OSError("capture disk failure")
    cache=AngelOneBrokerIVCache(client=client,clock_ns=lambda:now,capture_sink=fail)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    status=cache.snapshot()
    assert status["historical_capture"]["failed"]==1
    assert status["historical_capture"]["saved"]==0
    assert status["chains"]["NIFTY_WEEKLY"]["status"]=="LIVE"
    assert cache.enrich("NIFTY_WEEKLY",live_quotes(universe,now),now) is not None
    assert len(client.calls)==1


def test_retired_response_cannot_emit_native_capture_receipt():
    from dataclasses import replace
    now=1_000_000_000_000
    old=make_universe()
    new=replace(old,strikes=(26050.,),contracts=tuple(c for c in old.contracts if c.strike==26050.))
    seen=[]
    class RotatingClient:
        def option_greeks(self,*args):
            cache.set_universe("NIFTY_WEEKLY",new)
            return {"status":True,"data":greek_rows(old)}
    cache=AngelOneBrokerIVCache(client=RotatingClient(),clock_ns=lambda:now,
                                capture_sink=lambda *args:seen.append(args) or "a"*64)
    cache.set_universe("NIFTY_WEEKLY",old)
    cache._fetch("NIFTY_WEEKLY",old)
    assert not seen and cache.snapshot()["historical_capture"]["attempted"]==0


def test_native_capture_corruption_is_not_accepted(tmp_path):
    import pytest
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore,NativeIVCaptureError
    now=1_000_000_000_000
    universe=make_universe()
    store=NativeIVCaptureStore(tmp_path)
    cache=AngelOneBrokerIVCache(client=FakeGreeksClient(greek_rows(universe)),
                               clock_ns=lambda:now,capture_sink=store)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    digest=cache.snapshot()["historical_capture"]["last_digest"]
    (tmp_path/(digest+".json")).write_bytes(b"corrupted")
    with pytest.raises(NativeIVCaptureError,match="checksum"):
        store.read(digest)


def test_durable_receipt_propagates_only_after_capture_commit(tmp_path):
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    now=1_000_000_000_000
    universe=make_universe()
    store=NativeIVCaptureStore(tmp_path)
    observed=[]
    def sink(*args):
        # Live values are usable while persistence is pending, without falsely
        # claiming durable capture evidence.
        observed.extend(cache.enrich_available("NIFTY_WEEKLY",live_quotes(universe,now),now))
        return store(*args)
    cache=AngelOneBrokerIVCache(client=FakeGreeksClient(greek_rows(universe)),
                                clock_ns=lambda:now,capture_sink=sink)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    assert all(q.broker_iv==.1425 and q.native_iv_capture_digest is None for q in observed)
    enriched=cache.enrich("NIFTY_WEEKLY",live_quotes(universe,now),now)
    digest=cache.snapshot()["historical_capture"]["last_digest"]
    assert all(q.native_iv_capture_digest==digest for q in enriched)
    assert all(q.native_iv_capture_digest==digest for q in
               cache.enrich_available("NIFTY_WEEKLY",live_quotes(universe,now),now))


def test_delayed_receipt_cannot_attach_to_newer_equal_clock_response(tmp_path):
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    now=1_000_000_000_000
    universe=make_universe()
    client=FakeGreeksClient(greek_rows(universe))
    store=NativeIVCaptureStore(tmp_path)
    receipts=[]
    def sink(*args):
        if args[1]==1:
            client.rows=[{**row,"impliedVolatility":"15.50"} for row in greek_rows(universe)]
            cache._fetch("NIFTY_WEEKLY",universe)
        digest=store(*args)
        receipts.append(digest)
        return digest
    cache=AngelOneBrokerIVCache(client=client,clock_ns=lambda:now,capture_sink=sink)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    enriched=cache.enrich("NIFTY_WEEKLY",live_quotes(universe,now),now)
    assert all(q.broker_iv==.155 and q.native_iv_capture_digest==receipts[0] for q in enriched)
    assert store.read(receipts[0])["sequence"]==2 and store.read(receipts[1])["sequence"]==1


def test_sample_receipt_verifies_exact_value_and_independent_clock(tmp_path):
    from dataclasses import replace
    import pytest
    from app.scanner.iv_skew_flip.native_iv_capture import (
        NativeIVCaptureStore, NativeIVCaptureError, verify_native_sample_receipt,
    )
    from app.scanner.iv_skew_flip.sampler import OptionMetricSample
    now=1_000_000_000_000
    universe=make_universe()
    store=NativeIVCaptureStore(tmp_path)
    cache=AngelOneBrokerIVCache(client=FakeGreeksClient(greek_rows(universe)),
                                clock_ns=lambda:now,capture_sink=store)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    q=cache.enrich("NIFTY_WEEKLY",live_quotes(universe,now-100),now)[0]
    sample=OptionMetricSample(token=q.token,underlying=q.underlying,expiry=q.expiry,
        strike=q.strike,option_type=q.option_type,sampled_at_ns=now,
        source_timestamp_ns=q.timestamp_ns,spot_timestamp_ns=now-100,spot_price=26000.,
        oi=10,mark=100.,ltp=100.,iv=14.25,iv_input="BROKER_NATIVE",
        iv_source="ANGEL_ONE",iv_timestamp_ns=now,native_iv_capture_digest=q.native_iv_capture_digest)
    assert verify_native_sample_receipt(sample,store)["sequence"]==1
    for bad in (replace(sample,iv=15.),replace(sample,iv_timestamp_ns=now-1),
                replace(sample,token="wrong"),replace(sample,native_iv_capture_digest=None)):
        with pytest.raises(NativeIVCaptureError):
            verify_native_sample_receipt(bad,store)


def test_native_iv_capture_timing_is_observational_and_tracks_completed_requests():
    universe=make_universe()
    clock=[1_000_000_000_000]
    client=FakeGreeksClient(greek_rows(universe))
    cache=AngelOneBrokerIVCache(client=client,clock_ns=lambda:clock[0])
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    clock[0]+=35_000_000_000
    cache._fetch("NIFTY_WEEKLY",universe)
    chain=cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert chain["capture_interval_ms"]==35000
    assert chain["last_completed_at_ns"]==clock[0]
    assert chain["last_request_duration_ms"]>=0
    assert chain["capture_timestamp_provenance"]=="LOCAL_REST_RESPONSE_CAPTURE_NOT_EXCHANGE_TIME"
    assert len(client.calls)==2
    assert cache.enrich("NIFTY_WEEKLY",live_quotes(universe,clock[0]),clock[0]+180_000_000_000) is not None


def test_native_iv_scheduler_reserves_actual_start_and_preserves_cadence(monkeypatch):
    from dataclasses import replace
    import app.scanner.iv_skew_flip.broker_iv as module

    clock=[100.0]
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    universe=make_universe()
    other=replace(universe,underlying="BANKNIFTY",expiry_type="MONTHLY")
    cache=AngelOneBrokerIVCache(client=FakeGreeksClient([]),interval_seconds=30)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache.set_universe("BANKNIFTY_MONTHLY",other)
    first,_=cache._reserve_next_request()
    assert first[0]=="BANKNIFTY_MONTHLY"
    clock[0]=108.0  # first REST request took eight seconds
    second,_=cache._reserve_next_request()
    assert second[0]=="NIFTY_WEEKLY"
    assert cache._last_fetch[("NIFTY",universe.expiry)]==108.0
    clock[0]=129.5
    assert cache._reserve_next_request()==(None,0.5)
    clock[0]=130.0
    third,_=cache._reserve_next_request()
    assert third[0]=="BANKNIFTY_MONTHLY"
    assert cache._reserve_next_request()==(None,8.0)
    clock[0]=138.0
    fourth,_=cache._reserve_next_request()
    assert fourth[0]=="NIFTY_WEEKLY"


def test_native_iv_scheduler_roster_wakeup_does_not_reset_same_expiry_budget(monkeypatch):
    from dataclasses import replace
    import app.scanner.iv_skew_flip.broker_iv as module

    monkeypatch.setattr(module,"monotonic",lambda:100.0)
    universe=make_universe()
    cache=AngelOneBrokerIVCache(client=FakeGreeksClient([]))
    assert cache._reserve_next_request()==(None,None)
    cache.set_universe("NIFTY_WEEKLY",universe)
    assert cache._scheduler_wakeup.is_set()
    request,_=cache._reserve_next_request()
    assert request[0]=="NIFTY_WEEKLY"
    assert not cache._scheduler_wakeup.is_set()
    cache.set_universe("NIFTY_WEEKLY",replace(universe,atm_strike=26100.0))
    assert cache._scheduler_wakeup.is_set()
    assert cache._reserve_next_request()==(None,30.0)
    cache.stop()
    assert cache._scheduler_wakeup.is_set()
    assert cache._reserve_next_request()==(None,None)


def test_native_iv_scheduler_reports_overdue_reservation_without_new_requests(monkeypatch):
    import app.scanner.iv_skew_flip.broker_iv as module
    clock = [100.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    universe = make_universe()
    client = FakeGreeksClient(greek_rows(universe))
    cache = AngelOneBrokerIVCache(client=client, interval_seconds=30)
    cache.set_universe("NIFTY_WEEKLY", universe)
    request, _ = cache._reserve_next_request()
    assert cache.snapshot()["chains"]["NIFTY_WEEKLY"]["scheduler_due_lateness_ms"] is None
    cache._fetch(*request)
    clock[0] = 137.25
    request, _ = cache._reserve_next_request()
    assert request is not None
    cache._fetch(*request)
    chain = cache.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert chain["scheduler_due_lateness_ms"] == 7250
    assert chain["scheduler_reservations"] == 2
    assert cache._reserve_next_request() == (None, 30.0)
    assert len(client.calls) == 2


def test_preflight_atm_rotation_refunds_only_unused_request_reservation(monkeypatch):
    from dataclasses import replace
    import app.scanner.iv_skew_flip.broker_iv as module
    clock = [100.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    old = make_universe()
    rotated = replace(old, strikes=(26050.,), contracts=tuple(
        c for c in old.contracts if c.strike==26050.))
    client = FakeGreeksClient(greek_rows(old))
    cache = AngelOneBrokerIVCache(client=client, interval_seconds=30)
    cache.set_universe("NIFTY_WEEKLY", old)
    first, _ = cache._reserve_next_request()
    cache._fetch(*first)
    key = ("NIFTY",old.expiry)
    assert cache._last_fetch[key]==100.0 and len(client.calls)==1
    clock[0]=130.0
    unused,_=cache._reserve_next_request()
    cache.set_universe("NIFTY_WEEKLY",rotated)
    cache._fetch(*unused)
    assert len(client.calls)==1 and cache._last_fetch[key]==100.0
    # Retained exact-identity values remain available while the new request
    # is due. No artificial new capture timestamp is assigned.
    retained=cache.enrich("NIFTY_WEEKLY",live_quotes(rotated,cache.clock_ns()))
    assert retained is not None and len(retained)==2
    replacement,delay=cache._reserve_next_request()
    assert delay==0.0 and replacement[1]==rotated
    cache._fetch(*replacement)
    assert len(client.calls)==2
    assert cache._reserve_next_request()==(None,30.0)


def test_inflight_atm_rotation_never_refunds_issued_request(monkeypatch):
    from dataclasses import replace
    import app.scanner.iv_skew_flip.broker_iv as module
    monkeypatch.setattr(module,"monotonic",lambda:100.0)
    old=make_universe()
    rotated=replace(old,strikes=(26050.,),contracts=tuple(
        c for c in old.contracts if c.strike==26050.))
    calls=[]
    class Client:
        def option_greeks(self,underlying,expiry):
            calls.append((underlying,expiry))
            cache.set_universe("NIFTY_WEEKLY",rotated)
            return {"status":True,"data":greek_rows(old)}
    cache=AngelOneBrokerIVCache(client=Client(),interval_seconds=30)
    cache.set_universe("NIFTY_WEEKLY",old)
    request,_=cache._reserve_next_request()
    cache._fetch(*request)
    assert len(calls)==1 and not cache._cache
    assert cache._reserve_next_request()==(None,30.0)
    assert not cache._pending_reservations


def test_preflight_expiry_rotation_does_not_resurrect_old_cadence(monkeypatch):
    from dataclasses import replace
    import app.scanner.iv_skew_flip.broker_iv as module
    monkeypatch.setattr(module,"monotonic",lambda:100.0)
    old=make_universe()
    new=replace(old,expiry="2026-12-03",contracts=tuple(
        replace(c,expiry="2026-12-03") for c in old.contracts))
    client=FakeGreeksClient([])
    cache=AngelOneBrokerIVCache(client=client)
    cache.set_universe("NIFTY_WEEKLY",old)
    request,_=cache._reserve_next_request()
    cache.set_universe("NIFTY_WEEKLY",new)
    cache._fetch(*request)
    assert not client.calls and ("NIFTY",old.expiry) not in cache._last_fetch
    new_request,_=cache._reserve_next_request()
    assert new_request[1]==new


def test_broker_iv_route_errors_have_distinct_diagnostics():
    from app.core.exceptions import TradingAppException
    from app.market_data.option_greeks_route import ROUTE_ERROR, ROUTE_COOLDOWN

    class RejectingClient:
        error = ROUTE_ERROR
        def option_greeks(self, *_):
            raise TradingAppException(self.error, "gateway route unavailable", 502)

    client = RejectingClient()
    universe = make_universe()
    cache = AngelOneBrokerIVCache(client=client)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    snapshot = cache.snapshot()
    chain = snapshot["chains"]["NIFTY_WEEKLY"]
    assert chain["status"] == "ERROR"
    assert chain["available_contracts"] == 0
    assert chain["error_category"] == "BROKER_IV_ROUTE_UNAVAILABLE"
    assert chain["broker_iv_availability"] == "BROKER_IV_UNAVAILABLE"
    assert snapshot["diagnostics"]["broker_route_unavailable"] == 1
    client.error = ROUTE_COOLDOWN
    cache._fetch("NIFTY_WEEKLY", universe)
    snapshot = cache.snapshot()
    assert snapshot["chains"]["NIFTY_WEEKLY"]["error_category"] == "BROKER_IV_ROUTE_COOLDOWN"
    assert snapshot["diagnostics"]["broker_route_cooldown"] == 1
