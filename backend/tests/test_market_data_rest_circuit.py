from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from requests.exceptions import ConnectTimeout

from app.core.exceptions import TradingAppException
from app.market_data.client import MarketDataClient
from app.market_data.rest_circuit import RestCircuit, network_failure


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


class Auth:
    def __init__(self):
        self.calls = 0
        self.outage = True

    def get_client(self):
        return self

    def getMarketData(self, *args):
        self.calls += 1
        if self.outage:
            raise ConnectTimeout("offline")
        return {"status": True, "data": {}}

    def optionGreek(self, *args):
        return self.getMarketData()


def open_circuit(circuit):
    for _ in range(2):
        circuit.finish(circuit.admit(), "network")


def test_cross_client_outage_stops_per_contract_retry_amplification():
    clock = Clock()
    c = RestCircuit(clock=clock)
    auth = Auth()
    a = MarketDataClient(auth=auth, rest_circuit=c, retry_backoff_seconds=0)
    b = MarketDataClient(auth=auth, rest_circuit=c, retry_backoff_seconds=0)
    with pytest.raises(TradingAppException) as err:
        a.quote("NFO", "A", "1")
    assert err.value.name == "MarketDataCircuitOpen"
    for _ in range(48):
        with pytest.raises(TradingAppException) as err:
            b.option_greeks("NIFTY", "15DEC2026")
        assert err.value.status_code == 503
    assert auth.calls == 2
    assert c.snapshot()["suppressed"] == 49
    clock.now = 10
    auth.outage = False
    assert b.option_greeks("NIFTY", "15DEC2026")["status"]
    assert c.snapshot()["state"] == "CLOSED"
    assert c.snapshot()["recovered"] == 1


def test_only_one_concurrent_half_open_probe_and_late_completion_is_fenced():
    clock = Clock()
    c = RestCircuit(clock=clock)
    old = c.admit()
    open_circuit(c)
    c.finish(old, "response")
    assert c.snapshot()["state"] == "OPEN"
    clock.now = 10

    def try_admit(_):
        try:
            return c.admit()
        except TradingAppException:
            return None

    with ThreadPoolExecutor(max_workers=8) as pool:
        admitted = [t for t in pool.map(try_admit, range(32)) if t is not None]
    assert len(admitted) == 1
    c.finish(old, "response")
    assert c.snapshot()["state"] == "HALF_OPEN"
    c.finish(admitted[0], "network")
    assert c.snapshot()["cooldown_remaining_seconds"] == 20
    assert c.snapshot()["state"] == "OPEN"


def test_probe_backoff_is_bounded_and_success_resets_delay():
    clock = Clock()
    c = RestCircuit(clock=clock)
    open_circuit(c)
    for expected in (20, 40, 60, 60):
        clock.now += c.snapshot()["cooldown_remaining_seconds"]
        c.finish(c.admit(), "network")
        assert c.snapshot()["cooldown_remaining_seconds"] == expected
    clock.now += 60
    c.finish(c.admit(), "response")
    open_circuit(c)
    assert c.snapshot()["cooldown_remaining_seconds"] == 10


def test_business_response_not_transport_failure_and_profile_path_not_gated():
    clock = Clock()
    c = RestCircuit(clock=clock)
    client = MarketDataClient(auth=Auth(), rest_circuit=c, retry_backoff_seconds=0)
    error = {"status": False, "errorcode": "AB9019"}
    for _ in range(10):
        assert client._request_with_retry("greeks", lambda: error, market_read=True) == error
    assert c.snapshot()["state"] == "CLOSED"
    assert not network_failure(RuntimeError("timeout"))
    open_circuit(c)
    assert client._request_with_retry("Profile", lambda: {"status": True})["status"]
    assert c.snapshot()["state"] == "OPEN"


def test_neutral_probe_releases_slot_without_false_recovery():
    clock = Clock()
    c = RestCircuit(clock=clock)
    open_circuit(c)
    clock.now = 10
    client = MarketDataClient(auth=Auth(), rest_circuit=c)
    def rejected():
        raise TradingAppException("LoginError", "rejected", 401)
    with pytest.raises(TradingAppException) as err:
        client._request_with_retry("quote", rejected, market_read=True)
    assert err.value.name == "LoginError"
    assert c.snapshot()["state"] == "OPEN"
    assert c.snapshot()["recovered"] == 0
    assert c.snapshot()["cooldown_remaining_seconds"] == 20


def test_nonnetwork_retry_contract_unchanged_for_market_reads():
    c = RestCircuit()
    client = MarketDataClient(auth=Auth(), rest_circuit=c)
    with patch("app.market_data.client.time.sleep"):
        with pytest.raises(RuntimeError, match="programming failure"):
            client._request_with_retry("quote", lambda: (_ for _ in ()).throw(
                RuntimeError("programming failure")), market_read=True)
    assert c.snapshot()["state"] == "CLOSED"
