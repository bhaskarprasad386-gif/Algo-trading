from types import SimpleNamespace

import pytest

from app.core.exceptions import TradingAppException
from app.market_data.client import MarketDataClient


class FakeAngelSession:
    def __init__(self, response):
        self.response = response

    def optionGreek(self, payload):
        assert payload == {"name": "NIFTY", "expirydate": "08DEC2026"}
        return self.response


class FakeAuth:
    def __init__(self, response):
        self.session = FakeAngelSession(response)

    def get_client(self):
        return self.session


def test_option_greeks_preserves_angel_one_ab9019_error_code():
    client = MarketDataClient(
        auth=FakeAuth({
            "status": False,
            "message": "No Data Available",
            "errorcode": "AB9019",
            "data": None,
        }),
        max_retries=0,
    )

    with pytest.raises(TradingAppException) as caught:
        client.option_greeks("nifty", "08DEC2026")

    assert caught.value.name == "OptionGreeksRequestFailed"
    assert "AB9019" in caught.value.message
    assert "No Data Available" in caught.value.message


def test_option_greeks_preserves_broker_message_when_error_code_missing():
    client = MarketDataClient(
        auth=FakeAuth({
            "status": False,
            "message": "Temporary broker rejection",
            "data": None,
        }),
        max_retries=0,
    )

    with pytest.raises(TradingAppException) as caught:
        client.option_greeks("NIFTY", "08DEC2026")

    assert caught.value.message == "Temporary broker rejection"


def test_route_rejection_is_not_retried_and_does_not_fence_quotes():
    from app.market_data.option_greeks_route import OptionGreeksRouteGate
    from app.market_data.rest_circuit import RestCircuit

    class Session:
        calls = 0
        def optionGreek(self, payload):
            self.calls += 1
            return {"message": "no Route matched with those values", "request_id": "not-for-logs"}

        def getMarketData(self, *_):
            return {"status": True}

    session = Session()
    gate = OptionGreeksRouteGate(clock=lambda: 0.0)
    rest = RestCircuit()
    client = MarketDataClient(auth=SimpleNamespace(get_client=lambda: session),
                              rest_circuit=rest, option_greeks_route_gate=gate)
    with pytest.raises(TradingAppException) as first:
        client.option_greeks("NIFTY", "05JAN2027")
    assert first.value.name == "OptionGreeksRouteUnavailable"
    assert "not-for-logs" not in first.value.message
    with pytest.raises(TradingAppException) as second:
        client.option_greeks("BANKNIFTY", "25JAN2027")
    assert second.value.name == "OptionGreeksRouteCooldown"
    assert session.calls == 1
    assert client.quote("NFO", "NIFTY", "1")["status"]
    assert rest.snapshot()["state"] == "CLOSED"
    assert gate.snapshot()["route_rejections"] == 1


def test_sdk_route_exception_is_not_retried_and_recovery_is_real_response():
    from app.market_data.option_greeks_route import OptionGreeksRouteGate

    now = [0.0]
    gate = OptionGreeksRouteGate(clock=lambda: now[0])
    class Session:
        calls = 0
        def optionGreek(self, payload):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("no Route matched with those values: secret")
            return {"status": True, "data": [{"impliedVolatility": "14.25"}]}

    session = Session()
    client = MarketDataClient(auth=SimpleNamespace(get_client=lambda: session),
                              option_greeks_route_gate=gate)
    with pytest.raises(TradingAppException) as first:
        client.option_greeks("NIFTY", "05JAN2027")
    assert first.value.name == "OptionGreeksRouteUnavailable"
    assert session.calls == 1
    assert "secret" not in first.value.message
    now[0] = 60
    assert client.option_greeks("BANKNIFTY", "25JAN2027")["status"] is True
    assert session.calls == 2
    assert gate.snapshot()["state"] == "CLOSED"


def test_invalid_expiry_does_not_call_broker():
    def unexpected():
        pytest.fail("invalid expiry must not access broker")
    client = MarketDataClient(auth=SimpleNamespace(get_client=unexpected))
    for expiry in ("31FEB2027", "2027-01-05", "5JAN2027", "05XYZ2027"):
        with pytest.raises(ValueError):
            client.option_greeks("NIFTY", expiry)


def test_production_greeks_does_not_start_auth_session():
    from threading import RLock
    from app.algo.auth import AngelOneAuth
    from app.market_data.rest_circuit import RestCircuit
    from app.market_data.option_greeks_route import OptionGreeksRouteGate

    auth = object.__new__(AngelOneAuth)
    auth._state_lock = RLock()
    auth.smart_api = None
    auth.session_data = None
    auth.is_logged_in = False
    auth._force_fresh_session = False
    def unexpected():
        pytest.fail("option Greeks must not initiate authentication")
    auth.login = unexpected
    auth.refresh_session = unexpected
    client = MarketDataClient(auth=auth, rest_circuit=RestCircuit(),
                              option_greeks_route_gate=OptionGreeksRouteGate())
    with pytest.raises(TradingAppException) as caught:
        client.option_greeks("NIFTY", "05JAN2027")
    assert caught.value.name == "OptionGreeksSessionUnavailable"
    assert client.option_greeks_route_gate.snapshot()["state"] == "CLOSED"

    auth.smart_api = FakeAngelSession({"status": True, "data": []})
    auth.session_data = {"jwtToken": "test"}
    auth.is_logged_in = True
    assert client.option_greeks("NIFTY", "08DEC2026")["status"] is True
