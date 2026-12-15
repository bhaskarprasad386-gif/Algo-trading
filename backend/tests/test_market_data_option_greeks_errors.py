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
