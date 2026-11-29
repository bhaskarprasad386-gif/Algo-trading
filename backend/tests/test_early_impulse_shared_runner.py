from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner


def test_shared_runner_feed_readiness_is_not_broker_authentication():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    assert runner._feed_ready is True
    assert runner.snapshot()["enabled"] is True

    runner.on_session("STOPPED", 8, feed_ready=False, connected=False)
    assert runner._feed_ready is False
    assert runner.snapshot()["history_sizes"] == {}
from app.market_data.contracts import InstrumentKey
from app.market_data.registry import InstrumentDescriptor
from app.scanner.early_impulse_shared_runner_adapter import select_nearest_atm_pair


def _option(token: str, strike: float, side: str) -> InstrumentDescriptor:
    return InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", token),
        symbol=f"NIFTY{strike}{side}",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-03",
        strike=strike,
        option_type=side,
        underlying="NIFTY",
        expiry_type="WEEKLY",
    )


def test_atm_option_pair_selects_matching_nearest_ce_pe_same_expiry():
    descriptors = (
        _option("1", 26000, "CE"),
        _option("2", 26000, "PE"),
        _option("3", 26100, "CE"),
        _option("4", 26100, "PE"),
    )
    pair = select_nearest_atm_pair(descriptors, "NIFTY", 26035)
    assert pair is not None
    assert {item.key.token for item in pair} == {"1", "2"}


def test_atm_option_pair_fails_closed_when_one_side_is_missing():
    descriptors = (_option("1", 26000, "CE"),)
    assert select_nearest_atm_pair(descriptors, "NIFTY", 26000) is None
