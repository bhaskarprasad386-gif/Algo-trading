"""Expiry-rollover callback fencing for Early Impulse's local option consumer."""

from threading import RLock
from types import SimpleNamespace

import pytest

from app.market_data.contracts import InstrumentKey
from app.market_data.registry import InstrumentDescriptor
from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter


def _option(token: str, side: str, expiry: str) -> InstrumentDescriptor:
    return InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", token),
        symbol=f"NIFTY26000{side}",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        underlying="NIFTY",
        expiry=expiry,
        expiry_type="WEEKLY",
        strike=26000.0,
        option_type=side,
    )


@pytest.mark.parametrize(("token", "side"), [("901", "CE"), ("902", "PE")])
def test_delayed_prior_expiry_leg_is_rejected_after_token_reuse(token, side):
    """A broker token reused on rollover cannot admit a queued old-expiry tick."""
    current_ce = _option("901", "CE", "2026-12-03")
    current_pe = _option("902", "PE", "2026-12-03")

    class Runner:
        _lock = RLock()

        def strategy_universe_snapshot(self):
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "run_generation": 17,
                "option_descriptors": (current_ce, current_pe),
                "latest_spots": {
                    "NIFTY": {"price": 26000.0, "fresh": True},
                },
            }

    adapter = EarlyImpulseSharedRunnerAdapter(Runner(), local_feed=object())
    adapter._option_keys = (current_ce.key.value, current_pe.key.value)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY",
            "strike": 26000.0,
            "expiry": "2026-12-03",
            "expiry_type": "WEEKLY",
            "ce_key": current_ce.key.value,
            "pe_key": current_pe.key.value,
        }
    }

    old_expiry_record = SimpleNamespace(
        instrument=InstrumentKey("NFO", "NFO", token),
        underlying="NIFTY",
        strike=26000.0,
        expiry="2026-11-26",
        expiry_type="WEEKLY",
        option_type=side,
    )
    with adapter._current_option_universe_guard(old_expiry_record) as accepted:
        assert accepted is False

    # The same key is valid only when its record metadata belongs to the
    # currently selected contract identity.
    current_record = SimpleNamespace(
        instrument=InstrumentKey("NFO", "NFO", token),
        underlying="NIFTY",
        strike=26000.0,
        expiry="2026-12-03",
        expiry_type="WEEKLY",
        option_type=side,
    )
    with adapter._current_option_universe_guard(current_record) as accepted:
        assert accepted is True
