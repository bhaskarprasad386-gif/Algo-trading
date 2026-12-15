"""Recovered cross-component #889 contracts against current APIs; synthetic only."""
from app.market_data.contracts import InstrumentKey
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_option_selection import select_locked_index_options
from app.scanner.iv_skew_flip.universe import resolve_shared_option_universe
from app.scanner.iv_skew_flip.angelone_option_snapshot import _validated_greeks_by_key

EXPIRY = "2026-11-12"


def _descriptors(center=22000):
    return tuple(InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", f"{strike}-{side}"),
        symbol=f"NIFTY{strike}{side}", instrument_type="option",
        exchange="NFO", segment="NFO", expiry=EXPIRY, strike=float(strike),
        option_type=side, lot_size=65, underlying="NIFTY", expiry_type="WEEKLY",
    ) for strike in range(center - 300, center + 301, 50) for side in ("CE", "PE"))


def _universe(descriptors):
    return resolve_shared_option_universe(descriptors, underlying="NIFTY",
                                          expiry_type="WEEKLY", strike_count=13)


def test_shared_midpoint_matches_frozen_iv_upper_tie_rule():
    rows = [
        {"name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "OPTIDX",
         "expiry": "12NOV2026", "strike": strike * 100,
         "symbol": f"NIFTY{strike}{side}", "token": f"{strike}-{side}", "lotsize": "65"}
        for strike in range(21500, 22501, 50) for side in ("CE", "PE")
    ]
    selection = select_locked_index_options(rows, underlying="NIFTY",
        expiry=EXPIRY, spot_price=22025)
    assert selection.atm_strike == 22050
    assert {c.token for c in selection.contracts} == set(_universe(_descriptors(22050)).tokens)


def test_broker_iv_identity_invalid_and_conflicting_duplicates():
    universe = _universe(_descriptors())
    key = {"expiry": "12NOV2026", "strikePrice": 22000, "optionType": "CE"}
    valid = {**key, "name": "NIFTY", "symbolToken": "22000-CE", "impliedVolatility": 14.25}
    rows = [
        {**valid, "name": "BANKNIFTY", "impliedVolatility": 40},
        {**valid, "symbolToken": "foreign", "impliedVolatility": 35},
        {**valid, "expiry": "19NOV2026"},
        {**valid, "impliedVolatility": 0},
        valid,
        dict(valid),
    ]
    assert _validated_greeks_by_key(rows, universe) == {(22000.0, "CE"): valid}
    conflict = {**valid, "impliedVolatility": 15.25}
    assert _validated_greeks_by_key(rows + [conflict, valid], universe) == {}
    assert _validated_greeks_by_key([conflict, valid], universe) == {}


def test_page_push_retries_resync_after_persistence_exception():
    from threading import Event
    from app.scanner.page_push_websocket import _PagePushPublisher
    calls = []
    repaired = Event()
    def persist(page, event, data):
        calls.append((page, event, data))
        if len(calls) <= 2:
            raise RuntimeError("injected storage failure")
        repaired.set()
        return True
    publisher = _PagePushPublisher(persist, capacity=4)
    try:
        assert publisher.publish("iv-skew-flip", "PATCH", {"value": 1})
        assert repaired.wait(3.0)
        publisher.close(timeout_seconds=3.0)
        state = publisher.snapshot()
        assert state["persistence_failures"] == 2
        assert state["pending_resync_pages"] == []
        assert state["queue_high_watermark"] >= 1
        assert state["max_persistence_ms"] >= state["last_persistence_ms"] >= 0
        assert calls[-1] == ("iv-skew-flip", "SNAPSHOT", {"snapshot_status": "UNAVAILABLE"})
    finally:
        publisher.close(timeout_seconds=3.0)

