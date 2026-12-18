"""Read-only lifecycle identity diagnostics must never call the transport."""
from threading import RLock

from app.market_data.contracts import InstrumentKey
from app.market_data.shared_index_feed_lifecycle import SharedIndexFeedLifecycle


def _lifecycle_without_socket():
    lifecycle = SharedIndexFeedLifecycle.__new__(SharedIndexFeedLifecycle)
    lifecycle._lock = RLock()
    lifecycle._spot_started = True
    lifecycle._options_started = True
    lifecycle._futures_started = False
    lifecycle._spot_keys = (InstrumentKey("NSE", "NSE", "1"),)
    lifecycle._option_keys = (InstrumentKey("NFO", "NFO", "2"),)
    lifecycle._futures_keys = ()
    return lifecycle


def test_identity_snapshot_without_socket_or_manager():
    lifecycle = _lifecycle_without_socket()
    result = lifecycle.subscription_identity_snapshot()
    assert result["groups"]["spot"]["keys"][0]["identity"] == "NSE:NSE:1"
    assert result["groups"]["options"]["keys"][0]["identity"] == "NFO:NFO:2"
    assert result["groups"]["futures"]["active"] is False
    assert result["semantics"] == "LIFECYCLE_DESIRED_NOT_BROKER_ACKNOWLEDGED"


def test_identity_snapshot_is_detached_from_lifecycle():
    lifecycle = _lifecycle_without_socket()
    result = lifecycle.subscription_identity_snapshot()
    result["groups"]["spot"]["keys"].clear()
    assert len(lifecycle._spot_keys) == 1
    assert len(lifecycle.subscription_identity_snapshot()["groups"]["spot"]["keys"]) == 1
