"""Status API exposes final option-pair rejection diagnostics without flattening runner state."""
from app.scanner import early_impulse_routes


class _Store:
    def snapshot(self):
        return {
            "signals": [],
            "signal_count": 0,
            "capacity": 300,
            "suppressed_duplicate_count": 0,
        }


class _SignalRunner:
    store = _Store()


class _Adapter:
    signal_runner = _SignalRunner()

    def snapshot(self):
        return {
            "runner": {
                "enabled": True,
                "core_frame_ready": True,
                "fresh_quote_count": 3,
                "stale_quote_count": 0,
                "last_result": {
                    "features": {
                        "option_rejection_reasons": {
                            "pair": "OPTION_PAIR_FRAME_MISALIGNED",
                        },
                    },
                },
                "option_pair_refresh": {
                    "invalidation_reasons": {"NIFTY-CE": "MISSING_BID"},
                },
            },
            "local_feed": {
                "consumers": {
                    "early-impulse-pro:shared-runner": {"callback_errors": 0},
                },
            },
            "consumer": "early-impulse-pro:shared-runner",
            "option_context": {
                "fresh_quote_count": 1,
                "invalid_quote_count": 2,
                "pair_ready": False,
                "frame_aligned": False,
                "frame_received_ns": 123456,
            },
        }


def test_status_surfaces_engine_rejection_and_quote_invalidation_reasons(monkeypatch):
    monkeypatch.setattr(early_impulse_routes, "_adapter", _Adapter())

    result = early_impulse_routes.status()

    assert result["option_invalid_quote_count"] == 2
    assert result["option_rejection_reasons"] == {
        "pair": "OPTION_PAIR_FRAME_MISALIGNED",
    }
    assert result["option_invalidation_reasons"] == {
        "NIFTY-CE": "MISSING_BID",
    }
    assert result["runner"]["last_result"]["features"]["option_rejection_reasons"] == result["option_rejection_reasons"]
    assert result["runner"]["option_pair_refresh"]["invalidation_reasons"] == result["option_invalidation_reasons"]


def test_status_defaults_missing_option_diagnostics_to_empty_dict(monkeypatch):
    adapter = _Adapter()
    original = adapter.snapshot

    def snapshot_without_diagnostics():
        result = original()
        result["runner"]["last_result"] = {"status": "WAITING"}
        result["runner"]["option_pair_refresh"] = {}
        return result

    adapter.snapshot = snapshot_without_diagnostics
    monkeypatch.setattr(early_impulse_routes, "_adapter", adapter)

    result = early_impulse_routes.status()

    assert result["option_rejection_reasons"] == {}
    assert result["option_invalidation_reasons"] == {}



def test_status_does_not_label_partial_core_feed_live(monkeypatch):
    adapter = _Adapter()
    original = adapter.snapshot

    def partial():
        result = original()
        result["runner"].update(core_frame_ready=False, fresh_quote_count=1, stale_quote_count=2)
        return result

    monkeypatch.setattr(adapter, "snapshot", partial)
    monkeypatch.setattr(early_impulse_routes, "_adapter", adapter)
    result = early_impulse_routes.status()
    assert result["feed_observed"] is True
    assert result["feed_connected"] is False
    assert result["feed_status"] == "PARTIAL"



def test_page_read_model_is_atomic_compact_and_scanner_only(monkeypatch):
    adapter = _Adapter()
    def page_state():
        snapshot = adapter.snapshot()
        snapshot["runner"].update(consumer_generation=7, time_windows={"30": {"ready": True}},
                                  primary_window_seconds=30)
        snapshot["runner"]["last_result"] = {
            "score": 85, "grade": "A", "direction": "BUY", "eligible": True,
            "components": {"absorption": 100},
        }
        history = adapter.signal_runner.store.snapshot()
        history.update(signal_count=1, order_routing_enabled=False, scanner_only=True,
                       signals=[{"direction": "BUY", "score": 85, "features": {"raw_depth": "not public"}}])
        return snapshot, history
    adapter.page_state = page_state
    monkeypatch.setattr(early_impulse_routes, "_adapter", adapter)
    model = early_impulse_routes.page_snapshot()
    assert model["schema"] == "early-impulse-page-v1"
    assert model["generated_at_ms"] > 0
    assert model["status"]["consumer_generation"] == 7
    assert model["status"]["signal_count"] == model["history"]["signal_count"] == 1
    assert model["status"]["current_evaluation"]["score"] == 85
    assert model["status"]["time_windows"]["30"]["ready"]
    assert model["status"]["order_routing_enabled"] is False
    assert "adapter" not in model["status"] and "runner" not in model["status"]
    assert "features" not in model["history"]["signals"][0]
