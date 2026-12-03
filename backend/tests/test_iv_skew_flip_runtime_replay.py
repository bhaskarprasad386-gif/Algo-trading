from datetime import datetime
from threading import Event
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.engine import OptionQuote
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner import page_push_websocket as page_push


IST = ZoneInfo("Asia/Kolkata")
NOW = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
NOW_NS = 1_800_000_000_000_000_000
EXPIRY = "2026-11-12"
PAGE = "iv-skew-flip"


class ReplaySpotFeed:
    def __init__(self):
        self.value = SpotSnapshot(100.0, NOW_NS)

    def spot_snapshot(self, _symbol):
        return self.value

    def last_spot_snapshot(self, _symbol):
        return self.value

    def snapshot(self):
        return {"status": "LIVE", "spot": {"NIFTY": self.value.price}}

    def stop(self):
        return None


class ReplayOptionFeed:
    def __init__(self, quotes):
        self.quotes = tuple(quotes)
        self._universe = SimpleNamespace(expiry=EXPIRY)

    def latest_quotes(self):
        return self.quotes

    def snapshot(self, now_ns=None):
        return {
            "status": "LIVE",
            "expected_contracts": len(self.quotes),
            "available_contracts": len(self.quotes),
            "fresh_contracts": len(self.quotes),
            "missing_contracts": 0,
        }

    def resolved_universe(self):
        return None

    def stop(self):
        return None


class ReplayBrokerIVCache:
    def snapshot(self):
        return {"status": "READY"}

    def enrich_available(self, _stream_id, quotes, now_ns=None):
        return tuple(quotes)


def _quotes(source_ns, *, premium, oi):
    rows = []
    # The evaluator pairs CE at ATM/+1/+2 with PE at ATM/-1/-2.
    # Include both wings so all three symmetric skew pairs are represented.
    for strike, ce_iv, pe_iv in (
        (0.0, 0.24, 0.22),
        (50.0, 0.23, 0.21),
        (100.0, 0.20, 0.18),
        (150.0, 0.22, 0.20),
        (200.0, 0.24, 0.22),
    ):
        for side, iv in (("CE", ce_iv), ("PE", pe_iv)):
            token = f"NIFTY-{strike:g}-{side}"
            is_atm_call = strike == 100.0 and side == "CE"
            rows.append(OptionQuote(
                underlying="NIFTY",
                expiry=EXPIRY,
                strike=strike,
                option_type=side,
                timestamp_ns=source_ns,
                ltp=premium if is_atm_call else 100.0,
                bid=(premium if is_atm_call else 100.0) - 0.5,
                ask=(premium if is_atm_call else 100.0) + 0.5,
                oi=oi if is_atm_call else 1_000,
                volume=10_000,
                token=token,
                oi_timestamp_ns=source_ns,
                broker_iv=iv,
                iv_source="ANGEL_ONE",
                iv_timestamp_ns=source_ns,
            ))
    return tuple(rows)


def test_real_sampler_runtime_signal_and_page_push_replay(monkeypatch):
    """Replay source observations through the real sampler and runtime, then the bounded page publisher."""
    prior_ns = NOW_NS - 300_000_000_000
    prior_quotes = _quotes(prior_ns, premium=100.0, oi=1_000)
    current_quotes = _quotes(NOW_NS, premium=110.0, oi=900)
    source = ReplayOptionFeed(prior_quotes)
    spot = ReplaySpotFeed()

    sampler = IVOneSecondSampler(
        quote_source=source,
        spot_provider=lambda: spot.spot_snapshot("NIFTY"),
        config=None,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
    )
    # The first real sample seeds the source-timestamped OI reference.
    first_sample = sampler.sample_once(
        now_ns=prior_ns,
        now=NOW,
        spot=SpotSnapshot(100.0, prior_ns),
    )
    assert first_sample["sampled_at_ns"] == prior_ns

    source.quotes = current_quotes
    second_sample = sampler.sample_once(
        now_ns=NOW_NS,
        now=NOW,
        spot=SpotSnapshot(100.0, NOW_NS),
    )
    assert second_sample["sampled_at_ns"] == NOW_NS
    assert sampler.oi_reference("NIFTY-100-CE", lookback_seconds=300) is not None

    runtime = IVSkewFlipRuntime(
        instrument_master=SimpleNamespace(),
        spot_feed=spot,
        clock_ns=lambda: NOW_NS,
        clock_datetime=lambda: NOW,
        broker_iv_cache=ReplayBrokerIVCache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = source
    runtime._samplers["NIFTY_WEEKLY"] = sampler

    persisted = []
    persisted_event = Event()

    def persist(page, event, data):
        persisted.append((page, event, data))
        persisted_event.set()
        return True

    publisher = page_push._PagePushPublisher(persist, capacity=8)
    runtime.set_page_update_callback(
        lambda snapshot: publisher.publish(PAGE, "PATCH", {"runtime": snapshot})
    )
    # Keep the real runtime evaluation and refresh callback path, while bypassing
    # universe rotation: this replay already owns a fixed, complete contract set.
    monkeypatch.setattr(runtime, "_refresh_stream", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_refresh_equity_pressure", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_evaluate_early_move", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runtime, "_rows_by_stream", {"NIFTY_WEEKLY": (), "BANKNIFTY_MONTHLY": ()})

    snapshot = runtime.refresh_once()
    assert persisted_event.wait(timeout=2.0)
    publisher.close(timeout_seconds=2.0)

    assert len(persisted) == 1
    page, event, data = persisted[0]
    assert (page, event) == (PAGE, "PATCH")
    signal = data["runtime"]["signals"]["NIFTY_WEEKLY"]
    assert signal["evaluated_at_ns"] == NOW_NS
    assert signal["evaluation_interval_seconds"] == 60.0
    assert signal["strategies"][0]["strategy"] == "IV_SKEW"
    assert signal["strategies"][0]["status"] == "SIGNAL"
    assert signal["strategies"][2]["strategy"] == "GAMMA_BLAST"
    assert signal["strategies"][2]["status"] == "SIGNAL"
    assert signal["strategies"][2]["direction"] == "BULLISH"
    assert signal["confluence"]["status"] == "SIGNAL"
    assert signal["confluence"]["direction"] == "BULLISH"
    assert signal["signals_allowed"] is True
    assert data["runtime"]["signals"]["NIFTY_WEEKLY"] == snapshot["signals"]["NIFTY_WEEKLY"]
