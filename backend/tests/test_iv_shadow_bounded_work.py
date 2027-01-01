"""Bounded shadow selection and native IV capture history regressions."""
from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo
from types import SimpleNamespace

from app.scanner.iv_skew_flip.alerts.aggregation import SourceMinuteAggregator
from app.scanner.iv_skew_flip.alerts.models import OptionObservation
from app.scanner.iv_skew_flip.alerts.native_iv_trend_adapter import paired_trend_from_observations
from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine, _bounded_shadow_pairs

S = 1_000_000_000
NOW = 1000 * S
SESSION_START = NOW - 300 * S


def test_shadow_caps_pairs_without_changing_live_rows():
    by_strike = {}
    live = {}
    for strike in range(100, 140):
        ce, pe = f"{strike}-CE", f"{strike}-PE"
        by_strike[strike] = {"CE": ce, "PE": pe}
        live[ce] = SimpleNamespace(token=ce)
        live[pe] = SimpleNamespace(token=pe)
    before = dict(live)
    selected = list(_bounded_shadow_pairs(dict(reversed(list(by_strike.items()))), live))
    assert len(selected) == 16
    assert [strike for strike, *_ in selected] == list(range(100, 116))
    assert all(eligible == 40 for _, _, _, eligible in selected)
    assert selected[0][1] is live["100-CE"]
    assert selected[0][2] is live["100-PE"]
    assert live == before


def test_shadow_skips_incomplete_pairs():
    by_strike = {100: {"CE": "ce"}, 101: {"CE": "ce1", "PE": "pe1"}}
    assert list(_bounded_shadow_pairs(by_strike, {"ce1": 4, "pe1": 5})) == [(101, 4, 5, 1)]


def _row(side, capture, quote, iv, *, underlying="NIFTY", expiry="2027-01-05"):
    return OptionObservation(
        token=f"{underlying}-{side}", underlying=underlying, expiry=expiry,
        strike=24000.0 if underlying == "NIFTY" else 63000.0, option_type=side,
        source_timestamp_ns=quote, sampled_at_ns=quote, spot_timestamp_ns=quote,
        spot_price=24000.0, iv=iv, iv_input="BROKER_NATIVE", bid=100.0,
        ask=101.0, ltp=100.5, oi=100, oi_timestamp_ns=capture, volume=100,
        iv_source="ANGEL_ONE", iv_timestamp_ns=capture)


def test_shadow_uses_distinct_iv_clock_despite_many_carried_forward_quotes():
    for underlying, expiry in (("NIFTY", "2027-01-05"), ("BANKNIFTY", "2027-01-25")):
        agg = SourceMinuteAggregator()
        for n, age in enumerate((190, 130, 70, 10)):
            capture = NOW - age * S
            for offset in range(6):
                quote = capture + offset * S
                ce = _row("CE", capture, quote, 12 + n * .1, underlying=underlying, expiry=expiry)
                pe = _row("PE", capture, quote, 12 - n * .1, underlying=underlying, expiry=expiry)
                agg.ingest_observations((ce, pe), None, now_ns=NOW)
        quote_tail = agg.option_tail(ce.token, before=(ce.source_timestamp_ns, ce.oi_timestamp_ns),
                                     now_ns=NOW, limit=4, distinct_quotes=True)
        assert len({row.iv_timestamp_ns for row in (*quote_tail, ce)}) == 1
        ce_history = agg.native_iv_tail(ce, now_ns=NOW, session_start_ns=SESSION_START)
        pe_history = agg.native_iv_tail(pe, now_ns=NOW, session_start_ns=SESSION_START)
        assert len(ce_history) == len(pe_history) == 4
        result = paired_trend_from_observations(ce_history, pe_history, now_ns=NOW,
                                                session="current", expiry=expiry, underlying=underlying)
        assert result["status"] == "OBSERVED"
        assert result["authorization"] == "OBSERVATION_ONLY"
        assert result["directional_divergence_pp"] > 0


def test_native_capture_tail_is_bounded_session_scoped_and_fail_closed():
    agg = SourceMinuteAggregator()
    rows = [_row("CE", NOW - age * S, NOW - age * S, 12.0) for age in range(310, -1, -1)]
    agg.ingest_observations(rows, None, now_ns=NOW)
    live = rows[-1]
    selected = agg.native_iv_tail(live, now_ns=NOW, session_start_ns=SESSION_START, limit=999)
    assert len(selected) == 32
    assert selected[-1] == live
    assert agg.native_iv_tail(live, now_ns=NOW, session_start_ns=NOW - 2 * S) == tuple(rows[-3:])
    assert agg.native_iv_tail(replace(live, iv_input="DERIVED"), now_ns=NOW,
                              session_start_ns=SESSION_START) == ()
    agg.ingest_observations((replace(live, iv=13.0),), None, now_ns=NOW)
    assert agg.native_iv_tail(live, now_ns=NOW, session_start_ns=SESSION_START) == ()

def test_orchestrator_shadow_observes_native_history_without_live_authorization():
    now = datetime(2026, 12, 31, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    now_ns = int(now.timestamp()) * S
    rows = []
    for n, age in enumerate((190, 130, 70, 10)):
        capture = now_ns - age * S
        for offset in range(6):
            quote = capture + offset * S
            rows.extend((_row("CE", capture, quote, 12 + n * .1),
                         _row("PE", capture, quote, 12 - n * .1)))
    live = rows[-2:]

    class Sampler:
        def history_snapshot(self, token):
            return [row for row in rows if row.token == token]

        def snapshot(self):
            return {"status": "LIVE", "live_samples": live}

    class Store:
        def expire_session_alerts(self, **_):
            return 0

        def invalidate_breached_oi_walls(self, **_):
            return 0

        def latest(self, **_):
            return []

        def record(self, *_):
            raise AssertionError("shadow evidence must not create a live decision")

    outputs = []
    for enabled in (False, True):
        engine = IVEarlyEntryAlertEngine(Store(), gradual_iv_shadow=enabled)
        result = engine.evaluate(sampler=Sampler(), expiry="2027-01-05",
                                 now=now, now_ns=now_ns,
                                 spot=SimpleNamespace(price=24000.0, timestamp_ns=now_ns))
        outputs.append(result)
    disabled, enabled = outputs
    assert disabled["evaluation_diagnostics"]["gradual_iv_shadow"]["status"] == "DISABLED"
    shadow = enabled["evaluation_diagnostics"]["gradual_iv_shadow"]
    assert shadow["counts"] == {"OBSERVED": 1}
    assert shadow["authorization"] == "OBSERVATION_ONLY"
    assert enabled["state"] == disabled["state"]
    assert enabled["evaluation_diagnostics"]["publication_candidates"] == 0
