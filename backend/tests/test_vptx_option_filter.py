"""Tests for lightweight ATM+-2 Option-Chain OI filter in VPT-X."""
from app.scanner.vptx_live_mailbox import write_snapshot
from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_option_filter import OPTION_SOURCE, OptionOIFilter
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import state


def _option_payload(generation, ce_oi, pe_oi, oi_ts_ns, ce=100., pe=100.):
    return {
        "version": 1,
        "source": OPTION_SOURCE,
        "generation": generation,
        "published_at_ns": oi_ts_ns,
        "chains": {
            "NIFTY": {
                "status": "CAPTURED",
                "expiry": "2026-12-31",
                "expiry_type": "WEEKLY",
                "atm": 25000,
                "strike_step": 50,
                "contracts": [
                    {"token": "ce_atm", "strike": 25000, "side": "CE"},
                    {"token": "pe_atm", "strike": 25000, "side": "PE"},
                    {"token": "ce_far", "strike": 25500, "side": "CE"},
                ],
                "samples": [
                    {"token": "ce_atm", "ltp": ce, "source_timestamp_ns": oi_ts_ns, "oi": ce_oi, "oi_timestamp_ns": oi_ts_ns},
                    {"token": "pe_atm", "ltp": pe, "source_timestamp_ns": oi_ts_ns, "oi": pe_oi, "oi_timestamp_ns": oi_ts_ns},
                    {"token": "ce_far", "oi": 9999999, "oi_timestamp_ns": oi_ts_ns},
                ],
            }
        },
    }


def test_option_oi_filter_neutral_when_missing_or_single_sample(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    filt.observe_frame("gen:1", now_ns=1 * 1_000_000_000)
    ok, details = filt.decision("NIFTY", "BUY")
    assert ok is True and details["status"] == "UNAVAILABLE"

    write_snapshot(path, _option_payload("gen:1", 1000, 1000, 1_000_000_000))
    filt.observe_frame("gen:1", now_ns=1 * 1_000_000_000)
    ok2, details2 = filt.decision("NIFTY", "BUY")
    assert ok2 is True and details2["status"] == "UNAVAILABLE"


def test_option_oi_filter_vetoes_buy_on_heavy_call_writing(tmp_path):
    path = tmp_path / "options.json"
    scanner = LiveScanner(option_filter=True, option_path=path)
    f, now = replay_frame(IMPULSE)
    write_snapshot(path, _option_payload(f["generation"], 1000, 1000, now * 1_000_000 - 1))
    scanner.step(f, now)

    # Call OI surges (+5000) while Put OI drops (-1000) -> BEARISH_OI_WRITING.
    f2, now2 = replay_frame(IMPULSE + [IMPULSE[-1] + i for i in (.4, .8, 1.2)])
    write_snapshot(path, _option_payload(f["generation"], 6000, 0, now2 * 1_000_000, 95, 105))
    result = state(scanner.step(f2, now2))
    c = next(c for c in result["candidates"] if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert c["status"] == "ARMED"
    assert c["trigger_ready"] is False
    assert c["lifecycle_reason"] == "OPTION_OI_CONFLICT"
    assert c["option_oi_context"]["bias"] == "BEARISH_OI_WRITING"
    assert not any(e["status"] == "TRIGGERED" and e["pattern"] == "V_REVERSAL"
                   for e in result["recent_alerts"])


def test_option_oi_filter_rolling_window_detects_intraday_oi_reversal(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    # Morning bearish OI buildup (+5000 CE OI, 0 PE OI).
    for i in range(12):
        write_snapshot(path, _option_payload("gen:1", 1000 + i * 500, 1000, (i + 1) * 1_000_000_000, 100-i, 100+i))
        filt.observe_frame("gen:1", now_ns=(i+1) * 1_000_000_000)
    ok_morning, morning_details = filt.decision("NIFTY", "BUY")
    assert ok_morning is False and morning_details["bias"] == "BEARISH_OI_WRITING"

    # Afternoon reversal: Call unwinding (-2000 CE OI) + Put writing (+4000 PE OI) over 12 samples.
    for j in range(12):
        write_snapshot(
            path,
            _option_payload("gen:1", 6500 - j * 200, 1000 + j * 400, (20 + j) * 1_000_000_000, 100+j, 100-j),
        )
        filt.observe_frame("gen:1", now_ns=(20+j) * 1_000_000_000)
    ok_afternoon, afternoon_details = filt.decision("NIFTY", "BUY")
    assert ok_afternoon is True and afternoon_details["bias"] == "BULLISH_OI_WRITING"


def test_option_filter_fast_ltp_shift_when_oi_lags(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    for idx, (ce_ltp, pe_ltp, ts) in enumerate(((120.0, 100.0, 1_000_000_000), (114.0, 106.0, 2_000_000_000))):
        payload = _option_payload("gen:1", 5000, 5000, 1_000_000_000)
        payload["chains"]["NIFTY"]["samples"][0].update({"ltp": ce_ltp, "source_timestamp_ns": ts})
        payload["chains"]["NIFTY"]["samples"][1].update({"ltp": pe_ltp, "source_timestamp_ns": ts})
        write_snapshot(path, payload)
        filt.observe_frame("gen:1", now_ns=(idx+1) * 1_000_000_000)
    ok, details = filt.decision("NIFTY", "BUY")
    assert ok is False
    assert details["bias"] == "BEARISH_OPTION_FLOW"

def test_partial_stale_and_missing_chain_remove_veto(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    def observe(frame, now):
        write_snapshot(path, frame)
        filt.observe_frame("gen:1", now_ns=now)
        return filt.decision("NIFTY", "BUY")[0]
    first = _option_payload("gen:1", 100, 100, 1)
    second = _option_payload("gen:1", 200, 100, 2, 95, 105)
    assert observe(first, 1)
    assert not observe(second, 2)
    assert observe(second, 6_000_000_003)
    assert not observe(second, 2)
    assert observe({**second, "chains": {}}, 3)
    second["chains"]["NIFTY"]["samples"].pop(1)
    assert observe(second, 4)


def test_oi_alone_never_vetoes_without_directional_prices(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    for ts in (1, 2):
        write_snapshot(path, _option_payload("g", ts * 100, 100, ts))
        filt.observe_frame("g", now_ns=ts)
    assert filt.decision("NIFTY", "BUY")[0]


def test_conflicting_same_timestamp_quotes_fail_neutral(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    def observe(ce, pe, ts, published):
        payload = _option_payload("gen:1", 1000, 1000, published, ce, pe)
        for row in payload["chains"]["NIFTY"]["samples"][:2]:
            row["source_timestamp_ns"] = ts
        write_snapshot(path, payload)
        filt.observe_frame("gen:1", now_ns=published)
        return filt.decision("NIFTY", "BUY")
    assert observe(100, 100, 1_000_000_000, 1_000_000_000)[0]
    assert not observe(95, 105, 2_000_000_000, 2_000_000_000)[0]
    ok, details = observe(105, 95, 2_000_000_000, 2_000_000_001)
    assert ok and details["bias"] == "NEUTRAL"
    assert observe(95, 105, 2_000_000_000, 2_000_000_002)[0]
    assert observe(105, 95, 3_000_000_000, 3_000_000_000)[0]
