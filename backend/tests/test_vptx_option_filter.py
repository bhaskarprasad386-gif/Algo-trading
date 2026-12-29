"""Tests for lightweight ATM+-2 Option-Chain OI filter in VPT-X."""
from app.scanner.vptx_live_mailbox import write_snapshot
from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_option_filter import OPTION_SOURCE, OptionOIFilter
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import state


def _option_payload(generation, ce_oi, pe_oi, oi_ts_ns):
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
                    {"token": "ce_atm", "oi": ce_oi, "oi_timestamp_ns": oi_ts_ns},
                    {"token": "pe_atm", "oi": pe_oi, "oi_timestamp_ns": oi_ts_ns},
                    {"token": "ce_far", "oi": 9999999, "oi_timestamp_ns": oi_ts_ns},
                ],
            }
        },
    }


def test_option_oi_filter_neutral_when_missing_or_single_sample(tmp_path):
    path = tmp_path / "options.json"
    filt = OptionOIFilter(path)
    filt.observe_frame("gen:1")
    ok, details = filt.decision("NIFTY", "BUY")
    assert ok is True and details["status"] == "UNAVAILABLE"

    write_snapshot(path, _option_payload("gen:1", 1000, 1000, 1_000_000_000))
    filt.observe_frame("gen:1")
    ok2, details2 = filt.decision("NIFTY", "BUY")
    assert ok2 is True and details2["status"] == "UNAVAILABLE"


def test_option_oi_filter_vetoes_buy_on_heavy_call_writing(tmp_path):
    path = tmp_path / "options.json"
    scanner = LiveScanner(option_filter=True, option_path=path)
    f, now = replay_frame(IMPULSE)
    write_snapshot(path, _option_payload(f["generation"], 1000, 1000, 1_000_000_000))
    scanner.step(f, now)

    # Call OI surges (+5000) while Put OI drops (-1000) -> BEARISH_OI_WRITING.
    write_snapshot(path, _option_payload(f["generation"], 6000, 0, 2_000_000_000))
    f2, now2 = replay_frame(IMPULSE + [IMPULSE[-1] + i for i in (.4, .8, 1.2)])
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
        write_snapshot(path, _option_payload("gen:1", 1000 + i * 500, 1000, (i + 1) * 1_000_000_000))
        filt.observe_frame("gen:1")
    ok_morning, morning_details = filt.decision("NIFTY", "BUY")
    assert ok_morning is False and morning_details["bias"] == "BEARISH_OI_WRITING"

    # Afternoon reversal: Call unwinding (-2000 CE OI) + Put writing (+4000 PE OI) over 12 samples.
    for j in range(12):
        write_snapshot(
            path,
            _option_payload("gen:1", 6500 - j * 200, 1000 + j * 400, (20 + j) * 1_000_000_000),
        )
        filt.observe_frame("gen:1")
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
        filt.observe_frame("gen:1")
    ok, details = filt.decision("NIFTY", "BUY")
    assert ok is False
    assert details["bias"] == "BEARISH_OPTION_FLOW"
