"""Lightweight ATM±2 Option-Chain OI filter for VPT-X; read-only, fail-neutral."""
from __future__ import annotations

from collections import deque
from math import isfinite
from pathlib import Path

from app.scanner.vptx_live_mailbox import read_snapshot

OPTION_PATH = Path("/run/algo-vptx-feed/positioning-options.json")
OPTION_MAX_BYTES = 96 * 1024
OPTION_SOURCE = "SHARED_RUNNER_IV_PROJECTION"
ATM_STRIKE_WINDOW = 2
OI_WINDOW_SAMPLES = 12


def _finite_pos(value) -> float | None:
    if isinstance(value, bool):
        return None
    if type(value) in (int, float) and isfinite(value) and value >= 0:
        return float(value)
    return None


class OptionOIFilter:
    """Tracks recent rolling ATM±2 CE/PE OI deltas from positioning-options.json."""

    def __init__(self, path: Path = OPTION_PATH):
        self.path = Path(path)
        self.generation: str | None = None
        # {(symbol, expiry, token): deque([(oi_ts_ns, oi), ...], maxlen=OI_WINDOW_SAMPLES)}
        self.baselines: dict[tuple[str, str, str], deque[tuple[int, float]]] = {}
        self.ltp_series: dict[tuple[str, str, str], deque[tuple[int, float]]] = {}
        self.latest_summary: dict[str, dict] = {}

    def reset(self) -> None:
        self.baselines.clear()
        self.ltp_series.clear()
        self.latest_summary.clear()

    def observe_frame(self, expected_generation: str | None) -> None:
        if not expected_generation:
            return
        if self.generation != expected_generation:
            self.reset()
            self.generation = expected_generation
        try:
            payload = read_snapshot(self.path, max_bytes=OPTION_MAX_BYTES)
        except (OSError, ValueError, TypeError):
            self.latest_summary.clear()
            return
        if (not isinstance(payload, dict) or payload.get("version") != 1
                or payload.get("source") != OPTION_SOURCE
                or payload.get("generation") != expected_generation):
            self.latest_summary.clear()
            return
        chains = payload.get("chains")
        if not isinstance(chains, dict):
            self.latest_summary.clear()
            return
        for symbol, chain in chains.items():
            if not isinstance(chain, dict) or chain.get("status") != "CAPTURED":
                self.latest_summary.pop(symbol, None)
                continue
            atm = _finite_pos(chain.get("atm"))
            step = _finite_pos(chain.get("strike_step"))
            expiry = chain.get("expiry")
            contracts = chain.get("contracts")
            samples = chain.get("samples")
            if (atm is None or step is None or step <= 0 or not isinstance(expiry, str) or not expiry
                    or not isinstance(contracts, list) or not isinstance(samples, list)):
                continue
            max_dist = ATM_STRIKE_WINDOW * step
            near_tokens: dict[str, str] = {}
            for c in contracts:
                if not isinstance(c, dict):
                    continue
                strike = _finite_pos(c.get("strike"))
                side = c.get("side")
                token = str(c.get("token") or "")
                if strike is not None and token and side in {"CE", "PE"} and abs(strike - atm) <= max_dist:
                    near_tokens[token] = side
            ce_delta = 0.0
            pe_delta = 0.0
            observed = 0
            ce_ltp_pcts: list[float] = []
            pe_ltp_pcts: list[float] = []
            for s in samples:
                if not isinstance(s, dict):
                    continue
                token = str(s.get("token") or "")
                side = near_tokens.get(token)
                if side is None:
                    continue
                key = (symbol, expiry, token)
                oi = _finite_pos(s.get("oi"))
                oi_ts = s.get("oi_timestamp_ns")
                if oi is not None and type(oi_ts) is int and oi_ts > 0:
                    series = self.baselines.get(key)
                    if series is None:
                        series = self.baselines[key] = deque(maxlen=OI_WINDOW_SAMPLES)
                    if not series or oi_ts > series[-1][0]:
                        series.append((oi_ts, oi))
                    if len(series) >= 2:
                        observed += 1
                        delta = series[-1][1] - series[0][1]
                        if side == "CE":
                            ce_delta += delta
                        else:
                            pe_delta += delta
                ltp = _finite_pos(s.get("ltp"))
                src_ts = s.get("source_timestamp_ns")
                if ltp is not None and ltp > 0 and type(src_ts) is int and src_ts > 0:
                    l_series = self.ltp_series.get(key)
                    if l_series is None:
                        l_series = self.ltp_series[key] = deque(maxlen=OI_WINDOW_SAMPLES)
                    if not l_series or src_ts > l_series[-1][0]:
                        l_series.append((src_ts, ltp))
                    if len(l_series) >= 2 and l_series[0][1] > 0:
                        pct = (l_series[-1][1] - l_series[0][1]) / l_series[0][1]
                        (ce_ltp_pcts if side == "CE" else pe_ltp_pcts).append(pct)
            ce_ltp_avg = sum(ce_ltp_pcts) / len(ce_ltp_pcts) if ce_ltp_pcts else 0.0
            pe_ltp_avg = sum(pe_ltp_pcts) / len(pe_ltp_pcts) if pe_ltp_pcts else 0.0
            ltp_bias = "NEUTRAL"
            if ce_ltp_pcts and pe_ltp_pcts:
                if ce_ltp_avg >= 0.02 and pe_ltp_avg <= -0.02:
                    ltp_bias = "BULLISH_OPTION_FLOW"
                elif pe_ltp_avg >= 0.02 and ce_ltp_avg <= -0.02:
                    ltp_bias = "BEARISH_OPTION_FLOW"
            if observed > 0 or ltp_bias != "NEUTRAL":
                if observed > 0:
                    if ce_delta > 0 and (pe_delta <= 0 or ce_delta >= 2.0 * pe_delta):
                        bias = "BEARISH_OI_WRITING"
                    elif pe_delta > 0 and (ce_delta <= 0 or pe_delta >= 2.0 * ce_delta):
                        bias = "BULLISH_OI_WRITING"
                    else:
                        bias = ltp_bias
                else:
                    bias = ltp_bias
                self.latest_summary[symbol] = {
                    "status": "AVAILABLE",
                    "expiry": expiry,
                    "atm": atm,
                    "ce_oi_delta": round(ce_delta, 2),
                    "pe_oi_delta": round(pe_delta, 2),
                    "ce_ltp_pct": round(ce_ltp_avg, 4),
                    "pe_ltp_pct": round(pe_ltp_avg, 4),
                    "bias": bias,
                }

    def decision(self, symbol: str, direction: str) -> tuple[bool, dict]:
        summary = self.latest_summary.get(symbol)
        if not summary:
            return True, {"status": "UNAVAILABLE", "bias": "NEUTRAL"}
        bias = summary["bias"]
        vetoed = (
            (direction == "BUY" and bias in {"BEARISH_OI_WRITING", "BEARISH_OPTION_FLOW"})
            or (direction == "SELL" and bias in {"BULLISH_OI_WRITING", "BULLISH_OPTION_FLOW"})
        )
        return not vetoed, {**summary, "vetoed": vetoed}
