"""Lightweight ATM±2 Option-Chain OI filter for VPT-X; read-only, fail-neutral."""
from __future__ import annotations

from collections import deque
from math import isfinite
from pathlib import Path
from time import time_ns

from app.scanner.vptx_live_mailbox import read_snapshot

OPTION_PATH = Path("/run/algo-vptx-feed/positioning-options.json")
OPTION_MAX_BYTES = 96 * 1024
OPTION_SOURCE = "SHARED_RUNNER_IV_PROJECTION"
ATM_STRIKE_WINDOW = 2
OI_WINDOW_SAMPLES = 12
# Mailbox publishes every second. OI may refresh only once per five minutes.
QUOTE_AGE_NS = 5_000_000_000
OI_AGE_NS = 360_000_000_000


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
        self.ambiguous_quote_ns: dict[tuple[str, str, str], int] = {}
        self.latest_summary: dict[str, dict] = {}
        self.contexts = {}

    def reset(self) -> None:
        self.contexts.clear()
        self.baselines.clear()
        self.ltp_series.clear()
        self.ambiguous_quote_ns.clear()
        self.latest_summary.clear()

    def observe_frame(self, expected_generation: str | None, *, now_ns=None) -> None:
        self.latest_summary.clear()
        now_ns = time_ns() if now_ns is None else now_ns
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
        published = payload.get("published_at_ns")
        if type(published) is not int or not 0 <= now_ns - published <= QUOTE_AGE_NS:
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
            if symbol not in ("NIFTY", "BANKNIFTY"):
                continue
            context = (expiry, atm, step)
            if self.contexts.get(symbol) != context:
                for history in (self.baselines, self.ltp_series, self.ambiguous_quote_ns):
                    for key in tuple(history):
                        if key[0] == symbol:
                            del history[key]
                self.contexts[symbol] = context
            max_dist = ATM_STRIKE_WINDOW * step
            near_tokens: dict[str, str] = {}
            pairs = {}
            for c in contracts:
                if not isinstance(c, dict):
                    continue
                strike = _finite_pos(c.get("strike"))
                side = c.get("side")
                token = str(c.get("token") or "")
                if strike is not None and token and side in {"CE", "PE"} and abs(strike - atm) <= max_dist:
                    legs = pairs.setdefault(strike, {})
                    if token in near_tokens or side in legs:
                        pairs.clear()
                        break
                    near_tokens[token] = side
                    legs[side] = token
            rows = {str(r.get("token") or ""): r for r in samples if isinstance(r, dict)}
            if len(rows) != len(samples):
                continue
            paired = {token for legs in pairs.values() if len(legs) == 2
                      and all(t in rows for t in legs.values()) for token in legs.values()}
            if not paired:
                continue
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
                if side is None or token not in paired:
                    continue
                key = (symbol, expiry, token)
                oi = _finite_pos(s.get("oi"))
                oi_ts = s.get("oi_timestamp_ns")
                if oi is not None and type(oi_ts) is int and oi_ts > 0 and 0 <= now_ns - oi_ts <= OI_AGE_NS:
                    series = self.baselines.get(key)
                    if series is None:
                        series = self.baselines[key] = deque(maxlen=OI_WINDOW_SAMPLES)
                    if not series or oi_ts > series[-1][0]:
                        series.append((oi_ts, oi))
                    if len(series) >= 2 and oi_ts == series[-1][0]:
                        observed += 1
                        delta = series[-1][1] - series[0][1]
                        if side == "CE":
                            ce_delta += delta
                        else:
                            pe_delta += delta
                ltp = _finite_pos(s.get("ltp"))
                src_ts = s.get("source_timestamp_ns")
                if ltp is not None and ltp > 0 and type(src_ts) is int and src_ts > 0 and 0 <= now_ns - src_ts <= QUOTE_AGE_NS:
                    l_series = self.ltp_series.get(key)
                    if l_series is None:
                        l_series = self.ltp_series[key] = deque(maxlen=OI_WINDOW_SAMPLES)
                    conflict_ns = self.ambiguous_quote_ns.get(key, -1)
                    if src_ts > conflict_ns:
                        if not l_series or src_ts > l_series[-1][0]:
                            l_series.append((src_ts, ltp))
                        elif src_ts == l_series[-1][0] and ltp != l_series[-1][1]:
                            # No provider ordering proof: conflicting quotes
                            # cannot justify a directional veto.
                            self.ambiguous_quote_ns[key] = src_ts
                            l_series.clear()
                        if (len(l_series) >= 2 and src_ts == l_series[-1][0]
                                and src_ts - l_series[0][0] <= 12 * QUOTE_AGE_NS):
                            pct = (l_series[-1][1] - l_series[0][1]) / l_series[0][1]
                            (ce_ltp_pcts if side == "CE" else pe_ltp_pcts).append(pct)
            ce_ltp_avg = sum(ce_ltp_pcts) / len(ce_ltp_pcts) if ce_ltp_pcts else 0.0
            pe_ltp_avg = sum(pe_ltp_pcts) / len(pe_ltp_pcts) if pe_ltp_pcts else 0.0
            ltp_bias = "NEUTRAL"
            if len(ce_ltp_pcts) == len(pe_ltp_pcts) == len(paired) // 2:
                if ce_ltp_avg >= 0.02 and pe_ltp_avg <= -0.02:
                    ltp_bias = "BULLISH_OPTION_FLOW"
                elif pe_ltp_avg >= 0.02 and ce_ltp_avg <= -0.02:
                    ltp_bias = "BEARISH_OPTION_FLOW"
            if observed > 0 or ltp_bias != "NEUTRAL":
                if observed == len(paired):
                    if ltp_bias == "BEARISH_OPTION_FLOW" and ce_delta > 0 and (pe_delta <= 0 or ce_delta >= 2.0 * pe_delta):
                        bias = "BEARISH_OI_WRITING"
                    elif ltp_bias == "BULLISH_OPTION_FLOW" and pe_delta > 0 and (ce_delta <= 0 or pe_delta >= 2.0 * ce_delta):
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
