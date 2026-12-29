"""Lightweight ATM±2 Option-Chain OI filter for VPT-X; read-only, fail-neutral."""
from __future__ import annotations

from math import isfinite
from pathlib import Path

from app.scanner.vptx_live_mailbox import read_snapshot

OPTION_PATH = Path("/run/algo-vptx-feed/positioning-options.json")
OPTION_MAX_BYTES = 96 * 1024
OPTION_SOURCE = "SHARED_RUNNER_IV_PROJECTION"
ATM_STRIKE_WINDOW = 2


def _finite_pos(value) -> float | None:
    if isinstance(value, bool):
        return None
    if type(value) in (int, float) and isfinite(value) and value >= 0:
        return float(value)
    return None


class OptionOIFilter:
    """Tracks ATM±2 CE/PE OI deltas from positioning-options.json without blocking on missing data."""

    def __init__(self, path: Path = OPTION_PATH):
        self.path = Path(path)
        self.generation: str | None = None
        # {(symbol, expiry, token): (first_ts_ns, first_oi, last_ts_ns, last_oi)}
        self.baselines: dict[tuple[str, str, str], tuple[int, float, int, float]] = {}
        self.latest_summary: dict[str, dict] = {}

    def reset(self) -> None:
        self.baselines.clear()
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
            return
        if (not isinstance(payload, dict) or payload.get("version") != 1
                or payload.get("source") != OPTION_SOURCE
                or payload.get("generation") != expected_generation):
            return
        chains = payload.get("chains")
        if not isinstance(chains, dict):
            return
        for symbol, chain in chains.items():
            if not isinstance(chain, dict) or chain.get("status") != "CAPTURED":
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
            for s in samples:
                if not isinstance(s, dict):
                    continue
                token = str(s.get("token") or "")
                side = near_tokens.get(token)
                if side is None:
                    continue
                oi = _finite_pos(s.get("oi"))
                oi_ts = s.get("oi_timestamp_ns")
                if oi is None or type(oi_ts) is not int or oi_ts <= 0:
                    continue
                key = (symbol, expiry, token)
                prev = self.baselines.get(key)
                if prev is None:
                    self.baselines[key] = (oi_ts, oi, oi_ts, oi)
                    continue
                first_ts, first_oi, last_ts, last_oi = prev
                if oi_ts > last_ts:
                    self.baselines[key] = (first_ts, first_oi, oi_ts, oi)
                    last_oi = oi
                if oi_ts > first_ts:
                    observed += 1
                    delta = last_oi - first_oi
                    if side == "CE":
                        ce_delta += delta
                    else:
                        pe_delta += delta
            if observed > 0:
                if ce_delta > 0 and (pe_delta <= 0 or ce_delta >= 2.0 * pe_delta):
                    bias = "BEARISH_OI_WRITING"
                elif pe_delta > 0 and (ce_delta <= 0 or pe_delta >= 2.0 * ce_delta):
                    bias = "BULLISH_OI_WRITING"
                else:
                    bias = "NEUTRAL"
                self.latest_summary[symbol] = {
                    "status": "AVAILABLE",
                    "expiry": expiry,
                    "atm": atm,
                    "ce_oi_delta": round(ce_delta, 2),
                    "pe_oi_delta": round(pe_delta, 2),
                    "bias": bias,
                }

    def decision(self, symbol: str, direction: str) -> tuple[bool, dict]:
        summary = self.latest_summary.get(symbol)
        if not summary:
            return True, {"status": "UNAVAILABLE", "bias": "NEUTRAL"}
        bias = summary["bias"]
        vetoed = (direction == "BUY" and bias == "BEARISH_OI_WRITING") or (
            direction == "SELL" and bias == "BULLISH_OI_WRITING"
        )
        return not vetoed, {**summary, "vetoed": vetoed}
