"""Independent optional publisher of existing IV sampler references.

No broker methods, subscriptions, database queries, callbacks, or history
scans. Only bounded scalar serialization on this daemon thread.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

import logging
from pathlib import Path
from threading import Event, Thread
from time import monotonic, time_ns

from app.scanner.vptx_live_mailbox import write_snapshot

OPTION_PATH = Path("/run/algo-vptx-feed/positioning-options.json")
OPTION_MAX_BYTES = 96 * 1024
OPTION_SOURCE = "SHARED_RUNNER_IV_PROJECTION"
STREAMS = {"NIFTY": ("NIFTY_WEEKLY", "WEEKLY", 26),
           "BANKNIFTY": ("BANKNIFTY_MONTHLY", "MONTHLY", 22)}
logger = logging.getLogger(__name__)


def compact_chain(symbol, view):
    stream, expiry_type, max_contracts = STREAMS[symbol]
    status = view.get("status")
    if status != "CAPTURED":
        return {"status": status if status in {"WAITING", "DETACHED", "BUSY"} else "WAITING"}
    universe = view["universe"]
    contracts = universe.contracts
    if (universe.underlying != symbol or not locked_option_expiry_type_allowed(symbol, universe.expiry_type)
            or len(contracts) != max_contracts):
        return {"status": "INVALID_ROSTER"}
    roster = {str(c.token): c for c in contracts}
    if len(roster) != max_contracts:
        return {"status": "INVALID_ROSTER"}
    samples = []
    for sample in view["samples"]:
        contract = roster.get(str(sample.token))
        if (contract is None or sample.underlying != symbol or sample.expiry != universe.expiry
                or sample.strike != contract.strike or sample.option_type != contract.option_type):
            continue
        samples.append({field: getattr(sample, field) for field in (
            "token", "source_timestamp_ns",
            "oi", "oi_timestamp_ns", "iv", "iv_source", "iv_timestamp_ns", "mark", "ltp",
            "volume")})
    if len(samples)>max_contracts:
        return {"status": "INVALID_ROSTER"}
    return {"status":"CAPTURED", "expiry":universe.expiry, "expiry_type":universe.expiry_type,
            "atm":universe.atm_strike, "strike_step":universe.strike_step,
            "contracts":[{"token":str(c.token),"strike":c.strike,"side":c.option_type}
                         for c in contracts], "samples":samples}


class OptionProjectionPublisher:
    def __init__(self, runtime_provider, generation_provider, path=OPTION_PATH):
        self.runtime_provider = runtime_provider
        self.generation_provider = generation_provider
        self.path = path
        self.stop_event = Event()
        self.thread = Thread(target=self._run,name="positioning-option-projection",daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        # No join on backend shutdown, as with the existing tape exporter.
        self.stop_event.set()

    def publish_once(self):
        generation = self.generation_provider()
        if not isinstance(generation,str) or ":" not in generation or self.stop_event.is_set():
            return False
        runtime = self.runtime_provider()
        refs = runtime.positioning_projection_refs(generation.rsplit(":",1)[1]) if runtime else {}
        if refs is None:
            # A busy runtime lock cannot certify the attachment. Export an
            # explicit unavailable state rather than silently carrying a boost.
            refs = {stream: {"status":"BUSY"} for stream, _, _ in STREAMS.values()}
        if runtime is not self.runtime_provider() or generation != self.generation_provider():
            return False
        chains = {s:compact_chain(s,refs.get(stream,{})) for s,(stream,_,_) in STREAMS.items()}
        frame = {"version":1,"source":OPTION_SOURCE,"generation":generation,
                 "published_at_ns":time_ns(),"chains":chains}
        if self.stop_event.is_set() or generation!=self.generation_provider():
            return False
        write_snapshot(self.path,frame,max_bytes=OPTION_MAX_BYTES)
        return True

    def _run(self):
        last_error = -60.
        while not self.stop_event.is_set():
            try:
                self.publish_once()
            except Exception:
                now = monotonic()
                if now-last_error>=60:
                    logger.warning("Optional positioning option projection failed",exc_info=True)
                    last_error=now
            self.stop_event.wait(1.)
