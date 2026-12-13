"""Detached Early Impulse core-history process for offline parity qualification.

Not a live adapter. Owns no broker connection, alert authority, or order route.
One bounded RPC at a time; no implicit restart of lost history. Only spot,
future, cross-index and one exact selected CE/PE pair are supported here. Parent supplies ordered
canonical records and replay clocks. Explicit generation transitions retire
prior evidence using the actual runner's lifecycle.
"""
import os
import socket
import sys
from time import monotonic

from .early_impulse_feature_process import FeatureProcess, _read, _write

class HistoryTransportUnavailable(RuntimeError):
    """Explicit transport interruption, not a runner/provenance rejection."""


def transport_interrupted(exc):
    # Do not retry application errors, invalid replies, permissions, bad
    # configuration or arbitrary OSError values. EOF and these connection
    # errors are still ambiguous until actual worker retirement is confirmed.
    return isinstance(exc, (EOFError, TimeoutError, BrokenPipeError,
                            ConnectionResetError, ConnectionAbortedError,
                            ConnectionRefusedError))


MAX_RECORDS = 16
DECISION_KEYS = ("score", "direction", "grade", "eligible", "entry",
                 "invalidation", "target_1", "publication_ready",
                 "futures_pressure_decision", "received_at_ns",
                 "feed_epoch", "consumer_generation", "option_pair_selection",
                 "option_pair_evaluation_usable", "option_pair_frame_received_ns")


def _decode_record(raw):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    raw = dict(raw)
    key = InstrumentKey(raw.pop("exchange"), raw.pop("segment"), raw.pop("token"))
    kind = InstrumentType(raw.pop("instrument_type"))
    side = raw.pop("option_type", None)
    if kind not in (InstrumentType.INDEX, InstrumentType.FUTURE, InstrumentType.OPTION):
        raise ValueError("unsupported history instrument")
    return MarketDataRecord(instrument=key, instrument_type=kind,
                            option_type=OptionType(side) if side is not None else None, **raw)


class HistoryEngine:
    """Actual runner state for a single detached core lane."""

    def __init__(self):
        self.runner = None
        self.sequence = 0
        self.generation = None
        self.epoch = None
        self.clocks = [0, 0]
        self.roles = {}
        self.underlying = None
        self.selection = None
        self.option_records = 0
        self.journal_sequence = None

    def setup(self, roles, underlying, epoch, generation, mono, wall, selection=None,
              confirmation_only=False, structure_context=None):
        from .early_impulse_signal_runner import EarlyImpulseLiveRunner
        if self.runner is not None or underlying not in ("NIFTY", "BANKNIFTY"):
            raise ValueError("one core lane per process")
        if type(epoch) is not int or epoch < 0 or any(type(n) is not int or n <= 0 for n in (generation, mono, wall)):
            raise ValueError("invalid detached identity")
        if type(confirmation_only) is not bool or (not confirmation_only and structure_context is not None):
            raise ValueError("invalid detached policy configuration")
        if confirmation_only:
            from .early_impulse_structure import validate_structure,session_matches
            structure_context=validate_structure(structure_context)
            if not session_matches(wall,structure_context["for_session"]):
                raise ValueError("detached structure session mismatch")
        self.clocks[:] = [mono, wall]
        self.roles = dict(roles)
        self.underlying = underlying
        self.epoch, self.generation = epoch, generation
        self.runner = EarlyImpulseLiveRunner(elapsed_time_windows=True,
            latest_available=True, impulse_lifecycle=True, futures_intelligence=True,
            confirmation_only=confirmation_only,
            monotonic_clock=lambda: self.clocks[0], wall_clock=lambda: self.clocks[1])
        if confirmation_only:
            self.runner.set_confirmation_structure(structure_context)
        self.runner.configure_roles(self.roles)
        self.runner.set_option_underlying(underlying)
        if selection is not None:
            if not isinstance(selection, dict) or selection.get("underlying") != underlying:
                raise ValueError("invalid detached option selection")
            self.runner.set_option_pair_selection(selection)
            self.selection = self.runner.snapshot()["option_pair_selection"]
            if self.selection is None or any(self.selection[k] in self.roles for k in ("ce_key","pe_key")):
                raise ValueError("invalid detached option identity")
        self.runner.on_session("LIVE", epoch, True, True)
        self.runner.set_consumer_generation(generation)
        self.runner.enable()
        return {"configured": True}

    def consume(self, events):
        if self.runner is None or not isinstance(events, list) or not 1 <= len(events) <= MAX_RECORDS:
            raise ValueError("invalid core batch")
        # Validate the entire envelope before mutating the runner. A lost or
        # reordered event is a stream integrity fault, not a quote-age rule.
        seq, generation, mono = self.sequence, self.generation, self.clocks[0]
        staged = []
        for event in events:
            n, gen, clock, wall = (event[k] for k in ("sequence", "generation", "mono", "wall"))
            if any(type(v) is not int or v <= 0 for v in (n, gen, clock, wall)):
                raise ValueError("invalid event identity")
            # Generation is a fencing token, not an event counter. An
            # option-only session transition may consume a generation without
            # a core event. The event sequence itself must remain contiguous.
            if n != seq + 1 or gen < generation or clock < mono:
                raise ValueError("detached stream discontinuity")
            record = _decode_record(event["record"])
            role = self.roles.get(record.instrument.value)
            expected = ("BANKNIFTY" if self.underlying == "NIFTY" else "NIFTY") if role == "cross" else self.underlying
            if role is None:
                pair = self.selection
                if pair is None or record.instrument.value not in (pair["ce_key"], pair["pe_key"]):
                    raise ValueError("unexpected option instrument")
                side = "CE" if record.instrument.value == pair["ce_key"] else "PE"
                if (record.instrument_type.value != "option" or record.option_type is None
                    or record.option_type.value != side or record.underlying != self.underlying
                    or record.expiry != pair["expiry"] or record.expiry_type != pair["expiry_type"]
                    or record.strike != pair["strike"]):
                    raise ValueError("detached option identity mismatch")
            elif (role not in ("spot", "future", "cross") or record.underlying != expected
                  or record.instrument_type.value != ("future" if role == "future" else "index")):
                raise ValueError("unexpected core instrument")
            received = record.received_at_monotonic_ns
            if type(received) is not int or not 0 < received <= clock:
                raise ValueError("invalid receive clock")
            staged.append((n, gen, clock, wall, record))
            seq, generation, mono = n, gen, clock
        results = []
        for n, gen, clock, wall, record in staged:
            self.clocks[:] = [clock, wall]
            if gen != self.generation:
                self.runner.set_consumer_generation(gen)
                self.generation = gen
            if record.instrument.value in self.roles:
                result = self.runner.on_tick(record, self.epoch, True,
                        record.received_at_monotonic_ns, gen, publish=False)
            else:
                from .early_impulse_option_record import option_row
                self.option_records += 1
                previous = self.runner.accepted_option_quotes().get(record.instrument.value, {})
                result = None
                if record.received_at_monotonic_ns > previous.get("received_at_monotonic_ns", 0):
                    row = option_row(record, previous, epoch=self.epoch, generation=gen)
                    if self.runner.on_option_quote(row, self.epoch):
                        result = self.runner.evaluate_latest_option(
                            self.epoch, record.received_at_monotonic_ns, publish=False)
            entry = self.runner.commit_candidate(result) if result is not None else False
            warning = (not entry and self.runner.commit_warning(result)) if result is not None else False
            decision_keys=DECISION_KEYS + ("decision_policy","confirmation_gates","noise_floor","pressure_sequence","prior_structure_evidence") if self.runner._confirmation_only else DECISION_KEYS
            results.append({"sequence": n,
                "decision": {k: result.get(k) for k in decision_keys} if result is not None else None,
                "shadow_entry": bool(entry), "shadow_warning": bool(warning)})
            self.sequence = n
        return results

    def consume_sequenced(self, events):
        """Echo durable identity only after the actual runner processed the batch."""
        if not isinstance(events,list) or not 1 <= len(events) <= MAX_RECORDS:
            raise ValueError("invalid sequenced batch")
        if self.sequence and self.journal_sequence is None:
            raise ValueError("cannot switch a nonsequenced history stream")
        previous = self.journal_sequence or 0
        for event in events:
            journal = event.get("journal_sequence")
            if type(journal) is not int or not previous < journal < 2**63:
                raise ValueError("journal sequence regression")
            previous = journal
        rows = self.consume(events)
        self.journal_sequence = previous
        return [{**row, "journal_sequence": event["journal_sequence"]}
                for row,event in zip(rows,events)]

    def snapshot(self):
        if self.runner is None:
            raise ValueError("unconfigured core lane")
        snap = self.runner.snapshot()
        return {"sequence": self.sequence, "generation": self.generation,
                "history_sizes": snap["history_sizes"],
                "basis_computations": snap["futures_basis_computations"],
                "option_records": self.option_records,
                "option_pair_ready": snap["option_pair_ready"],
                "option_pair_frame_aligned": snap["option_pair_frame_aligned"],
                "option_pair_evaluation_usable": snap["option_pair_evaluation_usable"],
                "option_quotes": self.runner.accepted_option_quotes(),
                "owns_broker_websocket": False, "order_routing_enabled": False,
                "live_alert_authority": False}

    def command(self, command, args):
        if command == "setup":
            return self.setup(**args)
        if command == "consume":
            if self.journal_sequence is not None:
                raise ValueError("cannot mix sequenced and ordinary history")
            return self.consume(**args)
        if command == "consume_sequenced":
            return self.consume_sequenced(**args)
        if command == "snapshot" and not args:
            return self.snapshot()
        raise ValueError("unknown detached command")


def _child(fd):
    import resource
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    limit = 256 * 1024 * 1024
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    os.nice(10)
    # Import the canonical module through the dispatcher: under python -m,
    # the __main__ HistoryEngine class is not the codec's canonical type.
    from .early_impulse_checkpoint_ipc import CheckpointHistorySession
    engine = CheckpointHistorySession()
    expected = 1
    with socket.socket(fileno=fd) as sock:
        while True:
            try:
                request = _read(sock)
            except EOFError:
                return
            try:
                if request["id"] != expected:
                    raise ValueError("request sequence")
                result = engine.command(request["command"], request["args"])
                _write(sock, {"id": expected, "result": result})
                expected += 1
            except Exception:
                _write(sock, {"id": request.get("id"), "error": "DETACHED_HISTORY_FENCED"})
                return


class HistoryProcess(FeatureProcess):
    """Offline process transport. Faults permanently fence this instance."""
    _module = "app.scanner.early_impulse_history_process"

    def __init__(self, *, timeout=.5, startup_timeout=3.):
        super().__init__(timeout=timeout, startup_timeout=startup_timeout)
        self.fenced = False
        self.closed = False

    def evaluate(self, *args, **kwargs):
        raise RuntimeError("use explicit history commands")

    def request(self, command, **args):
        if self.fenced or self.closed:
            raise RuntimeError("history process is fenced or closed")
        started = monotonic()
        self.requests += 1
        try:
            cold = self._process is None
            if cold:
                if command != "setup" or self.requests != 1:
                    raise ValueError("explicit bootstrap required")
                self._start()
            deadline = started + (self.startup_timeout if cold else self.timeout)
            self.request_bytes += _write(self._socket, {"id": self.requests,
                "command": command, "args": args}, deadline)
            reply = _read(self._socket, deadline)
            if not isinstance(reply, dict) or reply.get("id") != self.requests or "result" not in reply:
                raise RuntimeError("invalid or fenced history reply")
            result = reply["result"]
            if command in ("consume","consume_sequenced"):
                events = args["events"]
                if not isinstance(result, list) or len(result) != len(events) or any(
                    not isinstance(row, dict) or row.get("sequence") != event["sequence"]
                    or (command == "consume_sequenced" and row.get("journal_sequence") != event["journal_sequence"])
                    for row, event in zip(result, events)
                ):
                    raise RuntimeError("incomplete history response")
            self.completed += 1
            return result
        except Exception as exc:
            self.fenced = True
            self.failures += 1
            self.last_error = "DETACHED_HISTORY_FENCED"
            self.close()
            if transport_interrupted(exc):
                raise HistoryTransportUnavailable(
                    "detached history fenced; transport interrupted") from exc
            raise RuntimeError("detached history fenced; explicit bootstrap required") from exc

    def close(self):
        self.closed = True
        super().close()

    @property
    def retirement_confirmed(self):
        return self._process is None or self._process.poll() is not None


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(2)
    _child(int(sys.argv[1]))
