"""Scanner-agnostic replay contracts and explicit plugin registry.

Live scanner implementations are NOT imported automatically. Each scanner
must provide a deterministic, offline adapter registered explicitly.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Callable, Iterable, Mapping, Protocol, runtime_checkable
import re

_NAME = re.compile(r"[a-z][a-z0-9_-]{1,63}\Z")


def _valid_session(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False



@dataclass(frozen=True)
class ReplayEvent:
    session: str
    timestamp_ns: int
    instrument: str
    payload: Mapping[str, object]


@dataclass(frozen=True)
class ReplaySignal:
    scanner: str
    session: str
    timestamp_ns: int
    instrument: str
    direction: str
    pattern: str
    metadata: Mapping[str, object]


@runtime_checkable
class ScannerReplayAdapter(Protocol):
    """Stateful adapters are created fresh for every backtest run."""
    def on_event(self, event: ReplayEvent) -> Iterable[ReplaySignal]: ...
    def finish(self) -> Iterable[ReplaySignal]: ...


class ScannerRegistry:
    def __init__(self):
        self._factories: dict[str, Callable[[], ScannerReplayAdapter]] = {}

    def register(self, name: str, factory: Callable[[], ScannerReplayAdapter]) -> None:
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            raise ValueError("invalid scanner ID")
        if not callable(factory):
            raise TypeError("scanner factory required")
        if name in self._factories:
            raise ValueError("scanner already registered")
        self._factories[name] = factory

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._factories))

    def create(self, name: str) -> ScannerReplayAdapter:
        if name not in self._factories:
            raise KeyError(f"scanner replay adapter not registered: {name}")
        adapter = self._factories[name]()
        if not isinstance(adapter, ScannerReplayAdapter):
            raise TypeError("scanner adapter must implement on_event and finish")
        return adapter


def run_registered_scanners(
    events: Iterable[ReplayEvent], registry: ScannerRegistry,
    scanner_names: Iterable[str] | None = None,
    *, max_signals: int = 2_000_000,
) -> tuple[ReplaySignal, ...]:
    """Replay one common timeline through isolated scanner adapter instances.

    This intentionally does not execute orders, Telegram, broker APIs, or
    live scanner callbacks. Event inputs must be verified and time-ordered
    by the upstream historical data reader.
    """
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError('max_signals must be positive')
    names = tuple(scanner_names) if scanner_names is not None else registry.names()
    if len(set(names)) != len(names):
        raise ValueError("duplicate scanner requested")
    adapters = [(name, registry.create(name)) for name in names]
    output: list[ReplaySignal] = []
    previous: tuple[str, int] | None = None

    def collect(name: str, produced: Iterable[ReplaySignal], *, event: ReplayEvent | None = None) -> None:
        for signal in produced:
            if not isinstance(signal, ReplaySignal) or signal.scanner != name:
                raise ValueError("adapter returned invalid scanner signal")
            if not _NAME.fullmatch(signal.scanner) or not _valid_session(signal.session):
                raise ValueError("invalid signal scanner or session")
            if not isinstance(signal.instrument, str) or signal.instrument not in {"NIFTY", "BANKNIFTY"}:
                raise ValueError("unsupported signal instrument")
            if not isinstance(signal.pattern, str) or not signal.pattern.strip():
                raise ValueError("invalid signal pattern")
            if not isinstance(signal.metadata, Mapping):
                raise ValueError("invalid signal metadata")
            if signal.direction not in {"BUY", "SELL", "WATCH"}:
                raise ValueError("invalid signal direction")
            if type(signal.timestamp_ns) is not int or signal.timestamp_ns < 0:
                raise ValueError('invalid signal timestamp')
            if event is not None:
                if (signal.session != event.session or
                        signal.instrument != event.instrument or
                        signal.timestamp_ns > event.timestamp_ns):
                    raise ValueError('signal violates causal event provenance')
            elif previous is None or (signal.session, signal.timestamp_ns) > previous:
                raise ValueError('finish signal exceeds observed replay timeline')
            if len(output) >= max_signals:
                raise ValueError('replay signal limit exceeded')
            output.append(signal)

    for event in events:
        if not isinstance(event, ReplayEvent):
            raise ValueError("invalid historical event")
        if not _valid_session(event.session):
            raise ValueError("invalid historical event session")
        if not isinstance(event.instrument, str) or event.instrument not in {"NIFTY", "BANKNIFTY"}:
            raise ValueError("invalid historical event instrument")
        if not isinstance(event.payload, Mapping):
            raise ValueError("invalid historical event payload")
        if type(event.timestamp_ns) is not int or event.timestamp_ns < 0:
            raise ValueError("invalid event timestamp")
        key = (event.session, event.timestamp_ns)
        if previous is not None and key < previous:
            raise ValueError("historical events are out of order")
        previous = key
        for name, adapter in adapters:
            collect(name, adapter.on_event(event), event=event)
    for name, adapter in adapters:
        collect(name, adapter.finish())
    return tuple(output)
