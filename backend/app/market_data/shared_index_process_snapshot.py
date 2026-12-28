"""Bounded, read-only process handoff of the shared feed's latest state.

This is a latest-state mailbox, NOT an ordered tick stream or journal replay.
A reader never talks to the broker or calls into the owner. Heartbeat age is
about process liveness only; exchange timestamps are preserved without
freshness rejection. The durable journal remains the accepted-event history.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, fields
import json
import math
import os
from pathlib import Path
import stat
import tempfile
from threading import Event, Lock, Thread
from time import monotonic_ns, time_ns
from typing import Any
from uuid import uuid4

from .contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from .registry import InstrumentDescriptor
from .shared_index_event_transport import LANES, LANE_RECOVERY_STATUSES
from .shared_index_option_selection import LOCKED_OPTION_CONTRACT_COUNTS

SCHEMA_VERSION = 2
SOURCE = "SHARED_INDEX_PROCESS_SNAPSHOT"
MAX_INSTRUMENTS = 4 + sum(LOCKED_OPTION_CONTRACT_COUNTS.values())
MAX_BYTES = 256 * 1024
HEARTBEAT_MAX_SECONDS = 3.0
_RECORD_FIELDS = frozenset(field.name for field in fields(MarketDataRecord)) - {"instrument", "payload"}
_DESCRIPTOR_FIELDS = frozenset(field.name for field in fields(InstrumentDescriptor))
_LANE_STATUSES = LANE_RECOVERY_STATUSES | {"RUNNING", "STOPPED"}


class FeedSnapshotUnavailable(RuntimeError):
    """The process handoff cannot be proven current and structurally valid."""


def _strict_json(encoded: bytes) -> Any:
    def reject_constant(value):
        raise ValueError(f"invalid JSON constant {value}")

    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = value
        return result

    try:
        return json.loads(encoded, parse_constant=reject_constant, object_pairs_hook=unique_object)
    except (OverflowError, RecursionError) as exc:
        raise ValueError("invalid JSON structure") from exc


def validate_snapshot_destination(path: str | Path, *, protected_paths=()) -> None:
    """Refuse accidental overwrites of other runtime data, including a lease."""
    path = Path(path)
    if not path.is_absolute() or path.suffix != ".json" or not path.parent.is_dir():
        raise ValueError("snapshot needs an absolute .json path in a provisioned runtime directory")
    if path.resolve() in {Path(item).resolve() for item in protected_paths if item}:
        raise ValueError("snapshot path overlaps durable owner resources")
    if path.is_symlink():
        raise ValueError("snapshot must not be a symlink")
    if path.exists():
        # A stale frame may legitimately remain after an owner exits.
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BYTES:
                raise ValueError("snapshot destination is not a bounded regular file")
            previous = _strict_json(stream.read(MAX_BYTES + 1))
        if not isinstance(previous, dict) or previous.get("source") != SOURCE:
            raise ValueError("refuse to replace unrelated data")


def _boot_id() -> str:
    return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()


def _process_start_ticks(pid: int) -> int:
    # comm can contain spaces or ')' characters; split only on the final ')'.
    rest = Path(f"/proc/{pid}/stat").read_text(encoding="ascii").rsplit(")", 1)[1].split()
    if rest[0] in {"Z", "X"}:
        raise ProcessLookupError("feed owner is not alive")
    return int(rest[19])  # proc(5): field 22, after fields pid and comm.


def _nonnegative(value: Any, name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"invalid {name}")
    return value


def _positive(value: Any, name: str) -> int:
    if _nonnegative(value, name) == 0:
        raise ValueError(f"invalid {name}")
    return value


def _key(row: Any) -> InstrumentKey:
    if not isinstance(row, dict) or set(row) != {"exchange", "segment", "token"}:
        raise ValueError("invalid instrument identity")
    if any(not isinstance(value, str) or not value or len(value) > 80 or value != value.strip() or ":" in value for value in row.values()):
        raise ValueError("invalid instrument identity component")
    return InstrumentKey(**row)


@dataclass(frozen=True)
class FeedProcessFrame:
    owner_instance: str
    owner_pid: int
    sequence: int
    capture_monotonic_ns: int
    run_generation: int
    enabled: bool
    initial_option_bootstrap_done: bool
    durable_admission_failed: bool
    descriptors: tuple[InstrumentDescriptor, ...]
    records: tuple[MarketDataRecord, ...]
    lanes: dict[str, dict[str, Any]]
    replay_manifest: dict | None

    @property
    def processing_ready(self) -> bool:
        """Worker/readiness flags, not proof of current exchange tick coverage."""
        return (
            self.enabled and self.initial_option_bootstrap_done
            and not self.durable_admission_failed
            and all(lane["status"] == "RUNNING" for lane in self.lanes.values())
        )


def _validate_owner_liveness(pid: int, start_ticks: int, boot_id: str,
                             capture_ns: int, now_ns: int, heartbeat_max_ns: int) -> None:
    if boot_id != _boot_id() or start_ticks != _process_start_ticks(pid):
        raise ValueError("retired feed owner")
    if not 0 <= now_ns - capture_ns <= heartbeat_max_ns:
        raise ValueError("owner snapshot heartbeat expired or ahead of monotonic clock")


def _decode(frame: dict, *, now_ns: int, heartbeat_max_ns: int) -> FeedProcessFrame:
    required = {
        "schema_version", "source", "owner", "sequence", "capture_monotonic_ns",
        "published_wall_ns", "run_generation", "enabled", "initial_option_bootstrap_done",
        "durable_admission_failed", "descriptors", "records", "lanes", "replay_manifest",
    }
    if not isinstance(frame, dict) or set(frame) != required:
        raise ValueError("invalid snapshot schema")
    if type(frame["schema_version"]) is not int or frame["schema_version"] != SCHEMA_VERSION or frame["source"] != SOURCE:
        raise ValueError("unsupported snapshot schema/source")
    owner = frame["owner"]
    if not isinstance(owner, dict) or set(owner) != {"instance_id", "pid", "start_ticks", "boot_id"}:
        raise ValueError("invalid owner identity")
    pid = _positive(owner["pid"], "owner pid")
    start = _positive(owner["start_ticks"], "owner start ticks")
    if not isinstance(owner["instance_id"], str) or len(owner["instance_id"]) != 32:
        raise ValueError("invalid owner instance")
    capture_ns = _positive(frame["capture_monotonic_ns"], "capture monotonic time")
    _validate_owner_liveness(pid, start, owner["boot_id"], capture_ns, now_ns, heartbeat_max_ns)
    _positive(frame["published_wall_ns"], "publication wall time")
    generation = _nonnegative(frame["run_generation"], "runner generation")
    sequence = _positive(frame["sequence"], "publication sequence")
    for flag in ("enabled", "initial_option_bootstrap_done", "durable_admission_failed"):
        if type(frame[flag]) is not bool:
            raise ValueError(f"invalid {flag}")
    if not frame["enabled"] and (frame["initial_option_bootstrap_done"] or frame["records"] or frame["descriptors"]):
        raise ValueError("disabled owner cannot export live records")
    raw_descriptors, raw_records = frame["descriptors"], frame["records"]
    if (not isinstance(raw_descriptors, list) or not isinstance(raw_records, list)
            or len(raw_descriptors) > MAX_INSTRUMENTS or len(raw_records) > MAX_INSTRUMENTS):
        raise ValueError("snapshot instrument bound exceeded")
    descriptors: dict[InstrumentKey, InstrumentDescriptor] = {}
    for raw in raw_descriptors:
        if not isinstance(raw, dict) or set(raw) != _DESCRIPTOR_FIELDS:
            raise ValueError("invalid descriptor fields")
        for name in ("strike", "tick_size"):
            value = raw[name]
            if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value <= 0):
                raise ValueError("invalid descriptor price")
        if raw["lot_size"] is not None:
            _positive(raw["lot_size"], "descriptor lot size")
        for name in ("symbol", "instrument_type", "exchange", "segment", "underlying"):
            if not isinstance(raw[name], str) or not raw[name].strip():
                raise ValueError("invalid descriptor text")
        for name in ("expiry", "option_type", "expiry_type"):
            if raw[name] is not None and not isinstance(raw[name], str):
                raise ValueError("invalid optional descriptor text")
        descriptor = InstrumentDescriptor(**{**raw, "key": _key(raw["key"])})
        if descriptor.preferred_socket_lane is None or descriptor.key in descriptors:
            raise ValueError("descriptor outside locked universe or duplicate")
        descriptors[descriptor.key] = descriptor
    records = {}
    for raw in raw_records:
        if not isinstance(raw, dict) or set(raw) != _RECORD_FIELDS | {"exchange", "segment", "token"}:
            raise ValueError("invalid canonical quote fields")
        key = _key({name: raw[name] for name in ("exchange", "segment", "token")})
        descriptor = descriptors.get(key)
        if descriptor is None or key in records:
            raise ValueError("quote outside captured roster or duplicate")
        values = {name: raw[name] for name in _RECORD_FIELDS}
        values["instrument_type"] = InstrumentType(values["instrument_type"])
        if values["option_type"] is not None:
            values["option_type"] = OptionType(values["option_type"])
        record = MarketDataRecord(instrument=key, **values)
        if (record.instrument_type.value != descriptor.instrument_type
                or record.underlying != descriptor.underlying
                or record.expiry != descriptor.expiry
                or record.strike != descriptor.strike
                or (record.option_type.value if record.option_type else None) != descriptor.option_type):
            raise ValueError("quote/descriptor identity mismatch")
        records[key] = record
    lanes = frame["lanes"]
    if not isinstance(lanes, dict) or set(lanes) != set(LANES):
        raise ValueError("invalid event lane roster")
    for value in lanes.values():
        if (not isinstance(value, dict) or set(value) != {"status", "generation", "local_loss_events"}
                or value["status"] not in _LANE_STATUSES):
            raise ValueError("invalid event lane status")
        _nonnegative(value["generation"], "lane generation")
        _nonnegative(value["local_loss_events"], "local loss count")
    manifest = frame["replay_manifest"]
    if manifest is not None:
        if (not isinstance(manifest, dict) or set(manifest) not in ({"stream_id", "committed_sequence", "shards"},
                                       {"stream_id", "committed_sequence", "shards", "roster_version"})
                or not isinstance(manifest["stream_id"], str)
                or len(manifest["stream_id"]) != 32
                or any(c not in "0123456789abcdef" for c in manifest["stream_id"])):
            raise ValueError("invalid replay stream")
        if "roster_version" in manifest and (type(manifest["roster_version"]) is not int or manifest["roster_version"] != 1):
            raise ValueError("unsupported replay roster version")
        maximum = _nonnegative(manifest["committed_sequence"], "committed sequence")
        shards = manifest["shards"]
        if not isinstance(shards, list) or len(shards) > 366:
            raise ValueError("invalid committed shard roster")
        names = set()
        for shard in shards:
            if not isinstance(shard, dict) or set(shard) not in ({"name", "sequence", "device", "inode"},
                                    {"name", "sequence", "device", "inode", "proof_floor"}):
                raise ValueError("invalid committed shard")
            name = shard["name"]
            if (not isinstance(name, str) or not name or len(name) > 255 or name in names
                    or Path(name).name != name or name in {".", ".."}):
                raise ValueError("invalid shard identity")
            names.add(name)
            if _positive(shard["sequence"], "shard sequence") > maximum:
                raise ValueError("shard exceeds committed sequence")
            _nonnegative(shard["device"], "shard device")
            _positive(shard["inode"], "shard inode")
            if "proof_floor" in shard and _nonnegative(shard["proof_floor"], "receipt coverage floor") > shard["sequence"]:
                raise ValueError("receipt coverage floor exceeds shard maximum")
        if max((shard["sequence"] for shard in shards), default=0) != maximum:
            raise ValueError("committed manifest watermark mismatch")
    return FeedProcessFrame(
        owner["instance_id"], pid, sequence, capture_ns, generation, frame["enabled"],
        frame["initial_option_bootstrap_done"], frame["durable_admission_failed"],
        tuple(descriptors.values()), tuple(records.values()), lanes, manifest,
    )


def _read_snapshot_bytes(path: str | Path) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BYTES:
            raise ValueError("snapshot is not a bounded regular file")
        encoded = stream.read(MAX_BYTES + 1)
    if len(encoded) > MAX_BYTES:
        raise ValueError("snapshot byte bound exceeded")
    return encoded


def read_feed_process_snapshot(path: str | Path, *, heartbeat_max_seconds: float = HEARTBEAT_MAX_SECONDS) -> FeedProcessFrame:
    """One bounded local read; no request, mutable state, cache fallback or broker I/O."""
    if (isinstance(heartbeat_max_seconds, bool) or not isinstance(heartbeat_max_seconds, (int, float))
            or not math.isfinite(heartbeat_max_seconds) or heartbeat_max_seconds <= 0):
        raise ValueError("heartbeat budget must be finite and positive")
    try:
        raw = _strict_json(_read_snapshot_bytes(path))
        return _decode(raw, now_ns=monotonic_ns(), heartbeat_max_ns=int(heartbeat_max_seconds * 1e9))
    except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
        raise FeedSnapshotUnavailable(f"feed process snapshot unavailable: {type(exc).__name__}") from exc


@dataclass(frozen=True)
class ReplayManifestFrame:
    """Immutable replay-only view of a fully validated owner publication."""
    stream_id: str
    committed_sequence: int
    roster_version: int | None
    shards: tuple[tuple[str, int, int, int, int | None], ...]


@dataclass(frozen=True)
class _ValidatedReplayManifest:
    encoded: bytes
    pid: int
    start_ticks: int
    boot_id: str
    capture_ns: int
    manifest: ReplayManifestFrame | None


class FeedReplayManifestReader:
    """One-entry content cache, never stale fallback or a liveness shortcut.

    Replay pages still open/read the bounded mailbox and validate owner PID,
    boot identity, process start and heartbeat every time. Only byte-identical
    content can reuse its full-schema/quote validation. Cached values contain
    no mutable records or dicts; any changed bytes undergo the original full
    decoder, including all unrelated latest-quote fields.
    """
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._cached: _ValidatedReplayManifest | None = None

    def read(self) -> ReplayManifestFrame | None:
        try:
            encoded = _read_snapshot_bytes(self.path)
            heartbeat_ns = int(HEARTBEAT_MAX_SECONDS * 1e9)
            cached = self._cached
            if cached is not None and encoded == cached.encoded:
                _validate_owner_liveness(cached.pid, cached.start_ticks, cached.boot_id,
                                         cached.capture_ns, monotonic_ns(), heartbeat_ns)
                return cached.manifest
            raw = _strict_json(encoded)
            frame = _decode(raw, now_ns=monotonic_ns(), heartbeat_max_ns=heartbeat_ns)
            value = frame.replay_manifest
            manifest = None if value is None else ReplayManifestFrame(
                value["stream_id"], value["committed_sequence"], value.get("roster_version"),
                tuple((item["name"], item["sequence"], item["device"], item["inode"], item.get("proof_floor"))
                      for item in value["shards"]),
            )
            self._cached = _ValidatedReplayManifest(
                encoded, frame.owner_pid, raw["owner"]["start_ticks"], raw["owner"]["boot_id"],
                frame.capture_monotonic_ns, manifest,
            )
            return manifest
        except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
            self._cached = None
            raise FeedSnapshotUnavailable(f"feed process snapshot unavailable: {type(exc).__name__}") from exc


class FeedProcessSnapshotPublisher:
    """One bounded exporter thread. A stalled reader has no path back to ingress."""

    def __init__(self, runner, path: str | Path, *, interval_seconds: float = .5, logger=None, journal=None):
        if (isinstance(interval_seconds, bool) or not isinstance(interval_seconds, (int, float))
                or not math.isfinite(interval_seconds) or interval_seconds < .1 or interval_seconds > 1.0):
            raise ValueError("snapshot publication interval must be between .1 and 1 second")
        self.runner, self.path = runner, Path(path)
        self.journal = journal
        validate_snapshot_destination(self.path)
        self.interval_seconds, self.logger = interval_seconds, logger
        self.owner = {
            "instance_id": uuid4().hex, "pid": os.getpid(),
            "start_ticks": _process_start_ticks(os.getpid()), "boot_id": _boot_id(),
        }
        self._sequence = 0
        self._stop = Event()
        self._publishing = Lock()
        self._thread = Thread(target=self._run, name="shared-index-process-snapshot", daemon=True)
        self._last_log_ns = 0

    def start(self) -> None:
        self._thread.start()

    def stop(self, *, timeout: float = 1.0) -> bool:
        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join(timeout=timeout)
        return not self._thread.is_alive()

    def publish_once(self) -> bool:
        with self._publishing:
            if self._stop.is_set():
                return False
            capture_ns = monotonic_ns()
            captured = self.runner.capture_process_export()
            if captured is None:
                return False
            descriptors, records = captured["descriptors"], captured["records"]
            if len(descriptors) > MAX_INSTRUMENTS or len(records) > MAX_INSTRUMENTS:
                raise ValueError("snapshot instrument bound exceeded")
            raw_records = []
            for record in records:
                # Never export the raw SDK payload (may contain arbitrary data).
                if type(record) is MarketDataRecord and type(record.instrument) is InstrumentKey:
                    row = record.as_dict(include_payload=False)
                else:
                    row = {name: getattr(record, name) for name in _RECORD_FIELDS}
                    row.update(asdict(record.instrument))
                raw_records.append(row)
            frame = {
                **{name: captured[name] for name in (
                    "enabled", "initial_option_bootstrap_done", "run_generation",
                    "durable_admission_failed", "lanes",
                )},
                "schema_version": SCHEMA_VERSION,
                "source": SOURCE,
                "owner": self.owner,
                "sequence": self._sequence + 1,
                "capture_monotonic_ns": capture_ns,
                "published_wall_ns": time_ns(),
                "descriptors": [asdict(descriptor) for descriptor in descriptors],
                "records": raw_records,
                "replay_manifest": (
                    self.journal.try_external_replay_manifest() if self.journal is not None else None
                ),
            }
            encoded = json.dumps(frame, separators=(",", ":"), allow_nan=False).encode()
            if len(encoded) > MAX_BYTES:
                raise ValueError("snapshot byte bound exceeded")
            # Temp file is unique and on the same filesystem. No reader can
            # observe a partial frame, nor can it hold a writer-side lock.
            fd, temporary = tempfile.mkstemp(prefix=".feed-", suffix=".tmp", dir=self.path.parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    os.fchmod(stream.fileno(), 0o640)
                    stream.write(encoded)
                if self._stop.is_set():
                    return False
                os.replace(temporary, self.path)
                self._sequence += 1
                return True
            finally:
                Path(temporary).unlink(missing_ok=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.publish_once()
            except Exception as exc:
                now = monotonic_ns()
                if self.logger is not None and now - self._last_log_ns >= 60_000_000_000:
                    self.logger.warning("Shared feed snapshot publication failed: {}", type(exc).__name__)
                    self._last_log_ns = now
            self._stop.wait(self.interval_seconds)
