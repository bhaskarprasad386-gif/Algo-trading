"""Strategy-neutral external consumer plane: read-only shards, private checkpoints.

No broker/runner/journal writer handles are constructed here. A live owner
publishes an ordered, committed prefix with an exact shard roster. External
workers read at most one bounded page and close every SQLite cursor before
executing user code. Checkpointing is at-least-once, never exactly-once.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from itertools import islice
from dataclasses import dataclass
from hashlib import sha256
import fcntl
import heapq
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
from time import monotonic, time_ns
from typing import Callable

from app.core.process_cpu_budget import ProcessCPUBudget as ExternalWorkerCPUBudget
from app.backtesting.historical_catalog import HistoricalRecord
from app.backtesting.market_data_replay import MarketDataReplay
from app.backtesting.shared_replay_receipts import META, RECEIPTS, TRIGGER
from .shared_replay_roster import read_roster, ReplayRosterError, ROSTER_VERSION
from .contracts import InstrumentType, MarketDataRecord
from .shared_admission_roster import AdmissionRosterStamp, extract_preflight_roster
from .shared_index_process_snapshot import (read_feed_process_snapshot, FeedSnapshotUnavailable,
                                            FeedReplayManifestReader)

SOURCE = "shared-index-runner"
TIMEFRAME = "tick"
MAX_PAGE = 256
MAX_PAGE_BYTES = 4 * 1024 * 1024
MAX_ROW_BYTES = 1024 * 1024
MAX_INSTRUMENTS_PER_SHARD = 4096
MAX_LEGACY_CURSOR_FANOUT = 128
MAX_SQL_SECONDS = 2.0
MAX_SQLITE_SEQUENCE = 2**63 - 1
_INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}\Z")


class ExternalReplayUnavailable(RuntimeError):
    """No safe replay/acknowledgement may proceed."""


def _sequence(value) -> int:
    if type(value) is not int or not 0 <= value <= MAX_SQLITE_SEQUENCE:
        raise ExternalReplayUnavailable("invalid arrival cursor")
    return value


@contextmanager
def _readonly(path: Path, deadline: float):
    """No DDL, WAL mode mutation, cursor retention or advisory writer lock."""
    if monotonic() >= deadline:
        raise ExternalReplayUnavailable("replay SQL deadline exceeded")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=.2)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-2048")
        db.set_progress_handler(lambda: int(monotonic() >= deadline), 1000)
        db.execute("BEGIN")  # each bounded shard pass observes one consistent read snapshot
        yield db


@dataclass(frozen=True)
class ExternalObservation:
    sequence: int
    record: MarketDataRecord
    # Optional trusted-producer metadata; never substitutes for historical
    # descriptors, owner liveness or an IV sampler attachment.
    preflight_roster: AdmissionRosterStamp | None = None


@dataclass(frozen=True)
class ExternalReplayPage:
    stream_id: str
    committed_sequence: int
    after_sequence: int
    observations: tuple[ExternalObservation, ...]
    # Immutable manifest entries; checkpoint them to fence removed/replaced shards
    # across clean owner restarts, not only within a single process lifetime.
    shards: tuple[tuple[str, int, int, int, int | None], ...]

    @property
    def next_sequence(self) -> int:
        return self.observations[-1].sequence if self.observations else self.after_sequence


@dataclass(frozen=True)
class ReceiptVerifiedReplayPage(ExternalReplayPage):
    """In-process reader result: complete receipt coverage for this suffix.

    Not a signature or transferable proof. Only the trusted proof_page
    producer establishes the coverage; do not deserialize a caller assertion
    into this type. Coverage begins at after_sequence, not at stream origin.
    """


class ExternalFeedReplayReader:
    """Read from an owner-published committed prefix rather than reservation hints."""

    def __init__(self, journal_path: str | Path, snapshot_path: str | Path):
        self.base = Path(journal_path).resolve()
        self.snapshot_path = Path(snapshot_path).absolute()
        self._manifest_reader = FeedReplayManifestReader(self.snapshot_path)
        self.ledger = self.base.with_name(f"{self.base.stem}_arrival_sequence.sqlite3")
        self._shard_name = re.compile(
            re.escape(self.base.stem) + r"_\d{4}_\d{2}_\d{2}" + re.escape(self.base.suffix or ".sqlite3") + r"\Z"
        )

    def latest(self):
        """Separate latest-state projection; not a durable replay cursor."""
        return read_feed_process_snapshot(self.snapshot_path)

    def _shard_path(self, name: str, device: int, inode: int) -> Path:
        if name != self.base.name and not self._shard_name.fullmatch(name):
            raise ExternalReplayUnavailable("manifest shard is outside configured journal")
        path = self.base.parent / name
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != (device, inode):
            raise ExternalReplayUnavailable("committed shard removed or replaced")
        return path

    def _manifest(self, after: int, expected_stream: str | None, prior_shards, deadline: float,
                  *, require_receipt_proof=False):
        manifest = self._manifest_reader.read()
        if manifest is None:
            raise ExternalReplayUnavailable("owner has no safe committed replay prefix")
        stream_id = manifest.stream_id
        maximum = _sequence(manifest.committed_sequence)
        if expected_stream is not None and expected_stream != stream_id:
            raise ExternalReplayUnavailable("durable journal identity changed")
        if maximum < after:
            raise ExternalReplayUnavailable("committed prefix regressed behind checkpoint")
        with _readonly(self.ledger, deadline) as db:
            row = db.execute("SELECT stream_id FROM arrival_stream_identity WHERE singleton=1").fetchone()
            roster = read_roster(db, stream_id)
        if row is None or row[0] != stream_id:
            raise ExternalReplayUnavailable("mailbox and journal ledger do not match")
        shards = tuple((name, _sequence(sequence), device, inode, floor)
                       for name, sequence, device, inode, floor in manifest.shards)
        known_paths = None
        if roster is None:
            if manifest.roster_version is not None:
                raise ExternalReplayUnavailable("durable roster missing")
        else:
            healthy, known = roster
            if not healthy or manifest.roster_version != ROSTER_VERSION:
                raise ExternalReplayUnavailable("durable roster unavailable or downgraded")
            # The independent ledger lists every intent, including a new
            # shard registered after an older mailbox was published. Extra
            # intents are safe, but missing files/unknown published shards
            # must not be silently ignored by a fresh checkpoint.
            known_paths = {name: self._shard_path(name, dev, ino)
                           for name, (dev, ino, _) in known.items()}
            if any(known.get(name) != (dev, ino, floor)
                   for name, _, dev, ino, floor in shards):
                raise ExternalReplayUnavailable("committed shard history changed: published shard does not match durable roster")
        if require_receipt_proof:
            # A generic replay page may include legacy rows, or omit newly
            # registered intents not yet in the owner publication. For gap
            # certification demand exact inventory equality; a transient
            # intent/publication race is an unavailable proof, not a gap.
            if (roster is None or manifest.roster_version != ROSTER_VERSION
                    or set(known_paths) != {entry[0] for entry in shards}):
                raise ExternalReplayUnavailable("complete receipt roster proof unavailable")
            if any(type(floor) is not int or floor > after
                   for _, _, _, _, floor in shards):
                raise ExternalReplayUnavailable("legacy receipt coverage intersects requested suffix")
        current = {name: (sequence, dev, ino, floor) for name, sequence, dev, ino, floor in shards}
        for previous in prior_shards:
            name, sequence, dev, ino = previous[:4]
            floor = previous[4] if len(previous) == 5 else None
            value = current.get(name)
            if (value is None or value[0] < sequence or value[1:3] != (dev, ino)
                    or (floor is not None and value[3] != floor)):
                raise ExternalReplayUnavailable("known committed shard history changed")
        paths = ({name: known_paths[name] for name, _, _, _, _ in shards}
                 if known_paths is not None else
                 {name: self._shard_path(name, dev, ino) for name, _, dev, ino, _ in shards})
        return stream_id, maximum, shards, paths

    @staticmethod
    def _legacy_candidate_keys(db, after: int, through: int, limit: int, deadline: float):
        """Merge bounded index cursors; do not materialize K rows per instrument."""
        if after >= through:
            return
        instruments = db.execute(
            "SELECT instrument FROM source_watermarks WHERE source=? AND timeframe=? LIMIT ?",
            (SOURCE, TIMEFRAME, MAX_INSTRUMENTS_PER_SHARD + 1),
        ).fetchall()
        if not instruments or len(instruments) > MAX_INSTRUMENTS_PER_SHARD:
            raise ExternalReplayUnavailable("missing or excessive shard instrument metadata")
        saw_watermark = False
        best = []
        for offset in range(0, len(instruments), MAX_LEGACY_CURSOR_FANOUT):
            cursors = []
            try:
                for (instrument,) in instruments[offset:offset + MAX_LEGACY_CURSOR_FANOUT]:
                    if monotonic() >= deadline:
                        raise ExternalReplayUnavailable("replay metadata deadline exceeded")
                    row = db.execute(
                        f"SELECT sequence FROM data_catalog INDEXED BY {_INDEX} "
                        "WHERE source=? AND instrument=? AND timeframe=? AND sequence=? LIMIT 1",
                        (SOURCE, instrument, TIMEFRAME, through),
                    ).fetchone()
                    saw_watermark |= row is not None
                    cursors.append(db.execute(
                        f"SELECT sequence,rowid FROM data_catalog INDEXED BY {_INDEX} "
                        "WHERE source=? AND instrument=? AND timeframe=? "
                        "AND sequence>? AND sequence<=? ORDER BY sequence LIMIT ?",
                        (SOURCE, instrument, TIMEFRAME, after, through, limit),
                    ))
                # Step one head per instrument and at most K+1 selected keys
                # per group. Cap active cursors even in large legacy catalogs.
                for seq, rowid in islice(heapq.merge(*cursors), limit):
                    item = (-_sequence(seq), -rowid)
                    if len(best) < limit:
                        heapq.heappush(best, item)
                    elif item > best[0]:
                        heapq.heapreplace(best, item)
            finally:
                for cursor in cursors:
                    cursor.close()
        if not saw_watermark:
            raise ExternalReplayUnavailable("advertised legacy shard commit missing")
        yield from ((seq, rowid, None) for seq, rowid in sorted((-seq, -rowid) for seq, rowid in best))

    @staticmethod
    def _proof_candidate_keys(db, after: int, through: int, floor: int, limit: int):
        """Verify exact committed successors even when global sequences have gaps."""
        names = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE name IN (?,?,?)", (META, RECEIPTS, TRIGGER),
        )}
        if names != {META, RECEIPTS, TRIGGER}:
            raise ExternalReplayUnavailable("missing receipt schema")
        meta = db.execute(f"SELECT legacy_through,tail FROM {META} WHERE singleton=1").fetchone()
        if (meta is None or meta[0] != floor or type(meta[1]) is not int or meta[1] < through):
            raise ExternalReplayUnavailable("receipt coverage does not match owner manifest")
        if through <= floor:
            return
        if db.execute(f"SELECT 1 FROM {RECEIPTS} WHERE sequence=?", (through,)).fetchone() is None:
            raise ExternalReplayUnavailable("advertised receipt tail missing")
        anchor = db.execute(
            f"SELECT COALESCE(MAX(sequence),?) FROM {RECEIPTS} WHERE sequence<=?",
            (floor, max(after, floor)),
        ).fetchone()[0]
        rows = db.execute(
            f"""SELECT r.sequence,r.previous_sequence,d.rowid,r.payload_hash,d.payload_hash
                FROM {RECEIPTS} AS r
                LEFT JOIN data_catalog AS d
                ON d.source=? AND d.instrument=r.instrument AND d.timeframe=?
                   AND d.timestamp_ns=r.timestamp_ns AND d.sequence=r.sequence
                WHERE r.sequence>? AND r.sequence<=?
                ORDER BY r.sequence LIMIT ?""",
            (SOURCE, TIMEFRAME, max(after, floor), through, limit),
        )
        seen = 0
        for sequence, previous, rowid, expected_hash, actual_hash in rows:
            if previous != anchor or rowid is None or expected_hash != actual_hash:
                raise ExternalReplayUnavailable("broken replay receipt chain or missing/changed committed row")
            anchor = sequence
            seen += 1
            yield sequence, rowid, expected_hash
        # If SQLite returned less than the requested suffix, it must have
        # reached the exact advertised committed sequence, not a missing tail.
        if seen < limit and anchor != through:
            raise ExternalReplayUnavailable("receipt chain ended before advertised commit")

    @classmethod
    def _candidate_keys(cls, db, after, through, floor, limit, deadline):
        # Old protocol publications carry no proof marker. Keep them readable,
        # but never claim receipt coverage or downgrade an existing checkpoint.
        if floor is None:
            yield from cls._legacy_candidate_keys(db, after, through, limit, deadline)
            return
        legacy = list(cls._legacy_candidate_keys(db, after, floor, limit, deadline))
        remaining = limit - len(legacy)
        yield from legacy
        # Validate schema/manifest even on a legacy-only page; bounded suffix
        # traversal begins when the legacy prefix has been exhausted.
        if remaining:
            yield from cls._proof_candidate_keys(db, after, through, floor, remaining)

    def page(self, *, after_sequence: int, limit: int = MAX_PAGE,
             expected_stream: str | None = None, prior_shards=()) -> ExternalReplayPage:
        return self._page(after_sequence=after_sequence, limit=limit,
                          expected_stream=expected_stream, prior_shards=prior_shards)

    def proof_page(self, *, after_sequence: int, limit: int = MAX_PAGE,
                   expected_stream: str | None = None, prior_shards=()) -> ReceiptVerifiedReplayPage:
        """Require full suffix receipt coverage and a complete published roster."""
        return self._page(after_sequence=after_sequence, limit=limit,
                          expected_stream=expected_stream, prior_shards=prior_shards,
                          require_receipt_proof=True)

    def _page(self, *, after_sequence: int, limit: int, expected_stream, prior_shards,
              require_receipt_proof=False) -> ExternalReplayPage:
        after = _sequence(after_sequence)
        if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
            raise ValueError(f"page limit must be 1..{MAX_PAGE}")
        deadline = monotonic() + MAX_SQL_SECONDS
        try:
            if require_receipt_proof:
                stream_id, maximum, shards, paths = self._manifest(
                    after, expected_stream, prior_shards, deadline, require_receipt_proof=True)
            else:
                stream_id, maximum, shards, paths = self._manifest(after, expected_stream, prior_shards, deadline)
            # Retain only K+1 keys across ALL shards/instruments. Extra row detects
            # a duplicate sequence at the page boundary before any ack can skip it.
            heap = []
            for name, through, _, _, floor in shards:
                if through <= after:
                    continue
                with _readonly(paths[name], deadline) as db:
                    candidates = (self._proof_candidate_keys(db, after, through, floor, limit + 1)
                                  if require_receipt_proof else
                                  self._candidate_keys(db, after, through, floor, limit + 1, deadline))
                    for seq, rowid, expected_hash in candidates:
                        if require_receipt_proof and expected_hash is None:
                            raise ExternalReplayUnavailable("receipt hash unavailable")
                        seq = _sequence(seq)
                        item = (-seq, name, rowid, expected_hash)
                        if len(heap) < limit + 1:
                            heapq.heappush(heap, item)
                        elif item > heap[0]:
                            heapq.heapreplace(heap, item)
            selected = sorted((-seq, name, rowid, digest) for seq, name, rowid, digest in heap)
            if len({seq for seq, _, _, _ in selected}) != len(selected):
                raise ExternalReplayUnavailable("duplicate global arrival sequence")
            if not selected and maximum > after:
                raise ExternalReplayUnavailable("committed prefix has no readable suffix")
            # A two-pass rowid lookup selects a byte-bounded contiguous prefix
            # before allocating payloads. Only one shard connection is open
            # at a time, regardless of history size or instrument count.
            groups = {}
            for seq, name, rowid, _ in selected[:limit]:
                groups.setdefault(name, []).append((seq, rowid))
            sizes = {}
            for name, keys in groups.items():
                by_rowid = {rowid: seq for seq, rowid in keys}
                if len(by_rowid) != len(keys):
                    raise ExternalReplayUnavailable("duplicate committed row identity")
                # Bounded VALUES drives primary rowid lookups (CROSS JOIN
                # fixes loop order), not one query per record or a full scan.
                # <=MAX_PAGE+2 bound variables including source/timeframe filters.
                requested = ",".join("(?)" for _ in keys)
                with _readonly(paths[name], deadline) as db:
                    rows = db.execute(
                        f"""WITH requested(row_id) AS (VALUES {requested})
                            SELECT d.rowid,d.sequence,length(CAST(d.payload_json AS BLOB))
                            FROM requested CROSS JOIN data_catalog AS d ON d.rowid=requested.row_id
                            WHERE d.source=? AND d.timeframe=?""",
                        (*by_rowid, SOURCE, TIMEFRAME),
                    )
                    for rowid, seq, size in rows:
                        expected = by_rowid.pop(rowid, None)
                        if expected is None or expected != seq or type(size) is not int or size <= 0:
                            raise ExternalReplayUnavailable("missing committed row")
                        sizes[seq] = size
                if by_rowid:
                    raise ExternalReplayUnavailable("missing committed row")
            groups = {}
            consumed_bytes = 0
            prefix = []
            for seq, name, rowid, expected_hash in selected[:limit]:
                size = sizes[seq]
                if size > MAX_ROW_BYTES:
                    if not prefix:
                        raise ExternalReplayUnavailable("oversized committed row")
                    break
                if consumed_bytes + size > MAX_PAGE_BYTES:
                    break
                consumed_bytes += size
                prefix.append(seq)
                groups.setdefault(name, []).append((seq, rowid, expected_hash))
            decoded = {}
            for name, keys in groups.items():
                by_rowid = {rowid: (seq, expected_hash) for seq, rowid, expected_hash in keys}
                # The SQL-side CASE checks the original bounded size before
                # materializing text, even if a row grew between transactions.
                # At most 2*MAX_PAGE+2 parameters (below SQLite's old 999 cap).
                requested = ",".join("(?,?)" for _ in keys)
                params = tuple(value for seq, rowid, _ in keys for value in (rowid, sizes[seq]))
                with _readonly(paths[name], deadline) as db:
                    rows = db.execute(
                        f"""WITH requested(row_id,byte_size) AS (VALUES {requested})
                            SELECT d.rowid,d.instrument,d.timestamp_ns,d.sequence,d.payload_hash,
                                   CASE WHEN length(CAST(d.payload_json AS BLOB))=requested.byte_size
                                        THEN d.payload_json END
                            FROM requested CROSS JOIN data_catalog AS d ON d.rowid=requested.row_id
                            WHERE d.source=? AND d.timeframe=?""",
                        (*params, SOURCE, TIMEFRAME),
                    )
                    for rowid, instrument, timestamp, seq, digest, raw in rows:
                        expected = by_rowid.pop(rowid, None)
                        if expected is None or expected[0] != seq or raw is None:
                            raise ExternalReplayUnavailable("committed row changed during replay")
                        expected_hash = expected[1]
                        if expected_hash is not None and digest != expected_hash:
                            raise ExternalReplayUnavailable("committed row differs from receipt")
                        if sha256(raw.encode()).hexdigest() != digest:
                            raise ExternalReplayUnavailable("committed row checksum mismatch")
                        payload = json.loads(raw)
                        if (not isinstance(payload, dict) or type(payload.get("timestamp_ns")) is not int
                                or payload["timestamp_ns"] != timestamp
                                or payload.get("instrument_type") not in {"index", "future", "option"}):
                            raise ExternalReplayUnavailable("invalid canonical observation")
                        record = MarketDataReplay.to_market_record(
                            HistoricalRecord(SOURCE, instrument, TIMEFRAME, timestamp, payload, seq),
                            include_payload=False,
                        )
                        if record.instrument.value != instrument or record.timestamp_ns != timestamp:
                            raise ExternalReplayUnavailable("committed record identity mismatch")
                        if record.instrument_type not in {InstrumentType.INDEX, InstrumentType.FUTURE, InstrumentType.OPTION}:
                            raise ExternalReplayUnavailable("unsupported shared instrument")
                        decoded[seq] = ExternalObservation(seq, record, extract_preflight_roster(payload))
                if by_rowid:
                    raise ExternalReplayUnavailable("committed row changed during replay")
            observations = [decoded[seq] for seq in prefix]
            # Detect replacements during the read, not just prior to it.
            for name, _, dev, ino, _ in shards:
                self._shard_path(name, dev, ino)
            if monotonic() >= deadline:
                raise ExternalReplayUnavailable("replay read deadline exceeded")
            page_type = ReceiptVerifiedReplayPage if require_receipt_proof else ExternalReplayPage
            return page_type(stream_id, maximum, after, tuple(observations), shards)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, RecursionError, OverflowError, FeedSnapshotUnavailable, ReplayRosterError) as exc:
            raise ExternalReplayUnavailable(f"external replay failed: {type(exc).__name__}") from exc


_CHECKPOINT_APPLICATION_ID = 0x53494350  # SICP, an external consumer checkpoint only


class ExternalConsumerCheckpoint:
    """Private full-sync checkpoint, exclusive process lease, no owner writes."""

    APPLICATION_ID = _CHECKPOINT_APPLICATION_ID

    def _initialize_schema(self, db):
        db.execute(
            "CREATE TABLE checkpoint (singleton INTEGER PRIMARY KEY CHECK(singleton=1),"
            "stream_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>=0),"
            "shards_json TEXT NOT NULL, updated_at_ns INTEGER NOT NULL)"
        )

    def _validate_schema(self, db):
        db.execute("SELECT stream_id, sequence, shards_json, updated_at_ns FROM checkpoint LIMIT 0")

    def __init__(self, directory: str | Path, name: str):
        directory = Path(directory).resolve()
        if not _NAME.fullmatch(name) or not directory.is_dir():
            raise ValueError("consumer requires a safe name and provisioned private directory")
        self.directory = directory
        self._pid = os.getpid()
        self._lock_fd = os.open(directory / (name + ".lock"),
                                os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        self._db = None
        try:
            info = os.fstat(self._lock_fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ExternalReplayUnavailable("unsafe checkpoint lease")
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            path = directory / (name + ".sqlite3")
            # Refuse unrelated existing files BEFORE any write or DDL. New
            # files are private even when a caller has a permissive umask.
            exists = path.exists() or path.is_symlink()
            if exists:
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ExternalReplayUnavailable("unsafe consumer checkpoint destination")
                with _readonly(path, monotonic() + .5) as db:
                    if db.execute("PRAGMA application_id").fetchone()[0] != self.APPLICATION_ID:
                        raise ExternalReplayUnavailable("refusing unrelated checkpoint database")
                    self._validate_schema(db)
            else:
                # Never publish a half-initialized checkpoint if the worker
                # crashes during startup. SQLite schema is created off-path
                # and installed atomically under this consumer's lease.
                fd, temporary = tempfile.mkstemp(prefix=".checkpoint-", suffix=".tmp", dir=directory)
                os.close(fd)
                try:
                    with closing(sqlite3.connect(temporary)) as initial:
                        initial.execute("PRAGMA synchronous=FULL")
                        initial.execute(f"PRAGMA application_id={self.APPLICATION_ID}")
                        initial.execute("BEGIN")
                        self._initialize_schema(initial)
                        initial.commit()
                    os.replace(temporary, path)
                    dirfd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY | os.O_CLOEXEC)
                    try:
                        os.fsync(dirfd)
                    finally:
                        os.close(dirfd)
                finally:
                    Path(temporary).unlink(missing_ok=True)
            self._db = sqlite3.connect(path, timeout=.5)
            self._db.execute("PRAGMA synchronous=FULL")
            if self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise ExternalReplayUnavailable("checkpoint WAL unavailable")
            self._validate_schema(self._db)
            self._db.commit()
        except BaseException:
            self.close()
            raise

    def _connection(self):
        if self._pid != os.getpid() or self._db is None:
            raise ExternalReplayUnavailable("checkpoint not owned by this process")
        return self._db

    def load(self):
        row = self._connection().execute(
            "SELECT stream_id,sequence,shards_json FROM checkpoint WHERE singleton=1"
        ).fetchone()
        if row is None:
            return None, 0, ()
        stream, seq, shards = row
        if not isinstance(stream, str) or len(stream) != 32 or any(c not in "0123456789abcdef" for c in stream):
            raise ExternalReplayUnavailable("invalid checkpoint stream identity")
        if not isinstance(shards, str) or len(shards) > 256 * 1024:
            raise ExternalReplayUnavailable("oversized checkpoint shard history")
        try:
            previous = json.loads(shards)
        except (ValueError, RecursionError) as exc:
            raise ExternalReplayUnavailable("invalid checkpoint shard JSON") from exc
        if not isinstance(previous, list) or len(previous) > 366 or any(
                not isinstance(item, list) or len(item) not in {4, 5} for item in previous):
            raise ExternalReplayUnavailable("invalid checkpoint shard history")
        names = set()
        for entry in previous:
            name, maximum, dev, ino = entry[:4]
            floor = entry[4] if len(entry) == 5 else None
            if (not isinstance(name, str) or name in names or Path(name).name != name
                    or _sequence(maximum) == 0 or type(dev) is not int or dev < 0
                    or type(ino) is not int or ino <= 0
                    or (floor is not None and _sequence(floor) > maximum)):
                raise ExternalReplayUnavailable("invalid checkpoint shard entry")
            names.add(name)
        return stream, _sequence(seq), tuple(tuple(item) for item in previous)

    def _initial_checkpoint_cursor(self):
        """Default consumers must begin at zero; explicit scoped subclasses may pin an origin."""
        return 0

    def _checkpoint_values(self, page: ExternalReplayPage):
        stream, cursor, prior = self.load()
        if stream is None and cursor == 0:
            cursor = _sequence(self._initial_checkpoint_cursor())
        if (stream is not None and stream != page.stream_id) or cursor != page.after_sequence:
            raise ExternalReplayUnavailable("checkpoint ownership or cursor changed")
        if not cursor < page.next_sequence <= page.committed_sequence:
            raise ExternalReplayUnavailable("checkpoint cannot advance beyond delivered prefix")
        sequences = [item.sequence for item in page.observations]
        if not sequences or any(_sequence(seq) <= previous for previous, seq in
                                zip([cursor, *sequences[:-1]], sequences)):
            raise ExternalReplayUnavailable("checkpoint page sequence is not strictly increasing")
        if (not isinstance(page.stream_id, str) or not re.fullmatch(r"[0-9a-f]{32}", page.stream_id)
                or not page.shards or len(page.shards) > 366
                or _sequence(page.committed_sequence) != max(_sequence(entry[1]) for entry in page.shards)):
            raise ExternalReplayUnavailable("invalid checkpoint page manifest")
        current = {entry[0]: entry[1:] for entry in page.shards}
        if len(current) != len(page.shards):
            raise ExternalReplayUnavailable("duplicate checkpoint shard")
        for entry in prior:
            old = entry[1:]
            new = current.get(entry[0])
            if (new is None or new[0] < old[0] or new[1:3] != old[1:3]
                    or (len(old) == 4 and old[3] is not None
                        and (len(new) != 4 or new[3] != old[3]))):
                raise ExternalReplayUnavailable("checkpoint shard history regressed")
        return (page.stream_id, page.next_sequence,
                json.dumps(page.shards, separators=(",", ":")), time_ns())

    @staticmethod
    def _write_checkpoint(db, values):
        db.execute(
            "INSERT INTO checkpoint VALUES(1,?,?,?,?) ON CONFLICT(singleton) DO UPDATE SET "
            "stream_id=excluded.stream_id, sequence=excluded.sequence, shards_json=excluded.shards_json,"
            "updated_at_ns=excluded.updated_at_ns", values,
        )

    def commit(self, page: ExternalReplayPage):
        values = self._checkpoint_values(page)
        db = self._connection()
        with db:
            self._write_checkpoint(db, values)

    def close(self):
        if self._pid != os.getpid():
            # No child may unlock its parent's inherited lease.
            return
        try:
            if self._db is not None:
                self._db.close()
                self._db = None
        finally:
            if self._lock_fd is not None:
                os.close(self._lock_fd)
                self._lock_fd = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class ExternalDurableConsumer:
    """One consumer in its own OS process, at-least-once ordered page delivery."""

    CHECKPOINT_APPLICATION_ID = _CHECKPOINT_APPLICATION_ID

    def __init__(self, reader: ExternalFeedReplayReader, checkpoint: ExternalConsumerCheckpoint,
                 *, page_size: int = 128):
        if type(page_size) is not int or not 1 <= page_size <= MAX_PAGE:
            raise ValueError("invalid consumer page size")
        if checkpoint.APPLICATION_ID != self.CHECKPOINT_APPLICATION_ID:
            raise ExternalReplayUnavailable("consumer and checkpoint modes disagree")
        if checkpoint.directory == reader.base.parent:
            raise ExternalReplayUnavailable("consumer checkpoint requires a separate directory")
        checkpoint._connection()
        self.reader, self.checkpoint, self.page_size = reader, checkpoint, page_size
        self.pages = self.delivered = self.failures = 0
        self.last_error = None
        self.last_committed_sequence = 0
        self.last_checkpoint_sequence = checkpoint.load()[1]
        self.phase = "READY"
        self.last_progress_wall_ns = None
        self.last_read_ms = self.last_handler_ms = self.last_checkpoint_ms = None
        self._cpu_budget: ExternalWorkerCPUBudget | None = None
        self._cpu_demand = 1

    def _load_replay_cursor(self):
        return self.checkpoint.load()

    def _materialize(self, page, handler):
        if handler(page) is not True:
            raise ExternalReplayUnavailable("consumer did not acknowledge durable materialization")
        return None

    def _acknowledge(self, page, materialized):
        self.checkpoint.commit(page)

    def consume_once(self, handler: Callable[[ExternalReplayPage], bool]) -> int:
        self.phase = "READING"
        read_started = monotonic()
        stream, after, shards = self._load_replay_cursor()
        page = self.reader.page(after_sequence=after, limit=self.page_size,
                                expected_stream=stream, prior_shards=shards)
        self.last_read_ms = round((monotonic() - read_started) * 1000, 3)
        self.last_committed_sequence = page.committed_sequence
        if not page.observations:
            self.phase = "CAUGHT_UP"
            self._cpu_demand = 0
            return 0
        # User code runs with NO journal connection, writer lock or owner callback.
        self.phase = "MATERIALIZING"
        started = monotonic()
        materialized = self._materialize(page, handler)
        self.last_handler_ms = round((monotonic() - started) * 1000, 3)
        self.phase = "CHECKPOINTING"
        started = monotonic()
        self._acknowledge(page, materialized)
        self.last_checkpoint_ms = round((monotonic() - started) * 1000, 3)
        self.pages += 1
        self.delivered += len(page.observations)
        self.last_checkpoint_sequence = page.next_sequence
        lag = max(0, page.committed_sequence - page.next_sequence)
        self._cpu_demand = 3 if lag >= 4096 else 2 if lag >= 512 else 1
        self.last_error = None
        self.last_progress_wall_ns = time_ns()
        self.phase = "READY"
        return len(page.observations)

    def run_forever(self, handler, stop, *, poll_seconds: float = .25, status_callback=None,
                    progress_callback=None, cpu_budget_fraction: float | None = None,
                    adaptive_min_cpu_fraction: float | None = None, shared_cpu_client=None):
        """Retry safely and optionally pace process CPU between complete pages."""
        if not .1 <= poll_seconds <= 1:
            raise ValueError("poll interval outside .1..1 second")
        if adaptive_min_cpu_fraction is not None and cpu_budget_fraction is None:
            raise ValueError("adaptive CPU pacing requires a configured maximum")
        if shared_cpu_client is not None and cpu_budget_fraction is None:
            raise ValueError("shared allocation requires a configured CPU ceiling")
        self._cpu_budget = (None if cpu_budget_fraction is None else
                            ExternalWorkerCPUBudget(cpu_budget_fraction, min_fraction=adaptive_min_cpu_fraction,
                                                    shared_client=shared_cpu_client))
        delay = poll_seconds
        next_status = 0.
        while not stop.is_set():
            if shared_cpu_client is not None:
                self._cpu_budget.set_demand(self.cpu_demand())
            pause = self._cpu_budget.delay_seconds() if self._cpu_budget is not None else 0.
            if pause:
                self.phase = "CPU_BUDGET_WAIT"
                stop.wait(pause)
            else:
                try:
                    count = self.consume_once(handler)
                    delay = poll_seconds
                    self.last_error = None
                    if not count:
                        stop.wait(poll_seconds)
                except Exception as exc:
                    self.failures += 1
                    self.phase = "RETRYING"
                    self._cpu_demand = 0
                    self.last_error = type(exc).__name__
                    stop.wait(delay)
                    delay = min(5., delay * 2)
            # A healthy idle/retry loop is alive; a handler that never returns
            # cannot refresh an external OS watchdog. No tick-age condition.
            if progress_callback is not None:
                try:
                    progress_callback()
                except Exception:
                    pass
            if status_callback is not None and monotonic() >= next_status:
                next_status = monotonic() + 10.
                try:
                    status_callback(self.snapshot())
                except Exception:
                    # Diagnostics must not terminate or change checkpoint semantics.
                    pass

    def cpu_demand(self) -> int:
        # Sequence distance is only a coarse demand indicator, never a claim
        # about event counts (identity reservations can leave gaps).
        return self._cpu_demand

    def snapshot(self) -> dict:
        return {
            "delivered_events": self.delivered, "acknowledged_pages": self.pages,
            "failures": self.failures, "last_error": self.last_error,
            "phase": self.phase, "last_progress_wall_ns": self.last_progress_wall_ns,
            "last_read_ms": self.last_read_ms, "last_handler_ms": self.last_handler_ms,
            "last_checkpoint_ms": self.last_checkpoint_ms,
            "checkpoint_sequence": self.last_checkpoint_sequence,
            "committed_sequence": self.last_committed_sequence,
            "sequence_lag": max(0, self.last_committed_sequence - self.last_checkpoint_sequence),
            "cpu_budget": self._cpu_budget.snapshot() if self._cpu_budget is not None else None,
        }
