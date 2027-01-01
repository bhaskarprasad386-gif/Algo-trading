"""VMI-only cache of the existing, atomically published Shared Runner mailbox.

No SQLite connection to the recorder, no new broker subscription, no callback,
no acknowledgment, and no producer-side change. Gaps are not recovered from the
recorder; this is best-effort research context, not a durable market journal.
"""
from __future__ import annotations

import json
from math import isfinite
from pathlib import Path
import sqlite3
import threading
import time

from app.vmi.contracts import SupportedInstrument, SupportedTimeframe
from app.vmi.data_quality import RecordedTick, SECOND_NS, TIMEFRAME_SECONDS
from app.vmi.indicators import DerivativesMetrics

TAPE_PATH = Path("/run/algo-vptx-feed/tape.json")
MAX_FRAME_BYTES = 2 * 1024 * 1024  # existing publisher's MAX_FEED_BYTES
MAX_FRAME_AGE_MS = 4000
MAX_TICKS_PER_SYMBOL = 100_000
MAX_QUERY_ROWS = 20_000
RETENTION_NS = 7 * 86400 * SECOND_NS
SPOT_KEYS = {"NIFTY": "NSE:NSE:99926000", "BANKNIFTY": "NSE:NSE:99926009"}


class TapeCache:
    def __init__(self, db_path: Path, tape_path: Path = TAPE_PATH):
        self.tape_path = tape_path
        self._lock = threading.Lock()
        self._last_frame = None
        self._latest: dict[str, int] = {}
        self._last_rows = set()
        self._last_prune_ns = 0
        self._db = sqlite3.connect(db_path, timeout=0.25, check_same_thread=False)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.execute("""
            CREATE TABLE IF NOT EXISTS vmi_tape (
                symbol TEXT NOT NULL, exchange_ns INTEGER NOT NULL,
                canonical_ns INTEGER NOT NULL, seq INTEGER NOT NULL,
                price REAL NOT NULL, volume INTEGER,
                PRIMARY KEY(symbol, exchange_ns, canonical_ns, seq)
            ) WITHOUT ROWID
        """)
        self._db.commit()

    def refresh(self, now_ns: int | None = None) -> dict[str, int]:
        """Read one immutable frame and persist only observations actually seen."""
        now = now_ns if now_ns is not None else time.time_ns()
        try:
            with self.tape_path.open("rb") as stream:
                raw = stream.read(MAX_FRAME_BYTES + 1)
            if len(raw) > MAX_FRAME_BYTES:
                return {}
            frame = json.loads(raw)
            if not isinstance(frame, dict):
                return {}
            stamp = frame.get("published_at_ms")
            if (frame.get("version") != 1 or frame.get("source") != "SHARED_INDEX_RUNNER"
                    or frame.get("enabled") is not True or type(stamp) is not int
                    or not 0 <= now // 1_000_000 - stamp <= MAX_FRAME_AGE_MS):
                return {}
            generation = frame.get("generation")
            if not isinstance(generation, str) or not generation:
                return {}
            identity = (generation, stamp)
            if identity == self._last_frame:
                return dict(self._latest)
            rows = []
            latest = {}
            for symbol, key in SPOT_KEYS.items():
                for item in frame["tapes"][symbol]["index"]:
                    if item.get("key") != key:
                        continue
                    exchange_ns = int(item["timestamp_ns"])
                    canonical_ns = int(item["canonical_ns"])
                    seq = int(item["sequence"]) if item.get("sequence") is not None else -1
                    price = float(item["price"])
                    if (not isfinite(price) or price <= 0
                            or not now - RETENTION_NS <= exchange_ns <= now
                            or not now - RETENTION_NS <= canonical_ns <= now):
                        continue
                    # Spot has no genuine traded volume; never fabricate it.
                    rows.append((symbol, exchange_ns, canonical_ns, seq, price, None))
                    latest[symbol] = max(latest.get(symbol, 0), exchange_ns)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
            return {}
        with self._lock, self._db:
            row_set = set(rows)
            new_rows = row_set - self._last_rows
            self._db.executemany("INSERT OR IGNORE INTO vmi_tape VALUES (?,?,?,?,?,?)", new_rows)
            # Prune in the VMI-only store, not on each duplicate frame.
            # In-between growth is bounded by the frame size and poll cadence.
            prune = now - self._last_prune_ns >= 60 * SECOND_NS
            for symbol in SPOT_KEYS if prune else ():
                self._db.execute("DELETE FROM vmi_tape WHERE symbol=? AND exchange_ns<?",
                                 (symbol, now - RETENTION_NS))
                # Indexed boundary; never scans the recorder or holds its WAL.
                boundary = self._db.execute(
                    """SELECT exchange_ns,canonical_ns,seq FROM vmi_tape WHERE symbol=?
                       ORDER BY exchange_ns DESC,canonical_ns DESC,seq DESC LIMIT 1 OFFSET ?""",
                    (symbol, MAX_TICKS_PER_SYMBOL - 1),
                ).fetchone()
                if boundary:
                    self._db.execute(
                        "DELETE FROM vmi_tape WHERE symbol=? AND (exchange_ns,canonical_ns,seq)<(?,?,?)",
                        (symbol, *boundary),
                    )
        self._last_rows = row_set
        if prune:
            self._last_prune_ns = now
        self._last_frame, self._latest = identity, latest
        return dict(latest)

    def load(self, instrument: SupportedInstrument, timeframe: SupportedTimeframe, now_ns: int):
        start = now_ns - min(120 * TIMEFRAME_SECONDS[timeframe.value] * SECOND_NS, RETENTION_NS)
        with self._lock:
            rows = self._db.execute(
                """SELECT exchange_ns,price,volume FROM vmi_tape
                   WHERE symbol=? AND exchange_ns BETWEEN ? AND ?
                   ORDER BY exchange_ns DESC,canonical_ns DESC,seq DESC LIMIT ?""",
                (instrument.value, start, now_ns, MAX_QUERY_ROWS),
            ).fetchall()
        ticks = [RecordedTick(timestamp_ns=ts, price=price, volume=volume,
                              instrument=instrument.value) for ts, price, volume in reversed(rows)]
        # The existing tape has spot/futures but no option-chain observations.
        # Do not claim PCR, IV or OI coverage from missing options.
        return ticks, DerivativesMetrics(available=False, scope="NONE")

    def close(self):
        with self._lock:
            self._db.close()
