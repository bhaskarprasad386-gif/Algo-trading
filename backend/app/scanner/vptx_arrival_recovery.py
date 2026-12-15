"""VPT-X-only accepted arrival cursors and bounded journal gap recovery.

The live source is still Shared Runner. No calls to its journal object,
writer locks, SQLAlchemy pool, broker or consumer checkpoint store.
Journal evidence is non-actionable and verified against accepted ordinals.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from math import isfinite
from zoneinfo import ZoneInfo

LANES = tuple((s, k) for s in ("NIFTY", "BANKNIFTY") for k in ("index", "future"))
RING_CAPACITY = 512
PAGE_SIZE = 32
ANCHOR_PAGE_SIZE = 128
MAX_PENDING = 24
CONTEXT_COUNT = 180
IST = ZoneInfo("Asia/Kolkata")
JOURNAL_SOURCE = "shared-index-runner"


def identity(row):
    return (row.get("key"), row.get("session"), row.get("canonical_ns") or row.get("timestamp_ns"),
            row.get("received_ns"), row.get("sequence"))


def epoch(row):
    return identity(row)[:2]


def calculable_price(value):
    try:
        return type(value) in (int, float) and isfinite(value) and value > 0
    except OverflowError:
        return False


def invalid_symbols(frame):
    """Validate transport structure only, never age or optional market evidence.

    An invalid lane quarantines its symbol as a unit so neither arrival cursor
    advances until a complete, trustworthy symbol frame arrives. Other symbols
    remain independent. Legacy frames without an arrival table are supported.
    """
    bad = set()
    for name, capacity in (("tapes", CONTEXT_COUNT), ("arrivals", RING_CAPACITY)):
        table = frame.get(name, {})
        if not isinstance(table, dict):
            return {symbol for symbol, _ in LANES}
        for symbol, kind in LANES:
            bundle = table.get(symbol, {})
            rows = bundle.get(kind, []) if isinstance(bundle, dict) else None
            if not isinstance(rows, list) or len(rows) > capacity:
                bad.add(symbol)
                continue
            if any(not isinstance(r, dict) or
                   (r.get("key") is not None and not isinstance(r["key"], str)) or
                   (r.get("session") is not None and not isinstance(r["session"], str)) or
                   any(r.get(k) is not None and type(r[k]) is not int
                       for k in ("timestamp_ns", "canonical_ns", "received_ns", "sequence"))
                   for r in rows):
                bad.add(symbol)
                continue
            if name == "arrivals" and (
                    any(type(r.get("ordinal")) is not int or r["ordinal"] <= 0 for r in rows)
                    or any(b["ordinal"] != a["ordinal"] + 1 for a, b in zip(rows, rows[1:]))):
                bad.add(symbol)
    return bad


def _compact_payload(key, stamp, payload):
    return {"key": key, "session": payload.get("provider_session_id"),
            "timestamp_ns": payload.get("exchange_timestamp_ns") or stamp,
            "canonical_ns": stamp, "received_ns": payload.get("received_at_wall_ns"),
            "sequence": payload.get("provider_sequence_number"), "price": payload.get("ltp"),
            **{name: payload.get(name) for name in ("bid", "ask", "bid_qty", "ask_qty", "volume", "oi", "expiry")}}


class ReadOnlyJournal:
    """One short indexed query per operation; never construct a writer catalog."""

    def __init__(self, base):
        self.base = Path(base)

    def paths(self):
        base = self.base
        pattern = f"{base.stem}_????_??_??{base.suffix or '.sqlite3'}"
        return tuple(sorted(set(([base] if base.is_file() else []) + list(base.parent.glob(pattern)))))

    def _anchor_paths(self, row):
        date = datetime.fromtimestamp(row["canonical_ns"] / 1e9, IST)
        path = self.base.with_name(f"{self.base.stem}_{date:%Y_%m_%d}{self.base.suffix or '.sqlite3'}")
        return tuple(p for p in (path, self.base) if p.is_file())

    @staticmethod
    def _query(path, statement, args):
        uri = f"{path.resolve().as_uri()}?mode=ro"
        db = sqlite3.connect(uri, uri=True, timeout=.05)
        try:
            db.execute("PRAGMA query_only=ON")
            # Bound unexpected index/schema regressions; retry instead of a
            # long full-table scan. This is I/O protection, not tick-age logic.
            budget = [0]
            def progress():
                budget[0] += 1
                return int(budget[0] > 100)
            db.set_progress_handler(progress, 1000)
            return db.execute(statement, args).fetchall()
        finally:
            db.close()

    def anchor_page(self, row, after_sequence=0):
        """Return (exact anchor, next search cursor) using bounded indexed pages.

        Coarse exchange timestamps can contain more than 128 observations.
        Advance over every full candidate page, not just the initial prefix.
        Use the minimum full-page tail across shards so no unseen candidate
        can be skipped. Exhaustion resets the cursor for a later retry when
        the asynchronously committed journal catches up.
        """
        if type(after_sequence) is not int or after_sequence < 0:
            raise ValueError("invalid anchor search cursor")
        full_tails = []
        for path in self._anchor_paths(row):
            rows = self._query(path, """SELECT sequence, timestamp_ns, payload_json FROM data_catalog
                WHERE source=? AND instrument=? AND timeframe='tick' AND timestamp_ns=?
                AND sequence>? ORDER BY sequence LIMIT ?""",
                (JOURNAL_SOURCE, row["key"], row["canonical_ns"], after_sequence, ANCHOR_PAGE_SIZE))
            prior = after_sequence
            for seq, stamp, raw in rows:
                if type(seq) is not int or seq <= prior:
                    raise ValueError("invalid anchor candidate sequence")
                prior = seq
                if identity(_compact_payload(row["key"], stamp, json.loads(raw))) == identity(row):
                    return seq, 0
            if len(rows) == ANCHOR_PAGE_SIZE:
                full_tails.append(prior)
        return None, min(full_tails, default=0)

    def anchor(self, row):
        # Compatibility for callers requesting only one bounded lookup.
        # Gap recovery retains the continuation cursor between worker cycles.
        return self.anchor_page(row)[0]

    def page(self, path, key, after, through):
        return self._query(path, """SELECT sequence,timestamp_ns,payload_json FROM data_catalog
            WHERE source=? AND instrument=? AND timeframe='tick' AND sequence>? AND sequence<?
            ORDER BY sequence LIMIT ?""", (JOURNAL_SOURCE, key, after, through, PAGE_SIZE))


@dataclass
class Gap:
    lane: tuple[str, str]
    generation: str
    before: dict
    after: dict
    expected: int
    context: list
    lower: int | None = None
    upper: int | None = None
    lower_search_after: int = 0
    upper_search_after: int = 0
    paths: deque = field(default_factory=deque)
    shards: tuple = ()
    page_rows: list = field(default_factory=list)
    page_more: bool = False
    cursor: int = 0
    count: int = 0
    mismatch: bool = False
    last_evidence: dict = field(default_factory=dict)


class ArrivalRecovery:
    def __init__(self, *, epoch_fn=epoch, journal_factory=ReadOnlyJournal, context_count=CONTEXT_COUNT,
                 strict_count=False):
        # Per-consumer policy; defaults preserve the original VPT-X path.
        self.epoch_fn=epoch_fn
        self.journal_factory=journal_factory
        self.context_count=context_count
        self.strict_count=strict_count
        self.generation = None
        self.cursors = {}
        self.context = {}
        self.pending = deque()
        self.gap_lanes = set()
        self.stats = {lane: {"missed": 0, "count_matched": 0, "replayed": 0, "unresolved": 0,
                             "status": "AWAITING_ARRIVALS", "last_ordinal": 0, "delivered": 0,
                             "identity_fenced": 0, "partial_price": 0, "calculation_failed": 0} for lane in LANES}

    def fence(self, generation):
        for job in self.pending:
            self.stats[job.lane]["unresolved"] += job.expected
        self.pending.clear()
        self.cursors.clear()
        self.context.clear()
        self.gap_lanes.clear()
        self.generation = generation
        for stats in self.stats.values():
            stats["status"] = "AWAITING_ARRIVALS"
            stats["last_ordinal"] = 0
            stats.pop("last_recovery_evidence", None)

    def observe(self, frame, *, invalid=None):
        """Return every not-yet-consumed accepted ordinal in the supplied ring."""
        self.gap_lanes.clear()
        if frame.get("source") != "SHARED_INDEX_RUNNER" or not frame.get("enabled") or not frame.get("generation"):
            return {}
        generation = frame["generation"]
        if generation != self.generation:
            self.fence(generation)
        invalid = invalid_symbols(frame) if invalid is None else invalid
        events = {}
        for lane in LANES:
            s, k = lane
            if s in invalid:
                self.stats[lane]["status"] = "INVALID_SHARED_TAPE"
                continue
            rows = frame.get("arrivals", {}).get(s, {}).get(k, [])
            tape = frame.get("tapes", {}).get(s, {}).get(k, [])
            if not rows or not tape:
                continue
            # Whole-symbol transport validation precedes cursor mutation.
            prior = self.cursors.get(lane)
            active = self.epoch_fn(tape[-1])
            if prior is None or prior[0] != active:
                self.cursors[lane] = (active, rows[-1])
                self.context[lane] = tape[-self.context_count:] if self.context_count else []
                self.stats[lane]["status"] = "TRACKING"
                self.stats[lane]["last_ordinal"] = rows[-1]["ordinal"]
                # Existing history is bootstrap context, not new alerts.
                events[lane] = None
                continue
            previous = prior[1]
            new = [r for r in rows if r["ordinal"] > previous["ordinal"]]
            if not new:
                self.stats[lane]["status"] = ("TRACKING" if self.stats[lane]["status"] == "INVALID_SHARED_TAPE"
                                               else self.stats[lane]["status"])
                events[lane] = []
                continue
            missing = new[0]["ordinal"] - previous["ordinal"] - 1
            if missing > 0:
                stats = self.stats[lane]
                stats["missed"] += missing
                self.gap_lanes.add(lane)
                if (self.epoch_fn(previous) == active == self.epoch_fn(new[0]) and active[1]
                        and len(self.pending) < MAX_PENDING and frame.get("journal_path")):
                    self.pending.append(Gap(lane, generation, previous, new[0], missing,
                                            list(self.context.get(lane, ()))))
                    stats["status"] = "RECOVERY_PENDING"
                else:
                    stats["unresolved"] += missing
                    stats["status"] = "GAP_UNRESOLVED"
            matching = [r for r in new if self.epoch_fn(r) == active]
            stats = self.stats[lane]
            if stats["status"] == "INVALID_SHARED_TAPE":
                stats["status"] = "TRACKING"
            stats["delivered"] += len(matching)
            stats["identity_fenced"] += len(new) - len(matching)
            stats["partial_price"] += sum(not calculable_price(r.get("price")) for r in matching)
            stats["last_ordinal"] = new[-1]["ordinal"]
            events[lane] = [{key: value for key, value in r.items() if key != "ordinal"} for r in matching]
            self.cursors[lane] = (active, new[-1])
            self.context[lane] = tape[-self.context_count:] if self.context_count else []
        return events

    def work_one(self, frame, calculate, reconcile):
        """At most one gap stage/page per cycle; run only after live publish."""
        if not self.pending or not frame.get("journal_path"):
            return
        job = self.pending.popleft()
        stats = self.stats[job.lane]
        current = self.cursors.get(job.lane)
        if (job.generation != frame.get("generation") or not current
                or current[0] != self.epoch_fn(job.before) or not frame.get("enabled")):
            stats["unresolved"] += job.expected
            stats["status"] = "GENERATION_OR_CONTRACT_CHANGED"
            return
        retry = True
        try:
            journal = self.journal_factory(frame["journal_path"])
            if job.lower is None:
                page = getattr(journal, "anchor_page", None)
                if callable(page):
                    job.lower, job.lower_search_after = page(job.before, job.lower_search_after)
                else:
                    job.lower = journal.anchor(job.before)
                stats["status"] = "WAITING_FOR_JOURNAL_ANCHOR"
            elif job.upper is None:
                page = getattr(journal, "anchor_page", None)
                if callable(page):
                    job.upper, job.upper_search_after = page(job.after, job.upper_search_after)
                else:
                    job.upper = journal.anchor(job.after)
                if job.upper is not None:
                    if job.upper <= job.lower:
                        raise ValueError("journal anchor sequence regression")
                    # Active anchor shards first; still examine older shards
                    # since delayed records can have earlier source dates.
                    priority = (*journal._anchor_paths(job.before), *journal._anchor_paths(job.after))
                    job.shards = tuple(dict.fromkeys((*priority, *journal.paths())))
                    job.paths = deque(job.shards)
                    job.cursor = job.lower
            elif job.paths:
                self._recover_ordered_page(journal, job, stats, calculate)
                stats["status"] = "RECOVERING"
            else:
                retry = False
                if job.count == job.expected and not job.mismatch:
                    reconcile(job)
                    stats["count_matched"] += job.count
                    stats["status"] = "RECOVERY_COUNT_MATCHED"
                else:
                    stats["unresolved"] += job.expected
                    stats["status"] = "JOURNAL_COUNT_MISMATCH"
                stats["last_recovery_evidence"] = job.last_evidence
        except (OSError, sqlite3.Error):
            stats["status"] = "JOURNAL_RETRY"
        except (ValueError, TypeError, KeyError, OverflowError, AttributeError, RecursionError):
            # Bad journal evidence is not allowed to mutate live candidates.
            stats["unresolved"] += job.expected
            stats["status"] = "JOURNAL_INTEGRITY_ERROR"
            retry = False
        finally:
            if retry:
                self.pending.append(job)

    def _recover_ordered_page(self, journal, job, stats, calculate):
        """Merge the next bounded global sequence page across all shards.

        Each turn makes one indexed read. Keep only the smallest PAGE_SIZE
        candidates, irrespective of source-date shard order. All shards must
        contribute before any candidate is calculated. Full pages are revisited
        from the global cursor, never a per-shard cursor that could skip rows.
        """
        path = job.paths[0]
        rows = journal.page(path, job.before["key"], job.cursor, job.upper)
        if len(rows) > PAGE_SIZE:
            raise ValueError("journal returned oversized recovery page")
        prior = job.cursor
        for sequence, _stamp, _raw in rows:
            if type(sequence) is not int or not prior < sequence < job.upper:
                raise ValueError("invalid recovery page sequence")
            prior = sequence

        merged = sorted((*job.page_rows, *rows), key=lambda entry: entry[0])
        if any(a[0] == b[0] for a, b in zip(merged, merged[1:])):
            raise ValueError("duplicate cross-shard recovery sequence")
        job.page_more = job.page_more or len(rows) == PAGE_SIZE or len(merged) > PAGE_SIZE
        job.page_rows = merged[:PAGE_SIZE]
        job.paths.popleft()
        if job.paths:
            return

        # No calculation on a partial shard scan. A read retry therefore
        # cannot duplicate work already applied to the private recovery state.
        # Callback I/O failures are integrity failures, not retryable reads:
        # a callback may have changed private context before raising.
        for sequence, stamp, raw in job.page_rows:
            row = _compact_payload(job.before["key"], stamp, json.loads(raw))
            job.cursor = sequence
            if self.epoch_fn(row) != self.epoch_fn(job.before):
                job.mismatch = True
                continue
            job.count += 1
            if self.strict_count and job.count > job.expected:
                raise ValueError("journal count already exceeds accepted gap")
            try:
                job.last_evidence = calculate(job, row)
            except (OSError, sqlite3.Error) as exc:
                raise ValueError("recovery calculation failed") from exc
            stats["replayed"] += 1
        job.page_rows.clear()
        if job.page_more:
            job.paths = deque(job.shards)
        job.page_more = False

    def calculation_failed(self, symbol, events):
        for lane in (lane for lane in LANES if lane[0] == symbol):
            count = len(events.get(lane) or ())
            if count:
                self.stats[lane]["calculation_failed"] += count
                self.stats[lane]["status"] = "CALCULATION_FAILED"

    def snapshot(self, symbol):
        return {kind: {**self.stats[(symbol, kind)],
                       "pending": sum(j.expected for j in self.pending if j.lane == (symbol, kind))}
                for kind in ("index", "future")}
