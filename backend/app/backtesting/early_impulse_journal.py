"""Stream a detached, single-session Shared Runner export in admission order."""
from contextlib import ExitStack, closing
from datetime import datetime
from hashlib import sha256
from heapq import merge
import json
import sqlite3

from .early_impulse_recorded_bridge import replay_recorded_early_impulse_segment
from .historical_catalog import HistoricalRecord
from .trading_calendar import MARKET_TZ

_SOURCE = "shared-index-runner"
_MAX_PAYLOAD = 128 * 1024
_QUERY = """
SELECT sequence, instrument, timestamp_ns,
       CASE WHEN length(CAST(payload_json AS BLOB)) <= ? THEN payload_json END,
       payload_hash
FROM data_catalog WHERE source=? AND timeframe='tick'
ORDER BY sequence LIMIT ?
"""


def _records(paths, session, limit, audit, required):
    with ExitStack() as stack:
        cursors = []
        for path in paths:
            db = stack.enter_context(closing(sqlite3.connect(
                path.as_uri() + "?mode=ro&immutable=1", uri=True)))
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA cache_size=-1024")
            cursors.append(db.execute(_QUERY, (_MAX_PAYLOAD, _SOURCE, limit + 1)))

        # Keep unselected instruments, including options. Filtering here would
        # manufacture discontinuities and reset the native runner's state.
        previous = 0
        seen = set()
        for seq, key, stamp, raw, digest in merge(
                *cursors, key=lambda row: row[0] if type(row[0]) is int else -1):
            if audit["rows"] >= limit:
                raise ValueError("journal row limit exceeded")
            if type(seq) is not int or seq <= previous:
                raise ValueError("invalid or duplicate durable sequence")
            if (type(stamp) is not int or stamp <= 0 or
                    datetime.fromtimestamp(stamp // 10**9, MARKET_TZ).date().isoformat() != session):
                raise ValueError("journal timestamp outside manifest session")
            if not isinstance(raw, str) or sha256(raw.encode()).hexdigest() != digest:
                raise ValueError("journal payload hash mismatch or oversized payload")
            payload = json.loads(raw)
            if (not isinstance(payload, dict) or type(payload.get("timestamp_ns")) is not int
                    or payload["timestamp_ns"] != stamp or not isinstance(key, str)
                    or not key.strip()):
                raise ValueError("invalid journal identity")
            if previous:
                audit["missing_sequences"] += seq - previous - 1
            else:
                audit["first_sequence"] = seq
            previous = audit["last_sequence"] = seq
            audit["rows"] += 1
            if key in required:
                seen.add(key)
            yield HistoricalRecord(_SOURCE, key, "tick", stamp, payload, seq)
        if not previous or seen != required:
            raise ValueError("missing required segment instruments")


def replay_segment(paths, session, segment, max_rows):
    """Called after manifest and shard verification by the archive router."""
    if type(max_rows) is not int or not 1 <= max_rows <= 2_000_000:
        raise ValueError("invalid journal row limit")
    from app.scanner.short_covering_long_unwinding.replay_journal import detached_paths

    audit = {"rows": 0, "missing_sequences": 0, "roles": dict(segment.roles)}
    required = set(segment.roles)
    if segment.option_pair is not None:
        required.update(segment.option_pair.get(k) for k in ("ce_key", "pe_key"))
    with closing(_records(detached_paths(paths), session, max_rows, audit, required)) as rows:
        report = replay_recorded_early_impulse_segment(
            rows, segment, verified_archive=True, max_records=max_rows)
        if next(rows, None) is not None:
            raise ValueError("incomplete journal consumption")
    return {**report, "journal_audit": audit}
