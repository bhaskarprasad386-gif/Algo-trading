"""Read exact historical allocator floors without writable catalog bootstrap."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from time import monotonic

# This bound applies only to the isolated recorder child. A slow historical
# read must not monopolize startup indefinitely or silently return a partial
# identity floor. The parent continues to own live-feed readiness separately.
MAX_RECEIVE_QUERY_SECONDS = 8.0

_LOG = logging.getLogger(__name__)
_SEQUENCE_INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"
_RECEIVE_INDEX = "sqlite_autoindex_callback_observation_identity_1"


def _complete_index(connection: sqlite3.Connection, table: str, index: str, columns: tuple[str, ...]) -> bool:
    # Only fixed internal SQL identifiers are passed here. A partial index
    # must never be used for the global floor, even if its columns match.
    return (
        any(row[1] == index and not row[4] for row in connection.execute(f"PRAGMA index_list({table})"))
        and tuple(row[2] for row in connection.execute(f"PRAGMA index_info({index})")) == columns
    )


def read_shard_watermarks(path: Path, *, source: str, timeframe: str) -> tuple[int, int]:
    """Return exact maxima, fail closed on corrupt/unreadable historical data.

    On modern schemas, walk the distinct instrument keys by index seeks and
    seek directly to each instrument's largest sequence. The receive identity
    floor is global, so it must still scan the complete narrow covering index.
    Legacy schemas fall back to exact SQL aggregates, never approximate floors.
    """
    started = monotonic()
    _LOG.warning("Recorder startup: reading allocator floors from %s", path.name)
    connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2.0)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        sequence = receive = 0
        if "data_catalog" in tables:
            instrument_not_null = any(
                row[1] == "instrument" and row[3] for row in connection.execute("PRAGMA table_info(data_catalog)")
            )
            if instrument_not_null and _complete_index(
                connection, "data_catalog", _SEQUENCE_INDEX,
                ("source", "instrument", "timeframe", "sequence"),
            ):
                row = connection.execute(f"""
                    WITH RECURSIVE instruments(instrument) AS (
                        SELECT MIN(instrument) FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                        WHERE source=?
                        UNION ALL
                        SELECT (SELECT MIN(instrument) FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                                WHERE source=? AND instrument > instruments.instrument)
                        FROM instruments WHERE instrument IS NOT NULL
                    )
                    SELECT COALESCE(MAX((SELECT MAX(sequence)
                        FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                        WHERE source=? AND instrument=instruments.instrument AND timeframe=?)), 0)
                    FROM instruments WHERE instrument IS NOT NULL
                    """, (source, source, source, timeframe)).fetchone()
            else:
                row = connection.execute(
                    "SELECT COALESCE(MAX(sequence),0) FROM data_catalog WHERE source=? AND timeframe=?",
                    (source, timeframe),
                ).fetchone()
            sequence = int(row[0] or 0)
        if "callback_observation_identity" in tables:
            hint = (
                f" INDEXED BY {_RECEIVE_INDEX}"
                if _complete_index(connection, "callback_observation_identity", _RECEIVE_INDEX,
                                   ("source", "instrument", "timeframe", "timestamp_ns", "receive_identity_ns"))
                else ""
            )
            # A composite identity index can still require a full index walk
            # for global MAX(receive_identity_ns). Abort rather than use an
            # incomplete floor; never substitute time_ns() for persisted IDs.
            receive_started = monotonic()
            timed_out = False

            def _receive_query_progress() -> int:
                nonlocal timed_out
                if monotonic() - receive_started >= MAX_RECEIVE_QUERY_SECONDS:
                    timed_out = True
                    return 1
                return 0

            connection.set_progress_handler(_receive_query_progress, 1000)
            try:
                receive = int(connection.execute(
                    "SELECT COALESCE(MAX(receive_identity_ns),0) FROM callback_observation_identity" + hint
                ).fetchone()[0] or 0)
            except sqlite3.OperationalError as exc:
                if timed_out:
                    raise TimeoutError(
                        f"recorder receive-identity floor exceeded {MAX_RECEIVE_QUERY_SECONDS}s "
                        f"for {path.name}; refusing unsafe partial startup"
                    ) from exc
                raise
            finally:
                connection.set_progress_handler(None, 0)
            _LOG.warning("Recorder startup: receive floor from %s in %.3fs",
                         path.name, monotonic() - receive_started)
        _LOG.warning("Recorder startup: allocator floors read from %s in %.3fs", path.name, monotonic() - started)
        return sequence, receive
    finally:
        connection.close()
