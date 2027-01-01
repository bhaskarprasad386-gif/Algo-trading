"""Read exact historical allocator floors without writable catalog bootstrap."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from time import monotonic

# Existing shards are provisioned only by explicit offline maintenance.
# The isolated parent's absolute startup deadline remains the hard limit.
_LOG = logging.getLogger(__name__)
_SEQUENCE_INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"
_FAST_SEQUENCE_INDEX = "idx_data_catalog_source_timeframe_sequence"
FAST_SEQUENCE_INDEX_SQL = (
    f"CREATE INDEX {_FAST_SEQUENCE_INDEX} "
    "ON data_catalog(source,timeframe,sequence)"
)
_RECEIVE_INDEX = "sqlite_autoindex_callback_observation_identity_1"
RECEIVE_FLOOR_INDEX = "idx_callback_receive_identity_floor"
RECEIVE_FLOOR_INDEX_SQL = (
    f"CREATE INDEX {RECEIVE_FLOOR_INDEX} "
    "ON callback_observation_identity(receive_identity_ns)"
)


def has_receive_floor_index(connection: sqlite3.Connection) -> bool:
    """Only a complete, single-column non-partial B-tree qualifies."""
    return _complete_index(connection, "callback_observation_identity",
                           RECEIVE_FLOOR_INDEX, ("receive_identity_ns",))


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
    floor uses a single-column full index seek when provisioned. Unindexed
    legacy/restored shards still use exact aggregates within the parent's
    absolute startup budget; never create indexes here or return partial floors.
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
            sequence_started = monotonic()
            instrument_not_null = any(
                row[1] == "instrument" and row[3] for row in connection.execute("PRAGMA table_info(data_catalog)")
            )
            if _complete_index(
                connection, "data_catalog", _FAST_SEQUENCE_INDEX,
                ("source", "timeframe", "sequence"),
            ):
                # The rightmost sequence column makes MAX an indexed endpoint
                # lookup. Never assume this optional offline-provisioned index exists.
                row = connection.execute(
                    f"SELECT COALESCE(MAX(sequence),0) FROM data_catalog INDEXED BY {_FAST_SEQUENCE_INDEX} "
                    "WHERE source=? AND timeframe=?",
                    (source, timeframe),
                ).fetchone()
                strategy = "source_timeframe_sequence_index"
            elif instrument_not_null and _complete_index(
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
                strategy = "per_instrument_index"
            else:
                row = connection.execute(
                    "SELECT COALESCE(MAX(sequence),0) FROM data_catalog WHERE source=? AND timeframe=?",
                    (source, timeframe),
                ).fetchone()
                strategy = "exact_aggregate_fallback"
            sequence = int(row[0] or 0)
            _LOG.warning(
                "Recorder startup: sequence floor from %s in %.3fs (sequence=%s, strategy=%s)",
                path.name, monotonic() - sequence_started, sequence, strategy,
            )
        if "callback_observation_identity" in tables:
            receive_started = monotonic()
            indexed = has_receive_floor_index(connection)
            if indexed:
                # MAX on the leading (and only) index column is a B-tree
                # endpoint lookup, including committed WAL changes.
                hint = f" INDEXED BY {RECEIVE_FLOOR_INDEX}"
            elif _complete_index(connection, "callback_observation_identity", _RECEIVE_INDEX,
                                  ("source", "instrument", "timeframe", "timestamp_ns", "receive_identity_ns")):
                hint = f" INDEXED BY {_RECEIVE_INDEX}"
            else:
                hint = ""
            if not indexed:
                _LOG.warning("Recorder startup: %s lacks receive-floor index; exact legacy scan; "
                             "offline index provisioning recommended", path.name)
            receive = int(connection.execute(
                "SELECT COALESCE(MAX(receive_identity_ns),0) FROM callback_observation_identity" + hint
            ).fetchone()[0] or 0)
            _LOG.warning("Recorder startup: receive floor from %s in %.3fs (indexed=%s)",
                         path.name, monotonic() - receive_started, indexed)
        # Read the opt-in committed maxima from the SAME snapshot as the
        # exact shard floors. Never use them to skip old shards or spool
        # validation: maxima are not proof of a gap-free committed prefix.
        if "recorder_committed_checkpoints" in tables:
            from .recorder_committed_checkpoint import read_committed_checkpoint
            checkpoint = read_committed_checkpoint(
                connection, source=source, timeframe=timeframe,
            )
            if checkpoint is not None:
                checkpoint_sequence, checkpoint_receive = checkpoint
                if checkpoint_sequence > sequence or checkpoint_receive > receive:
                    raise ValueError(
                        f"committed checkpoint exceeds exact durable floors in {path.name}"
                    )
                _LOG.warning(
                    "Recorder startup: checkpoint from %s sequence=%s receive=%s "
                    "verified_against_exact_floors=True skip_historical_scan=False",
                    path.name, checkpoint_sequence, checkpoint_receive,
                )
        _LOG.warning("Recorder startup: allocator floors read from %s in %.3fs", path.name, monotonic() - started)
        return sequence, receive
    finally:
        connection.close()



def audit_durable_sequence_ledger(
    ledger_path: Path, *, source: str, timeframe: str, exact_shard_maximum: int,
) -> dict[str, int | bool]:
    """Read-only restart checkpoint audit; never use a reservation as commit proof.

    The arrival ledger is durable, but its last_sequence includes reservations
    whose event writes may not have committed. This comparison establishes only
    whether the ledger can safely cover an exact shard floor, not whether old
    shards can be skipped. Missing/corrupt ledgers fail closed.
    """
    if not source.strip() or not timeframe.strip() or type(exact_shard_maximum) is not int or exact_shard_maximum < 0:
        raise ValueError("valid source, timeframe and nonnegative shard maximum required")
    connection = sqlite3.connect(ledger_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2.0)
    try:
        connection.execute("PRAGMA query_only=ON")
        row = connection.execute(
            "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
            (source, timeframe),
        ).fetchone()
        reserved = int(row[0]) if row is not None else 0
        if reserved < 0:
            raise ValueError("negative durable reservation watermark")
        return {
            "reserved_sequence": reserved,
            "exact_shard_maximum": exact_shard_maximum,
            "covers_committed_floor": reserved >= exact_shard_maximum,
            "proves_committed_prefix": False,
        }
    finally:
        connection.close()


def inspect_restart_checkpoint(
    ledger_path: Path, *, source: str, timeframe: str,
    exact_shard_maximum: int, committed_checkpoint: int | None = None,
) -> dict[str, int | bool | str]:
    """Fail-closed restart decision for a future verified checkpoint migration.

    A durable reservation floor is not a committed-prefix certificate. Until
    the checkpoint is proven by the same durable write protocol as journal
    commits, the caller must continue the exact startup reconciliation.
    This function never authorizes skipping historical shards.
    """
    ledger = audit_durable_sequence_ledger(
        ledger_path, source=source, timeframe=timeframe,
        exact_shard_maximum=exact_shard_maximum,
    )
    if committed_checkpoint is not None and (
        type(committed_checkpoint) is not int or committed_checkpoint < 0
    ):
        raise ValueError("committed checkpoint must be a nonnegative integer")
    reserved = int(ledger["reserved_sequence"])
    if committed_checkpoint is None:
        reason = "NO_VERIFIED_COMMITTED_CHECKPOINT"
    elif committed_checkpoint > reserved:
        reason = "CHECKPOINT_EXCEEDS_DURABLE_RESERVATION"
    elif committed_checkpoint > exact_shard_maximum:
        reason = "CHECKPOINT_EXCEEDS_EXACT_SHARD_FLOOR"
    elif committed_checkpoint < exact_shard_maximum:
        reason = "CHECKPOINT_BEHIND_EXACT_SHARD_FLOOR"
    else:
        reason = "CHECKPOINT_MATCHES_FLOOR_BUT_COMMIT_PROOF_REQUIRED"
    return {
        **ledger,
        "checkpoint": committed_checkpoint if committed_checkpoint is not None else 0,
        "skip_historical_scan": False,
        "reason": reason,
    }
