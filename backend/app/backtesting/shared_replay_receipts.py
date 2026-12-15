"""Opt-in, transaction-local integrity receipts for the shared tick journal.

Reservation gaps are legitimate. Each committed row records its predecessor
within its daily shard instead of assuming consecutive global sequences.
Existing history is explicitly outside receipt coverage: no backfill or
payload scan during activation. The trigger is installed only for an opted-in
shared journal; once installed, all later shared tick inserts in that shard
maintain the chain, including after rollback to software unaware of receipts.
"""
from __future__ import annotations

import sqlite3

SOURCE = "shared-index-runner"
TIMEFRAME = "tick"
META = "shared_replay_receipt_meta"
RECEIPTS = "shared_replay_receipts"
TRIGGER = "shared_replay_receipt_insert"


def install(db: sqlite3.Connection) -> int:
    """Atomically initialize a new chain at the existing durable high-water mark.

    An incomplete existing receipt schema is corruption, never permission to
    regenerate a proof from unverified rows. No receipt-related write occurs
    until the transaction commits.
    """
    with db:
        db.execute("BEGIN IMMEDIATE")
        names = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE name IN (?,?,?)", (META, RECEIPTS, TRIGGER),
        )}
        if names:
            if names != {META, RECEIPTS, TRIGGER}:
                raise ValueError("incomplete replay receipt schema")
            row = db.execute(f"SELECT legacy_through,tail FROM {META} WHERE singleton=1").fetchone()
            if (row is None or any(type(x) is not int for x in row)
                    or not 0 <= row[0] <= row[1]):
                raise ValueError("invalid replay receipt metadata")
            floor, tail = row
            if tail > floor:
                # Do not rebuild a lower owner watermark after a crash or
                # deletion of the last canonical row. Its independently
                # committed receipt must still identify a real observation.
                row = db.execute(
                    f"""SELECT d.rowid FROM {RECEIPTS} r JOIN data_catalog d
                        ON d.source=? AND d.timeframe=? AND d.instrument=r.instrument
                        AND d.timestamp_ns=r.timestamp_ns AND d.sequence=r.sequence
                        AND d.payload_hash=r.payload_hash WHERE r.sequence=?""",
                    (SOURCE, TIMEFRAME, tail),
                ).fetchone()
                if row is None:
                    raise ValueError("replay receipt or observation tail missing")
            return floor

        # One-time index-only legacy maximum scan, not a payload backfill.
        # Use actual catalog keys, not potentially missing legacy watermarks.
        floor = db.execute(
            "SELECT COALESCE(MAX(sequence),0) FROM data_catalog WHERE source=? AND timeframe=?",
            (SOURCE, TIMEFRAME),
        ).fetchone()[0]
        db.execute(f"""CREATE TABLE {META}(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            legacy_through INTEGER NOT NULL CHECK(legacy_through>=0),
            tail INTEGER NOT NULL CHECK(tail>=legacy_through)
        )""")
        db.execute(f"INSERT INTO {META} VALUES(1,?,?)", (floor, floor))
        db.execute(f"""CREATE TABLE {RECEIPTS}(
            sequence INTEGER PRIMARY KEY CHECK(sequence>0),
            previous_sequence INTEGER NOT NULL CHECK(previous_sequence>=0 AND previous_sequence<sequence),
            instrument TEXT NOT NULL, timestamp_ns INTEGER NOT NULL,
            payload_hash TEXT NOT NULL
        )""")
        db.execute(f"""CREATE TRIGGER {TRIGGER} AFTER INSERT ON data_catalog
            WHEN NEW.source='{SOURCE}' AND NEW.timeframe='{TIMEFRAME}'
            BEGIN
                SELECT CASE WHEN NEW.sequence IS NULL OR NEW.sequence <=
                    (SELECT tail FROM {META} WHERE singleton=1)
                    OR NOT EXISTS(SELECT 1 FROM {META} WHERE singleton=1)
                    THEN RAISE(ABORT,'shared replay receipt sequence regression') END;
                INSERT INTO {RECEIPTS}(sequence,previous_sequence,instrument,timestamp_ns,payload_hash)
                    SELECT NEW.sequence,tail,NEW.instrument,NEW.timestamp_ns,NEW.payload_hash
                    FROM {META} WHERE singleton=1;
                UPDATE {META} SET tail=NEW.sequence WHERE singleton=1;
            END
        """)
        return floor
