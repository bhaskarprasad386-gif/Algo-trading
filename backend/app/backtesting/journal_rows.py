"""Stable, bounded fingerprint of exactly the rows exported to research Parquet."""
import hashlib
import json

COLUMNS = ("source", "instrument", "timeframe", "timestamp_ns", "sequence",
           "payload_json", "payload_hash", "ingested_at_ns")
SQL = ("SELECT " + ",".join(COLUMNS) + " FROM data_catalog "
       "WHERE source='shared-index-runner' AND timeframe='tick' "
       "ORDER BY timestamp_ns,instrument,sequence")


def ordered_rows(db):
    if any("TEMP B-TREE" in row[-1] for row in db.execute("EXPLAIN QUERY PLAN " + SQL)):
        raise ValueError("timestamp index required to avoid unbounded SQLite sort")
    return db.execute(SQL)


class RowDigest:
    """Include raw JSON bytes, nulls and multiplicity. Never hash a sample."""
    def __init__(self):
        self.digest = hashlib.sha256(b"journal-rows-v1\0")
        self.previous = None
        self.count = 0

    def add(self, row):
        key = row[3], row[1], row[4]
        if key == self.previous:
            raise ValueError("ambiguous journal order key")
        self.previous = key
        payload = row[5].encode("utf-8")
        header = json.dumps((*row[:5], *row[6:], len(payload)), separators=(",", ":"),
                            allow_nan=False).encode()
        self.digest.update(len(header).to_bytes(8, "big"))
        self.digest.update(header)
        self.digest.update(payload)
        self.count += 1

    def finish(self, expected):
        if not expected or self.count != expected:
            raise ValueError("incomplete journal digest")
        return self.digest.hexdigest()


def remember_rows(state_dir, day, row, details):
    """Private evidence, indexed by the exact source manifest, never a coverage proof."""
    import os
    from pathlib import Path
    import tempfile

    digest = details.get("journal_rows_sha256")
    if not digest or details.get("sqlite_consistent") is not True:
        return
    folder = Path(state_dir) / "journal-row-evidence-v1" / day
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    proof = dict(session=day, manifest=row["manifest_sha256"], remote=row["manifest_remote"],
                 count=details["journal_rows"], digest=digest)
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        path = Path(tmp) / "receipt"
        with path.open("x") as stream:
            json.dump(proof, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(path, folder / (proof["manifest"] + ".json"))


def row_evidence(state_dir, day, row):
    from pathlib import Path
    import re

    key = row["manifest_sha256"]
    if not re.fullmatch("[0-9a-f]{64}", key):
        return None
    path = Path(state_dir) / "journal-row-evidence-v1" / day / (key + ".json")
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4096:
            return None
        proof = json.loads(path.read_bytes())
        if (proof["session"] == day and proof["manifest"] == key
                and proof["remote"] == row["manifest_remote"]
                and proof["count"] == row["declared_records"]
                and re.fullmatch("[0-9a-f]{64}", proof["digest"])):
            return proof["digest"]
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        pass
    return None


def equivalent_choice(state_dir, day, choices):
    """Use the smallest restore only after every tied source has identical row evidence."""
    evidence = {row_evidence(state_dir, day, row) for row in choices}
    if len(evidence) == 1 and None not in evidence:
        return min(choices, key=lambda row: (row["declared_bytes"], row["snapshot_id"]))
    return None
