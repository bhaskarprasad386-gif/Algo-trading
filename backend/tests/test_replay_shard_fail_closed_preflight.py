"""Regression coverage for durable replay pages and operator inventory audit."""
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.market_data import daily_shard_catalog as shard_module
from scripts.replay_roster_preflight import inspect_replay


def _make_shard(path):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE data_catalog (id INTEGER)")


class TestReplayShardFailClosed(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name) / "observations.sqlite3"
        self.first = self.base.with_name("observations_2026_12_22.sqlite3")
        self.second = self.base.with_name("observations_2026_12_23.sqlite3")
        self.catalog = shard_module.DailyMarketDataShardCatalog(self.base)

    def test_failed_second_open_never_yields_partial_reader_and_closes_first(self):
        _make_shard(self.first)
        _make_shard(self.second)
        real = shard_module.HistoricalCatalog
        opened = []

        def open_catalog(path, **kwargs):
            if Path(path) == self.second:
                raise sqlite3.OperationalError("database is locked")
            catalog = real(path, **kwargs)
            opened.append(catalog)
            return catalog

        with patch.object(shard_module, "HistoricalCatalog", side_effect=open_catalog):
            with self.assertRaises(sqlite3.OperationalError):
                with self.catalog.read_only_view():
                    self.fail("partial replay reader must not be yielded")
        self.assertEqual(len(opened), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            opened[0]._db.execute("SELECT 1")

    def test_schema_missing_is_not_silently_skipped(self):
        _make_shard(self.first)
        with sqlite3.connect(self.second) as db:
            db.execute("CREATE TABLE unrelated (id INTEGER)")
        with self.assertRaisesRegex(RuntimeError, "REPLAY_SHARD_SCHEMA_MISSING"):
            with self.catalog.read_only_view():
                self.fail("incomplete replay snapshot")

    def test_disappearing_previously_opened_shard_blocks_page(self):
        _make_shard(self.first)
        self.catalog._catalogs[self.first] = object()
        self.first.unlink()
        with self.assertRaises(FileNotFoundError):
            with self.catalog.read_only_view():
                self.fail("missing shard was skipped")

    def test_replacement_during_read_invalidates_materialized_page(self):
        _make_shard(self.first)
        replacement = self.base.with_name("replacement.sqlite3")
        _make_shard(replacement)
        with self.assertRaisesRegex(RuntimeError, "REPLAY_SHARD_REPLACED"):
            with self.catalog.read_only_view() as reader:
                self.assertEqual(len(reader._catalogs_for_read()), 1)
                replacement.replace(self.first)

    def test_valid_shards_are_opened_readonly_and_closed(self):
        _make_shard(self.first)
        _make_shard(self.second)
        with self.catalog.read_only_view() as reader:
            opened = reader._catalogs_for_read()
            self.assertEqual(len(opened), 2)
            for catalog in opened:
                self.assertEqual(catalog._db.execute("PRAGMA query_only").fetchone()[0], 1)
        for catalog in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                catalog._db.execute("SELECT 1")


class TestOperatorReplayPreflight(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name) / "observations.sqlite3"
        self.ledger = self.base.with_name("observations_arrival_sequence.sqlite3")
        self.checkpoint = Path(str(self.base) + ".consumer-checkpoints.sqlite3")
        self.first = self.base.with_name("observations_2026_12_22.sqlite3")
        self.second = self.base.with_name("observations_2026_12_23.sqlite3")
        for p in (self.first, self.second):
            _make_shard(p)
        with sqlite3.connect(self.ledger) as db:
            db.executescript("""
                CREATE TABLE arrival_sequence (source TEXT, timeframe TEXT, last_sequence INTEGER);
                INSERT INTO arrival_sequence VALUES ('shared-index-runner', 'tick', 300);
                CREATE TABLE arrival_stream_identity (singleton INTEGER, stream_id TEXT);
                INSERT INTO arrival_stream_identity VALUES (1, 'test-stream');
                CREATE TABLE shared_replay_roster_state (singleton INTEGER, version INTEGER, stream_id TEXT, healthy INTEGER);
                INSERT INTO shared_replay_roster_state VALUES (1, 1, 'test-stream', 1);
                CREATE TABLE shared_replay_shard_roster (name TEXT, device INTEGER, inode INTEGER, proof_floor INTEGER);
                CREATE TABLE shared_replay_verified_archives (shard_name TEXT, state TEXT);
            """)
            for p in (self.first, self.second):
                info = p.stat()
                db.execute("INSERT INTO shared_replay_shard_roster VALUES (?, ?, ?, ?)",
                           (p.name, info.st_dev, info.st_ino, 0))
            db.execute("INSERT INTO shared_replay_verified_archives VALUES (?, ?)",
                       (self.first.name, "COPY_VERIFIED_SOURCE_RETAINED"))
        with sqlite3.connect(self.checkpoint) as db:
            db.execute("CREATE TABLE shared_index_consumer_checkpoints "
                       "(consumer_name TEXT, sequence INTEGER, updated_at_ns INTEGER)")
            db.execute("INSERT INTO shared_index_consumer_checkpoints VALUES ('iv', 100, 123)")

    def test_inventory_match_is_not_cleanup_approval_and_cursor_lag_is_reserved(self):
        before = self.ledger.read_bytes(), self.checkpoint.read_bytes()
        result = inspect_replay(self.base)
        self.assertEqual(result["status"], "INVENTORY_MATCH")
        self.assertEqual(result["consumers"][0]["reserved_sequence_lag"], 200)
        self.assertFalse(result["cleanup_authorized"])
        self.assertEqual(before, (self.ledger.read_bytes(), self.checkpoint.read_bytes()))

    def test_missing_verified_copy_and_replaced_inode_block(self):
        self.first.unlink()
        replacement = self.base.with_name("new.sqlite3")
        _make_shard(replacement)
        replacement.replace(self.second)
        result = inspect_replay(self.base)
        self.assertEqual(result["status"], "BLOCKED")
        self.assertEqual(result["shards"][0]["identity"], "MISSING")
        self.assertEqual(result["shards"][0]["verified_copy_receipts"], 1)
        self.assertEqual(result["shards"][1]["identity"], "REPLACED")
        self.assertFalse(result["cleanup_authorized"])

    def test_poisoned_roster_and_unregistered_file_are_not_repaired(self):
        with sqlite3.connect(self.ledger) as db:
            db.execute("UPDATE shared_replay_roster_state SET healthy=0")
        unregistered = self.base.with_name("observations_2026_12_24.sqlite3")
        _make_shard(unregistered)
        result = inspect_replay(self.base)
        self.assertEqual(result["status"], "BLOCKED")
        self.assertEqual(result["roster_state"], "POISONED")
        self.assertIn(unregistered.name, result["unregistered_shards"])

    def test_missing_metadata_is_never_created(self):
        missing = self.base.with_name("missing.sqlite3")
        result = inspect_replay(missing)
        self.assertEqual(result["status"], "BLOCKED")
        self.assertFalse(missing.with_name("missing_arrival_sequence.sqlite3").exists())
        self.assertFalse(Path(str(missing) + ".consumer-checkpoints.sqlite3").exists())


if __name__ == "__main__":
    unittest.main()
