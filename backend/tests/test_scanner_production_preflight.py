"""Bounded read-only coverage checks, using temporary synthetic data only."""
from datetime import date, datetime
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from zoneinfo import ZoneInfo

from scripts.scanner_production_preflight import committed_bounds, journal_bounds, native_history


class ScannerProductionPreflightTests(unittest.TestCase):
    def test_indexed_bounds_and_checkpoint_distance_without_reset(self):
        with TemporaryDirectory() as td:
            base=Path(td)/"shared_index_observations.sqlite3"
            day=date(2026,12,24)
            shard=Path(td)/"shared_index_observations_2026_12_24.sqlite3"
            con=sqlite3.connect(shard)
            con.executescript("""
                CREATE TABLE data_catalog(source TEXT,instrument TEXT,timeframe TEXT,sequence INTEGER);
                CREATE INDEX idx_data_catalog_source_instrument_timeframe_sequence
                  ON data_catalog(source,instrument,timeframe,sequence);
                INSERT INTO data_catalog VALUES
                  ('shared-index-runner','A','tick',10),
                  ('shared-index-runner','A','tick',30),
                  ('shared-index-runner','B','tick',40),
                  ('shared-index-runner','B','minute',999),
                  ('foreign','A','tick',5000);
            """)
            con.commit()
            con.close()
            cp=Path(str(base)+".consumer-checkpoints.sqlite3")
            con=sqlite3.connect(cp)
            con.executescript("""
                CREATE TABLE shared_index_consumer_checkpoints(consumer_name TEXT,sequence INTEGER,updated_at_ns INTEGER);
                INSERT INTO shared_index_consumer_checkpoints VALUES('iv-skew-flip-nifty_weekly',20,100);
            """)
            con.commit()
            con.close()
            before=(shard.read_bytes(),cp.read_bytes())
            result=journal_bounds(base,[day])
            self.assertEqual(result["observed_committed_max_sequence"],40)
            self.assertEqual(result["shards"][day.isoformat()]["min_sequence"],10)
            self.assertEqual(result["iv_checkpoints"]["iv-skew-flip-nifty_weekly"]["distance_to_observed_committed_max"],20)
            self.assertFalse(result["cleanup_authorized"])
            self.assertEqual(before,(shard.read_bytes(),cp.read_bytes()))
            # Missing index is unverified, not a fallback scan.
            con=sqlite3.connect(shard)
            con.execute("DROP INDEX idx_data_catalog_source_instrument_timeframe_sequence")
            con.close()
            self.assertEqual(journal_bounds(base,[day])["shards"][day.isoformat()]["status"],"UNVERIFIED")

    def test_native_receipt_digest_and_partial_coverage(self):
        with TemporaryDirectory() as td:
            root=Path(td); day=date(2026,12,24); partition=root/day.isoformat(); partition.mkdir()
            now=int(datetime(2026,12,24,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
            contracts=[{"token":str(i),"expiry":"2026-12-29","strike":25000+i//2*50,
                        "option_type":"CE" if i%2 else "PE"} for i in range(26)]
            obj={"version":1,"source":"ANGEL_ONE_OPTION_GREEKS","scope":"ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING",
                 "iv_unit":"DECIMAL","orders_enabled":False,"authorizes_signals":False,
                 "captured_at_ns":now,"stream":"NIFTY_WEEKLY","expected_contracts":26,
                 "available_contracts":25,
                 "universe":{"underlying":"NIFTY","expiry_type":"WEEKLY","contracts":contracts},
                 "values":[{**x,"underlying":"NIFTY","source":"ANGEL_ONE","captured_at_ns":now,"value":0.12}
                           for x in contracts[:-1]]}
            raw=json.dumps(obj).encode()
            (partition/(sha256(raw).hexdigest()+".json")).write_bytes(raw)
            (partition/("0"*64+".json")).write_bytes(raw)
            output=native_history(root,[day])
            stream=output["days"][day.isoformat()]["streams"]["NIFTY_WEEKLY"]
            self.assertEqual(output["invalid"],1)
            self.assertEqual(stream["captures"],1)
            self.assertEqual(stream["partial_captures"],1)
            self.assertEqual(stream["missing_rows"],1)
            self.assertEqual(stream["complete_roster_captures"],0)
            self.assertEqual(output["status"],"OBSERVED_RECEIPTS_ONLY")
