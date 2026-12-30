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

    def test_daily_rotated_roster_is_not_limited_to_live_instrument_count(self):
        import time
        from unittest.mock import patch

        with TemporaryDirectory() as td:
            base=Path(td)/"shared_index_observations.sqlite3"
            day=date(2026,12,29)
            shard=Path(td)/"shared_index_observations_2026_12_29.sqlite3"
            with sqlite3.connect(shard) as con:
                con.executescript("""
                    CREATE TABLE data_catalog(source TEXT,instrument TEXT,timeframe TEXT,sequence INTEGER);
                    CREATE INDEX idx_data_catalog_source_instrument_timeframe_sequence
                      ON data_catalog(source,instrument,timeframe,sequence);
                """)
                # A single trading day can contain multiple 52-token universes.
                con.executemany("INSERT INTO data_catalog VALUES(?,?,?,?)",
                                [("shared-index-runner",f"NFO:NFO:{i:04d}","tick",i)
                                 for i in range(1,257)])
            before=shard.read_bytes()
            # Entire day is seekable, including a day above the old 128 limit.
            full=committed_bounds(shard,time.monotonic()+2)
            self.assertEqual((full["status"],full["instruments"],full["max_sequence"]),
                             ("INDEXED_BOUNDS",256,256))
            # Exact scan-limit roster must not be called truncated.
            with patch("scripts.scanner_production_preflight.MAX_INSTRUMENTS",256):
                self.assertTrue(committed_bounds(shard,time.monotonic()+2)["instrument_inventory_complete"])
            # An incomplete prefix must not authorize a maximum/checkpoint comparison.
            with patch("scripts.scanner_production_preflight.MAX_INSTRUMENTS",128):
                bounds=journal_bounds(base,[day])
                partial=bounds["shards"][day.isoformat()]
                self.assertEqual(partial["reason"],"INSTRUMENT_SCAN_LIMIT")
                self.assertFalse(partial["instrument_inventory_complete"])
                self.assertEqual(partial["observed_partial_max_sequence"],128)
                self.assertIsNone(partial["max_sequence"])
                self.assertIsNone(bounds["observed_committed_max_sequence"])
                self.assertFalse(bounds["all_requested_shards_verified"])
            expired=committed_bounds(shard,time.monotonic()-1)
            self.assertEqual(expired["reason"],"SHARD_TIME_LIMIT")
            self.assertFalse(expired["instrument_inventory_complete"])
            self.assertEqual(before,shard.read_bytes())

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
            samples={}
            output=native_history(root,[day],quote_samples=samples)
            self.assertEqual(len(samples),1)
            self.assertEqual(next(iter(samples.values()))[0],now)
            stream=output["days"][day.isoformat()]["streams"]["NIFTY_WEEKLY"]
            self.assertEqual(output["invalid"],1)
            self.assertEqual(stream["captures"],1)
            self.assertEqual(stream["partial_captures"],1)
            self.assertEqual(stream["missing_rows"],1)
            self.assertEqual(stream["complete_roster_captures"],0)
            self.assertEqual(output["status"],"OBSERVED_RECEIPTS_ONLY")

    def test_native_receipt_pair_samples_require_causal_hashed_exact_quotes(self):
        for primary_key in (False, True):
            with self.subTest(primary_key=primary_key):
                self._assert_native_receipt_pair_samples(primary_key)

    def _assert_native_receipt_pair_samples(self, primary_key):
        from scripts.scanner_production_preflight import sampled_native_quote_evidence
        with TemporaryDirectory() as td:
            base=Path(td)/"shared.sqlite3"
            day=date(2026,12,29)
            shard=base.with_name("shared_2026_12_29.sqlite3")
            stamp=int(datetime(2026,12,29,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
            ce=("1","2026-12-29",25000,"CE")
            pe=("2","2026-12-29",25000,"PE")
            samples={(day,"NIFTY_WEEKLY",3):(stamp,"a"*64,{ce,pe})}
            with sqlite3.connect(shard) as con:
                pk = ", PRIMARY KEY(source,instrument,timeframe,timestamp_ns,sequence)" if primary_key else ""
                con.execute("CREATE TABLE data_catalog(source TEXT,instrument TEXT,timeframe TEXT,"
                            "timestamp_ns INTEGER,sequence INTEGER,payload_json TEXT,payload_hash TEXT"+pk+")")
                if not primary_key:
                    con.execute("CREATE INDEX idx_data_catalog_source_instrument_timeframe_ts "
                                "ON data_catalog(source,instrument,timeframe,timestamp_ns,sequence)")
                def insert(identity, seq, wall, *, source_ts=None, corrupt=False):
                    token,expiry,strike,side=identity
                    source_ts=stamp-100_000_000 if source_ts is None else source_ts
                    row={"timestamp_ns":source_ts,"exchange_timestamp_ns":source_ts,
                         "received_at_wall_ns":wall,"exchange":"NFO","segment":"NFO",
                         "token":token,"underlying":"NIFTY","instrument_type":"option",
                         "expiry":expiry,"strike":strike,"option_type":side,"bid":99,"ask":100}
                    raw=json.dumps(row)
                    con.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?)",
                        ("shared-index-runner","NFO:NFO:"+token,"tick",source_ts,seq,raw,
                         "bad" if corrupt else sha256(raw.encode()).hexdigest()))
                insert(ce,1,stamp-50_000_000)
                insert(pe,2,stamp+1)  # exchange timestamp is earlier, but arrival was after capture
            before=shard.read_bytes()
            r=sampled_native_quote_evidence(base,[day],samples)
            a=r["days"][day.isoformat()]["streams"]["NIFTY_WEEKLY"]
            self.assertEqual(r["days"][day.isoformat()]["timestamp_index"],
                             "COMPOSITE_PRIMARY_KEY" if primary_key else "LEGACY_NAMED_INDEX")
            self.assertEqual((a["native_pairs"],a["pairs_with_causal_quotes"]),(1,0))
            self.assertFalse(r["exact_live_pairing_verified"])
            self.assertFalse(r["signal_validation_completed"])
            self.assertEqual(before,shard.read_bytes())
            with sqlite3.connect(shard) as con:
                insert(pe,3,stamp-30_000_000)
            a=sampled_native_quote_evidence(base,[day],samples)["days"][day.isoformat()]["streams"]["NIFTY_WEEKLY"]
            self.assertEqual(a["pairs_with_causal_quotes"],1)
            with sqlite3.connect(shard) as con:
                insert(pe,4,stamp-10_000_000,corrupt=True)
            r=sampled_native_quote_evidence(base,[day],samples)
            self.assertEqual(r["days"][day.isoformat()]["status"],"UNVERIFIED")
            self.assertEqual(r["days"][day.isoformat()]["streams"]["NIFTY_WEEKLY"]["evaluated_captures"],0)
            self.assertEqual(sampled_native_quote_evidence(base,[day],samples,seconds=0)["status"],"INCOMPLETE_EVIDENCE")

    def test_timestamp_index_rejects_unbounded_or_partial_alternative(self):
        from scripts.scanner_production_preflight import _quote_index, EvidenceUnavailable
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE data_catalog(source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash)")
            db.execute("CREATE INDEX idx_data_catalog_source_timeframe_ts ON data_catalog(source,timeframe,timestamp_ns,instrument,sequence)")
            with self.assertRaisesRegex(EvidenceUnavailable, "EXACT_TIMESTAMP_INDEX_UNAVAILABLE"):
                _quote_index(db)
            db.execute("CREATE INDEX idx_data_catalog_source_instrument_timeframe_ts ON "
                       "data_catalog(source,instrument,timeframe,timestamp_ns,sequence) WHERE timeframe='tick'")
            with self.assertRaisesRegex(EvidenceUnavailable, "EXACT_TIMESTAMP_INDEX_UNAVAILABLE"):
                _quote_index(db)

    def test_prior_oi_exact_identity_comparison_and_rollover_fail_closed(self):
        from scripts.scanner_production_preflight import sampled_previous_oi_evidence
        with TemporaryDirectory() as td:
            base=Path(td)/"shared.sqlite3"
            days=[date(2026,12,29),date(2026,12,30)]
            inventories={}
            files=[]
            for i,day in enumerate(days):
                shard=base.with_name(f"shared_{day:%Y_%m_%d}.sqlite3")
                files.append(shard)
                stamp=int(datetime(day.year,day.month,day.day,15 if i==0 else 9,
                                   29 if i==0 else 16,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
                with sqlite3.connect(shard) as db:
                    db.execute("CREATE TABLE data_catalog(source,instrument,timeframe,timestamp_ns,"
                               "sequence,payload_json,payload_hash,PRIMARY KEY(source,instrument,timeframe,timestamp_ns,sequence))")
                    def insert(token,symbol,expiry,oi,side=None,strike=None,late=False):
                        kind="option" if side else "future"
                        row={"timestamp_ns":stamp,"exchange_timestamp_ns":stamp,"received_at_wall_ns":
                             stamp+600_000_000_000 if late else stamp+1,"exchange":"NFO","segment":"NFO",
                             "token":token,"underlying":symbol,"instrument_type":kind,"expiry":expiry,
                             "oi":oi,"option_type":side,"strike":strike}
                        raw=json.dumps(row)
                        db.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?)",
                                   ("shared-index-runner","NFO:NFO:"+token,"tick",stamp,1,raw,sha256(raw.encode()).hexdigest()))
                    insert("11","NIFTY","2027-01-25",100+i*20)
                    insert(str(20+i),"BANKNIFTY","2026-12-29" if not i else "2027-01-25",200+i*5)
                    insert("31","NIFTY","2027-01-05",30+i*10,"CE",25000)
                    insert("32","NIFTY","2027-01-05",40+i*20,"PE",25000,late=bool(i))
                    inventories[day]=tuple("NFO:NFO:"+t for t in ("11",str(20+i),"31","32"))
            before=[f.read_bytes() for f in files]
            r=sampled_previous_oi_evidence(base,inventories)
            cmp=r["pairs"]["2026-12-30"]["symbols"]
            self.assertEqual(cmp["NIFTY"]["future"]["observed_delta"],20)
            self.assertEqual(cmp["NIFTY"]["option"]["exact_contract_matches"],1)
            self.assertEqual(cmp["BANKNIFTY"]["future"]["comparison_status"],"UNAVAILABLE_OR_AMBIGUOUS")
            self.assertNotIn("observed_delta",cmp["BANKNIFTY"]["future"])
            self.assertFalse(r["official_eod_verified"])
            self.assertFalse(r["signal_validation_completed"])
            self.assertEqual(before,[f.read_bytes() for f in files])
            self.assertEqual(sampled_previous_oi_evidence(base,inventories,seconds=0)["status"],"INCOMPLETE_EVIDENCE")

    def test_live_status_reads_nested_runtime_and_distinguishes_absent_runtime(self):
        from unittest.mock import patch
        from scripts.scanner_production_preflight import live_status

        envelope = {
            "status": "ok", "orders_enabled": False, "runner_status": "RUNNING",
            "runtime": {
                "status": "RUNNING", "orders_enabled": False, "telegram_configured": True,
                "telegram_delivery": {"status": "READY", "worker_alive": True, "token": "must-not-leak"},
                "option_chains": {
                    "NIFTY_WEEKLY": {"enabled": True, "status": "LIVE", "universe_tokens": 26,
                                     "sampler": {"iv_live_count": 26}, "option_feed": {}},
                    "BANKNIFTY_MONTHLY": {"enabled": True, "status": "LIVE", "universe_tokens": 22},
                },
                "early_entry_alerts_by_underlying": {"NIFTY": {"state": "READY", "signals_allowed": True}},
            },
        }
        with patch("scripts.scanner_production_preflight.api",
                   side_effect=lambda path: envelope if "iv-skew-flip" in path else {}):
            result = live_status()["iv"]
            self.assertTrue(result["runtime_present"])
            self.assertEqual(result["runtime_status"], "RUNNING")
            self.assertTrue(result["telegram"]["worker_alive"])
            self.assertEqual(result["chains"]["NIFTY_WEEKLY"]["sampler"]["iv_live_count"], 26)
            self.assertEqual(result["chains"]["BANKNIFTY_MONTHLY"]["universe_tokens"], 22)
            self.assertTrue(result["alerts"]["NIFTY"]["signals_allowed"])
            self.assertNotIn("must-not-leak", json.dumps(result))
            envelope["runtime"] = None
            envelope["runner_status"] = "SHARED_RUNNER_DISCONNECTED"
            result = live_status()["iv"]
            self.assertFalse(result["runtime_present"])
            self.assertEqual(result["runner_status"], "SHARED_RUNNER_DISCONNECTED")
            self.assertIsNone(result["runtime_status"])
            self.assertEqual(result["chains"], {})
            self.assertEqual(result["telegram"], {})
