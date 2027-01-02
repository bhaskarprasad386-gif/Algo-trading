"""Date-free archive discovery tests; synthetic rows only."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import iv_archive_readiness as m
from app.backtesting.iv_full_day import NS


# Keep this fixture local: pytest may import test modules as package modules
# or via importlib without adding backend/tests to sys.path. This catalog
# needs only ordinary recorded rows, not the evaluator-specific fixture in
# test_iv_full_day. No sibling test imports or production path adjustments.
DAY=date(2000,1,3)
START=m.full.bounds(DAY)[0]
WEEKLY_EXPIRY="2000-01-06"
MONTHLY_EXPIRY="2000-01-27"


def create_catalog_db(path, count):
    with sqlite3.connect(path) as db:
        columns=m.full.OPTION_COLUMNS
        db.execute("CREATE TABLE iv_option_observations ("+",".join(columns)+")")
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        for i in range(count):
            stamp=START+i*60*NS
            db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",stamp,stamp,25900.0))
            for side in ("CE","PE"):
                row=(f"NIFTY-{side}","NIFTY",WEEKLY_EXPIRY,25900.,side,stamp,stamp,stamp,
                     25900.,10.0,"ANGEL_ONE",stamp,99,100,100,1000,stamp,100+i*10,"WS_QUOTE")
                db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",row)


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.iv=self.root/"misleading_2001_01_01.sqlite3"
        create_catalog_db(self.iv, count=3)
        self.future=self.root/"unknown.sqlite3"
        with sqlite3.connect(self.future) as db:
            db.execute("CREATE TABLE data_catalog ("+",".join(m.JOURNAL_COLUMNS)+")")
            for i in range(3):
                stamp=START+i*60*NS
                raw=json.dumps(dict(underlying="NIFTY",instrument_type="future",token="99",
                   exchange="NFO",segment="NFO",expiry=MONTHLY_EXPIRY,timestamp_ns=stamp,
                   received_at_wall_ns=stamp+NS,ltp=25910+i,oi=0,volume=100+i,
                   bid=25909,ask=25911,bid_qty=10,ask_qty=0))
                db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",
                    ("shared-index-runner","tick",i+1,stamp,"NFO:NFO:99",raw,sha256(raw.encode()).hexdigest()))
        self.manifest=self.root/"manifest.json"

    def run_catalog(self, *, deep=False, iv=True, future=True, entries=None, sets=None):
        if entries is None:
            entries=[{"kind":"SQLITE","name":p.name,"sha256":sha256(p.read_bytes()).hexdigest()}
                     for p in (self.iv,self.future)]
        if sets is None:
            sets=[{"id":"research","iv_db":self.iv.name if iv else None,
                   "futures_db":self.future.name if future else None,"native_receipts_db":None}]
        raw=json.dumps({"contract":"iv-archive-readiness-manifest-v1","files":entries,"sets":sets}).encode()
        self.manifest.write_bytes(raw)
        with patch("socket.socket",side_effect=AssertionError("network attempt")):
            return m.catalog(str(self.root),self.manifest.name,sha256(raw).hexdigest(),deep_coverage=deep)

    def test_discovery_from_clock_not_filename_and_no_auto_replay(self):
        before={p.name:sha256(p.read_bytes()).hexdigest() for p in (self.iv,self.future)}
        result=self.run_catalog()
        self.assertIsNone(result["selected_replay_date"])
        self.assertFalse(result["replay_executed"])
        self.assertEqual(result["sets"][0]["observed_dates"],[DAY.isoformat()])
        self.assertEqual(result["sets"][0]["sessions"],[])
        self.assertEqual(result["files"][self.future.name]["status"],"JOURNAL_ONLY_NO_IV_SAMPLED_SCHEMA")
        self.assertEqual(result["files"][self.iv.name]["discovery"]["option"]["sessions"][DAY.isoformat()]["NIFTY"]["raw_covered_minutes"],3)
        self.assertEqual(before,{p.name:sha256(p.read_bytes()).hexdigest() for p in (self.iv,self.future)})

    def test_deep_field_coverage_does_not_use_future_receipt(self):
        result=self.run_catalog(deep=True)
        session=result["sets"][0]["sessions"][0]
        n=session["indices"]["NIFTY"]
        self.assertEqual(n["status"],"PARTIAL_RECONSTRUCTED_COVERAGE")
        self.assertEqual(n["coverage"]["futures_frames"],2)
        fields=n["field_coverage"]["covered_minutes"]
        self.assertEqual(fields["paired_iv_oi_premium_volume"],3)
        self.assertEqual(fields["future_oi"],3)
        self.assertEqual(fields["future_depth"],3)
        self.assertEqual(n["field_coverage"]["missing_ranges"]["future_depth"],[[3,375]])
        self.assertFalse(n["strict_native_receipts_ready"])
        self.assertEqual(session["indices"]["BANKNIFTY"]["status"],"BLOCKED_NO_CAUSAL_SPOT_OR_NATIVE_PAIR")
        self.assertFalse(session["signals_generated"])

    def test_journal_only_does_not_promote_raw_quotes_to_native_iv(self):
        result=self.run_catalog(deep=True,iv=False)
        self.assertEqual(result["sets"][0]["status"],"BLOCKED_SCHEMA")
        self.assertIn("MISSING_IV_DB",result["sets"][0]["schema_blockers"])
        self.assertEqual(result["sets"][0]["sessions"],[])

    def test_missing_native_iv_and_sanitized_fields_not_counted(self):
        with sqlite3.connect(self.iv) as db:
            db.execute("UPDATE iv_option_observations SET iv_source='LOCAL_MODEL',oi=-1,volume=-1,ltp=0,ask=1,bid=2")
        n=self.run_catalog(deep=True,future=False)["sets"][0]["sessions"][0]["indices"]["NIFTY"]
        self.assertEqual(n["status"],"BLOCKED_NO_CAUSAL_SPOT_OR_NATIVE_PAIR")
        self.assertTrue(all(v==0 for v in n["field_coverage"]["covered_minutes"].values()))

    def test_corrupt_journal_hash_fails_closed(self):
        with sqlite3.connect(self.future) as db:
            db.execute("UPDATE data_catalog SET payload_hash='bad'")
        with self.assertRaisesRegex(ValueError,"payload digest"):
            self.run_catalog(deep=True)

    def test_pin_sidecar_duplicate_role_and_budget(self):
        with self.assertRaisesRegex(ValueError,"SHA256 mismatch"):
            self.run_catalog(entries=[{"kind":"SQLITE","name":self.iv.name,"sha256":"0"*64}])
        with self.assertRaisesRegex(ValueError,"distinct detached"):
            self.run_catalog(sets=[{"id":"x","iv_db":self.iv.name,"futures_db":self.iv.name,"native_receipts_db":None}])
        with patch.object(m,"MAX_DISCOVERY_ROWS",1):
            with self.assertRaisesRegex(ValueError,"row budget"):
                self.run_catalog()
        Path(str(self.iv)+"-wal").touch()
        with self.assertRaisesRegex(ValueError,"sidecars"):
            self.run_catalog()

    def test_tape_is_pinned_metadata_not_verified(self):
        tape=self.root/"capture.jsonl"
        tape.write_text("not a validated decision tape\n")
        result=self.run_catalog(entries=[{"kind":"SEALED_TAPE","name":tape.name,
            "sha256":sha256(tape.read_bytes()).hexdigest()}],sets=[])
        self.assertEqual(result["files"][tape.name]["status"],"PINNED_BYTES_ONLY_REQUIRES_ISOLATED_TAPE_PREFLIGHT")

    def test_outside_session_does_not_create_false_date(self):
        with sqlite3.connect(self.iv) as db:
            db.execute("UPDATE iv_option_observations SET sampled_at_ns=? WHERE token='NIFTY-CE'",(START-m.DAY_NS-NS,))
        result=self.run_catalog()
        d=result["files"][self.iv.name]["discovery"]["option"]
        self.assertEqual(d["outside_regular_session_rows"],3)
        self.assertEqual(list(d["sessions"]),[DAY.isoformat()])

    def test_full_minute_coverage_still_not_runtime_parity(self):
        self.iv.unlink()
        create_catalog_db(self.iv,count=375)
        with sqlite3.connect(self.iv) as db:
            db.execute("INSERT INTO iv_spot_observations SELECT 'BANKNIFTY',source_timestamp_ns,received_at_ns,63000 FROM iv_spot_observations WHERE underlying='NIFTY'")
            cols=list(m.full.OPTION_COLUMNS)
            select=[("token || '-BANK'" if c=="token" else "'BANKNIFTY'" if c=="underlying" else
                    repr(MONTHLY_EXPIRY) if c=="expiry" else "63000" if c in ("strike","spot_price") else c) for c in cols]
            db.execute("INSERT INTO iv_option_observations SELECT "+",".join(select)+" FROM iv_option_observations WHERE underlying='NIFTY'")
        # Full coverage requires source and receive in the same minute, including first minute.
        with sqlite3.connect(self.future) as db:
            db.execute("DELETE FROM data_catalog")
            for s in ("NIFTY","BANKNIFTY"):
                token="99" if s=="NIFTY" else "100"
                for i in range(375):
                    t=START+i*60*NS
                    raw=json.dumps(dict(underlying=s,instrument_type="future",token=token,exchange="NFO",
                       segment="NFO",expiry=MONTHLY_EXPIRY,timestamp_ns=t,received_at_wall_ns=t,ltp=25900,oi=2))
                    db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",("shared-index-runner","tick",
                        i+1+(375 if s=="BANKNIFTY" else 0),t,"NFO:NFO:"+token,raw,sha256(raw.encode()).hexdigest()))
        result=self.run_catalog(deep=True)
        session=result["sets"][0]["sessions"][0]
        for s in m.full.SYMBOLS:
            self.assertEqual(session["indices"][s]["status"],"FULL_REGULAR_MINUTE_COVERAGE_RECONSTRUCTED")
            self.assertFalse(session["indices"][s]["strict_native_receipts_ready"])
        self.assertFalse(session["runtime_parity"])
        self.assertFalse(result["replay_executed"])
