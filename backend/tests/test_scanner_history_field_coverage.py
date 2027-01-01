import json
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from zoneinfo import ZoneInfo

from app.backtesting.journal_field_coverage import FieldCoverage
from scripts.audit_scanner_history_fields import audit


def payload(kind="future", symbol="NIFTY", side=None):
    return dict(underlying=symbol,instrument_type=kind,ltp=100,
                exchange_timestamp_ns=1,received_at_wall_ns=2,
                bid=99,ask=101,bid_qty=0,ask_qty=0,volume=0,oi=0,
                expiry="2026-12-29" if kind!="index" else None,
                strike=100 if side else None,option_type=side,lot_size=65)


class FieldCoverageTests(unittest.TestCase):
    def test_missing_null_invalid_zero_and_core_gap(self):
        lane=FieldCoverage()
        lane.observe("spot",555,payload("index"))
        lane.observe("future",555,payload())
        changed=payload()
        del changed["bid"]
        changed["oi"]=None
        changed["ask_qty"]=-1
        lane.observe("future",556,changed)
        r=lane.finish(555,557,"2026-12-18")
        future=r["instruments"]["future"]
        self.assertEqual(future["fields"]["bid"]["missing"],1)
        self.assertEqual(future["fields"]["oi"]["null"],1)
        self.assertEqual(future["fields"]["ask_qty"]["invalid"],1)
        self.assertEqual(future["fields"]["volume"]["valid"],2)
        self.assertEqual(r["indices"]["NIFTY"]["core_common_valid_minutes"],1)
        self.assertEqual(r["indices"]["BANKNIFTY"]["raw_core_status"],"MISSING_OR_AMBIGUOUS_CORE_ROSTER")
        self.assertFalse(r["replay_qualified"])

    def test_pair_minutes_are_not_native_iv_or_roster_proof(self):
        lane=FieldCoverage()
        for key,side,minute in (("ce","CE",555),("pe","PE",556),("pe","PE",555)):
            lane.observe(key,minute,payload("option",side=side))
        r=lane.finish(555,557,"2026-12-18")
        idx=r["indices"]["NIFTY"]
        self.assertEqual(idx["observed_ce_pe_by_expiry"]["2026-12-29"]["minutes_with_any_valid_field_pair"],1)
        self.assertFalse(idx["option_roster_verified"])
        self.assertFalse(r["native_iv_receipts_verified"])
        self.assertEqual(len(idx["scanners"]),6)
        self.assertTrue(all(not x["historical_capture_certified"] for x in idx["scanners"].values()))

    def test_next_month_future_after_expiry_and_ambiguous_roster(self):
        lane=FieldCoverage()
        lane.observe("spot",555,payload("index"))
        january=payload()
        january["expiry"]="2027-01-25"
        lane.observe("jan",555,january)
        r=lane.finish(555,556,"2026-12-30")["indices"]["NIFTY"]
        self.assertEqual(r["raw_core_status"],"CORE_FIELDS_OBSERVED_EACH_MINUTE")
        self.assertEqual(r["observed_unexpired_future_tokens"],["jan"])
        self.assertEqual(r["current_month_future_tokens"],[])
        february=payload()
        february["expiry"]="2027-02-23"
        lane.observe("feb",555,february)
        r=lane.finish(555,556,"2026-12-30")["indices"]["NIFTY"]
        self.assertEqual(r["raw_core_status"],"MISSING_OR_AMBIGUOUS_CORE_ROSTER")

    def test_crossed_quote_is_not_complete(self):
        lane=FieldCoverage()
        row=payload()
        row["bid"]=105
        lane.observe("future",555,row)
        result=lane.finish(555,556,"2026-12-18")["instruments"]["future"]
        self.assertEqual(result["crossed_books"],1)
        self.assertEqual(result["all_required_valid_rows"],0)

    def test_detached_sqlite_date_and_hash(self):
        with TemporaryDirectory() as folder:
            path=Path(folder)/"copy.sqlite3"
            stamp=int(datetime(2026,12,18,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
            data=payload()
            data.update(exchange="NFO",segment="NFO",token="1",timestamp_ns=stamp,exchange_timestamp_ns=stamp)
            raw=json.dumps(data)
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE data_catalog(source,timeframe,instrument,timestamp_ns,payload_json,payload_hash)")
                db.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?)",
                           ("shared-index-runner","tick","NFO:NFO:1",stamp,raw,sha256(raw.encode()).hexdigest()))
            r=audit(path,"2026-12-18")
            self.assertTrue(r["row_payload_sha256_verified"])
            self.assertFalse(r["source_archive_manifest_verified"])
            self.assertEqual(r["rows"],1)
            with self.assertRaisesRegex(ValueError,"session"):
                audit(path,"2026-12-17")
            with sqlite3.connect(path) as db:
                db.execute("UPDATE data_catalog SET payload_hash='bad'")
            with self.assertRaisesRegex(ValueError,"SHA256"):
                audit(path,"2026-12-18")


if __name__=="__main__":
    unittest.main()
