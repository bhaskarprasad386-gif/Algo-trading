"""Synthetic tests only; never access a real historical trading session."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from app.backtesting import iv_full_day as m

DAY=date(2026,12,11)  # synthetic test clock, not historical market observations
START=m.bounds(DAY)[0]


def create_db(path, count=16, future_spot=False):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE iv_option_observations ("+",".join(m.OPTION_COLUMNS)+")")
        # Explicit INTEGER/REAL affinity is unnecessary; fixtures preserve types.
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        for i in range(count):
            t=START+i*60*m.NS
            db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",t,t+(m.NS if future_spot else 0),25900.0))
            for side in ("CE","PE"):
                qualifies=i==15 and side=="CE"
                row=(f"NIFTY-{side}","NIFTY","2026-12-15",25900.,side,t,t,t,25900.,
                     10.4 if qualifies else 10.0,"ANGEL_ONE",t,104 if qualifies else 99,
                     105 if qualifies else 100,100,900 if qualifies else 1000,t,
                     100+i*10+(100 if qualifies else 0),"WS_QUOTE")
                db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",row)


class ReaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"iv.sqlite"
        create_db(self.path)

    def read(self):
        audit=m.new_audit(("NIFTY",))
        with m.database(self.path) as db:
            rows=list(m.frames(db,DAY,("NIFTY",),audit))
        return rows,audit

    def test_order_native_pairs_and_coverage(self):
        rows,audit=self.read()
        self.assertEqual(len(rows),16)
        self.assertEqual(rows[0]["live_samples"][0]["iv_input"],"BROKER_NATIVE")
        self.assertEqual(audit["indices"]["NIFTY"]["native_pair_frames"],16)
        self.assertTrue(m.coverage_errors(audit,require_futures=True))
        self.assertEqual(rows,self.read()[0])

    def test_future_spot_never_visible(self):
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE iv_spot_observations SET received_at_ns=received_at_ns+?",(m.NS,))
        rows,_=self.read()
        self.assertIsNone(rows[0]["spot"])
        self.assertEqual(rows[1]["spot"]["timestamp_ns"],START)

    def test_missing_iv_not_filled_and_rest_not_promoted(self):
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE iv_option_observations SET iv_source='LOCAL_MODEL' WHERE token='NIFTY-CE'")
            db.execute("UPDATE iv_option_observations SET observation_kind='REST_CAPTURE' WHERE token='NIFTY-PE'")
        rows,audit=self.read()
        self.assertEqual(audit["excluded_non_ws"],16)
        self.assertIsNone(rows[0]["live_samples"][0]["iv"])
        self.assertEqual(audit["indices"]["NIFTY"]["native_pair_frames"],0)

    def test_mixed_expiry_rejected(self):
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE iv_option_observations SET expiry='2026-12-22' WHERE token='NIFTY-PE'")
        with self.assertRaisesRegex(ValueError,"ambiguous historical expiry"):
            self.read()

    def test_sha_and_sidecars(self):
        pin=sha256(self.path.read_bytes()).hexdigest()
        self.assertEqual(m.fingerprint(self.path,pin),m.identity(self.path))
        with self.assertRaisesRegex(ValueError,"SHA256"):
            m.fingerprint(self.path,"0"*64)
        Path(str(self.path)+"-wal").touch()
        with self.assertRaisesRegex(ValueError,"sidecars"):
            m.safe_path(self.path.parent,self.path.name)

    def test_preflight_does_not_execute(self):
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=False,move_bps=None)
        result=m.run_saved(args,self.path,None,("NIFTY",))
        self.assertEqual(result["status"],"PREFLIGHT_ONLY")
        self.assertEqual(result["signals"],[])
        self.assertFalse(result["runtime_parity"])

    def test_partial_does_not_waive_missing_causal_pair_for_selected_indices(self):
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True,move_bps=None)
        result=m.run_saved(args,self.path,None,m.SYMBOLS)
        self.assertEqual(result["execution_readiness"]["status"],"BLOCKED")
        self.assertTrue(any("BANKNIFTY" in x for x in result["execution_readiness"]["fatal_input_blockers"]))
        args.execute=True
        with self.assertRaisesRegex(ValueError,"BANKNIFTY: no reconstructed causal"):
            m.run_saved(args,self.path,None,m.SYMBOLS)
        with sqlite3.connect(self.path) as db:
            db.execute("DELETE FROM iv_spot_observations")
        with self.assertRaisesRegex(ValueError,"NIFTY: no reconstructed causal"):
            m.run_saved(args,self.path,None,("NIFTY",))

    def test_actual_coverage_mismatch_blocks_before_evaluator_import(self):
        args=SimpleNamespace(session=DAY,execute=True,allow_partial=True,move_bps=None,
                             approved_coverage_sha256="0"*64)
        with self.assertRaisesRegex(ValueError,"actual worker coverage differs"):
            m.run_saved(args,self.path,None,("NIFTY",))

    def test_outcomes_censor_gap_and_keep_direction(self):
        event={"underlying":"NIFTY","direction":"BEARISH","decision_ns":START,"reference_spot":100.}
        spots=[{"underlying":"NIFTY","source_timestamp_ns":START+i*m.NS,"price":100-i/10} for i in range(1,61)]
        out=m.elapsed_outcomes([event],spots)[0]["horizons_seconds"]
        self.assertEqual(out["60"]["move_points"],6)
        self.assertEqual(out["180"]["status"],"CENSORED")
        self.assertEqual(m.elapsed_outcomes([event],spots[10:])[0]["horizons_seconds"]["60"]["status"],"CENSORED")

    def test_output_atomic_and_separate(self):
        out=self.path.parent/"results"
        out.mkdir()
        r={"session_date":DAY.isoformat(),"signals":[]}
        target=m.publish(r,out)
        self.assertEqual(json.loads((target/"report.json").read_text()),r)
        self.assertTrue((target/"signals.csv").is_file())
        self.assertFalse(any(x.name.startswith(".iv-replay") for x in out.iterdir()))

    def test_futures_receive_clock_and_hash(self):
        journal=self.path.parent/"journal.sqlite"
        with sqlite3.connect(journal) as db:
            db.execute("CREATE TABLE data_catalog (source,timeframe,sequence,timestamp_ns,instrument,payload_json,payload_hash)")
            for i in range(2):
                t=START+i*m.NS
                p=json.dumps(dict(underlying="NIFTY",instrument_type="future",token="99",exchange="NFO",
                    segment="NFO",expiry="2026-12-29",timestamp_ns=t,received_at_wall_ns=t+m.NS,
                    ltp=25910+i,oi=1000,volume=100+i))
                db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",
                    ("shared-index-runner","tick",i+1,t,"NFO:NFO:99",p,sha256(p.encode()).hexdigest()))
        audit=m.new_audit(("NIFTY",))
        with m.database(journal) as db:
            rows=list(m.futures_rows(db,DAY,("NIFTY",),audit))
        self.assertEqual(rows[0][0],START+m.NS)
        self.assertEqual(rows[1][-1]["price"],25911)
        with sqlite3.connect(journal) as db:
            db.execute("UPDATE data_catalog SET payload_hash='corrupt'")
        with m.database(journal) as db:
            with self.assertRaisesRegex(ValueError,"digest"):
                list(m.futures_rows(db,DAY,("NIFTY",),audit))


# Actual production evaluator test runs in backend CI with its installed deps.
# Local stdlib-only environment runs ReaderTests separately.
def test_reconstructed_samples_generate_native_momentum_signal(tmp_path, monkeypatch):
    path=tmp_path/"synthetic.sqlite"
    create_db(path)
    before=sha256(path.read_bytes()).hexdigest()
    import socket
    def blocked(*args, **kwargs):
        raise AssertionError("offline evaluator attempted network access")
    monkeypatch.setattr(socket,"socket",blocked)
    args=SimpleNamespace(session=DAY,execute=True,allow_partial=True,move_bps=None)
    report=m.run_saved(args,path,None,("NIFTY",))
    assert report["status"]=="PARTIAL_REPLAY"
    assert report["evaluation"]["private_outbox_rows"]==1
    assert report["evaluation"]["telegram_sent"]==0
    assert report["signals"][0]["strategy"]=="IV_VOLUME_MOMENTUM"
    assert report["signals"][0]["direction"]=="BULLISH"
    assert not report["runtime_parity"]
    assert sha256(path.read_bytes()).hexdigest()==before
