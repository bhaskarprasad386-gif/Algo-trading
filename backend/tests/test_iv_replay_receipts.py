"""Synthetic exact receipt and bundle tests; no live credentials or historical archive."""
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from app.backtesting import iv_replay_receipts as receipts
from app.backtesting import iv_full_day as full

DAY=date(2000,1,3)
START=full.bounds(DAY)[0]
EXPIRY="2000-01-06"


def capture(seq=1,stamp=START,value=.10,symbol="NIFTY"):
    kind="WEEKLY" if symbol=="NIFTY" else "MONTHLY"
    contracts=[{"symbol":"SYNTHETIC"+side,"token":side,"exchange":"NFO","expiry":EXPIRY,
                "strike":100.,"option_type":side,"lot_size":1} for side in ("CE","PE")]
    return {"version":1,"scope":"ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING","source":"ANGEL_ONE_OPTION_GREEKS",
        "clock":"LOCAL_RESPONSE_CAPTURE","iv_unit":"DECIMAL","session":"a"*32,"sequence":seq,
        "stream":symbol+"_"+kind,"roster_generation":1,"attempted_at_ns":stamp-1,"captured_at_ns":stamp,
        "universe":{"underlying":symbol,"expiry_type":kind,"expiry":EXPIRY,"spot_exchange":"NSE",
                    "option_exchange":"NFO","strike_step":50.,"atm_strike":100.,"strikes":[100.],"contracts":contracts},
        "expected_contracts":2,"available_contracts":2,"values":[
            {"underlying":symbol,"expiry":EXPIRY,"strike":100.,"option_type":side,"token":side,
             "value":value,"captured_at_ns":stamp,"source":"ANGEL_ONE","change_points":None,"interval_seconds":None}
            for side in ("CE","PE")],"authorizes_signals":False,"orders_enabled":False}


def encode(data):
    raw=json.dumps(data,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")
    return sha256(raw).hexdigest(),raw


def sample(**changes):
    return {"underlying":"NIFTY","expiry":EXPIRY,"strike":100.,"option_type":"CE","token":"CE",
            "iv":10.,"iv_timestamp_ns":START,"sampled_at_ns":START+full.NS,"iv_source":"ANGEL_ONE",
            "iv_input":"BROKER_NATIVE",**changes}


def bundle(path,rows):
    with sqlite3.connect(path) as db:
        db.execute(receipts.BUNDLE_SCHEMA)
        db.executemany("INSERT INTO native_iv_receipts VALUES (?,?)",rows)


def iv_database(path,reference,*,iv=10.,count=3):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+",native_iv_capture_digest)")
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        for i in range(count):
            t=START+i*60*full.NS
            db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",t,t,100.))
            for side in ("CE","PE"):
                row=(side,"NIFTY",EXPIRY,100.,side,t,t,t,100.,iv,"ANGEL_ONE",START,4.,5.,5.,
                     100,START,100+i,"WS_QUOTE",reference)
                db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",row)


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.path=self.root/"receipts.sqlite"
        self.digest,self.raw=encode(capture())
        bundle(self.path,[(self.digest,self.raw)])

    def test_exact_contract_units_and_no_new_age_gate(self):
        with full.database(self.path) as db:
            v=receipts.ReceiptVerifier(db)
            self.assertEqual(v.verify(sample(),self.digest),receipts.VERIFIED)
            self.assertEqual(v.verify(sample(sampled_at_ns=START+7200*full.NS),self.digest),receipts.VERIFIED)
            self.assertEqual(v.verify(sample(),None),receipts.ABSENT_REFERENCE)
            self.assertEqual(v.verify(sample(),"b"*64),receipts.ABSENT_BUNDLE_ENTRY)
        self.assertEqual(sha256(self.raw).hexdigest(),self.digest)

    def test_reject_wrong_token_iv_expiry_and_future_clock(self):
        with full.database(self.path) as db:
            v=receipts.ReceiptVerifier(db)
            for change in ({"token":"PE"},{"iv":.10},{"expiry":"2000-01-27"},{"iv_timestamp_ns":START+1},
                           {"sampled_at_ns":START-1},{"iv_source":"LOCAL_MODEL"},{"underlying":"BANKNIFTY"}):
                with self.subTest(change=change),self.assertRaises(receipts.ReceiptError):
                    v.verify(sample(**change),self.digest)
            with self.assertRaises(receipts.ReceiptError): v.verify(sample(),"invalid")

    def test_payload_mutation_and_noncanonical_json_rejected(self):
        for raw,digest in ((self.raw+b" ",self.digest),(self.raw+b" ",sha256(self.raw+b" ").hexdigest())):
            with self.assertRaises(receipts.ReceiptError): receipts.decode_receipt(raw,digest)
        duplicate=b'{"version":1,"version":1}'
        with self.assertRaises(receipts.ReceiptError): receipts.decode_receipt(duplicate,sha256(duplicate).hexdigest())

    def test_reject_invalid_roster_scope_and_authorization(self):
        for mutate in (lambda x:x.update(stream="NIFTY_MONTHLY"),
                       lambda x:x.update(authorizes_signals=True),
                       lambda x:x["universe"].update(expiry_type="MONTHLY"),
                       lambda x:x["universe"]["contracts"].append(x["universe"]["contracts"][0]),
                       lambda x:x["values"][0].update(value=10.),
                       lambda x:x.update(attempted_at_ns=START+1)):
            item=capture()
            mutate(item)
            digest,raw=encode(item)
            with self.assertRaises(receipts.ReceiptError): receipts.decode_receipt(raw,digest)

    def test_conflicting_digest_for_capture_session_sequence(self):
        second,raw=encode(capture(value=.11))
        with sqlite3.connect(self.path) as db:
            db.execute("INSERT INTO native_iv_receipts VALUES (?,?)",(second,raw))
        with full.database(self.path) as db:
            v=receipts.ReceiptVerifier(db)
            self.assertEqual(v.verify(sample(),self.digest),receipts.VERIFIED)
            with self.assertRaisesRegex(receipts.ReceiptError,"conflicting receipt"):
                v.verify(sample(iv=11.),second)

    def test_corrupt_bundle_row_is_not_missing_or_allowed_partial(self):
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE native_iv_receipts SET payload=?",(self.raw+b" ",))
        path=self.root/"iv.sqlite"; iv_database(path,self.digest)
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True,move_bps=None,require_native_receipts=False)
        with self.assertRaises(receipts.ReceiptError):
            full.run_saved(args,path,None,("NIFTY",),receipt_path=self.path)

    def test_preflight_verified_rows_and_frame_evidence(self):
        path=self.root/"iv.sqlite"; iv_database(path,self.digest)
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=False,move_bps=None,require_native_receipts=True)
        result=full.run_saved(args,path,None,("NIFTY",),receipt_path=self.path)
        p=result["native_receipt_verification"]
        self.assertEqual(p["status"],"ALL_PRESENT_NATIVE_ROWS_VERIFIED")
        self.assertTrue(p["requirements_met"])
        self.assertFalse(p["runtime_parity"])
        self.assertEqual(p["indices"]["NIFTY"]["verified_rows"],6)
        frame_map={}
        audit=full.new_audit(("NIFTY",))
        with full.database(path) as db, full.database(self.path) as rdb:
            frames=list(full.frames(db,DAY,("NIFTY",),audit,receipt_verifier=receipts.ReceiptVerifier(rdb),frame_receipts=frame_map))
        self.assertEqual(frame_map[("NIFTY",START)]["verified_native_rows"],2)
        self.assertNotIn("native_iv_capture_digest",frames[0]["live_samples"][0])
        self.assertEqual(frames[2]["live_samples"][0]["iv"],10.)

    def test_missing_receipts_are_partial_and_strict_refuses_even_allow_partial(self):
        path=self.root/"iv.sqlite"; iv_database(path,"b"*64)
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True,move_bps=None,require_native_receipts=True)
        report=full.run_saved(args,path,None,("NIFTY",),receipt_path=self.path)
        self.assertEqual(report["native_receipt_verification"]["status"],"PARTIAL_RECEIPT_EVIDENCE")
        self.assertEqual(report["native_receipt_verification"]["indices"]["NIFTY"]["missing_bundle_entry_rows"],6)
        args.execute=True
        with self.assertRaisesRegex(ValueError,"strict native receipt verification incomplete"):
            full.run_saved(args,path,None,("NIFTY",),receipt_path=self.path)
        args.execute=False; args.require_native_receipts=False
        legacy=full.run_saved(args,path,None,("NIFTY",))
        self.assertEqual(legacy["native_receipt_verification"]["status"],"UNVERIFIED_NO_BUNDLE")

    def test_persisted_wrong_value_fails_closed(self):
        path=self.root/"iv.sqlite"; iv_database(path,self.digest,iv=11.)
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True,move_bps=None)
        with self.assertRaisesRegex(receipts.ReceiptError,"sample conflicts"):
            full.run_saved(args,path,None,("NIFTY",),receipt_path=self.path)

    def test_bundle_schema_and_size_rejected(self):
        path=self.root/"bad.sqlite"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE native_iv_receipts(digest,payload)")
        with full.database(path) as db:
            with self.assertRaisesRegex(receipts.ReceiptError,"schema"):
                receipts.ReceiptVerifier(db)
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE native_iv_receipts SET payload=zeroblob(?)",(receipts.MAX_RECEIPT_BYTES+1,))
        with full.database(self.path) as db:
            with self.assertRaisesRegex(receipts.ReceiptError,"payload type or size"):
                receipts.ReceiptVerifier(db).verify(sample(),self.digest)

    def test_pack_exact_detached_bytes_and_no_overwrite(self):
        import importlib.util
        script=Path(full.__file__).resolve().parents[2]/"scripts"/"build_iv_replay_receipt_bundle.py"
        spec=importlib.util.spec_from_file_location("test_receipt_bundle_pack",script)
        module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
        source=self.root/"source"; source.mkdir()
        dest=self.root/"destination"; dest.mkdir()
        file=source/(self.digest+".json"); file.write_bytes(self.raw)
        output=dest/"bundle.sqlite"
        meta=module.pack(source,output)
        self.assertEqual(meta["sha256"],sha256(output.read_bytes()).hexdigest())
        with full.database(output) as db:
            self.assertEqual(db.execute("SELECT payload FROM native_iv_receipts").fetchone()[0],self.raw)
        with self.assertRaises(ValueError): module.pack(source,output)
        self.assertEqual(file.read_bytes(),self.raw)


def test_production_receipt_encoding_and_verifier_compatibility(tmp_path):
    """Backend dependency-enabled CI cross-check against actual production contract."""
    from app.scanner.iv_skew_flip.native_iv_capture import encode_capture,verify_native_sample_receipt
    from app.scanner.iv_skew_flip.universe import ResolvedOptionUniverse,ResolvedOptionContract
    from app.scanner.iv_skew_flip.broker_iv import BrokerIVValue
    contracts=tuple(ResolvedOptionContract("SYNTHETIC"+side,side,"NFO",EXPIRY,100.,side,1) for side in ("CE","PE"))
    universe=ResolvedOptionUniverse("NIFTY","WEEKLY",EXPIRY,"NSE","NFO",50.,100.,(100.,),contracts)
    values=tuple(BrokerIVValue("NIFTY",EXPIRY,100.,side,side,.1,START) for side in ("CE","PE"))
    raw=encode_capture("a"*32,1,"NIFTY_WEEKLY",1,universe,START-1,START,values)
    digest=sha256(raw).hexdigest()
    source=SimpleNamespace(**sample(),native_iv_capture_digest=digest)
    store=SimpleNamespace(read=lambda key:json.loads(raw))
    assert verify_native_sample_receipt(source,store)["digest"]==digest
    path=tmp_path/"exact.sqlite"
    bundle(path,[(digest,raw)])
    with full.database(path) as db:
        assert receipts.ReceiptVerifier(db).verify(sample(),digest)==receipts.VERIFIED
