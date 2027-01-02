"""Synthetic compact preparation regression; no real data or live modules."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import iv_archive_readiness as archive
from app.backtesting import iv_full_day as full
import prepare_compact_input as m

DAY = date(2000, 1, 3)
START, END = full.bounds(DAY)


class CompactTests(unittest.TestCase):
    def setUp(self):
        usage = patch.object(m.shutil, "disk_usage", return_value=SimpleNamespace(free=20*1024**3))
        usage.start()
        self.addCleanup(usage.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "sources"
        self.output = self.root / "output"
        self.source.mkdir(mode=0o700)
        self.output.mkdir(mode=0o700)
        self.iv = self.source / "iv-full.sqlite3"
        self.future = self.source / "journal.sqlite3"
        self.columns = full.OPTION_COLUMNS + ("native_iv_capture_digest",)
        with sqlite3.connect(self.iv) as db, sqlite3.connect(self.future) as fdb:
            db.execute("CREATE TABLE iv_option_observations (" + ",".join(self.columns) + ")")
            db.execute("CREATE TABLE iv_spot_observations (" + ",".join(archive.SPOT_COLUMNS) + ")")
            fdb.execute("CREATE TABLE data_catalog (" + ",".join(archive.JOURNAL_COLUMNS) + ")")
            # Include out-of-range, out-of-scope, reconstructed/non-native
            # and duplicate records so projection semantics are testable.
            seq = 0
            for t in (START-full.NS, START, START+60*full.NS, END):
                for symbol in ("NIFTY", "BANKNIFTY", "OTHER"):
                    expiry = "2000-01-06" if symbol == "NIFTY" else "2000-01-27"
                    db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)", (symbol,t,t,10000.))
                    for side in ("CE","PE"):
                        row = (symbol+side,symbol,expiry,10000.,side,t,t,t,10000.,10.,
                               "ANGEL_ONE",t,99.,101.,100.,1000,t,100,"WS_QUOTE","a"*64)
                        sql = "INSERT INTO iv_option_observations VALUES (" + ",".join("?" for _ in row)+")"
                        db.execute(sql, row)
                        if t == START and symbol == "NIFTY" and side == "CE":
                            db.execute(sql, row)
                    seq += 1
                    p = json.dumps({"underlying":symbol,"instrument_type":"future","token":symbol+"F",
                                    "exchange":"NFO","segment":"NFO","expiry":"2000-01-27",
                                    "timestamp_ns":t,"received_at_wall_ns":t,"ltp":10001.,
                                    "oi":1000,"volume":100,"bid":10000,"ask":10002})
                    fdb.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",
                                ("shared-index-runner","tick",seq,t,"NFO:NFO:"+symbol+"F",p,sha256(p.encode()).hexdigest()))
            db.execute("UPDATE iv_option_observations SET iv_source='LOCAL_MODEL' WHERE underlying='NIFTY' AND option_type='PE' AND sampled_at_ns=?", (START+60*full.NS,))
            db.execute("UPDATE iv_option_observations SET observation_kind='REST_CAPTURE' WHERE underlying='BANKNIFTY' AND option_type='PE' AND sampled_at_ns=?", (START+60*full.NS,))
            db.execute("CREATE TABLE credentials (secret)")
            db.execute("INSERT INTO credentials VALUES ('DO_NOT_EXPORT')")
        self.args = {"session":DAY.isoformat(),"iv_db":self.iv.name,"iv_sha256":self.sha(self.iv),
                     "futures_db":self.future.name,"futures_sha256":self.sha(self.future),"index":"BOTH"}

    @staticmethod
    def sha(path):
        return sha256(path.read_bytes()).hexdigest()

    def prepare(self, **kw):
        return m.prepare(str(self.source), str(self.output), **{**self.args, **kw})

    def test_projection_exact_and_reader_coverage_equal(self):
        roles = {"iv_db":self.iv.name, "futures_db":self.future.name, "native_receipts_db":None}
        original = archive.audit_session({x.name:x for x in (self.iv,self.future)},roles,DAY,archive.Budget())
        with patch("socket.socket", side_effect=AssertionError("network attempt")):
            result = self.prepare()
        self.assertEqual(result["coverage"], original)
        self.assertFalse(result["replay_executed"])
        self.assertFalse(result["runtime_parity"])
        self.assertEqual(result["projections"]["iv_option_observations"]["rows"],9)
        self.assertEqual(result["projections"]["iv_spot_observations"]["rows"],4)
        self.assertEqual(result["projections"]["data_catalog"]["rows"],4)
        self.assertTrue(result["coverage"]["coverage_errors"])
        folder = Path(result["directory"])
        for name, info in result["files"].items():
            self.assertEqual(self.sha(folder/name), info["sha256"])
        self.assertEqual(self.sha(folder/"manifest.json"), result["manifest_sha256"])
        self.assertEqual(self.sha(folder/"preparation.json"), result["preparation_sha256"])
        self.assertEqual(self.sha(self.iv), self.args["iv_sha256"])
        self.assertEqual(self.sha(self.future), self.args["futures_sha256"])
        with closing_read(folder/m.IV_NAME) as conn:
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='credentials'").fetchone())
            self.assertEqual(conn.execute("SELECT count(*) FROM iv_option_observations WHERE native_iv_capture_digest=?", ("a"*64,)).fetchone()[0],9)
            self.assertEqual(conn.execute("SELECT count(*) FROM iv_option_observations WHERE iv_source='LOCAL_MODEL'").fetchone()[0],1)
            self.assertEqual(conn.execute("SELECT count(*) FROM iv_option_observations WHERE observation_kind='REST_CAPTURE'").fetchone()[0],1)
        with self.assertRaisesRegex(ValueError, "already published"):
            self.prepare()

    def test_manifest_can_be_read_by_existing_catalog(self):
        result = self.prepare(index="NIFTY")
        report = archive.catalog(result["directory"], "manifest.json", result["manifest_sha256"])
        self.assertEqual(report["sets"][0]["observed_dates"], [DAY.isoformat()])
        self.assertFalse(report["replay_executed"])
        self.assertEqual(result["projections"]["iv_option_observations"]["rows"],5)

    def test_invalid_hash_wal_and_symlink_refused(self):
        with self.assertRaisesRegex(ValueError, "SHA256"):
            self.prepare(iv_sha256="0"*64)
        wal = Path(str(self.iv)+"-wal")
        wal.touch()
        with self.assertRaisesRegex(ValueError, "sidecars"):
            self.prepare()
        wal.unlink()
        wal.symlink_to(self.source / "missing-wal")
        with self.assertRaisesRegex(ValueError, "sidecars"):
            self.prepare()
        wal.unlink()
        alias = self.source/"alias.sqlite"
        alias.symlink_to(self.iv)
        with self.assertRaisesRegex(ValueError, "regular file"):
            self.prepare(iv_db=alias.name)
        self.assertEqual(list(self.output.iterdir()), [])

    def test_raw_journal_not_promoted_to_iv(self):
        with sqlite3.connect(self.iv) as db:
            db.execute("DROP TABLE iv_option_observations")
        with self.assertRaisesRegex(ValueError, "native IV"):
            self.prepare(iv_sha256=self.sha(self.iv))
        self.assertEqual(list(self.output.iterdir()), [])

    def test_bad_journal_digest_blocks_publication(self):
        with sqlite3.connect(self.future) as db:
            db.execute("UPDATE data_catalog SET payload_hash='bad'")
        with self.assertRaisesRegex(ValueError, "digest"):
            self.prepare(futures_sha256=self.sha(self.future))
        self.assertEqual(list(self.output.iterdir()), [])

    def test_budget_and_output_mismatch_fail_closed(self):
        with patch.object(m.full,"MAX_ROWS",1):
            with self.assertRaisesRegex(ValueError, "row bound"):
                self.prepare()
        self.assertEqual(list(self.output.iterdir()), [])
        with patch.object(m,"count_projection",return_value={}):
            with self.assertRaisesRegex(ValueError, "identity mismatch"):
                self.prepare()
        self.assertEqual(list(self.output.iterdir()), [])
        with patch.object(m,"check_space",side_effect=ValueError("disk reserve")):
            with self.assertRaisesRegex(ValueError,"disk reserve"):
                self.prepare()
        self.assertEqual(list(self.output.iterdir()), [])

    def test_production_host_guard(self):
        with patch.object(m.os.path, "lexists", side_effect=lambda name: name == "/srv/iv-replay"):
            with self.assertRaisesRegex(ValueError, "prohibited"):
                m.reject_production_host()
        with patch.object(m.os.path, "lexists", return_value=False):
            m.reject_production_host()

    def test_no_date_selection_or_production_paths(self):
        with self.assertRaises(ValueError):
            self.prepare(session="2027-1-2")
        with self.assertRaisesRegex(ValueError,"NIFTY/BANKNIFTY"):
            self.prepare(index="SENSEX")
        with self.assertRaises(ValueError):
            m.prepare("/opt", str(self.output), **self.args)
        with self.assertRaisesRegex(ValueError,"non-overlapping"):
            m.prepare(str(self.source), str(self.source), **self.args)


class FullDayCompactTests(unittest.TestCase):
    def test_full_synthetic_five_second_session(self):
        from app.backtesting.iv_replay_benchmark import benchmark
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            src=root/"source"
            out=root/"out"
            src.mkdir(mode=0o700)
            out.mkdir(mode=0o700)
            baseline=benchmark(5, src)
            iv=src/"synthetic_iv.sqlite"
            futures=src/"synthetic_futures.sqlite"
            # Fixed small synthetic fixture; test the production disk gate
            # separately so CI tmpfs capacity does not affect this regression.
            with patch.object(m.shutil,"disk_usage",return_value=SimpleNamespace(free=20*1024**3)):
                result=m.prepare(str(src),str(out),session=DAY.isoformat(),index="BOTH",
                                 iv_db=iv.name,iv_sha256=CompactTests.sha(iv),
                                 futures_db=futures.name,futures_sha256=CompactTests.sha(futures))
            for count,table in (("option_rows","iv_option_observations"),
                                ("spot_rows","iv_spot_observations"),("futures_rows","data_catalog")):
                self.assertEqual(result["projections"][table]["rows"],baseline[count])
            self.assertEqual(result["coverage"]["coverage_errors"],[])
            self.assertFalse(result["replay_executed"])
            import prepare_compact_input_plan as handoff
            import prepare_vps_catalog as readiness
            import shutil
            staged = root/"staged"
            staged.mkdir(mode=0o700)
            names = handoff.stage_names(DAY.isoformat())
            exported = Path(result["directory"])
            for role, original in (("iv",m.IV_NAME),("futures",m.FUTURES_NAME),
                                   ("preparation","preparation.json"),("manifest","manifest.json")):
                shutil.copyfile(exported/original, staged/names[role])
                (staged/names[role]).chmod(0o444)
            # Non-root unit fixture verifies real report bytes (including pin
            # matching); real systemd CI enforces the actual root-owner stat.
            def owned_fixture(root, name, limit):
                info = (root/name).stat()
                if not 0 < info.st_size <= limit:
                    raise ValueError("fixture file bound")
                return info
            with patch.object(readiness,"file_metadata",side_effect=owned_fixture),                  patch.object(handoff,"file_metadata",side_effect=owned_fixture):
                plan, evidence = handoff.compile_plan([(DAY.isoformat(), result["preparation_sha256"])],
                                                       today=date(2000,1,4), root=staged)
            for role, original in (("iv",m.IV_NAME),("futures",m.FUTURES_NAME)):
                self.assertEqual(plan["sessions"][DAY.isoformat()][role],
                                 {"name":names[role], "sha256":result["files"][original]["sha256"]})
            self.assertFalse(evidence[0]["archive_hashes_verified_on_vps"])


def closing_read(path):
    from contextlib import closing
    return closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True))


if __name__ == "__main__":
    unittest.main()
