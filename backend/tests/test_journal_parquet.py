import hashlib
from importlib.util import find_spec
import json
import os
import shutil
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime

from app.backtesting.drive_stream_verify import verify_drive_sessions
from app.backtesting.journal_audit import IST
from app.backtesting.journal_parquet import read_journal_batches, preflight


class EligibilityTest(unittest.TestCase):
    def test_closed_and_unknown_blocked(self):
        for day in ("2026-12-19", "2026-12-25", "2027-01-04"):
            with self.assertRaises(ValueError):
                preflight(day)


@unittest.skipUnless(find_spec("pyarrow"), "optional research dependency")
class ExportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / "state"
        self.state.mkdir()
        self.day = "2026-12-18"
        self.start = int(datetime(2026, 12, 18, 10, tzinfo=IST).timestamp()) * 10**9
        db = self.root / "shared_index_observations_2026_12_18.sqlite3"
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE data_catalog(source,instrument,timeframe,timestamp_ns,"
                     "sequence,payload_json,payload_hash,ingested_at_ns)")
        conn.execute("CREATE INDEX timeline ON data_catalog(source,timeframe,timestamp_ns,instrument,sequence)")
        self.raw = json.dumps({"payload": {"last_traded_timestamp": self.start // 10**9},
                               "depth": list(range(50))})
        conn.executemany("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?,?)",
                         (("shared-index-runner", "B" if i % 2 else "A", "tick",
                           self.start+i, None if not i else i, self.raw, str(i), self.start+i)
                          for i in reversed(range(2050))))
        conn.commit()
        conn.close()
        snap = "a"*32
        folder = f"gdrive:AlgoTrading-Historical/physical-snapshots-v2/{db.name}/{snap}"
        data = db.read_bytes()
        manifest = json.dumps(dict(database=db.name, format="sqlite-physical-v2", records=2050,
                                   compression="zstd", level=3, captured_at=self.day+"T18:00:00+05:30",
                                   source_quick_check="ok", files={db.name:dict(
                                       bytes=len(data), sha256=hashlib.sha256(data).hexdigest(),
                                       remote=folder+"/"+db.name+".zst")})).encode()
        row = dict(snapshot_id=snap, manifest_remote=folder+"/manifest.json",
                   manifest_sha256=hashlib.sha256(manifest).hexdigest(),
                   declared_bytes=len(data), declared_records=2050)

        def verify(part, guard, deadline, *, write):
            write(data)
            return len(data)

        from app.backtesting import drive_stream_verify as verifier
        self.real_plan = verifier.plan_drive_verification
        self.real_component = verifier._verify_component
        for name, value in (("plan_drive_verification", lambda *a, **kw: {self.day:row}),
                            ("rclone_manifest_reader", lambda **kw: lambda remote:manifest),
                            ("_verify_component", verify)):
            mock = patch("app.backtesting.drive_stream_verify."+name, value)
            mock.start()
            self.addCleanup(mock.stop)
        for name in ("journal_audit.RESERVE", "journal_parquet.RESERVE"):
            mock = patch("app.backtesting."+name, 0)
            mock.start()
            self.addCleanup(mock.stop)

    def export(self):
        return verify_drive_sessions(self.state, sessions=[self.day], guard=lambda: True,
                                     export_parquet=True)[self.day]["parquet"]

    def test_export_filter_and_corruption(self):
        receipt = self.export()
        self.assertEqual(receipt["records"], 2050)
        self.assertFalse(receipt["replay_qualified"])
        batches = list(read_journal_batches(receipt, guard=lambda: True, start_ns=self.start,
                                             end_ns=self.start+1))
        self.assertEqual(batches[0].column("payload_json")[0].as_py(), self.raw)
        self.assertIsNone(batches[0].column("sequence")[0].as_py())
        args = dict(guard=lambda: True, start_ns=self.start+1022, end_ns=self.start+1028,
                    instruments=["B"], columns=["sequence"])
        result = list(read_journal_batches(receipt, **args))
        self.assertEqual([x for b in result for x in b.column(0).to_pylist()], [1023, 1025, 1027])
        self.assertEqual(result[0].schema.names, ["sequence"])
        self.assertEqual(self.export()["sha256"], receipt["sha256"])
        self.assertEqual(len(list(self.state.glob("*.parquet"))), 1)
        with Path(receipt["path"]).open("ab") as stream:
            stream.write(b"broken")
        with self.assertRaisesRegex(ValueError, "digest"):
            list(read_journal_batches(receipt, **args))

    def test_failed_publish_cleans_scratch(self):
        with patch("app.backtesting.journal_parquet.os.replace", side_effect=OSError("full")):
            with self.assertRaisesRegex(OSError, "full"):
                self.export()
        self.assertFalse(list(self.state.iterdir()))

    @unittest.skipUnless(shutil.which("rclone"), "requires local rclone")
    def test_drive_readback_and_projection(self):
        from app.backtesting.drive_parquet import read_drive_batches
        from app.backtesting.drive_stream_verify import VerificationError

        remote = self.root / "isolated"
        remote.mkdir()
        config = self.root / "alias.conf"
        config.write_text(f"[gdrive]\ntype = alias\nremote = {remote}\n")
        env = {"PATH": os.environ["PATH"], "RCLONE_CONFIG": str(config)}
        with patch.dict(os.environ, env, clear=True):
            kwargs = dict(sessions=[self.day], guard=lambda: True)
            published = verify_drive_sessions(self.state, publish_parquet=True, **kwargs)[self.day]
            self.assertEqual(published["publication"], "PUBLISHED")
            with patch("app.backtesting.journal_audit.audit_snapshot") as restore:
                reused = verify_drive_sessions(self.state, publish_parquet=True, **kwargs)[self.day]
                self.assertEqual(reused["publication"], "REUSED")
                self.assertFalse(reused["payload_sha256_verified"])
                self.assertTrue(reused["parquet"]["readback_verified"])
                restore.assert_not_called()
            self.assertEqual(len(list(remote.rglob("*.parquet"))), 1)
            self.assertFalse(list(self.state.rglob("*.parquet")))
            self.assertFalse(list(self.state.glob("journal-audit-*")))
            self.assertEqual(len(list(self.state.glob("parquet-receipts-v1/*/*.json"))), 1)
            args = dict(**kwargs, start_ns=self.start+1022, end_ns=self.start+1028,
                        instruments=["B"], columns=["sequence"])
            batches = list(read_drive_batches(self.state, **args))
            self.assertEqual([v for b in batches for v in b.column(0).to_pylist()], [1023,1025,1027])
            target = next(remote.rglob("*.parquet"))
            target.unlink()
            repaired = verify_drive_sessions(self.state, publish_parquet=True, **kwargs)[self.day]
            self.assertEqual(repaired["publication"], "PUBLISHED")
            self.assertTrue(target.is_file())
            with target.open("r+b") as f:
                f.write(b"oops")
            with self.assertRaises(VerificationError):
                list(read_drive_batches(self.state, **args))
            with self.assertRaises(VerificationError):
                verify_drive_sessions(self.state, publish_parquet=True, **kwargs)

    @unittest.skipUnless(shutil.which("rclone") and shutil.which("gzip"), "local rclone and gzip")
    def test_v1_real_gzip_to_parquet(self):
        import gzip
        from app.backtesting import drive_stream_verify as verify
        from app.backtesting.drive_catalog_refresh import refresh_drive_catalog
        from app.backtesting.physical_manifest_inspector import rclone_manifest_reader

        db = next(self.root.glob("*.sqlite3"))
        data = db.read_bytes()
        base = self.root / "v1-alias"
        root = base / "AlgoTrading-Historical"
        (root / "physical-snapshots-v2").mkdir(parents=True)
        folder = root / "physical-snapshots-v1" / db.name / ("d" * 32)
        folder.mkdir(parents=True)
        archive = folder / (db.name + ".gz")
        archive.write_bytes(gzip.compress(data))
        component = dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest(),
                         remote="gdrive:" + archive.relative_to(base).as_posix())
        manifest = dict(database=db.name, format="sqlite-physical-v1", records=2050,
                        captured_at=self.day+"T19:00:00+05:30", source_quick_check="ok",
                        files={db.name: component})
        (folder / "manifest.json").write_text(json.dumps(manifest))
        config = self.root / "v1.conf"
        config.write_text(f"[gdrive]\ntype = alias\nremote = {base}\n")
        with patch.dict(os.environ, {"PATH": os.environ["PATH"], "RCLONE_CONFIG":str(config)}, clear=True):
            refresh_drive_catalog(self.state, guard=lambda: True)
            with patch.object(verify, "plan_drive_verification", self.real_plan), \
                    patch.object(verify, "_verify_component", self.real_component), \
                    patch.object(verify, "rclone_manifest_reader", rclone_manifest_reader):
                result = verify.verify_drive_sessions(self.state, sessions=[self.day],
                                                      guard=lambda:True, export_parquet=True)[self.day]
        self.assertEqual(result["journal_rows_sha256"], result["parquet"]["journal_rows_sha256"])
        self.assertEqual(result["parquet"]["records"], 2050)
