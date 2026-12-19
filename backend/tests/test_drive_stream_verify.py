import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import drive_stream_verify as api
from app.backtesting.drive_catalog_refresh import RefreshDeferred, refresh_drive_catalog


@unittest.skipUnless(all(shutil.which(x) for x in ("rclone", "zstd", "gzip")),
                     "requires rclone, gzip and zstd")
class StreamTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        self.state = base / "state"
        self.root = base / "remote"
        self.day = "2026-12-17"
        self.args = dict(sessions=[self.day], guard=lambda: True)
        for version in (1, 2):
            (self.root / f"AlgoTrading-Historical/physical-snapshots-v{version}").mkdir(parents=True)
        config = base / "rclone.conf"
        config.write_text(f"[gdrive]\ntype = alias\nremote = {self.root}\n")
        env = patch.dict(os.environ, {"RCLONE_CONFIG": str(config), "PATH": os.environ["PATH"]},
                         clear=True)
        env.start()
        self.addCleanup(env.stop)

    def create(self, number, records, version=2):
        db = "shared_index_observations_2026_12_17.sqlite3"
        path = f"AlgoTrading-Historical/physical-snapshots-v{version}/{db}/{number:032x}"
        folder = self.root / path
        folder.mkdir(parents=True)
        m = dict(format=f"sqlite-physical-v{version}", database=db, files={},
                 records=records, captured_at=f"2026-12-18T0{number}:00:00+05:30",
                 source_quick_check="ok")
        if version == 2:
            m.update(compression="zstd", level=3)
        for name in (db, db + "-wal"):
            raw = name.encode() * 12000
            if version == 2:
                data = subprocess.check_output(["zstd", "-c"], input=raw)
                target = folder / (name + ".zst")
            else:
                data = gzip.compress(raw)
                target = folder / (name + ".gz")
            target.write_bytes(data)
            m["files"][name] = dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest(),
                                    remote="gdrive:" + target.relative_to(self.root).as_posix())
        manifest = folder / "manifest.json"
        manifest.write_text(json.dumps(m))
        return manifest, target

    def refresh(self):
        refresh_drive_catalog(self.state, guard=lambda: True)

    def test_later_placeholder_does_not_win(self):
        self.create(1, 1880471)
        self.create(2, 1)
        self.refresh()
        receipt = api.verify_drive_sessions(self.state, **self.args)[self.day]
        self.assertEqual(receipt["snapshot_id"], f"{1:032x}")
        self.assertEqual(receipt["components"], 2)
        self.assertTrue(receipt["payload_sha256_verified"])
        self.assertIsNone(receipt["sqlite_consistent"])
        self.assertEqual(receipt["coverage_status"], "UNKNOWN")
        self.assertEqual([p.name for p in self.state.iterdir()], ["drive-inventory.sqlite3"])

    def test_tie_and_explicit_gzip_pin(self):
        self.create(1, 892314, 1)
        self.create(2, 892314)
        self.refresh()
        with self.assertRaisesRegex(api.VerificationError, "unique"):
            api.verify_drive_sessions(self.state, **self.args)
        result = api.verify_drive_sessions(self.state, pins={self.day: f"{1:032x}"}, **self.args)
        self.assertTrue(result[self.day]["payload_sha256_verified"])

    def test_placeholder_missing_and_budget(self):
        self.create(1, 1)
        self.refresh()
        with patch.object(api, "_child") as child:
            with self.assertRaisesRegex(api.VerificationError, "single-record"):
                api.verify_drive_sessions(self.state, **self.args)
            with self.assertRaisesRegex(api.VerificationError, "missing"):
                api.verify_drive_sessions(self.state, sessions=["2026-12-16"], guard=lambda: True)
            with self.assertRaisesRegex(api.VerificationError, "budget"):
                api.verify_drive_sessions(self.state, pins={self.day: f"{1:032x}"},
                                          max_session_bytes=1, **self.args)
            child.assert_not_called()

    def test_bad_wal_and_changed_manifest(self):
        manifest, wal = self.create(1, 100)
        self.refresh()
        original = subprocess.check_output(["zstd", "-dc", str(wal)])
        wal.write_bytes(subprocess.check_output(["zstd", "-c"], input=b"x"*len(original)))
        with self.assertRaisesRegex(api.VerificationError, "SHA-256"):
            api.verify_drive_sessions(self.state, **self.args)
        wal.write_bytes(b"corrupt")
        with self.assertRaisesRegex(api.VerificationError, "decompression"):
            api.verify_drive_sessions(self.state, **self.args)
        manifest.write_text(manifest.read_text()+" ")
        with self.assertRaisesRegex(api.VerificationError, "manifest changed"):
            api.verify_drive_sessions(self.state, **self.args)

    def test_backup_interrupts_pipeline(self):
        self.create(1, 100)
        self.refresh()
        running = []
        start = subprocess.Popen

        def track(cmd, **kwargs):
            proc = start(cmd, **kwargs)
            if cmd[0] == "zstd" or cmd[2].endswith(".zst"):
                running.append(proc)
            return proc

        with patch.object(subprocess, "Popen", track), self.assertRaises(RefreshDeferred):
            api.verify_drive_sessions(self.state, sessions=[self.day], guard=lambda: not running)
        self.assertEqual(len(running), 2)
        self.assertTrue(all(p.poll() is not None for p in running))


class OfflinePlanTest(unittest.TestCase):
    def test_explicit_date_plan(self):
        day = "2026-12-17"

        def row(n, records):
            return dict(snapshot_id=f"{n:032x}", declared_records=records,
                        manifest_sha256="a"*64, metadata_status="METADATA_VALID")

        rows = [row(1, 1880471), row(2, 1), row(3, 1), row(4, 1)]
        with patch.object(api, "lookup_drive_sessions", return_value={"sessions": {day: rows}}):
            def plan(pins=None):
                return api.plan_drive_verification(".", sessions=[day], pins=pins)
            self.assertEqual(plan()[day], rows[0])
            rows.append(row(5, 1880471))
            with self.assertRaises(api.VerificationError):
                plan()
            self.assertEqual(plan({day: rows[4]["snapshot_id"]})[day], rows[4])
            with self.assertRaises(api.VerificationError):
                plan({day: "unknown"})
            rows[0]["metadata_status"] = "DISCOVERED"
            with self.assertRaises(api.VerificationError):
                plan()
