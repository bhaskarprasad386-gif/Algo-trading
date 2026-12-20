import json
from datetime import date, timedelta
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import drive_catalog_refresh as api
from app.backtesting.physical_manifest_inspector import ManifestInspectionError


def sample(day, number=1, records=1880471):
    db = f"shared_index_observations_{day.replace('-', '_')}.sqlite3"
    path = f"{db}/{number:032x}/manifest.json"
    root = "gdrive:AlgoTrading-Historical/physical-snapshots-v2/" + path
    files = {}
    for name, size in ((db, 8891224064), (db + "-wal", 11812072)):
        files[name] = dict(bytes=size, sha256="b"*64,
                           remote=root.rsplit("/", 1)[0] + "/" + name + ".zst")
    return path, json.dumps(dict(database=db, format="sqlite-physical-v2",
                                 captured_at=day+"T18:00:00+05:30", records=records,
                                 compression="zstd", level=3, source_quick_check="ok",
                                 files=files)).encode()


class RefreshTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = Path(temp.name) / "state"
        self.day = "2026-12-17"
        self.files = dict([sample(self.day), sample(self.day, 2, 1)])
        self.commands = []

    def run_fake(self, cmd, **kwargs):
        self.commands.append(cmd)
        if cmd[1] == "lsjson":
            paths = [] if cmd[-1].endswith("v1") else list(self.files)
            output = json.dumps([{"Path": path} for path in paths])
        else:
            self.assertEqual(cmd[1], "cat")
            self.assertTrue(cmd[2].endswith("/manifest.json"))
            output = self.files[cmd[2].split("physical-snapshots-v2/")[1]]
        return subprocess.CompletedProcess(cmd, 0, output)

    def refresh(self, **kwargs):
        with patch.object(api, "_run", self.run_fake):
            return api.refresh_drive_catalog(self.state, guard=lambda: True, **kwargs)

    def test_year(self):
        days = [(date(2026, 1, 1)+timedelta(days=i)).isoformat() for i in range(365)]
        self.files = dict(sample(day) for day in days)
        first = self.refresh()
        self.assertEqual(first.inspected, 365)
        self.assertEqual(len(self.commands), 367)
        self.assertEqual(first, self.refresh())
        result = api.lookup_drive_sessions(self.state, sessions=days)
        self.assertEqual(len(result["sessions"]), 365)
        self.assertFalse(result["missing"])
        self.assertFalse(result["archive_bytes_verified"])
        row = result["sessions"][self.day][0]
        self.assertEqual(row["declared_bytes"], 8903036136)
        self.assertEqual(row["payload_status"], "UNVERIFIED")

    def test_preserve_generation(self):
        first = self.refresh()
        full = self.files.copy()
        for bad in ({}, dict([sample(self.day, 2, 1)]),
                    dict([sample(self.day, 1, 1), sample(self.day, 2, 1)])):
            self.files = bad
            with self.assertRaises(api.CatalogStoreError):
                self.refresh()
        self.files = full
        self.files[next(iter(full))] = b"{}"
        with self.assertRaises(ManifestInspectionError):
            self.refresh()
        result = api.lookup_drive_sessions(self.state, sessions=[self.day, "2026-12-18"])
        self.assertEqual(result["generation"], first.generation_id)
        self.assertEqual(result["multiple"], [self.day])
        self.assertEqual(result["missing"], ["2026-12-18"])

    def test_guard_and_limit(self):
        with self.assertRaises(api.RefreshDeferred):
            api.refresh_drive_catalog(self.state, guard=lambda: False)
        with self.assertRaises(api.CatalogStoreError):
            self.refresh(max_candidates=1)
        self.assertEqual(len(self.commands), 2)
        self.assertFalse(self.state.exists())

    def test_backup_starts_before_commit(self):
        first = self.refresh()
        self.files.update([sample("2026-12-18")])
        with patch.object(api, "_run", self.run_fake):
            with self.assertRaises(api.CatalogStoreError):
                api.refresh_drive_catalog(self.state, guard=iter([True, False]).__next__)
        result = api.lookup_drive_sessions(self.state, sessions=["2026-12-18"])
        self.assertEqual(result["generation"], first.generation_id)
        self.assertEqual(result["missing"], ["2026-12-18"])

    def test_subprocess_limits(self):
        with self.assertRaises(api.RefreshDeferred):
            api._run([sys.executable, "-c", "import time; time.sleep(3)"],
                     guard=iter([True, False]).__next__, timeout=5)
        with patch.object(api, "MAX_MANIFEST_BYTES", 16):
            with self.assertRaises(api.CatalogStoreError):
                api._run([sys.executable, "-c", "print('x'*1000)"],
                         guard=lambda: True, timeout=3)
        with self.assertRaises(subprocess.TimeoutExpired):
            api._run([sys.executable, "-c", "import time; time.sleep(3)"],
                     guard=lambda: True, timeout=0.05)

    @unittest.skipUnless(shutil.which("rclone"), "optional rclone integration")
    def test_local_alias(self):
        root = self.state.parent / "remote"
        folder = root / "AlgoTrading-Historical"
        (folder / "physical-snapshots-v1").mkdir(parents=True)
        for path, content in self.files.items():
            target = folder / "physical-snapshots-v2" / path
            target.parent.mkdir(parents=True)
            target.write_bytes(content)
        config = self.state.parent / "rclone.conf"
        config.write_text(f"[gdrive]\ntype = alias\nremote = {root}\n")
        with patch.dict(os.environ, {"RCLONE_CONFIG": str(config)}, clear=True):
            os.environ["PATH"] = os.defpath
            result = api.refresh_drive_catalog(self.state, guard=lambda: True)
        self.assertEqual(result.inspected, 2)
