import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from app.backtesting.journal_scratch import recover_scratch, restore_folder, PREFIX, MARKER
from app.backtesting.drive_catalog_refresh import RefreshDeferred


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)

    def test_killed_worker_and_live_job(self):
        code = """
import os, sys
from app.backtesting.journal_scratch import restore_folder
with restore_folder(sys.argv[1]) as folder:
    (folder/'shared_index_observations_2026_12_17.sqlite3').write_bytes(b'data')
    (folder/'shared_index_observations_2026_12_17.sqlite3-wal').write_bytes(b'wal')
    (folder/'export.partial').write_bytes(b'ab')
    os._exit(77)
"""
        with restore_folder(self.state) as active:
            live = active / "export.partial"
            live.write_bytes(b"running")
            proc = subprocess.run([sys.executable, "-c", code, str(self.state)], timeout=15)
            self.assertEqual(proc.returncode, 77)
            with self.assertRaises(RefreshDeferred):
                recover_scratch(self.state, lambda: False)
            self.assertEqual(recover_scratch(self.state, lambda: True), 9)
            self.assertEqual(live.read_bytes(), b"running")
            self.assertEqual(list(self.state.iterdir()), [active])
            self.assertEqual(recover_scratch(self.state, lambda: True), 0)
        self.assertFalse(list(self.state.iterdir()))

    def test_unknown_or_linked_material_is_preserved(self):
        raw = self.state / "real.sqlite3"
        raw.write_bytes(b"keep")
        for i, kind in enumerate(("unmarked", "foreign", "symlink", "hardlink", "nested")):
            folder = self.state / (PREFIX + str(i).zfill(8))
            folder.mkdir(mode=0o700)
            if kind != "unmarked":
                (folder/MARKER).touch(mode=0o600)
            path = folder/"export.partial"
            if kind == "foreign":
                (folder/"manifest.json").write_bytes(b"keep")
            if kind == "symlink":
                path.symlink_to(raw)
            elif kind == "hardlink":
                os.link(raw, path)
            elif kind == "nested":
                path.mkdir()
            else:
                path.write_bytes(b"keep")
        (self.state/(PREFIX+"abcdef12")).symlink_to(folder, target_is_directory=True)
        before = set(self.state.rglob("*"))
        self.assertEqual(recover_scratch(self.state, lambda: True), 0)
        self.assertEqual(before, set(self.state.rglob("*")))
        self.assertEqual(raw.read_bytes(), b"keep")
