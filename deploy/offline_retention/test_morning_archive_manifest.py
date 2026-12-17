import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("morning_archive_manifest", Path(__file__).with_name("morning_archive_manifest.py"))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

class ManifestTests(unittest.TestCase):
    def test_missing_main_component_rejected(self):
        db = Path("/tmp/shared_index_observations_2026_12_16.sqlite3")
        m = {"database": db.name, "format": "sqlite-physical-v1",
             "source_quick_check": "ok", "files": {"-wal": {}}}
        self.assertEqual(module.verify_manifest(db, m)["reason"], "MAIN_COMPONENT_MISSING")

    def test_wrong_database_rejected(self):
        db = Path("/tmp/shared_index_observations_2026_12_16.sqlite3")
        m = {"database": "wrong.sqlite3", "format": "sqlite-physical-v1",
             "source_quick_check": "ok", "files": {"": {}}}
        self.assertEqual(module.verify_manifest(db, m)["reason"], "DATABASE_NAME_MISMATCH")

    def test_unknown_format_rejected(self):
        db = Path("/tmp/shared_index_observations_2026_12_16.sqlite3")
        m = {"database": db.name, "format": "unknown",
             "source_quick_check": "ok", "files": {"": {}}}
        self.assertEqual(module.verify_manifest(db, m)["reason"], "UNKNOWN_ARCHIVE_FORMAT")

    def test_sha256_works_on_local_file(self):
        with tempfile.TemporaryDirectory() as folder:
            p = Path(folder) / "sample"
            p.write_bytes(b"hello")
            self.assertEqual(module.local_sha256(p),
                             "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")

if __name__ == "__main__":
    unittest.main()
