import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("morning_production_adapter", Path(__file__).with_name("morning_production_adapter.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
DB = Path("/tmp/shared_index_observations_2026_12_16.sqlite3")

def manifest(fmt="sqlite-physical-v1"):
    return {"format": fmt, "database": DB.name, "source_quick_check": "ok",
            "files": {DB.name: {"remote": "gdrive:AlgoTrading-Historical/physical-snapshots-v1/" + DB.name + "/run/" + DB.name + ".gz",
                                "bytes": 120, "sha256": "a"*64}}}

class ProductionAdapterTests(unittest.TestCase):
    def test_actual_manifest_keys_adapt(self):
        result = mod.adapt_production_manifest(DB, manifest(), [""])
        self.assertTrue(result["ok"], result)
        self.assertFalse(result["deletion_authorized"])
        self.assertEqual(result["receipt"]["components"][""]["bytes"], 120)

    def test_zstd_v2_manifest_adapts(self):
        data = manifest("sqlite-physical-v2")
        data["compression"] = "zstd"
        data["files"][DB.name]["remote"] = data["files"][DB.name]["remote"].replace("snapshots-v1", "snapshots-v2").replace(".gz", ".zst")
        result = mod.adapt_production_manifest(DB, data, [""])
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["receipt"]["compression"], "zst")
        self.assertFalse(result["deletion_authorized"])

    def test_missing_wal_from_archive_blocks(self):
        self.assertEqual(mod.adapt_production_manifest(DB, manifest(), ["", "-wal"])["reason"], "SOURCE_ARCHIVE_COMPONENT_MISMATCH")

    def test_mixed_production_backup_runs_block(self):
        data = manifest()
        data["files"][DB.name + "-wal"] = {"remote": "gdrive:AlgoTrading-Historical/physical-snapshots-v1/" + DB.name + "/different/" + DB.name + "-wal.gz",
                                           "bytes": 42, "sha256": "b"*64}
        self.assertEqual(mod.adapt_production_manifest(DB, data, ["", "-wal"])["reason"], "MIXED_PRODUCTION_SNAPSHOT")

    def test_bad_component_digest_blocks(self):
        data = manifest()
        data["files"][DB.name]["sha256"] = "not-a-digest"
        self.assertEqual(mod.adapt_production_manifest(DB, data, [""])["reason"], "INVALID_PRODUCTION_COMPONENT")

    def test_missing_source_inventory_blocks(self):
        self.assertEqual(mod.adapt_production_manifest(DB, manifest(), [])["reason"], "SOURCE_INVENTORY_UNVERIFIED")

if __name__ == "__main__":
    unittest.main()
