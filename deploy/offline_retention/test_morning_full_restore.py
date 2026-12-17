import importlib.util
from pathlib import Path
import unittest
import hashlib
import json

spec = importlib.util.spec_from_file_location("morning_full_restore", Path(__file__).with_name("morning_full_restore.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
DB = Path("/tmp/shared_index_observations_2026_12_16.sqlite3")
SHA = "a" * 64

def receipt(suffixes=("", "-wal")):
    components = {suffix: {"remote": mod.PREFIX + "run/" + DB.name + suffix + ".gz",
                           "bytes": 123, "sha256": SHA} for suffix in suffixes}
    canonical = {suffix: {"bytes": 123, "sha256": SHA} for suffix in sorted(components)}
    fingerprint = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"schema": "physical-readback-contract-v1", "database": DB.name,
            "source_components": list(suffixes), "components": components,
            "snapshot_identity": {"database": DB.name, "source_components": list(suffixes),
                                  "component_fingerprint": fingerprint}}

class FullRestoreTests(unittest.TestCase):
    def test_all_components_read_back_and_never_authorize_deletion(self):
        calls = []
        def reader(key, size, sha, **kwargs):
            calls.append(key)
            return {"ok": True, "bytes": size, "sha256": sha}
        result = mod.verify_receipt(DB, receipt(("", "-wal", "-shm")), reader=reader)
        self.assertTrue(result["ok"])
        self.assertEqual(len(calls), 3)
        self.assertFalse(result["deletion_authorized"])

    def test_mixed_snapshot_directory_blocks(self):
        data = receipt(("", "-wal", "-shm"))
        data["components"]["-wal"]["remote"] = mod.PREFIX + "different-run/" + DB.name + "-wal.gz"
        result = mod.verify_receipt(DB, data, reader=lambda key, size, sha, **kw: {"ok": True, "bytes": size, "sha256": sha})
        self.assertEqual(result["reason"], "MIXED_ARCHIVE_SNAPSHOT_IDENTITY")
        self.assertFalse(result["deletion_authorized"])

    def test_same_snapshot_directory_succeeds(self):
        data = receipt(("", "-wal", "-shm"))
        result = mod.verify_receipt(DB, data, reader=lambda key, size, sha, **kw: {"ok": True, "bytes": size, "sha256": sha})
        self.assertTrue(result["ok"])
        self.assertFalse(result["deletion_authorized"])

    def test_malformed_component_evidence_fails_before_fingerprint(self):
        data = receipt()
        data["components"]["-wal"] = None
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "INVALID_COMPONENT_EVIDENCE")

    def test_boolean_size_rejected(self):
        data = receipt()
        data["components"]["-wal"]["bytes"] = True
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "INVALID_COMPONENT_EVIDENCE")

    def test_reject_real_control_character_in_receipt_remote_key(self):
        data = receipt()
        data["components"][""]["remote"] = data["components"][""]["remote"].replace("/run/", "/run/" + chr(10))
        self.assertFalse(mod.verify_receipt(DB, data)["ok"])

    def test_reject_backslash_in_receipt_remote_key(self):
        data = receipt()
        data["components"][""]["remote"] = data["components"][""]["remote"].replace("/run/", "/run/" + chr(92))
        self.assertFalse(mod.verify_receipt(DB, data)["ok"])

    def test_reject_double_encoded_remote_key(self):
        data = receipt()
        data["components"][""]["remote"] = data["components"][""]["remote"].replace("/run/", "/%252e%252e/")
        self.assertFalse(mod.verify_receipt(DB, data)["ok"])

    def test_missing_snapshot_identity_blocks(self):
        data = receipt()
        del data["snapshot_identity"]
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "SNAPSHOT_IDENTITY_MISSING")

    def test_component_fingerprint_mismatch_blocks(self):
        data = receipt()
        data["components"]["-wal"]["sha256"] = "b" * 64
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "SNAPSHOT_COMPONENT_FINGERPRINT_MISMATCH")

    def test_missing_source_inventory_blocks(self):
        data = receipt()
        del data["source_components"]
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "SOURCE_COMPONENT_INVENTORY_MISSING")

    def test_missing_archived_wal_blocks(self):
        data = receipt(("",))
        data["source_components"] = ["", "-wal"]
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "SOURCE_ARCHIVE_COMPONENT_MISMATCH")

    def test_unexpected_extra_component_blocks(self):
        data = receipt(("", "-wal"))
        data["source_components"] = [""]
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "SOURCE_ARCHIVE_COMPONENT_MISMATCH")

    def test_one_failed_component_blocks(self):
        def reader(key, size, sha, **kwargs):
            return {"ok": False} if "-wal.gz" in key else {"ok": True, "bytes": size, "sha256": sha}
        result = mod.verify_receipt(DB, receipt(), reader=reader)
        self.assertFalse(result["ok"])
        self.assertFalse(result["deletion_authorized"])

    def test_reader_exception_fails_closed(self):
        def reader(*args, **kwargs):
            raise TimeoutError("remote stalled")
        result = mod.verify_receipt(DB, receipt(), reader=reader)
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "REMOTE_COMPONENT_READBACK_EXCEPTION:main")
        self.assertFalse(result["deletion_authorized"])

    def test_encoded_traversal_rejected(self):
        data = receipt()
        data["components"][""]["remote"] = mod.PREFIX + "%2e%2e/" + DB.name + ".gz"
        result = mod.verify_receipt(DB, data)
        self.assertEqual(result["reason"], "INVALID_COMPONENT_EVIDENCE")

    def test_unknown_manifest_schema_blocks(self):
        data = receipt()
        data["schema"] = "unverified-production-manifest"
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "UNKNOWN_RECEIPT_SCHEMA")

    def test_missing_main_component_blocks(self):
        self.assertEqual(mod.verify_receipt(DB, receipt(("-wal",)))["reason"], "INVALID_COMPONENT_SET")

    def test_remote_path_mismatch_blocks(self):
        data = receipt()
        data["components"][""]["remote"] = "gdrive:other/archive.gz"
        self.assertEqual(mod.verify_receipt(DB, data)["reason"], "INVALID_COMPONENT_EVIDENCE")

if __name__ == "__main__":
    unittest.main()
