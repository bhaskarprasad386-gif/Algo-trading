import importlib.util
from pathlib import Path
import unittest
import gzip
import hashlib
import os
import tempfile

spec = importlib.util.spec_from_file_location("morning_remote_readback", Path(__file__).with_name("morning_remote_readback.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class RemoteReadbackTests(unittest.TestCase):
    def fixture_rclone(self, folder, content):
        archive = Path(folder) / "fixture.gz"
        archive.write_bytes(content)
        executable = Path(folder) / "fake-rclone"
        executable.write_text("#!/bin/sh\ncat " + str(archive) + "\n")
        executable.chmod(0o700)
        return str(executable)

    def test_real_gzip_readback_matches_hash_and_size(self):
        payload = b"sqlite-test-content" * 100
        with tempfile.TemporaryDirectory() as folder:
            executable = self.fixture_rclone(folder, gzip.compress(payload))
            result = mod.readback_component(
                "gdrive:AlgoTrading-Historical/physical-snapshots-v1/test.gz",
                len(payload), hashlib.sha256(payload).hexdigest(),
                rclone=executable, timeout=5)
            self.assertTrue(result["ok"], result)

    def test_corrupt_gzip_readback_fails_closed(self):
        with tempfile.TemporaryDirectory() as folder:
            executable = self.fixture_rclone(folder, b"not-gzip")
            result = mod.readback_component(
                "gdrive:AlgoTrading-Historical/physical-snapshots-v1/test.gz",
                8, hashlib.sha256(b"expected").hexdigest(),
                rclone=executable, timeout=5)
            self.assertFalse(result["ok"])

    def test_reject_non_archive_remote(self):
        self.assertEqual(mod.readback_component("other:secret", 1, "0"*64)["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_control_character_in_remote_key(self):
        key = "gdrive:AlgoTrading-Historical/physical-snapshots-v1/run/" + chr(10) + "file.gz"
        self.assertEqual(mod.readback_component(key, 1, "0"*64)["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_backslash_in_remote_key(self):
        key = "gdrive:AlgoTrading-Historical/physical-snapshots-v1/run/" + chr(92) + "file.gz"
        self.assertEqual(mod.readback_component(key, 1, "0"*64)["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_double_encoded_traversal(self):
        result = mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/%252e%252e/evil.gz", 1, "0"*64)
        self.assertEqual(result["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_encoded_traversal(self):
        result = mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/%2e%2e/evil.gz", 1, "0"*64)
        self.assertEqual(result["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_unrecognized_snapshot_version(self):
        result = mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v2/x.gz", 1, "0"*64)
        self.assertEqual(result["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_bad_size(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x.gz", -1, "0"*64)["reason"], "INVALID_SIZE")

    def test_reject_bad_hash(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x.gz", 1, "invalid")["reason"], "INVALID_SHA256")

    def test_reject_invalid_timeout(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x.gz", 1, "0"*64, timeout=0)["reason"], "INVALID_TIMEOUT")

    def test_reject_unimplemented_zstd(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x.gz", 1, "0"*64, compression="zst")["reason"], "UNSUPPORTED_COMPRESSION")

if __name__ == "__main__":
    unittest.main()
