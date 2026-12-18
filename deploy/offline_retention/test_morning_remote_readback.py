import importlib.util
from pathlib import Path
import unittest
import gzip
import hashlib
import os
import tempfile
import subprocess
import time
import shlex

spec = importlib.util.spec_from_file_location("morning_remote_readback", Path(__file__).with_name("morning_remote_readback.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class RemoteReadbackTests(unittest.TestCase):
    def fixture_rclone(self, folder, content):
        archive = Path(folder) / "fixture.gz"
        archive.write_bytes(content)
        executable = Path(folder) / "fake-rclone"
        executable.write_text("#!/bin/sh\nexec cat " + shlex.quote(str(archive)) + "\n")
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

    def test_reject_mismatched_zstd_path(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x.gz", 1, "0"*64, compression="zst")["reason"], "UNTRUSTED_REMOTE_KEY")

    def zstd_result(self, data, expected, *, digest=None, size=None):
        with tempfile.TemporaryDirectory() as folder:
            executable = self.fixture_rclone(folder, data)
            return mod.readback_component(
                "gdrive:AlgoTrading-Historical/physical-snapshots-v2/test.zst",
                len(expected) if size is None else size,
                hashlib.sha256(expected).hexdigest() if digest is None else digest,
                compression="zst", rclone=executable, timeout=5)

    def compress_zstd(self, data):
        return subprocess.run(["/usr/bin/zstd", "-q", "-c"], input=data,
                              capture_output=True, check=True).stdout

    def test_real_zstd_readback(self):
        payload = b"SQLite-format-test" * 100000
        result = self.zstd_result(self.compress_zstd(payload), payload)
        self.assertEqual(result, {"ok": True, "bytes": len(payload),
                                 "sha256": hashlib.sha256(payload).hexdigest()})

    def test_zstd_corruption(self):
        payload = b"valid" * 100
        self.assertFalse(self.zstd_result(b"invalid-zstd", payload)["ok"])
        self.assertFalse(self.zstd_result(self.compress_zstd(payload)[:-2], payload)["ok"])

    def test_zstd_wrong_hash(self):
        payload = b"valid" * 100
        self.assertEqual(self.zstd_result(self.compress_zstd(payload), payload, digest="0"*64)["reason"],
                         "READBACK_MISMATCH")

    def test_zstd_decompression_size_bound(self):
        payload = b"valid" * 10000
        self.assertEqual(self.zstd_result(self.compress_zstd(payload), payload, size=16)["reason"],
                         "READBACK_OVERSIZED")

    def test_unknown_compression(self):
        self.assertEqual(mod.readback_component("invalid", 1, "0"*64,
                                               compression="lz4")["reason"], "UNSUPPORTED_COMPRESSION")

    def test_timeout_cancels_inherited_pipe_for_both_formats(self):
        for version, ext in ((1, "gz"), (2, "zst")):
            with self.subTest(ext=ext), tempfile.TemporaryDirectory() as folder:
                executable = Path(folder) / "fake-rclone"
                executable.write_text("#!/bin/sh" + chr(10) + "sleep 20 &" + chr(10))
                executable.chmod(0o700)
                start = time.monotonic()
                result = mod.readback_component(
                    f"gdrive:AlgoTrading-Historical/physical-snapshots-v{version}/test.{ext}",
                    1, "0"*64, rclone=str(executable), compression=ext, timeout=0.2)
                self.assertEqual(result["reason"], "READBACK_TIMEOUT")
                self.assertLess(time.monotonic() - start, 3)

    def test_valid_data_failed_rclone_status_blocks(self):
        payload = b"valid archive"
        with tempfile.TemporaryDirectory() as folder:
            executable = Path(self.fixture_rclone(folder, gzip.compress(payload)))
            executable.write_text(executable.read_text().replace("exec cat", "cat") + "exit 1" + chr(10))
            result = mod.readback_component(
                "gdrive:AlgoTrading-Historical/physical-snapshots-v1/test.gz",
                len(payload), hashlib.sha256(payload).hexdigest(), rclone=str(executable), timeout=5)
            self.assertEqual(result["reason"], "RCLONE_READBACK_FAILED")

if __name__ == "__main__":
    unittest.main()

