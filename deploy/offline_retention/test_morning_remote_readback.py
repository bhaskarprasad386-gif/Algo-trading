import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("morning_remote_readback", Path(__file__).with_name("morning_remote_readback.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class RemoteReadbackTests(unittest.TestCase):
    def test_reject_non_archive_remote(self):
        self.assertEqual(mod.readback_component("other:secret", 1, "0"*64)["reason"], "UNTRUSTED_REMOTE_KEY")

    def test_reject_bad_size(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x", -1, "0"*64)["reason"], "INVALID_SIZE")

    def test_reject_bad_hash(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x", 1, "invalid")["reason"], "INVALID_SHA256")

    def test_reject_invalid_timeout(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v1/x", 1, "0"*64, timeout=0)["reason"], "INVALID_TIMEOUT")

    def test_reject_unimplemented_zstd(self):
        self.assertEqual(mod.readback_component("gdrive:AlgoTrading-Historical/physical-snapshots-v2/x", 1, "0"*64, compression="zst")["reason"], "UNSUPPORTED_COMPRESSION")

if __name__ == "__main__":
    unittest.main()
