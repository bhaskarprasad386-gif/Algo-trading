from hashlib import sha256
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

from app.historical_data.data_gateway import BlockCache, DownloadLimitExceeded


class TransferBudgetTest(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = tmp.name
        self.digest = sha256(b"abc").hexdigest()

    def test_cache_only(self):
        cache = BlockCache(self.state, max_download_bytes=0)
        path = cache.root / self.digest
        download = Mock()
        path.write_bytes(b"abc")
        self.assertEqual(cache.get(self.digest, 3, download, lambda: True), b"abc")
        path.write_bytes(b"bad")
        with self.assertRaises(DownloadLimitExceeded):
            cache.get(self.digest, 3, download, lambda: True)
        download.assert_not_called()

    def test_failed_transfer_consumes_allowance(self):
        cache = BlockCache(self.state, max_download_bytes=3)
        download = Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            cache.get(self.digest, 3, download, lambda: True)
        with self.assertRaises(DownloadLimitExceeded):
            cache.get(self.digest, 3, download, lambda: True)
        download.assert_called_once()
        self.assertEqual((cache.requested_bytes, cache.download_bytes), (3, 0))

    def test_invalid_limits(self):
        for limit in (-1, True, 1.5):
            with self.assertRaises(ValueError):
                BlockCache(self.state, max_download_bytes=limit)


class CertificationCommandTest(TestCase):
    def invoke(self, *options):
        import io
        import json
        from unittest.mock import patch
        from app.historical_data import operations as ops

        def simulate(state, *, cache, guard, **kwargs):
            cache.get(sha256(b"abc").hexdigest(), 3, lambda: b"abc", guard)
            return {"counts": {"PARTIAL": 1}}

        with TemporaryDirectory() as state, patch("sys.argv", [
            "worker", "certify", "--state", state, "--backup-unit", "backup.service",
            "--start", "2026-12-18", "--end", "2026-12-18", *options
        ]), patch.object(ops, "datetime") as clock, patch.object(
            ops, "SystemdBackupIdleGuard", return_value=lambda: True
        ), patch.object(ops.shutil, "disk_usage", return_value=Mock(free=10**10)), patch.object(
            ops, "run", simulate
        ), patch.dict(ops.os.environ, {"HISTORY_OPS_ENABLED": "0"}), patch(
            "sys.stdout", new_callable=io.StringIO
        ) as output:
            clock.now.return_value.hour = 5
            clock.now.return_value.date.return_value.isoformat.return_value = "2026-12-19"
            code = ops.main()
            return code, json.loads(output.getvalue())["summary"]

    def test_cache_only_miss_defers(self):
        code, result = self.invoke("--max-download-bytes", "0")
        self.assertEqual(code, 75)
        self.assertEqual(result["error"], "DOWNLOAD_LIMIT_EXCEEDED")
        self.assertEqual(result["requested_bytes"], 0)

    def test_exact_limit_and_default_preserve_quality_status(self):
        for options in ([], ["--max-download-bytes", "3"]):
            code, result = self.invoke(*options)
            self.assertEqual(code, 2)
            self.assertEqual(result["verified_download_bytes"], 3)

    def test_negative_limit_rejected(self):
        from unittest.mock import patch
        with patch("sys.stderr"), self.assertRaises(SystemExit) as err:
            self.invoke("--max-download-bytes", "-1")
        self.assertEqual(err.exception.code, 2)
