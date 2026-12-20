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
