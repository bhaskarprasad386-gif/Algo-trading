import sys,time,os,datetime as dt,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import daily_retry as d
import test_retry_snapshot as fixtures
from unittest.mock import patch

class Daily(unittest.TestCase):
    def setUp(self):
        fixtures.RescueTests.setUp(self)
        self.now=dt.datetime(2026,12,18,5,0,tzinfo=d.snap.IST)
        ctx=patch.object(d,'snap',self.worker)
        ctx.start()
        self.addCleanup(ctx.stop)
        os.utime(self.source,(100,100))
        self.now=self.now.replace(year=2099)
        self.source=self.source.rename(self.base/d.target(self.now))

    def retry(self,sleep=lambda _:None):
        d.run(lambda:self.now,sleep,lambda:"127.0.0.1")

    def test_local(self):
        before=self.source.read_bytes()
        self.retry()
        self.retry()
        self.assertEqual(self.source.read_bytes(),before)
        self.assertEqual(len(list(self.base.rglob("manifest.json"))),1)

    def test_changed(self):
        with self.assertRaises(ValueError):
            self.retry(lambda _:self.source.touch())

    def test_failure(self):
        with patch.object(d.snap,"physical_snapshot",side_effect=OSError),self.assertRaises(OSError):
            self.retry()
        self.assertTrue(self.source.exists())

    def test_window(self):
        with self.assertRaises(RuntimeError):
            d.target(self.now.replace(hour=9))
        self.assertIn("2098_12_31",d.target(self.now.replace(month=1,day=1)))

    def test_missing(self):
        self.source.rename(self.base/"kept")
        with self.assertRaisesRegex(RuntimeError,"NO_YESTERDAY"):
            self.retry()

if __name__=="__main__":
    unittest.main()
