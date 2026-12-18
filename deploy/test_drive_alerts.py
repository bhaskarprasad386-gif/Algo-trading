import sys,sqlite3,unittest
from pathlib import Path
from unittest.mock import Mock,patch
sys.path.insert(0,str(Path(__file__).resolve().parent))
import drive_alerts as d

name="shared_index_observations_2026_12_17.sqlite3"
backup=f"PHYSICAL_READBACK_VERIFIED {name} 1880471 gdrive:key"
def row(msg=backup,unit="algo-drive-snapshot",cursor="one"):
    return dict(MESSAGE=msg,_SYSTEMD_UNIT=unit+".service",__REALTIME_TIMESTAMP="1797555628000000",__CURSOR=cursor)

class Alerts(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        d.schema(self.db)

    def test_snapshot(self):
        for msg in (backup,backup.replace("PHYSICAL","SNAPSHOT")):
            text=d.event(row(msg))
            for word in ("BACKUP VERIFIED","2026-12-17","1,880,471","06:30:28 IST"):
                self.assertIn(word,text)
            self.assertNotIn("gdrive",text)

    def test_repeat(self):
        for msg in ("PREVIOUSLY_VERIFIED","EXISTING_RECEIPT","RETRY_READBACK_VERIFIED "+name+" 1880471 gdrive:key","UNVERIFIED","NO_OLDER_SHARD"):
            self.assertIsNone(d.event(row(msg,"algo-drive-retry")))

    def test_cleanup(self):
        for msg,unit in [(f"RETIRED {name} 8 "+"a"*64,"algo-drive-retire"),
                         (f"WARNING RETENTION_RETIRED {name} rows=8","algo-trading")]:
            self.assertIn("AUTO CLEANUP COMPLETE",d.event(row(msg,unit)))
        self.assertIsNone(d.event(row("RETENTION_AUDIT_VERIFIED "+name+" rows=8","algo-trading")))

    def test_old(self):
        self.assertIn("LEGACY",d.event(row("FREED_GIB= 8.28","algo-history-retention")))

    def test_fail(self):
        obj=row("algo-drive-retry.service: Failed with result 'exit-code'.")
        obj.update(_PID="1",UNIT="algo-drive-retry.service")
        self.assertIn("BACKUP JOB FAILED",d.event(obj))

    def test_isolation(self):
        self.assertIsNone(d.event(row(backup,"algo-trading")))
        self.assertIsNone(d.event(row(backup,"other")))

    def test_dedup(self):
        f=Mock()
        for i in range(2):
            d.collect(self.db,[row(),row()],3)
            d.deliver(self.db,5,f)
        f.assert_called_once()

    def test_retry(self):
        d.collect(self.db,[row(unit="algo-drive-retry")],1)
        f=Mock(side_effect=[TimeoutError(),None])
        with self.assertRaisesRegex(RuntimeError,"RETRY_PENDING"):
            d.deliver(self.db,10,f)
        d.deliver(self.db,11,f)
        d.deliver(self.db,70,f)
        self.assertEqual(f.call_count,2)
        self.assertEqual(self.db.execute("select sent from alerts").fetchone(),(1,))

    def test_rejected(self):
        with patch.object(d,"credentials",return_value=("fake","1")),patch.object(d.http.client,"HTTPSConnection") as c:
            res=c.return_value.getresponse.return_value
            res.status=200
            res.read.return_value=b'{"ok":false}'
            with self.assertRaises(RuntimeError):
                d.send("test")
            res.read.return_value=b'{"ok":true}'
            d.send("test")

if __name__=="__main__":
    unittest.main()
