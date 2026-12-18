from contextlib import closing, nullcontext
import datetime as dt
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import dec17_manual as m

class Manual(unittest.TestCase):
    def fixture(self):
        self.main.write_bytes(b"abc")
        self.wal=Path(str(self.main)+"-wal")
        self.wal.write_bytes(b"xyz")
        data={k:(3,m.hashlib.sha256(p.read_bytes()).hexdigest()) for k,p in [("",self.main),("-wal",self.wal)]}
        for ctx in [patch.object(m,"COMPONENTS",data),patch.object(m.r,"STATE",self.root)]:
            ctx.start()
            self.addCleanup(ctx.stop)
        with closing(sqlite3.connect(self.root/"evidence.sqlite3")) as db:
            db.execute("create table physical_copies(name,manifest,records,stamp)")
            db.execute("insert into physical_copies values(?,?,?,?)",
                       (m.NAME,m.MANIFEST,m.COUNT,m.json.dumps(m.snap.physical_identity(self.main))))
            db.commit()

    def test_timestamp_change(self):
        self.fixture()
        m.os.utime(self.wal,(100,100))
        self.assertEqual(m.receipt(self.main),m.snap.physical_identity(self.main))

    def test_same_size_changes(self):
        self.fixture()
        for path in (self.wal,self.main):
            data=path.read_bytes()
            path.write_bytes(b"bad")
            with self.assertRaisesRegex(RuntimeError,"SHA256 mismatch"):
                m.receipt(self.main)
            path.write_bytes(data)

    def test_missing_manifest(self):
        self.fixture()
        with patch.object(m,"MANIFEST","other"),self.assertRaisesRegex(RuntimeError,"receipt missing"):
            m.receipt(self.main)

    def test_wrong_count(self):
        self.fixture()
        with patch.object(m,"COUNT",3),self.assertRaisesRegex(RuntimeError,"count mismatch"):
            m.receipt(self.main)

    def test_inflight_change(self):
        self.fixture()
        digest=m.hashlib.file_digest
        def change(src,algo):
            result=digest(src,algo)
            m.os.utime(self.main,(100,100))
            return result
        with patch.object(m.hashlib,"file_digest",change),self.assertRaisesRegex(RuntimeError,"component changed"):
            m.receipt(self.main)

    def test_replaced(self):
        self.fixture()
        self.wal.rename(self.root/"old")
        self.wal.write_bytes(b"xyz")
        with self.assertRaisesRegex(RuntimeError,"identity"):
            m.receipt(self.main)

    def setUp(self):
        d=TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root=Path(d.name)
        self.held=self.root/"hold"/m.NAME
        self.held.parent.mkdir()
        self.main=self.root/m.NAME
        with closing(sqlite3.connect(self.held)) as db:
            db.executescript("""create table data_catalog(source,timeframe,sequence);
            insert into data_catalog values('shared-index-runner','tick',1),('shared-index-runner','tick',2);""")
        # Hosted runners cannot inspect other users' /proc entries.
        # Keep the production scan intact and isolate the fixture process list.
        original=Path.glob
        def glob(path,pattern):
            return iter([Path("/proc/self")]) if path==Path("/proc") else original(path,pattern)
        for ctx in (patch.object(Path,"glob",glob),patch.multiple(m,COUNT=2,HIGH=2,health=lambda:True,controls=lambda:'s',
                                   early=lambda t:None),patch.object(m.r,"BASE",self.root),
                    patch.multiple(m.snap,PHYSICAL_REMOTE=str(self.root/'physical-v1'),
                                   stream_command=lambda:['/usr/bin/rclone','--config','/dev/null'])):
            ctx.start()
            self.addCleanup(ctx.stop)

    def archive(self):
        m.archive(self.held,'s','127.0.0.1')

    def test_real_local_readback(self):
        self.archive()
        self.assertFalse(self.held.exists())
        self.assertTrue((self.held.parent/'verified.json').is_file())
        self.assertEqual(len(list(self.root.rglob("manifest.json"))),1)

    def test_live_path_reappeared(self):
        self.main.write_bytes(b'new')
        with self.assertRaisesRegex(RuntimeError,'reopened'):
            self.archive()
        self.assertEqual(self.main.read_bytes(),b'new')
        self.assertTrue(self.held.exists())

    def test_wal(self):
        Path(str(self.held)+'-wal').touch()
        with self.assertRaisesRegex(RuntimeError,'sidecar'):
            self.archive()
        self.assertTrue(self.held.exists())

    def test_bad_count(self):
        with patch.object(m,"COUNT",3),self.assertRaisesRegex(RuntimeError,'contents'):
            self.archive()
        self.assertTrue(self.held.exists())

    def test_cloud_failure(self):
        with patch.object(m.snap,'readback_manifest',side_effect=OSError), self.assertRaises(OSError):
            self.archive()
        self.assertTrue(self.held.exists())

    def test_restart_on_stop_failure(self):
        self.held.rename(self.main)
        calls=[]
        def run(cmd,**kw):
            calls.append(cmd)
            if cmd[:2]==['systemctl','stop'] and cmd[-1]==m.SERVICE:
                raise RuntimeError("stop failed")
        with patch.object(m.subprocess,'run',side_effect=run), self.assertRaisesRegex(RuntimeError,'stop failed'):
            m.isolate(self.main,self.held,m.snap.physical_identity(self.main),'s')
        self.assertIn(['systemctl','start',m.SERVICE],calls)
        self.assertTrue(self.main.exists())

    def test_inactive_not_confirmed(self):
        self.held.rename(self.main)
        with patch.object(m.subprocess,"run") as run,patch.object(m.r,'inactive',side_effect=RuntimeError("active")),self.assertRaisesRegex(RuntimeError,'active'):
            m.isolate(self.main,self.held,m.snap.physical_identity(self.main),'s')
        self.assertTrue(self.main.exists())
        run.assert_any_call(['systemctl','start',m.SERVICE],check=True)

    def test_offline_handoff(self):
        self.held.rename(self.main)
        with self.main.open("ab") as src:
            src.truncate(8*1024**3)
        lock=self.root/"feed.lock"
        lock.touch()
        with patch.object(m.r,"OWNER",lock),patch.object(m.r,"inactive"), \
             patch.object(m.subprocess,"run") as run,patch.object(m.subprocess,"check_output",return_value="success"):
            m.isolate(self.main,self.held,m.snap.physical_identity(self.main),'s')
        run.assert_any_call(['systemctl','start',m.SERVICE],check=True)
        self.assertTrue(self.held.exists())
        self.assertFalse(self.main.exists())

    def test_hold_if_health_failed(self):
        with patch.object(m,'health',return_value=False),self.assertRaisesRegex(RuntimeError,'health'):
            self.archive()
        self.assertTrue(self.held.exists())

if __name__ == "__main__":
    unittest.main()
