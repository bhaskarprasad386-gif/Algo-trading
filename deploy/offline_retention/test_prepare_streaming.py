"""Test the no-staging closed SQLite backup, without enabling retirement."""
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import subprocess

import prepare as p


class PrepareStreamingTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.base=Path(t.name)
        self.old=self.base/'shared_index_observations_2026_12_15.sqlite3'
        self.new=self.base/'shared_index_observations_2026_12_16.sqlite3'
        for path,seq in ((self.old,1),(self.new,2)):
            db=sqlite3.connect(path)
            db.execute('CREATE TABLE data_catalog(source,timeframe,sequence)')
            db.execute('INSERT INTO data_catalog VALUES(?,?,?)',('shared-index-runner','tick',seq))
            db.commit()
            db.close()
        for key,val in [('BASE',self.base),('STATE',self.base),('window',lambda:None),
                        ('REMOTE',str(self.base/'cloud')),('controls',lambda high:('a'*32,('a','b'))),
                        ('inventory',lambda:[self.new,self.old])]:
            patcher=patch.object(p.r,key,val)
            patcher.start()
            self.addCleanup(patcher.stop)
        original=subprocess.Popen
        def local(cmd,**kwargs):
            return original(['rclone','--config','/dev/null']+cmd[-2:],**kwargs)
        patcher=patch.object(subprocess,'Popen',local)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_closed_stream(self):
        with patch.object(p.shutil,'disk_usage',return_value=SimpleNamespace(free=600*1024**2)), \
             patch.object(p.shutil,'copyfile',side_effect=AssertionError('no staging')):
            receipt=p.prepare(self.old.name)
        self.assertTrue(receipt['verified'])
        self.assertEqual(receipt['rows'],1)
        self.assertTrue(self.old.exists())
        import gzip
        self.assertEqual(gzip.decompress(Path(receipt['key']).read_bytes()),self.old.read_bytes())

    def test_low_space_held(self):
        with patch.object(p.shutil,'disk_usage',return_value=SimpleNamespace(free=1)),self.assertRaisesRegex(RuntimeError,'insufficient scratch'):
            p.prepare(self.old.name)
        self.assertTrue(self.old.exists())

    def test_changed_during_cloud(self):
        orig=p.r.verify_remote
        def change(*args):
            orig(*args)
            with self.old.open('ab') as f:
                f.write(b'x')
        with patch.object(p.r,'verify_remote',change),self.assertRaisesRegex(RuntimeError,'changed during readback'):
            p.prepare(self.old.name)
        self.assertTrue(self.old.exists())


if __name__=='__main__':
    unittest.main()
