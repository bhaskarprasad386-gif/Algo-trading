"""Real SQLite and local rclone end-to-end physical archive tests."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import drive_snapshot as s


class StreamingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.p = self.base/'shared_index_observations_2026_12_16.sqlite3'
        self.src = sqlite3.connect(self.p)
        self.addCleanup(self.src.close)
        self.src.execute('PRAGMA journal_mode=WAL')
        self.src.execute('PRAGMA wal_autocheckpoint=0')
        self.src.execute('CREATE TABLE data_catalog(source,timeframe,value)')
        self.src.executemany('INSERT INTO data_catalog VALUES(?,?,?)',
                             [('shared-index-runner','tick',os.urandom(4096)) for _ in range(100)])
        self.src.commit()
        self.assertGreater(Path(str(self.p)+'-wal').stat().st_size,0)
        self.evidence = sqlite3.connect(self.base/'evidence.sqlite3')
        self.addCleanup(self.evidence.close)
        self.evidence.execute('CREATE TABLE copies(name,stamp,sha256,records,remote,verified_at,PRIMARY KEY(name,stamp))')
        s.create_physical_table(self.evidence)
        for name,value in [('ZSTD','/nonexistent/zstd'),('STATE',self.base),('PHYSICAL_REMOTE',str(self.base/'cloud')),
                           ('stream_command',lambda:['rclone','--config','/dev/null','--retries','1'])]:
            p = patch.object(s,name,value)
            p.start()
            self.addCleanup(p.stop)

    @unittest.skipUnless(os.access('/usr/bin/zstd',os.X_OK),'requires zstd')
    def test_zstd_wal(self):
        with patch.object(s,'ZSTD','/usr/bin/zstd'):
            self.test_wal_restore_with_low_space()

    @unittest.skipUnless(os.access('/usr/bin/zstd',os.X_OK),'requires zstd')
    def test_zstd_truncated(self):
        original=s.subprocess.Popen
        def popen(cmd,**kwargs):
            if cmd[-2]=='cat' and cmd[-1].endswith('.zst'):
                f=Path(cmd[-1])
                f.write_bytes(f.read_bytes()[:-2])
            return original(cmd,**kwargs)
        with patch.object(s,'ZSTD','/usr/bin/zstd'),patch.object(s.subprocess,'Popen',popen),self.assertRaises(ValueError):
            s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(0,))

    def test_wal_restore_with_low_space(self):
        with patch.object(s.shutil,'disk_usage',return_value=SimpleNamespace(free=600*1024**2)), \
             patch.object(s.tempfile,'TemporaryDirectory',side_effect=AssertionError('staging prohibited')):
            s.physical_snapshot(self.p,self.evidence)
        records,key=self.evidence.execute('SELECT records,manifest FROM physical_copies').fetchone()
        self.assertEqual(records,100)
        manifest=json.loads(Path(key).read_bytes())
        self.assertEqual(set(manifest['files']),{self.p.name,self.p.name+'-wal'})
        dest=self.base/'restore'
        dest.mkdir()
        for name,data in manifest['files'].items():
            if s.ZSTD=='/usr/bin/zstd':
                self.assertEqual(manifest['format'],'sqlite-physical-v2')
                self.assertEqual(manifest['compression'],'zstd')
                raw=subprocess.check_output([s.ZSTD,'-dc',data['remote']])
            else:
                raw=gzip.decompress(Path(data['remote']).read_bytes())
            self.assertEqual(len(raw),data['bytes'])
            self.assertEqual(hashlib.sha256(raw).hexdigest(),data['sha256'])
            (dest/name).write_bytes(raw)
        with sqlite3.connect(dest/self.p.name) as restored:
            self.assertEqual(restored.execute('PRAGMA integrity_check').fetchone(),('ok',))
            self.assertEqual(restored.execute('SELECT * FROM data_catalog').fetchall(),
                             self.src.execute('SELECT * FROM data_catalog').fetchall())
        s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(1,))

    def test_closed_db(self):
        self.src.close()
        self.assertFalse(Path(str(self.p)+'-wal').exists())
        s.physical_snapshot(self.p,self.evidence)
        key=self.evidence.execute('SELECT manifest FROM physical_copies').fetchone()[0]
        manifest=json.loads(Path(key).read_bytes())
        self.assertEqual(set(manifest['files']),{self.p.name})
        raw=gzip.decompress(Path(manifest['files'][self.p.name]['remote']).read_bytes())
        self.assertEqual(raw,self.p.read_bytes())

    def test_source_change_rejected(self):
        original=s.stream_component
        def change(*args):
            result=original(*args)
            self.src.execute('INSERT INTO data_catalog VALUES(?,?,?)',('shared-index-runner','tick',1))
            self.src.commit()
            return result
        with patch.object(s,'stream_component',change),self.assertRaisesRegex(ValueError,'source changed'):
            s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(0,))

    def test_corrupt_readback_rejected(self):
        # A successful transfer followed by wrong bytes must not yield a receipt.
        original=s.subprocess.Popen
        def popen(cmd,**kwargs):
            if cmd[-2]=='cat' and cmd[-1].endswith('.gz'):
                return original(['python3','-c','import gzip,sys;sys.stdout.buffer.write(gzip.compress(b"wrong"))'],**kwargs)
            return original(cmd,**kwargs)
        with patch.object(s.subprocess,'Popen',popen),self.assertRaisesRegex(ValueError,'readback mismatch'):
            s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(0,))

    def test_manifest_failure_rejected(self):
        with patch.object(s,'readback_manifest',side_effect=ValueError('manifest failed')),self.assertRaises(ValueError):
            s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(0,))

    def test_reserve(self):
        with patch.object(s.shutil,'disk_usage',return_value=SimpleNamespace(free=10)),self.assertRaisesRegex(OSError,'evidence reserve'):
            s.physical_snapshot(self.p,self.evidence)
        self.assertEqual(self.evidence.execute('SELECT count(*) FROM physical_copies').fetchone(),(0,))


    def test_optional_source_read_rate_limit(self):
        with patch.dict(os.environ, {'ALGO_SNAPSHOT_MAX_READ_MIB_S': '2'}):
            self.assertEqual(s.upload_rate_limit_bytes_per_second(), 2 * 1024 * 1024)
        with patch.dict(os.environ, {'ALGO_SNAPSHOT_MAX_READ_MIB_S': '0'}):
            self.assertEqual(s.upload_rate_limit_bytes_per_second(), 0)
        with patch.dict(os.environ, {'ALGO_SNAPSHOT_MAX_READ_MIB_S': '-1'}):
            with self.assertRaisesRegex(ValueError, 'invalid ALGO_SNAPSHOT_MAX_READ_MIB_S'):
                s.upload_rate_limit_bytes_per_second()

    def test_source_read_throttle_never_sleeps_when_disabled_or_caught_up(self):
        with patch.object(s.time, 'monotonic', return_value=3.0), \
             patch.object(s.time, 'sleep') as sleeper:
            s.throttle_source_read(8 * 1024 * 1024, 0.0, 0)
            s.throttle_source_read(2 * 1024 * 1024, 0.0, 1024 * 1024)
            sleeper.assert_not_called()

    def test_source_read_throttle_waits_only_for_missing_budget(self):
        with patch.object(s.time, 'monotonic', return_value=0.5), \
             patch.object(s.time, 'sleep') as sleeper:
            s.throttle_source_read(2 * 1024 * 1024, 0.0, 1024 * 1024)
            sleeper.assert_called_once_with(1.5)



    def test_physical_component_qualification_accepts_valid_wal_pair(self):
        expected = s.physical_identity(self.p)
        self.assertGreater(expected['-wal'][2], 32)
        s.qualify_physical_sqlite_components(self.p, expected)

    def test_physical_component_qualification_rejects_partial_wal_frame(self):
        expected = s.physical_identity(self.p)
        expected['-wal'] = [*expected['-wal'][:2], expected['-wal'][2] - 1,
                            *expected['-wal'][3:]]
        with self.assertRaisesRegex(ValueError, 'incomplete SQLite WAL frame'):
            s.qualify_physical_sqlite_components(self.p, expected)

    def test_physical_component_qualification_rejects_invalid_db_header(self):
        bad = self.base / 'bad.sqlite3'
        bad.write_bytes(b'X' * 4096)
        with self.assertRaisesRegex(ValueError, 'invalid physical SQLite database header'):
            s.qualify_physical_sqlite_components(bad, {'': [0, 0, 4096, 0, 0]})



    def test_restored_pair_qualification_accepts_matching_rows(self):
        restored = self.base / 'restored'
        restored.mkdir()
        db_path = restored / self.p.name
        wal_path = Path(str(db_path) + '-wal')
        db_path.write_bytes(self.p.read_bytes())
        wal_path.write_bytes(Path(str(self.p) + '-wal').read_bytes())
        self.assertEqual(s.verify_restored_physical_pair(db_path, wal_path, 100), 100)

    def test_restored_pair_qualification_rejects_wrong_row_count(self):
        restored = self.base / 'wrong-count'
        restored.mkdir()
        db_path = restored / self.p.name
        wal_path = Path(str(db_path) + '-wal')
        db_path.write_bytes(self.p.read_bytes())
        wal_path.write_bytes(Path(str(self.p) + '-wal').read_bytes())
        with self.assertRaisesRegex(ValueError, 'row count mismatch'):
            s.verify_restored_physical_pair(db_path, wal_path, 101)



    def test_remote_restore_qualification_local_rclone(self):
        s.physical_snapshot(self.p, self.evidence)
        manifest_key = self.evidence.execute(
            'SELECT manifest FROM physical_copies').fetchone()[0]
        result = s.qualify_remote_physical_restore(manifest_key, scratch_dir=self.base)
        self.assertEqual(result['status'], 'RESTORE_VERIFIED')
        self.assertEqual(result['records'], 100)
        self.assertEqual(result['database'], self.p.name)
        self.assertFalse(list(self.base.glob('algo-restore-*')))

    def test_remote_restore_rejects_corrupt_manifest_checksum(self):
        s.physical_snapshot(self.p, self.evidence)
        manifest_key = Path(self.evidence.execute(
            'SELECT manifest FROM physical_copies').fetchone()[0])
        manifest = json.loads(manifest_key.read_text())
        manifest['files'][self.p.name]['sha256'] = '0' * 64
        manifest_key.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
            s.qualify_remote_physical_restore(str(manifest_key), scratch_dir=self.base)
        self.assertFalse(list(self.base.glob('algo-restore-*')))

    def test_remote_restore_rejects_insufficient_scratch_disk(self):
        s.physical_snapshot(self.p, self.evidence)
        manifest_key = self.evidence.execute(
            'SELECT manifest FROM physical_copies').fetchone()[0]
        with patch.object(s.shutil, 'disk_usage', return_value=SimpleNamespace(free=1)):
            with self.assertRaisesRegex(OSError, 'restore disk reserve'):
                s.qualify_remote_physical_restore(manifest_key, scratch_dir=self.base)

    def test_anonymous_memory_guard_ignores_reclaimable_page_cache(self):
        cg = self.base / 'cgroup'
        cg.mkdir()
        (cg / 'memory.max').write_text('1000')
        (cg / 'memory.stat').write_text('anon 100\nfile 890\n')
        s.guard_snapshot_anonymous_memory(cg)
        (cg / 'memory.stat').write_text('anon 800\nfile 100\n')
        with self.assertRaisesRegex(MemoryError, 'anonymous memory'):
            s.guard_snapshot_anonymous_memory(cg)



    def test_transfer_retry_once_after_connection_failure(self):
        with patch.object(s, 'physical_snapshot',
                          side_effect=[ConnectionError('offline'), None]) as snapshot, \
             patch.object(s.time, 'sleep') as sleep:
            s.physical_snapshot_with_retry(self.p, self.evidence)
        self.assertEqual(snapshot.call_count, 2)
        sleep.assert_called_once_with(2)

    def test_transfer_retry_does_not_retry_corrupt_readback(self):
        with patch.object(s, 'physical_snapshot',
                          side_effect=ValueError('physical readback mismatch')) as snapshot:
            with self.assertRaisesRegex(ValueError, 'readback mismatch'):
                s.physical_snapshot_with_retry(self.p, self.evidence)
        snapshot.assert_called_once()

    def test_transfer_retry_is_bounded(self):
        with patch.object(s, 'physical_snapshot',
                          side_effect=ConnectionError('offline')) as snapshot, \
             patch.object(s.time, 'sleep'):
            with self.assertRaises(ConnectionError):
                s.physical_snapshot_with_retry(self.p, self.evidence)
        self.assertEqual(snapshot.call_count, 2)



if __name__=='__main__':
    unittest.main()
