import datetime as dt
from pathlib import Path
import os,sqlite3,sys,tempfile,unittest
from threading import Lock
from types import SimpleNamespace as NS
from unittest.mock import patch,Mock
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'backend/app/market_data'))
import journal_retention as j

class Morning(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        base=Path(t.name)
        self.now=dt.datetime(2026,12,17,6,45,tzinfo=j.IST)
        self.day=self.now.date()
        self.files=[base/f'shared_index_observations_2026_12_{i}.sqlite3' for i in (15,16,17)]
        for p in self.files:
            p.write_bytes(b'fixture')
        self.old=self.files[0]
        self.stop=Mock()
        self.stop.is_set.return_value=False
        self.stop.wait.side_effect=lambda _: self.advance()
        cat=NS(_catalog_lock=Lock(),_catalogs={},_instrument_cache={},_instrument_shard_cache={},
               _guard_shared_replay_retention=lambda:None,release_previous_shard=lambda p:None,
               shard_paths=lambda:tuple(self.files))
        self.obj=NS(_retention_stop=self.stop,_close_lock=Lock(),_closed=False,_closing=False,
                    _external_replay_enabled=False,_serialized_repository=NS(_lock=Lock()),
                    repository=NS(catalog=cat),_consumer_checkpoint_lock=Lock())
        for obj in [patch.dict(os.environ,ALGO_JOURNAL_RETENTION='audit',ALGO_RETENTION_0815='1'),
                    patch.multiple(j,BASE=base,STATE=base,now_ist=lambda:self.now,
                        prepare=lambda p:dict(identity=j.identity(p),name=p.name,rows=2,high=2,
                            verified=True,key='fixture'),verify_controls=lambda *a:None)]:
            obj.start()
            self.addCleanup(obj.stop)

    def advance(self,minute=15):
        self.assertTrue(self.old.exists())
        self.now=self.now.replace(hour=8,minute=minute)
        return False

    def test_retire(self):
        j.morning_cycle(self.obj,self.day)
        self.assertFalse(self.old.exists())
        self.assertTrue(all(p.exists() for p in self.files[1:]))
        with sqlite3.connect(j.STATE/'handoff.sqlite3') as db:
            self.assertEqual(db.execute('select status from handoff').fetchone(),('RETIRED',))

    def test_missed(self):
        self.stop.wait.side_effect=lambda _:self.advance(16)
        with self.assertRaises(RuntimeError): j.morning_cycle(self.obj,self.day)
        self.assertTrue(self.old.exists())

    def test_late(self):
        def late(_):
            self.old.write_bytes(b'late write')
            return self.advance()
        self.stop.wait.side_effect=late
        with self.assertRaises(RuntimeError): j.morning_cycle(self.obj,self.day)
        self.assertTrue(self.old.exists())

    def test_interrupted(self):
        self.stop.wait.side_effect=lambda _:True
        j.morning_cycle(self.obj,self.day)
        self.assertTrue(self.old.exists())

    def test_slots(self):
        for day,h,m in [(17,8,14),(17,8,16),(17,18,30),(19,8,15),(25,8,15)]:
            self.now=self.now.replace(day=day,hour=h,minute=m)
            with self.assertRaises(RuntimeError): j.deletion_slot(self.now.date())

    def test_cloud_failure(self):
        with patch.object(j,'prepare',side_effect=OSError()),self.assertRaises(OSError):
            j.morning_cycle(self.obj,self.day)
        self.assertTrue(self.old.exists())

if __name__=='__main__':
    unittest.main()
