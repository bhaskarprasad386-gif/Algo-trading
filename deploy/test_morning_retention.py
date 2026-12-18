import datetime as dt
from pathlib import Path
import os,sqlite3,sys,tempfile,unittest
from threading import Lock, current_thread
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
        cp=sqlite3.connect(":memory:")
        self.addCleanup(cp.close)
        cp.execute("create table shared_index_consumer_checkpoints(consumer_name text primary key,sequence integer)")
        cp.executemany("insert into shared_index_consumer_checkpoints values(?,?)", [("a",2),("b",3)])
        cp.commit()
        self.obj._consumer_checkpoint_db=cp
        self.obj._sequence_coordinator=NS(stream_identity="a"*32)
        self.obj._retention_registry=j.ConsumerRegistry()
        self.hub=NS(_lock=Lock(),_running=True,_checkpoint_operations={},_consumers={
            name:NS(name=name, durable_journal=self.obj,failed=False,stopping=False,
                    thread=current_thread(),checkpoint_sequence=seq) for name,seq in (("a",2),("b",3))})
        self.obj._retention_registry.bind(self.hub)
        for obj in [patch.dict(os.environ,ALGO_JOURNAL_RETENTION='audit',ALGO_RETENTION_0815='1'),
                    patch.multiple(j,BASE=base,STATE=base,now_ist=lambda:self.now,
                        prepare=lambda p:dict(identity=j.identity(p),name=p.name,rows=2,high=2,
                            verified=True,key='fixture',stream='a'*32,consumers=['a','b']))]:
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

    def held(self):
        with self.assertRaises(RuntimeError):
            j.morning_cycle(self.obj, self.day)
        self.assertTrue(all(path.exists() for path in self.files))

    def test_missing_registered_consumer(self):
        del self.hub._consumers["b"]
        self.held()

    def test_wrong_names_same_count(self):
        other=self.hub._consumers.pop("b")
        other.name="c"
        self.hub._consumers["c"]=other
        self.held()

    def test_extra_consumer_without_checkpoint(self):
        self.hub._consumers["new"]=NS(durable_journal=self.obj)
        self.held()

    def test_failed_consumer(self):
        self.hub._consumers["a"].failed=True
        self.held()

    def test_live_cursor_behind(self):
        self.hub._consumers["a"].checkpoint_sequence=1
        self.held()

    def test_database_cursor_behind(self):
        self.obj._consumer_checkpoint_db.execute("update shared_index_consumer_checkpoints set sequence=1")
        self.held()

    def test_registration_pending(self):
        self.hub._checkpoint_operations["c"]={}
        self.held()

    def test_ambiguous_hub(self):
        self.obj._retention_registry.bind(NS())
        self.held()

    def test_busy_hub_no_prepared_marker(self):
        with self.hub._lock:
            self.held()
        with sqlite3.connect(j.STATE/"handoff.sqlite3") as db:
            self.assertEqual(db.execute("select status from handoff").fetchone(), ("AUDIT",))

    def test_stream_changed(self):
        self.obj._sequence_coordinator.stream_identity="b"*32
        self.held()

    def test_last_moment_change(self):
        original=j.finalize
        def changed(*args):
            self.hub._consumers["a"].stopping=True
            original(*args)
        with patch.object(j,"finalize",side_effect=changed):
            self.held()

    def test_under_exclusive_locks(self):
        original=Path.unlink
        def check(path):
            self.assertTrue(self.hub._lock.locked())
            self.assertTrue(self.obj._consumer_checkpoint_lock.locked())
            self.assertTrue(self.obj.repository.catalog._catalog_lock.locked())
            self.assertTrue(self.obj._serialized_repository._lock.locked())
            original(path)
        with patch.object(Path,"unlink",check):
            j.morning_cycle(self.obj,self.day)
        self.assertFalse(self.old.exists())

    def test_non_durable_consumer_ignored(self):
        self.hub._consumers["queue"]=NS(durable_journal=None)
        j.morning_cycle(self.obj,self.day)
        self.assertFalse(self.old.exists())

    def daily_fixture(self):
        flag=patch.dict(os.environ,ALGO_RETENTION_DAILY="1")
        flag.start()
        self.addCleanup(flag.stop)
        self.files.pop(1)
        names=["iv-skew-flip-banknifty_monthly","iv-skew-flip-nifty_weekly"]
        for old,new in zip(("a","b"),names):
            c=self.hub._consumers.pop(old)
            c.name=new
            self.hub._consumers[new]=c
            self.obj._consumer_checkpoint_db.execute("update shared_index_consumer_checkpoints set consumer_name=? where consumer_name=?",(new,old))
        self.obj._spool_recorder=NS(_lock=Lock(),_thread=current_thread(),_cursor=3,_checkpoint_cursor=3,
            _append_pending=[],_append_in_flight=0,_append_flushing=False,_failed_error=None)
        (j.BASE/"shared_index_observations.sqlite3.spool").write_bytes(b"123")
        (j.BASE/"shared_index_observations.sqlite3.spool.checkpoint").write_text('{"version":1,"offset":3}')
        proof=patch.object(j,"prepare",lambda p:dict(identity=j.identity(p),name=p.name,rows=2,high=2,
            verified=True,key="fixture",stream="a"*32,consumers=names,today=j.identity_main(self.files[-1])))
        proof.start()
        self.addCleanup(proof.stop)

    def test_daily_only_older(self):
        self.daily_fixture()
        j.morning_cycle(self.obj,self.day)
        self.assertFalse(self.old.exists())
        self.assertTrue(self.files[-1].exists())

    def test_daily_no_today(self):
        self.daily_fixture()
        self.files.pop()
        self.held()

    def test_daily_uncommitted(self):
        self.daily_fixture()
        self.obj._spool_recorder._checkpoint_cursor=2
        self.held()

    def test_daily_busy(self):
        self.daily_fixture()
        self.obj._spool_recorder._append_in_flight=1
        self.held()

    def test_daily_replace_today(self):
        self.daily_fixture()
        def replace(_):
            self.files[-1].rename(j.BASE/"previous")
            self.files[-1].write_bytes(b"new")
            return self.advance()
        self.stop.wait.side_effect=replace
        self.held()

    def test_daily_readback_failed(self):
        self.daily_fixture()
        with patch.object(j,"prepare",side_effect=RuntimeError("bad archive")):
            self.held()

    def test_daily_weekend_window(self):
        self.daily_fixture()
        self.now=self.now.replace(day=19,hour=8,minute=15)
        j.deletion_slot(self.now.date())
        self.now=self.now.replace(minute=16)
        with self.assertRaises(RuntimeError):
            j.deletion_slot(self.now.date())

if __name__=='__main__':
    unittest.main()
