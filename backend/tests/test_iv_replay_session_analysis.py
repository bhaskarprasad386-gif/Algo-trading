"""Pure synthetic clock and resource-contract tests; no live dependencies."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from app.backtesting import iv_replay_isolation as guard
from app.backtesting import iv_session_analysis as analysis
from app.backtesting import iv_full_day as full

NS=10**9
START=1_000_000*NS
END=START+1200*NS


def event(offset, side="BULLISH", symbol="NIFTY", ident="signal"):
    return {"event_id":ident,"underlying":symbol,"direction":side,
            "strategy":"IV_VOLUME_MOMENTUM","decision_ns":START+offset*NS,
            "reference_spot":100.}


def tape():
    return {"NIFTY":[(START+i*NS,100. if i<650 else 101.) for i in range(1200)],
            "BANKNIFTY":[]}


class MoveTests(unittest.TestCase):
    def audit(self, rows, events=(), end=END):
        return analysis.move_inventory(rows,events,start=START,end=end,symbols=("NIFTY",),barrier_bps=50)["indices"]["NIFTY"]

    def test_crossings_independent_and_early_lead(self):
        c=self.audit(tape(),[event(50),event(100,ident="later"),event(800,ident="late")])
        for seconds in ("300","600"):
            self.assertEqual(c[seconds]["crossings"],1)
            move=c[seconds]["moves"][0]
            self.assertEqual(move["matched_event_id"],"later")
            self.assertEqual(move["lead_seconds_to_crossing"],550)
            self.assertEqual(move["earliest_prior_lead_seconds"],600)
            self.assertEqual(c[seconds]["latest_prior_lead_at_least_300s"],1)
        self.assertEqual(self.audit(tape())["300"]["no_matched_alert"],1)

    def test_late_and_wrong_direction_not_prior(self):
        c=self.audit(tape(),[event(640,"BEARISH"),event(700)])
        self.assertEqual(c["300"]["after_crossing"],1)
        self.assertEqual(c["300"]["moves"][0]["lead_seconds_to_crossing"],-50)

    def test_gap_censors_no_missing_signal_claim(self):
        rows=tape()
        rows["NIFTY"]=[(t,p) for t,p in rows["NIFTY"] if not START+620*NS<t<START+700*NS]
        c=self.audit(rows)
        self.assertEqual(c["300"]["censored"],1)
        self.assertEqual(c["300"]["crossings"],0)
        self.assertEqual(c["300"]["censored_reasons"]["INTERNAL_OBSERVATION_GAP"],1)

    def test_full_grid_and_partial_tail(self):
        c=self.audit({"NIFTY":[]},end=START+750*NS)
        self.assertEqual(c["600"]["windows"],2)
        self.assertEqual(c["600"]["censored"],2)
        self.assertEqual(c["600"]["censored_reasons"]["PARTIAL_SESSION_WINDOW"],1)

    def test_strategy_outcome_never_counts_censored_as_loss(self):
        events=[event(0),event(1180,ident="end")]
        spots=[{"underlying":"NIFTY","source_timestamp_ns":t,"price":p} for t,p in tape()["NIFTY"]]
        rows=full.elapsed_outcomes(events,spots)
        r=analysis.performance_summary(rows)["groups"]["NIFTY:IV_VOLUME_MOMENTUM:BULLISH"]
        self.assertEqual(r["accepted_signals"],2)
        self.assertEqual(r["horizons_seconds"]["60"]["observed"],1)
        self.assertEqual(r["horizons_seconds"]["60"]["censored"],1)
        self.assertEqual(r["horizons_seconds"]["60"]["negative"],0)
        self.assertEqual(r["horizons_seconds"]["60"]["flat"],1)


class IsolationTests(unittest.TestCase):
    LIMITS={"cpu.max":"25000 100000","memory.max":str(guard.MAX_MEMORY),
            "memory.swap.max":"0","pids.max":"16","io.max":"8:0 rbps=4194304 wbps=1048576 riops=max wiops=max"}
    def check(self, **changes):
        settings={**self.LIMITS,**changes}
        return guard.validate_limits(settings.__getitem__,device="8:0")

    def test_exact_limits(self):
        self.assertEqual(self.check()["memory_max_bytes"],guard.MAX_MEMORY)

    def test_reject_unbounded_or_oversized_limits(self):
        for field, value in (("cpu.max","max 100000"),("cpu.max","25001 100000"),
                             ("memory.max","max"),("memory.max",str(guard.MAX_MEMORY+1)),
                             ("memory.swap.max","1"),("pids.max","17"),
                             ("io.max","8:0 rbps=max wbps=1048576"),
                             ("io.max","8:1 rbps=4194304 wbps=1048576"),
                             ("io.max","8:0 rbps=4194304 wbps=1048577")):
            with self.subTest(field=field,value=value),self.assertRaises(ValueError):
                self.check(**{field:value})

    def test_environment_flag_not_enough_even_for_preflight(self):
        from hashlib import sha256
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)/"input"; root.mkdir()
            out=Path(work)/"output"; out.mkdir()
            with patch("app.backtesting.iv_replay_isolation.verify_worker",side_effect=ValueError("actual cgroup required")) as verify:
                with self.assertRaisesRegex(ValueError,"actual cgroup"):
                    full.main(["--session","2026-12-11","--input-root",str(root),"--output",str(out),
                               "--iv-db","not-read.sqlite","--iv-sha256","0"*64])
                verify.assert_called_once()
            self.assertEqual(list(out.iterdir()),[])

    def test_output_guard_rejects_symlink_and_storage_pressure(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)
            with patch.object(guard.os,"statvfs",return_value=SimpleNamespace(f_bavail=1,f_frsize=4096)):
                with self.assertRaisesRegex(ValueError,"free disk reserve"):
                    guard.guard_output(root)
            (root/"iv-invalid").symlink_to("/tmp")
            with self.assertRaisesRegex(ValueError,"output entries"):
                guard.guard_output(root)


class FullSessionSyntheticTests(unittest.TestCase):
    def test_both_index_full_session_streaming_coverage(self):
        """Synthetic 375 buckets with real roster sizes; no evaluator or live data."""
        from datetime import date
        import sqlite3
        import json
        from hashlib import sha256
        import tracemalloc
        day=date(2000,1,3)
        start,_=full.bounds(day)
        with tempfile.TemporaryDirectory() as work:
            path=Path(work)/"iv.sqlite"
            journal=Path(work)/"futures.sqlite"
            with sqlite3.connect(path) as db,sqlite3.connect(journal) as fdb:
                db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+")")
                db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
                fdb.execute("CREATE TABLE data_catalog (source,timeframe,sequence,timestamp_ns,instrument,payload_json,payload_hash)")
                seq=0
                for minute in range(375):
                    t=start+minute*60*NS
                    for idx,symbol in enumerate(full.SYMBOLS):
                        price=10000.+idx*10000
                        expiry="2000-01-06" if idx==0 else "2000-01-27"
                        db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",(symbol,t,t,price))
                        rows=[]
                        for leg in range(full.LIMITS[symbol]):
                            side=("CE","PE")[leg%2]
                            rows.append((symbol+str(leg),symbol,expiry,price+(leg//2)*50,side,t,t,t,price,
                                10.0,"ANGEL_ONE",t,10,11,10.5,1000,t,100+minute,"WS_QUOTE"))
                        db.executemany("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in rows[0])+")",rows)
                        seq+=1
                        token=str(idx+1)
                        p=json.dumps(dict(underlying=symbol,instrument_type="future",token=token,
                            exchange="NFO",segment="NFO",expiry="2000-01-27",timestamp_ns=t,
                            received_at_wall_ns=t,ltp=price+10,oi=1000,volume=100+minute))
                        fdb.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",
                            ("shared-index-runner","tick",seq,t,"NFO:NFO:"+token,p,sha256(p.encode()).hexdigest()))
            # This is the reader's bounded preflight path, not a live evaluator
            # latency benchmark. Do not impose a historical 500ms gate.
            args=SimpleNamespace(session=day,execute=False,allow_partial=False,move_bps=None)
            tracemalloc.start()
            try:
                report=full.run_saved(args,path,journal,full.SYMBOLS)
                _,peak=tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertEqual(report["coverage_errors"],[])
            self.assertEqual(report["coverage"]["rows"],375*48)
            self.assertEqual(report["coverage"]["futures_rows"],750)
            self.assertEqual(report["signals"],[])
            self.assertFalse(report["runtime_parity"])
            self.assertLess(peak,64*1024**2)

