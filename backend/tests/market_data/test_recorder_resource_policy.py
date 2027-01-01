"""Kernel preferences are relative, child-only, and never ACK authority."""
import configparser
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep, time_ns
from unittest import TestCase, skipUnless
from unittest.mock import patch
import sys

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.recorder_resource_policy import (
    NICE_ENV, OOM_ENV, apply_recorder_resource_policy,
)
from app.market_data.shared_index_recorder_process import (
    SharedIndexRecorderProcess, _send, _receive,
)
from app.market_data.shared_index_spool_recorder import SpoolRecorderError


def _child(pipe, parent_pid, _path, options, _delay):
    # Synthetic child only. No durable success is ever fabricated by this
    # fixture; an append deliberately remains in flight until child death.
    policy = apply_recorder_resource_policy(
        live_only=options["_spool_live_only"], parent_pid=parent_pid)
    sample = ({"recorder": {"running": True, "failed": False,
                            "resource_policy": policy}}, None)
    _send(pipe, ("ready", sample))
    while True:
        kind, data = _receive(pipe)
        if kind == "status":
            _send(pipe, ("status", sample))
        elif kind == "close":
            _send(pipe, ("closed", None))
            return
        elif kind in ("append", "append_dicts"):
            sleep(30)


def _wait(predicate, timeout=4):
    deadline=monotonic()+timeout
    while monotonic()<deadline:
        if predicate():
            return True
        sleep(.005)
    return predicate()


class ResourcePreferenceTests(TestCase):
    def test_not_enabled_for_dedicated_recorder_or_default(self):
        with patch.dict(os.environ,{NICE_ENV:"2",OOM_ENV:"150"}):
            self.assertEqual(apply_recorder_resource_policy(
                live_only=False,parent_pid=os.getppid())["status"],"DISABLED")
        with patch.dict(os.environ,{NICE_ENV:"0",OOM_ENV:"0"}):
            self.assertEqual(apply_recorder_resource_policy(
                live_only=True,parent_pid=os.getppid())["status"],"DISABLED")

    def test_invalid_preferences_do_not_touch_kernel(self):
        with patch.dict(os.environ,{NICE_ENV:"19",OOM_ENV:"999"}), \
             patch("app.market_data.recorder_resource_policy.os.setpriority") as setter:
            result=apply_recorder_resource_policy(live_only=True,parent_pid=os.getppid())
            self.assertEqual(result["status"],"INVALID_CONFIGURATION")
            setter.assert_not_called()

    def test_wrong_parent_never_changes_process_preferences(self):
        with patch.dict(os.environ,{NICE_ENV:"1",OOM_ENV:"100"}), \
             patch("app.market_data.recorder_resource_policy.os.setpriority") as setter:
            result=apply_recorder_resource_policy(live_only=True,parent_pid=-1)
            self.assertEqual(result["status"],"DEGRADED")
            setter.assert_not_called()

    @skipUnless(sys.platform=="linux","Linux relative scheduler semantics")
    def test_permission_error_visible_without_fencing_recorder(self):
        with patch.dict(os.environ,{NICE_ENV:"1",OOM_ENV:"0"}), \
             patch("app.market_data.recorder_resource_policy.os.getpriority",return_value=0), \
             patch("app.market_data.recorder_resource_policy.os.setpriority",side_effect=PermissionError):
            result=apply_recorder_resource_policy(live_only=True,parent_pid=os.getppid())
            self.assertEqual(result["status"],"DEGRADED")
            self.assertIn("CPU_NICE_PermissionError",result["errors"])

    @skipUnless(sys.platform=="linux","Linux child scheduling and OOM preference")
    def test_spawned_child_preferences_parent_unchanged_and_kill_fences_ticket(self):
        parent_nice=os.getpriority(os.PRIO_PROCESS,0)
        parent_oom=int(Path("/proc/self/oom_score_adj").read_text().strip())
        with TemporaryDirectory() as directory, patch.dict(os.environ,{NICE_ENV:"1",OOM_ENV:"100"}):
            proxy=SharedIndexRecorderProcess(directory+"/journal.sqlite3",
                spool_path=directory+"/journal.spool",live_only=True,_child_target=_child,
                startup_timeout_seconds=5)
            proxy.start()
            try:
                status=proxy.recorder_snapshot()
                self.assertTrue(status["running"])
                child_pid=status["process_pid"]
                policy=status["resource_policy"]
                self.assertIn(policy["status"],("APPLIED","DEGRADED"))
                self.assertEqual(policy["cpu_nice_delta_requested"],1)
                self.assertEqual(policy["oom_score_adj_requested"],100)
                if policy["cpu_nice_after"] is not None:
                    self.assertEqual(policy["cpu_nice_after"],min(19,parent_nice+1))
                    self.assertEqual(os.getpriority(os.PRIO_PROCESS,child_pid),policy["cpu_nice_after"])
                if policy["oom_score_adj_after"] is not None:
                    self.assertGreaterEqual(policy["oom_score_adj_after"],max(parent_oom,100))
                self.assertEqual(os.getpriority(os.PRIO_PROCESS,0),parent_nice)
                self.assertEqual(int(Path("/proc/self/oom_score_adj").read_text().strip()),parent_oom)
                record=MarketDataRecord(InstrumentKey("NSE","NSE","NIFTY"),"NIFTY",
                    InstrumentType.INDEX,time_ns(),ltp=100.,underlying="NIFTY")
                ticket=proxy.submit_admission(record)
                self.assertTrue(_wait(lambda:proxy.recorder_snapshot()["ipc_in_flight"]==1))
                proxy._process.kill()  # emulate child death, NOT an actual kernel OOM
                proxy._process.join(3)
                self.assertTrue(_wait(lambda:proxy.recorder_snapshot()["failed"]))
                with self.assertRaises(SpoolRecorderError):
                    ticket.result(timeout=2)
                self.assertEqual(proxy.recorder_snapshot()["ipc_acked"],0)
            finally:
                with self.assertRaises(SpoolRecorderError):
                    proxy.close()


class UnitResourcePolicyTests(TestCase):
    def _service(self,name):
        root=Path(__file__).resolve().parents[3]
        parser=configparser.ConfigParser(interpolation=None,strict=False)
        parser.read(root/"deploy"/name)
        return parser["Service"]

    def test_feed_uses_weights_and_child_oom_does_not_stop_unit(self):
        for path in ("algo-trading.service","systemd/algo-market-data.service.example"):
            unit=self._service(path)
            self.assertEqual(unit["OOMPolicy"],"continue")
            self.assertEqual(unit["CPUWeight"],"300")
            self.assertEqual(unit["IOWeight"],"300")
            self.assertNotIn("CPUQuota",unit)
            self.assertNotIn("MemoryMax",unit)
            self.assertEqual(unit["KillMode"],"mixed")

    def test_nonessential_helpers_less_priority_no_new_hard_caps(self):
        for path in ("algo-diagnostics.service","algo-telegram-control.service"):
            unit=self._service(path)
            self.assertLess(int(unit["CPUWeight"]),300)
            self.assertLess(int(unit["IOWeight"]),300)
            self.assertGreater(int(unit["OOMScoreAdjust"]),100)
            self.assertNotIn("CPUQuota",unit)
            self.assertNotIn("MemoryMax",unit)

    def test_existing_live_scanner_caps_not_changed(self):
        for name,cpu,memory in (("algo-vptx.service","20%","128M"),
                                ("algo-positioning.service","15%","64M")):
            unit=self._service(name)
            self.assertEqual(unit["CPUQuota"],cpu)
            self.assertEqual(unit["MemoryMax"],memory)
