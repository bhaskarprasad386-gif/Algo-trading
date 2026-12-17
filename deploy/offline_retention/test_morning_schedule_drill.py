import datetime as dt
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import morning_schedule_drill as job


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        self.target = dt.datetime(2026,12,17,22,10,tzinfo=job.IST)

    def test_daytime_and_utc(self):
        self.assertEqual(job.next_slot(dt.datetime(2026,12,17,5,tzinfo=dt.timezone.utc)),self.target)

    def test_rollover(self):
        for offset in (-60,0,5000):
            self.assertEqual(job.next_slot(self.target+dt.timedelta(seconds=offset)),
                             self.target+dt.timedelta(days=1))

    def test_delayed_service_blocked(self):
        job.check_slot(self.target+dt.timedelta(seconds=899),self.target)
        for offset in (-1,900,36000):
            with self.assertRaises(RuntimeError):
                job.check_slot(self.target+dt.timedelta(seconds=offset), self.target)

    def test_unit_limits_and_isolation(self):
        command = job.command(Path("/run/fixture/schedule.py"), self.target)
        self.assertIn("--on-calendar=2026-12-17 22:10:00 Asia/Kolkata",command)
        for prop in ("PrivateTmp=yes","ProtectSystem=strict","InaccessiblePaths=/opt/Algo-Trading",
                     "CPUQuota=40%","MemoryMax=512M","KillMode=control-group"):
            self.assertIn("--property="+prop, command)
        self.assertNotIn("--keep",command)

    def test_pinned_release_hashes(self):
        with tempfile.TemporaryDirectory() as folder:
            def blob(args):
                self.assertEqual(args[:2], ["git","show"])
                self.assertTrue(args[2].startswith(job.REV+":deploy/offline_retention/"))
                return Path(__file__).with_name(args[2].split("/")[-1]).read_bytes()
            with patch.object(job.subprocess,"check_output",side_effect=blob):
                self.assertTrue(job.stage(Path(folder)).is_file())

    def test_tampered_blob(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(job.subprocess,"check_output",return_value=b"other"):
            with self.assertRaisesRegex(RuntimeError,"CODE_HASH"):
                job.stage(Path(folder))

    def test_no_success_if_wrong_snapshot_or_retained_bytes(self):
        module = Mock()
        report = dict(status="RESTORE_VERIFIED",records=1852312,components=2,path=None,deletion_authorized=False)
        with tempfile.TemporaryDirectory() as folder:
            for key,value in (("records",1),("components",1),("path","other"),("deletion_authorized",True)):
                module.restore.return_value = {**report,key:value}
                with self.assertRaises(RuntimeError):
                    job.drill(module,Path(folder))
            module.restore.return_value = report
            self.assertEqual(job.drill(module,Path(folder)),report)
            module.restore.assert_called_with(job.REMOTE,job.DIGEST,root=Path(folder),keep=False,timeout=3600)
            (Path(folder)/"leftover").touch()
            with self.assertRaisesRegex(RuntimeError,"STAGING_NOT_EMPTY"):
                job.drill(module,Path(folder))
