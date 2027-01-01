"""Synthetic qualification contract; real VPS is not touched."""
import errno
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch,MagicMock

from app.backtesting import iv_replay_qualification as q
from app.backtesting import iv_full_day as full


def record(context):
    return {"contract":q.CONTRACT,"status":"QUALIFIED_OFFLINE_WORKER","context":context,
            "real_market_data_used":False,"evaluator_executed":False,"live_feed_continuity_certified":False,
            "production_recorder_certified":False,"checks":{"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
              "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True}}


class QualificationTests(unittest.TestCase):
    def test_same_boot_code_and_resource_controls_required(self):
        context={"boot_sha256":"boot","code_sha":"code","controls":{"memory_max_bytes":768*1024**2}}
        r=record(context)
        q.validate_record(r,context)
        for changed in ({"boot_sha256":"new boot"},{"code_sha":"new code"},{"controls":{"memory_max_bytes":1}}):
            with self.subTest(changed=changed),self.assertRaisesRegex(ValueError,"does not match"):
                q.validate_record(r,{**context,**changed})
        r["live_feed_continuity_certified"]=True
        with self.assertRaises(ValueError): q.validate_record(r,context)

    def test_checksum_and_checks(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"qualification.json"
            ctx={"synthetic":True}
            path.write_text(json.dumps(record(ctx)))
            pin=sha256(path.read_bytes()).hexdigest()
            with patch.object(q,"qualification_context",return_value=ctx):
                self.assertTrue(q.verify_qualification(path,pin,{})["qualified_offline_worker"])
                with self.assertRaisesRegex(ValueError,"synthetic reader load"):
                    q.verify_qualification(path,pin,{},require_load=True)
                with self.assertRaisesRegex(ValueError,"checksum"): q.verify_qualification(path,"0"*64,{})
                bad=record(ctx); bad["checks"]["internet_socket_families_denied"]["AF_INET"]=False
                path.write_text(json.dumps(bad))
                with self.assertRaisesRegex(ValueError,"checks incomplete"):
                    q.verify_qualification(path,sha256(path.read_bytes()).hexdigest(),{})

    def test_socket_probe_denial_and_unrestricted_fails_without_connecting(self):
        with patch.object(q.socket,"socket",side_effect=OSError(errno.EPERM,"synthetic denial")) as sock:
            self.assertEqual(q.socket_fence(),{"AF_INET":True,"AF_INET6":True})
            self.assertEqual(sock.call_count,2)
        obj=MagicMock()
        with patch.object(q.socket,"socket",return_value=obj):
            with self.assertRaisesRegex(ValueError,"not enforced"): q.socket_fence()
        obj.close.assert_called_once()
        obj.connect.assert_not_called()

    def test_qualification_cli_cannot_select_date_or_execute(self):
        with self.assertRaises(SystemExit):
            full.main(["--qualify-isolation","--input-root","/unused","--output","/unused",
                       "--session","2000-01-03","--execute"])

    def test_real_preflight_requires_qualification_before_market_file_access(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/"input"; root.mkdir()
            out=Path(temp)/"output"; out.mkdir()
            with patch("app.backtesting.iv_replay_isolation.verify_worker",return_value={}), \
                 patch("app.backtesting.iv_replay_isolation.worker_sample",return_value={}), \
                 patch.object(full,"fingerprint") as fingerprint:
                with self.assertRaisesRegex(ValueError,"qualify-isolation"):
                    full.main(["--session","2000-01-03","--input-root",str(root),"--output",str(out),
                               "--iv-db","not-read.sqlite","--iv-sha256","a"*64])
                fingerprint.assert_not_called()
