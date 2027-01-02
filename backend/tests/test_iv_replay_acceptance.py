"""Synthetic acceptance and launcher negative gates; never start systemd."""
import os
from pathlib import Path
import subprocess
import shutil
import tempfile
import sys
import unittest

from app.backtesting.iv_replay_qualification import LOAD_COUNTS, validate_reader_load

ROOT=Path(__file__).resolve().parents[2]
LAUNCHER=ROOT/"backend/scripts/run_iv_full_day_isolated.sh"


class AcceptanceTests(unittest.TestCase):
    def test_exact_five_second_load_schema(self):
        good={"contract":"iv-replay-synthetic-reader-benchmark-v1",
              "synthetic_only":True,"cadence_seconds":5,"indices":["NIFTY","BANKNIFTY"],
              **LOAD_COUNTS,"source_bytes":60000000,"fixture_generation_seconds":3,
              "reader_wall_seconds":5,"reader_cpu_seconds":4,
              "process_peak_rss_bytes_including_fixture":50000000,
              "option_rows_per_second":43200,"actual_archive_or_vps_certified":False,
              "live_latency_measured":False,"evaluator_executed":False}
        validate_reader_load(good)
        for key,value in (("option_rows",215999),("frames",8999),("cadence_seconds",60),
                          ("source_bytes",129*1024**2),("reader_cpu_seconds",float("nan")),
                          ("evaluator_executed",True),("actual_archive_or_vps_certified",True),
                          ("indices",["NIFTY"])):
            with self.subTest(key=key),self.assertRaises(ValueError):
                validate_reader_load({**good,key:value})

    def test_process_local_fence_denies_live_import_socket_and_spawn(self):
        code="""import socket, subprocess
from app.backtesting.iv_replay_acceptance import install_test_fence
install_test_fence()
for action in (lambda: __import__('app.scanner'), lambda: socket.socket(socket.AF_INET,socket.SOCK_STREAM), lambda: subprocess.Popen(['/nonexistent-iv-synthetic-test'])):
    try:
        action()
    except RuntimeError as exc:
        assert 'forbidden by synthetic acceptance' in str(exc), str(exc)
    else:
        raise AssertionError('forbidden operation was not blocked')
"""
        env={**os.environ,"PYTHONPATH":str(ROOT/"backend"),"PYTHONDONTWRITEBYTECODE":"1"}
        p=subprocess.run([sys.executable,"-B","-c",code],env=env,timeout=15,capture_output=True,text=True)
        self.assertEqual(p.returncode,0,p.stderr)

    def test_acceptance_cli_rejects_wrong_sha_and_ignored_checkout_content(self):
        with tempfile.TemporaryDirectory() as temp:
            repo=Path(temp)
            script=repo/"backend/scripts/accept_iv_replay_synthetic.py"
            script.parent.mkdir(parents=True)
            shutil.copyfile(ROOT/"backend/scripts/accept_iv_replay_synthetic.py",script)
            # The CLI checks repository identity before opening scratch or
            # importing workload modules. Only a disposable synthetic repo.
            (repo/".gitignore").write_text("ignored/\n")
            def git(*args):
                return subprocess.run(["git","-C",str(repo),*args],check=True,
                                      capture_output=True,text=True,timeout=10).stdout.strip()
            git("init","-q")
            git("add",".")
            git("-c","user.name=IV synthetic test","-c","user.email=iv-test@example.invalid",
                "-c","commit.gpgsign=false","commit","-qm","synthetic fixture")
            head=git("rev-parse","HEAD")
            env={**os.environ,"PYTHONPATH":str(ROOT/"backend"),"PYTHONDONTWRITEBYTECODE":"1"}
            def invoke(sha):
                return subprocess.run([sys.executable,"-B",str(script),"--synthetic-research-host-only",
                                      "--scratch",str(repo/"never-open"),"--expected-code-sha",sha],
                                      env=env,capture_output=True,text=True,timeout=15)
            wrong=invoke("0"*40)
            self.assertNotEqual(wrong.returncode,0)
            self.assertIn("checkout SHA differs",wrong.stderr)
            (repo/"ignored").mkdir()
            (repo/"ignored/foreign.py").write_text("raise AssertionError('not executed')\n")
            dirty=invoke(head)
            self.assertNotEqual(dirty.returncode,0)
            self.assertIn("including ignored files",dirty.stderr)
            self.assertFalse((repo/"never-open").exists())

    def launcher(self,*args,pin=None):
        env={k:v for k,v in os.environ.items() if k!="IV_REPLAY_EXPECTED_SHA"}
        if pin is not None:
            env["IV_REPLAY_EXPECTED_SHA"]=pin
        return subprocess.run(["bash",str(LAUNCHER),*args],env=env,timeout=10,capture_output=True,text=True)

    def test_launcher_host_check_rejects_workload_arguments_before_host_access(self):
        for args in (("--check-host-only","--session","2000-01-03"),
                     ("--qualify-isolation","--check-host-only")):
            p=self.launcher(*args,pin="a"*40)
            self.assertNotEqual(p.returncode,0)
            self.assertIn("Host readiness check",p.stderr)

    def test_launcher_requires_explicit_exact_candidate_before_host_access(self):
        for args in (("--check-host-only",),("--qualify-isolation","--synthetic-load")):
            for pin in (None,"latest","a"*39):
                p=self.launcher(*args,pin=pin)
                self.assertNotEqual(p.returncode,0)
                self.assertTrue("reviewed exact candidate code SHA" in p.stderr or
                                "Expected full 40-hex candidate SHA" in p.stderr,p.stderr)
