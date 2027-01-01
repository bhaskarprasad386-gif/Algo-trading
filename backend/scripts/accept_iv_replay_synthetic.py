"""Exact-revision, synthetic-only development/CI acceptance. Never use on VPS."""
import argparse
import json
from pathlib import Path
import re
import subprocess

from app.backtesting.iv_replay_acceptance import install_test_fence, run_synthetic


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--synthetic-research-host-only",action="store_true",required=True)
    p.add_argument("--scratch",required=True)
    p.add_argument("--expected-code-sha",required=True)
    args=p.parse_args(argv)
    if not re.fullmatch(r"[a-f0-9]{40}",args.expected_code_sha):
        p.error("explicit exact candidate SHA required")
    root=Path(__file__).resolve().parents[2]
    actual=subprocess.run(["git","-C",str(root),"rev-parse","HEAD"],check=True,
                          capture_output=True,text=True,timeout=10).stdout.strip()
    if actual!=args.expected_code_sha:
        raise ValueError("checkout SHA differs from required candidate")
    status=subprocess.run(["git","--no-optional-locks","-C",str(root),"status","--porcelain=v1",
                           "--untracked-files=all","--ignored=matching"],check=True,
                          capture_output=True,text=True,timeout=30).stdout
    if status:
        raise ValueError("acceptance checkout must be pristine, including ignored files")
    install_test_fence()
    result=run_synthetic(args.scratch)
    print(json.dumps({**result,"candidate_sha":actual,"exact_clean_checkout_verified":True,
                      "process_local_import_and_socket_test_fence":True},sort_keys=True,allow_nan=False))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
