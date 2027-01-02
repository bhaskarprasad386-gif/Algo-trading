"""Date-free synthetic acceptance on a development/CI research runner.

This process-local test fence is not the target kernel/systemd qualification.
Never import or start the trading app here, and never pass market archives.
"""
from pathlib import Path
import sys
import tempfile

CONTRACT = "iv-offline-engine-synthetic-acceptance-v1"


def install_test_fence():
    """Fail the acceptance process on any live-app import or socket/process use."""
    from importlib.abc import MetaPathFinder

    def forbidden(name):
        return name == "app.main" or (name.startswith("app.") and
               name != "app.backtesting" and not name.startswith("app.backtesting."))

    if any(forbidden(name) for name in sys.modules):
        raise RuntimeError("acceptance process already imported a live application module")

    class Guard(MetaPathFinder):
        def find_spec(self, fullname, path=None, target=None):
            if forbidden(fullname):
                raise RuntimeError("live application import forbidden by synthetic acceptance: "+fullname)
            return None

    def audit(event, args):
        if event.startswith("socket.") or event in ("subprocess.Popen", "os.system", "os.exec", "os.posix_spawn"):
            raise RuntimeError("socket or external process forbidden by synthetic acceptance: "+event)

    sys.meta_path.insert(0, Guard())
    sys.addaudithook(audit)


def run_synthetic(root):
    """Fixed five-second full-day input; generate only a private scratch fixture."""
    from app.backtesting.iv_full_day import detached_root
    from app.backtesting.iv_replay_benchmark import benchmark
    from app.backtesting.iv_replay_qualification import LOAD_CADENCE, validate_reader_load
    from app.backtesting.iv_replay_isolation import MAX_MEMORY
    root=detached_root(str(root))
    if any(root.is_relative_to(Path(p)) for p in ("/srv", "/var/lib", "/proc", "/sys", "/dev", "/etc")):
        raise ValueError("acceptance requires development/CI scratch, not service storage")
    # Caller installs the process-local test fence before imports/workload.
    # Never treat observed peak RSS as proof of actual kernel enforcement.
    with tempfile.TemporaryDirectory(prefix="iv-acceptance-synthetic-", dir=root) as temp:
        result=benchmark(LOAD_CADENCE,Path(temp))
    validate_reader_load(result)
    if result["process_peak_rss_bytes_including_fixture"]>MAX_MEMORY:
        raise ValueError("synthetic reader peak RSS exceeded existing worker cap")
    return {"contract":CONTRACT,"status":"PASS_SYNTHETIC_READER_ACCEPTANCE","reader":result,
            "observed_peak_within_worker_memory_cap":True,"actual_worker_memory_cap_verified":False,
            "actual_target_worker_qualified":False,"real_market_data_used":False,
            "replay_executed":False,"production_live_feed_continuity_verified":False,
            "production_recorder_certified":False,"authorizes_replay_or_deployment":False}
