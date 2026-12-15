"""Separate, opt-in IV AI shadow service, using existing IPC primitives.

Run only from the dedicated research venv. The current analytics service
and Shared Runner are not modified or used as an inference queue.
"""
import logging
import os
import signal
import threading

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget, IsolatedAnalyticsProcessSupervisor,
)
from app.analytics.service import AnalyticsUnixService
from app.analytics.unix_ipc import UnixAnalyticsServer


def build_service():
    if os.environ.get("IV_AI_SHADOW_ENABLED")!="1":
        raise ValueError("IV AI shadow service is disabled")
    uid=int(os.environ["IV_AI_ALLOWED_CLIENT_UID"])
    peer_cgroup=os.environ["IV_AI_ALLOWED_CLIENT_CGROUP"]
    worker_cgroup=os.environ["IV_AI_WORKER_CGROUP"]
    if os.geteuid()==0 or uid==os.geteuid() or not peer_cgroup.startswith("/"):
        raise ValueError("distinct non-root service identity and peer cgroup required")
    if worker_cgroup!="/sys/fs/cgroup/system.slice/algo-iv-ai.service/worker":
        raise ValueError("dedicated IV AI worker cgroup required")
    for key in ("IV_AI_MODELS_PATH","IV_AI_MODELS_SHA256","IV_AI_FROZEN_PATH","IV_AI_FROZEN_SHA256"):
        if not os.environ.get(key):
            raise ValueError("missing pinned IV AI model configuration")
    budget=AnalyticsProcessBudget(queue_capacity=1,result_capacity=8,
        memory_limit_bytes=512*1024*1024,cpu_time_limit_seconds=900,
        restart_limit=2,restart_backoff_seconds=2.0,startup_timeout_seconds=10.0,
        shutdown_timeout_seconds=5.0,max_payload_bytes=8192,max_result_bytes=4096,
        job_wall_timeout_seconds=5.0)
    supervisor=IsolatedAnalyticsProcessSupervisor("shadow_iv_worker:run_shadow",
        budget=budget,enabled=True,process_name="iv-ai-shadow",
        require_cgroup=True,cgroup_path=worker_cgroup,cpu_quota_us=25000,cpu_period_us=100000)
    server=UnixAnalyticsServer("/run/algo-iv-ai/ingress.sock",
        allowed_client_uid=uid,allowed_client_cgroup=peer_cgroup,
        max_message_bytes=8192,socket_mode=0o660)
    return AnalyticsUnixService(server,supervisor,shutdown_timeout_seconds=5.0,
                                result_delivery_enabled=True)


def main():
    logging.basicConfig(level=logging.INFO)
    stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,lambda *_:stop.set())
    try:
        build_service().serve(stop)
    except Exception as exc:
        logging.error("IV AI shadow unavailable: %s",type(exc).__name__)
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
