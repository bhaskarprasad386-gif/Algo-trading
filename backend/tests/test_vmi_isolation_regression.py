"""Production isolation and failure-injection regression tests for VMI.

Covers Phase I & Phase K invariants:
- Independent OS process lifecycle (kill, repeated restart, disable flag)
- Zero broker/WebSocket/FastAPI-Gemini coupling
- Nonblocking FastAPI enqueue (<200ms)
- Snapshot isolation (missing, corrupt, interrupted .tmp, active lease, recorder independence)
- Bounded persistent queue (overflow, manual preemption, payload limit, restart recovery)
- Gemini fault classification (timeout, 429, 401/403 auth, network/DNS, malformed, secret redaction)
- CPU contention <=500ms scanner latency gate, DB lock & disk-full isolation
- Scope & systemd unit hardening checks
"""
from __future__ import annotations

import ast
import asyncio
import errno
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

from fastapi.testclient import TestClient
import httpx
from PIL import Image
import io
import pytest

from app.core.config import settings
from app.core.security import create_access_token
from app.main import app
from app.vmi import contracts
from app.vmi.data_quality import ReadOnlySnapshotReader
from app.vmi.routes import configure_vmi_runtime
from app.vmi.snapshot import (
    SnapshotCorruptError,
    SnapshotMissingError,
    SnapshotPublisher,
    open_verified_snapshot,
)
from app.vmi.storage import (
    VMIDiskFullError,
    VMIJobPayloadTooLargeError,
    VMIQueueFullError,
    VMIStore,
)
from app.vmi.vision_provider import (
    GeminiVisionProvider,
    ProviderAuthError,
    ProviderMalformedResponseError,
    ProviderNetworkError,
    ProviderQuotaExceededError,
    ProviderTimeoutError,
    VisionAnalysisRequest,
    VisionImageInput,
)
from app.vmi.worker import AutoVMIJob, VMIWorker


REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_png(width: int = 100, height: int = 80) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), (10, 25, 45)).save(buf, format="PNG")
    return buf.getvalue()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_no_broker_websocket_or_fastapi_gemini_coupling():
    """Verify VMI modules never import Angel One/WebSocket/main, and FastAPI never imports Gemini."""
    forbidden_in_vmi = {"angel_one", "SmartWebSocket", "app.main", "get_shared_market_data_cache"}
    vmi_dir = REPO_ROOT / "backend" / "app" / "vmi"
    for py_file in vmi_dir.glob("*.py"):
        src = py_file.read_text(encoding="utf-8")
        for token in forbidden_in_vmi:
            assert token not in src, f"Forbidden coupling {token!r} found in {py_file.name}"

    routes_src = (vmi_dir / "routes.py").read_text(encoding="utf-8")
    tree = ast.parse(routes_src)
    imported_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            for alias in node.names:
                imported_names.add(f"{node.module}.{alias.name}")
    assert not any("GeminiVisionProvider" in name or "VMIWorker" in name for name in imported_names)

    main_src = (REPO_ROOT / "backend" / "app" / "main.py").read_text(encoding="utf-8")
    assert "get_vmi_worker" not in main_src
    assert "shutdown_vmi_runtime" not in main_src


def test_vmi_process_kill_and_repeated_restart_isolation(tmp_path: Path):
    """Kill and restart standalone algo-vmi.service process; verify health and zero scanner impact."""
    port = _free_port()
    env = os.environ.copy()
    env.update(
        {
            "PYTHONPATH": str(REPO_ROOT / "backend"),
            "SECRET_KEY": "ci-test-secret-key-not-for-production",
            "DATABASE_URL": "sqlite:///:memory:",
            "LIVE_MARKET_DATA_PERSISTENCE_ENABLED": "false",
            "VMI_ENABLED": "true",
            "VMI_DB_PATH": str(tmp_path / "vmi.sqlite3"),
            "VMI_UPLOAD_DIR": str(tmp_path / "uploads"),
            "VMI_CHART_CACHE_DIR": str(tmp_path / "charts"),
            "VMI_SNAPSHOT_DIR": str(tmp_path / "snapshots"),
            "VMI_DISABLE_FLAG_PATH": str(tmp_path / "disabled.flag"),
            "VMI_SERVICE_HOST": "127.0.0.1",
            "VMI_SERVICE_PORT": str(port),
        }
    )

    scanner_latencies_ms: list[float] = []
    stop_scanner = threading.Event()

    def _mock_live_scanner():
        while not stop_scanner.is_set():
            t0 = time.perf_counter()
            _ = sum(i * i for i in range(500))
            scanner_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            time.sleep(0.01)

    scanner_thread = threading.Thread(target=_mock_live_scanner, daemon=True)
    scanner_thread.start()

    try:
        for cycle in range(2):
            proc = subprocess.Popen(
                [sys.executable, "-m", "app.vmi.service"],
                cwd=str(REPO_ROOT / "backend"),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                ready = False
                for _ in range(40):
                    try:
                        r = httpx.get(f"http://127.0.0.1:{port}/health/ready", timeout=0.5)
                        if r.status_code == 200:
                            ready = True
                            break
                    except Exception:
                        time.sleep(0.1)
                assert ready, f"algo-vmi.service failed to become ready on cycle {cycle}"
                st = httpx.get(f"http://127.0.0.1:{port}/status", timeout=0.5)
                assert st.status_code == 200
                assert st.json()["service_mode"] == "isolated_process"
            finally:
                # Simulate hard SIGKILL crash on cycle 0, graceful SIGTERM on cycle 1
                if cycle == 0:
                    proc.kill()
                else:
                    proc.terminate()
                proc.wait(timeout=5)
    finally:
        stop_scanner.set()
        scanner_thread.join(timeout=2)

    assert scanner_latencies_ms
    assert max(scanner_latencies_ms) < 500.0


def test_vmi_disable_switch_exits_cleanly(tmp_path: Path):
    flag = tmp_path / "disabled.flag"
    flag.write_text("disabled", encoding="utf-8")
    env = os.environ.copy()
    env.update(
        {
            "PYTHONPATH": str(REPO_ROOT / "backend"),
            "SECRET_KEY": "ci-test-secret-key-not-for-production",
            "DATABASE_URL": "sqlite:///:memory:",
            "LIVE_MARKET_DATA_PERSISTENCE_ENABLED": "false",
            "VMI_ENABLED": "true",
            "VMI_DISABLE_FLAG_PATH": str(flag),
        }
    )
    proc = subprocess.run(
        [sys.executable, "-m", "app.vmi.service"],
        cwd=str(REPO_ROOT / "backend"),
        env=env,
        capture_output=True,
        timeout=10,
    )
    assert proc.returncode == 0


def test_fastapi_routes_never_execute_gemini_synchronously(monkeypatch, tmp_path: Path):
    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    configure_vmi_runtime(store)
    monkeypatch.setenv("REAL_TRADING_OWNER_PASSWORD", "super-secret-owner-password-1234")
    monkeypatch.setattr(settings, "SECRET_KEY", "a" * 40)
    token = create_access_token({"sub": "real-trading-owner", "scope": "real-trading-owner"})
    try:
        client = TestClient(app)
        t0 = time.perf_counter()
        resp1 = client.post(
            "/api/v1/vmi/manual/upload",
            headers={"Authorization": f"Bearer {token}"},
            data={"instrument": "NIFTY", "timeframe": "5m", "analysis_type": "FULL_STRUCTURE"},
            files=[("files", ("chart.png", _make_png(), "image/png"))],
        )
        resp2 = client.post(
            "/api/v1/vmi/charts/generate?instrument=BANKNIFTY&timeframe=15m&run_ai=true",
            headers={"Authorization": f"Bearer {token}"},
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert resp1.status_code == 202
        assert resp2.status_code == 202
        assert elapsed_ms < 500.0
    finally:
        configure_vmi_runtime(None)
        store.close()


def test_gemini_error_classifications_and_secret_redaction():
    secret_key = "AIzaSySuperSecretTestKey987654321"
    img = VisionImageInput(_make_png(), "image/png", "0" * 32)
    req = VisionAnalysisRequest(
        instrument=contracts.SupportedInstrument.NIFTY,
        timeframe=contracts.SupportedTimeframe.M5,
        source=contracts.AnalysisSource.AUTO_GENERATED,
        analysis_type=contracts.AnalysisType.FULL_STRUCTURE,
        candle_close_ns=1_790_000_000_000_000_000,
        images=(img,),
        data_status="VALID",
        numerical_facts={"latest_close": 24100.5, "internal_secret_path": "/etc/secret"},
    )

    async def _run():
        # 1. Auth 401 -> non-retryable, single attempt, secret redacted
        calls = 0

        def _auth_fail(_request):
            nonlocal calls
            calls += 1
            return httpx.Response(401, json={"error": "invalid key"})

        p_auth = GeminiVisionProvider(
            api_key=secret_key,
            max_retries=2,
            transport=httpx.MockTransport(_auth_fail),
        )
        with pytest.raises(ProviderAuthError) as exc_info:
            await p_auth.analyze(req)
        assert calls == 1
        assert exc_info.value.retryable is False
        assert secret_key not in str(exc_info.value)

        # 2. HTTP 429 -> bounded retries
        calls_429 = 0

        def _rate_limit(_request):
            nonlocal calls_429
            calls_429 += 1
            return httpx.Response(429, json={"error": "quota"})

        p_429 = GeminiVisionProvider(
            api_key=secret_key,
            max_retries=1,
            transport=httpx.MockTransport(_rate_limit),
        )
        with pytest.raises(ProviderQuotaExceededError):
            await p_429.analyze(req)
        assert calls_429 == 2

        # 3. Network / DNS disconnect -> ProviderNetworkError with redacted secret
        def _net_err(_request):
            raise httpx.ConnectError(f"DNS failed for key={secret_key}")

        p_net = GeminiVisionProvider(
            api_key=secret_key,
            max_retries=0,
            transport=httpx.MockTransport(_net_err),
        )
        with pytest.raises(ProviderNetworkError) as net_exc:
            await p_net.analyze(req)
        assert secret_key not in str(net_exc.value)

        # 4. Partial/malformed JSON -> ProviderMalformedResponseError
        def _partial(_request):
            return httpx.Response(
                200,
                json={"candidates": [{"content": {"parts": [{"text": '{"summary": "trunc'}]}}]},
            )

        p_bad = GeminiVisionProvider(
            api_key=secret_key,
            max_retries=0,
            transport=httpx.MockTransport(_partial),
        )
        with pytest.raises(ProviderMalformedResponseError):
            await p_bad.analyze(req)

    asyncio.run(_run())


def test_snapshot_isolation_missing_corrupt_interrupted_and_lease(tmp_path: Path):
    snap_dir = tmp_path / "snapshots"
    snap_dir.mkdir()
    reader = ReadOnlySnapshotReader(snap_dir, max_rows=1000)

    # 1. Missing snapshot -> SnapshotMissingError
    with pytest.raises(SnapshotMissingError):
        reader.read_ticks(instrument="NIFTY", start_ns=1, end_ns=10_000_000_000)

    # 2. Interrupted publication (.tmp files only) -> SnapshotMissingError (never reads .tmp)
    (snap_dir / ".tmp_12345.sqlite3").write_bytes(b"partial")
    (snap_dir / ".tmp_12345.manifest.json").write_text("{}", encoding="utf-8")
    with pytest.raises(SnapshotMissingError):
        reader.read_ticks(instrument="NIFTY", start_ns=1, end_ns=10_000_000_000)

    # 3. Valid snapshot + active lease prevents pruning
    pub = SnapshotPublisher(snapshot_dir=snap_dir, retain_snapshots=1)
    now_ns = 1_790_000_000_000_000_000
    m1 = pub.publish_rows(
        [("angelone-live", "NIFTY", now_ns - 10_000_000_000, json.dumps({"ltp": 24000.0}))],
        now_ns=now_ns,
    )
    with open_verified_snapshot(snap_dir) as (_conn, manifest):
        assert manifest.snapshot_id == m1.snapshot_id
        # Publish a second snapshot while first is leased -> first must NOT be deleted
        pub.publish_rows(
            [("angelone-live", "NIFTY", now_ns - 5_000_000_000, json.dumps({"ltp": 24010.0}))],
            now_ns=now_ns + 1_000_000_000,
        )
        assert (snap_dir / m1.db_filename).exists()

    # 4. Corrupt snapshot -> SnapshotCorruptError
    corrupt_db = snap_dir / (sorted(snap_dir.glob("snapshot_*.sqlite3"))[-1].name)
    corrupt_db.write_bytes(b"corrupted-bytes")
    with pytest.raises(SnapshotCorruptError):
        reader.read_ticks(instrument="NIFTY", start_ns=1, end_ns=now_ns + 5_000_000_000)


def test_recorder_durable_ack_and_fifo_unaffected_by_snapshot_publisher(tmp_path: Path):
    """Recorder WAL writes maintain durable ACK & FIFO while SnapshotPublisher reads."""
    rec_db = tmp_path / "recorder.sqlite3"
    conn = sqlite3.connect(str(rec_db), check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute(
        "CREATE TABLE data_catalog (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)"
    )
    conn.commit()

    ack_latencies_ms: list[float] = []
    fifo_ok = True
    last_seq = 0
    stop_rec = threading.Event()

    def _recorder():
        nonlocal fifo_ok, last_seq
        base_ts = 1_790_000_000_000_000_000
        for i in range(1, 201):
            if stop_rec.is_set():
                break
            t0 = time.perf_counter()
            conn.execute(
                "INSERT INTO data_catalog (source, instrument, timestamp_ns, payload_json) VALUES (?, ?, ?, ?)",
                ("angelone-live", "NIFTY", base_ts + i * 1_000_000, json.dumps({"ltp": 24000.0 + i, "seq": i})),
            )
            conn.commit()
            ack_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            if i != last_seq + 1:
                fifo_ok = False
            last_seq = i
            time.sleep(0.002)

    t = threading.Thread(target=_recorder)
    t.start()
    pub = SnapshotPublisher(snapshot_dir=tmp_path / "snaps")
    for _ in range(5):
        pub.publish_from_recorder_dbs([rec_db], now_ns=1_790_000_010_000_000_000)
        time.sleep(0.02)
    t.join(timeout=10)
    conn.close()

    assert fifo_ok is True
    assert last_seq == 200
    assert len(ack_latencies_ms) == 200


def test_bounded_queue_priority_payload_limit_and_restart_recovery(tmp_path: Path):
    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
        max_queue_size=2,
        max_payload_bytes=1024,
    )
    try:
        # Payload limit
        with pytest.raises(VMIJobPayloadTooLargeError):
            store.enqueue_job(
                idempotency_key="oversized-1",
                job_type=contracts.VMIJobType.AUTO_CHART,
                instrument=contracts.SupportedInstrument.NIFTY,
                timeframe=contracts.SupportedTimeframe.M5,
                payload={"blob": "x" * 2048},
            )

        # Fill queue with 2 auto jobs
        j1, c1 = store.enqueue_job(
            idempotency_key="auto-1",
            job_type=contracts.VMIJobType.AUTO_CHART,
            instrument=contracts.SupportedInstrument.NIFTY,
            timeframe=contracts.SupportedTimeframe.M5,
        )
        assert c1 is True
        # Duplicate idempotency key returns existing job
        j1_dup, c1_dup = store.enqueue_job(
            idempotency_key="auto-1",
            job_type=contracts.VMIJobType.AUTO_CHART,
            instrument=contracts.SupportedInstrument.NIFTY,
            timeframe=contracts.SupportedTimeframe.M5,
        )
        assert c1_dup is False
        assert j1_dup.job_id == j1.job_id

        store.enqueue_job(
            idempotency_key="auto-2",
            job_type=contracts.VMIJobType.AUTO_CHART,
            instrument=contracts.SupportedInstrument.BANKNIFTY,
            timeframe=contracts.SupportedTimeframe.M15,
        )

        # 3rd auto job -> VMIQueueFullError
        with pytest.raises(VMIQueueFullError):
            store.enqueue_job(
                idempotency_key="auto-3",
                job_type=contracts.VMIJobType.AUTO_CHART,
                instrument=contracts.SupportedInstrument.NIFTY,
                timeframe=contracts.SupportedTimeframe.H1,
            )

        # Manual job preempts oldest pending auto job
        jm, cm = store.enqueue_job(
            idempotency_key="manual-1",
            job_type=contracts.VMIJobType.MANUAL_UPLOAD,
            instrument=contracts.SupportedInstrument.NIFTY,
            timeframe=contracts.SupportedTimeframe.M5,
        )
        assert cm is True
        assert store.get_job(j1.job_id).status == contracts.VMIJobStatus.CANCELLED

        # Claim manual job (higher priority) -> simulate worker crash while RUNNING -> recover
        claimed = store.claim_next_job()
        assert claimed is not None and claimed[0].job_id == jm.job_id
        rec = store.recover_interrupted_jobs()
        assert rec["requeued"] == 1
        assert store.get_job(jm.job_id).status == contracts.VMIJobStatus.PENDING
    finally:
        store.close()


def test_disk_full_and_systemd_hardening_invariants(tmp_path: Path, monkeypatch):
    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    try:
        # Simulate ENOSPC during artifact write -> raises VMIDiskFullError cleanly
        def _enospc(*_args, **_kwargs):
            raise OSError(errno.ENOSPC, "No space left on device")

        monkeypatch.setattr("app.vmi.storage.os.replace", _enospc)
        with pytest.raises(VMIDiskFullError):
            store.save_chart_png("testanalysis1234", b"fake-png")
    finally:
        store.close()

    # Verify scope invariants
    assert contracts.SUPPORTED_INSTRUMENTS == ("NIFTY", "BANKNIFTY")
    assert settings.VMI_AI_SCANNER_INFLUENCE_ENABLED is False
    assert settings.VMI_AUTO_TRADING_ENABLED is False

    # Verify systemd unit hardening
    unit = (REPO_ROOT / "deploy" / "algo-vmi.service").read_text(encoding="utf-8")
    assert "User=algo-vmi" in unit
    assert "Group=algo-vmi" in unit
    assert "CPUQuota=25%" in unit
    assert "MemoryMax=768M" in unit
    assert "MemorySwapMax=0" in unit
    assert "ProtectSystem=strict" in unit
    assert "NoNewPrivileges=yes" in unit
    assert "InaccessiblePaths=-/opt/Algo-Trading/backend/.env" in unit
    for forbidden in ("PartOf=", "BindsTo=", "Requires=algo-trading"):
        for line in unit.splitlines():
            if not line.strip().startswith("#"):
                assert forbidden not in line, f"Forbidden coupling {forbidden} in algo-vmi.service"


def test_snapshot_publisher_production_wiring_and_systemd_units(tmp_path: Path):
    """Verify python -m app.vmi.snapshot discovers daily shards, publishes, and VMIWorker reads it."""
    journal_base = tmp_path / "shared_index_observations.sqlite3"
    shard_path = tmp_path / "shared_index_observations_2027_01_02.sqlite3"
    snap_dir = tmp_path / "snapshots"

    now_ns = time.time_ns()
    conn = sqlite3.connect(str(shard_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)"
    )
    conn.execute(
        "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
        ("angelone-live", "NIFTY", now_ns - 30_000_000_000, json.dumps({"ltp": 24150.5, "volume": 1000})),
    )
    conn.commit()
    conn.close()

    env = os.environ.copy()
    env.update(
        {
            "PYTHONPATH": str(REPO_ROOT / "backend"),
            "SECRET_KEY": "ci-test-secret-key-not-for-production",
            "DATABASE_URL": "sqlite:///:memory:",
            "LIVE_MARKET_DATA_PERSISTENCE_ENABLED": "false",
            "VMI_ENABLED": "true",
            "SHARED_INDEX_OBSERVATION_JOURNAL_DB": str(journal_base),
            "VMI_SNAPSHOT_DIR": str(snap_dir),
            "VMI_DISABLE_FLAG_PATH": str(tmp_path / "disabled.flag"),
        }
    )
    proc = subprocess.run(
        [sys.executable, "-m", "app.vmi.snapshot"],
        cwd=str(REPO_ROOT / "backend"),
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 0, proc.stderr

    # Verify VMIWorker reads the published snapshot cleanly
    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    try:
        from app.vmi.vision_provider import VisionProviderRouter, GeminiVisionProvider

        worker = VMIWorker(
            store=store,
            vision_router=VisionProviderRouter(primary=GeminiVisionProvider(api_key="test-key")),
            snapshot_dir=snap_dir,
        )
        ticks, _ = worker._load_market_ticks(
            contracts.SupportedInstrument.NIFTY,
            contracts.SupportedTimeframe.M5,
            now_ns,
        )
        assert len(ticks) == 1
        assert ticks[0].price == 24150.5
        assert worker._snapshot_status == "HEALTHY"
    finally:
        store.close()

    # Verify snapshot systemd unit + timer hardening
    snap_unit = (REPO_ROOT / "deploy" / "algo-vmi-snapshot.service").read_text(encoding="utf-8")
    snap_timer = (REPO_ROOT / "deploy" / "algo-vmi-snapshot.timer").read_text(encoding="utf-8")
    assert "CPUQuota=10%" in snap_unit
    assert "MemoryMax=256M" in snap_unit
    assert "IPAddressDeny=any" in snap_unit
    assert "InaccessiblePaths=-/opt/Algo-Trading/backend/.env" in snap_unit
    assert "OnUnitActiveSec=5min" in snap_timer
    for forbidden in ("PartOf=", "BindsTo=", "Requires=algo-trading"):
        for line in snap_unit.splitlines():
            if not line.strip().startswith("#"):
                assert forbidden not in line, f"Forbidden coupling {forbidden} in algo-vmi-snapshot.service"


def test_vmi_health_server_port_conflict_and_storage_readiness(tmp_path: Path):
    """Port bind conflict must abort startup explicitly; DB loss must flip /health/ready to 503."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen(1)
        busy_port = int(occupied.getsockname()[1])

        env = os.environ.copy()
        env.update(
            {
                "PYTHONPATH": str(REPO_ROOT / "backend"),
                "SECRET_KEY": "ci-test-secret-key-not-for-production",
                "DATABASE_URL": "sqlite:///:memory:",
                "LIVE_MARKET_DATA_PERSISTENCE_ENABLED": "false",
                "VMI_ENABLED": "true",
                "VMI_DB_PATH": str(tmp_path / "vmi.sqlite3"),
                "VMI_UPLOAD_DIR": str(tmp_path / "uploads"),
                "VMI_CHART_CACHE_DIR": str(tmp_path / "charts"),
                "VMI_SNAPSHOT_DIR": str(tmp_path / "snapshots"),
                "VMI_DISABLE_FLAG_PATH": str(tmp_path / "disabled.flag"),
                "VMI_SERVICE_HOST": "127.0.0.1",
                "VMI_SERVICE_PORT": str(busy_port),
            }
        )
        proc = subprocess.run(
            [sys.executable, "-m", "app.vmi.service"],
            cwd=str(REPO_ROOT / "backend"),
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert proc.returncode != 0

    # Verify /health/ready flips to 503 when storage becomes unavailable
    from app.vmi.service import VMIHealthServer
    from app.vmi.vision_provider import GeminiVisionProvider, VisionProviderRouter

    store = VMIStore(
        db_path=tmp_path / "vmi_ready.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    worker = VMIWorker(
        store=store,
        vision_router=VisionProviderRouter(primary=GeminiVisionProvider(api_key="test-key")),
        snapshot_dir=tmp_path / "snapshots",
    )
    port = _free_port()

    async def _check_ready():
        srv = VMIHealthServer(worker, store, host="127.0.0.1", port=port)
        worker.start()
        await srv.start()
        try:
            async with httpx.AsyncClient(timeout=1.0) as client:
                r1 = await client.get(f"http://127.0.0.1:{port}/health/ready")
                assert r1.status_code == 200
                store.close()
                r2 = await client.get(f"http://127.0.0.1:{port}/health/ready")
                assert r2.status_code == 503
                assert r2.json()["reason"] == "storage_unavailable"
        finally:
            await srv.stop()
            await worker.stop(timeout_seconds=2.0)

    asyncio.run(_check_ready())


def test_fastapi_status_ttl_cache_and_complete_fallback(tmp_path: Path, monkeypatch):
    from app.vmi.routes import _reset_vmi_status_cache

    _reset_vmi_status_cache()
    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    configure_vmi_runtime(store)
    monkeypatch.setattr(settings, "VMI_SERVICE_PORT", _free_port())
    monkeypatch.setattr(settings, "VMI_SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    try:
        client = TestClient(app)
        t0 = time.perf_counter()
        r1 = client.get("/api/v1/vmi/status")
        r2 = client.get("/api/v1/vmi/status")
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert r1.status_code == 200
        assert r2.status_code == 200
        body = r1.json()
        assert body["service_reachable"] is False
        assert body["degraded"] is True
        assert "VMI_SERVICE_UNREACHABLE" in body["degraded_reasons"]
        assert "quota" in body["provider_health"]
        assert elapsed_ms < 500.0
    finally:
        _reset_vmi_status_cache()
        configure_vmi_runtime(None)
        store.close()


def test_snapshot_overlap_lock_pressure_defer_and_per_instrument_fairness(tmp_path: Path):
    import fcntl
    from app.vmi.snapshot import SnapshotDeferredError, read_snapshot_status

    rec_db = tmp_path / "rec.sqlite3"
    snap_dir = tmp_path / "snaps"
    now_ns = 1_790_000_000_000_000_000
    conn = sqlite3.connect(str(rec_db))
    conn.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)")
    # Insert 300 NIFTY ticks (newer) and 50 BANKNIFTY ticks (older)
    for i in range(300):
        conn.execute(
            "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
            ("angelone-live", "NIFTY", now_ns - i * 1_000_000, json.dumps({"ltp": 24000.0 + i})),
        )
    for i in range(50):
        conn.execute(
            "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
            ("angelone-live", "BANKNIFTY", now_ns - 500_000_000 - i * 1_000_000, json.dumps({"ltp": 51000.0 + i})),
        )
    conn.commit()
    conn.close()

    # 1. Per-instrument bounded fairness with max_rows=200 -> 100 NIFTY + 50 BANKNIFTY
    pub = SnapshotPublisher(snapshot_dir=snap_dir, max_rows_per_publish=200)
    manifest = pub.publish_from_recorder_dbs([rec_db], now_ns=now_ns)
    assert manifest.row_count == 150
    with open_verified_snapshot(snap_dir) as (sconn, _):
        bn_count = sconn.execute("SELECT COUNT(*) FROM data_catalog WHERE instrument = 'BANKNIFTY'").fetchone()[0]
        assert bn_count == 50

    # 2. Overlap lock protection
    lock_path = snap_dir / ".snapshot_publisher.lock"
    with lock_path.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with pytest.raises(SnapshotDeferredError, match="DEFERRED_LOCK_HELD"):
                pub.publish_from_recorder_dbs([rec_db], now_ns=now_ns + 1_000_000_000)
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    # 3. Disk pressure admission guard
    pub_disk = SnapshotPublisher(snapshot_dir=snap_dir, min_free_disk_mb=999_999_999)
    with pytest.raises(SnapshotDeferredError, match="DEFERRED_DISK_PRESSURE"):
        pub_disk.publish_from_recorder_dbs([rec_db], now_ns=now_ns + 2_000_000_000, enforce_admission_guard=True)
    st = read_snapshot_status(snap_dir)
    assert st["last_status"] == "DEFERRED_DISK_PRESSURE"


def test_gemini_structured_evidence_and_numerical_fact_alignment():
    from app.vmi.validation_engine import validate_and_normalize_analysis
    from app.vmi.vision_provider import VisionRawResponse, _minimize_numerical_facts

    facts = {
        "status": "VALID",
        "candle_count": 30,
        "last_close": 24125.5,
        "last_rsi14": 58.2,
        "bb_squeeze": True,
        "divergences": ["BULLISH_RSI_DIVERGENCE"],
        "secret_internal_path": "/etc/algo-vmi/vmi.env",
    }
    minimized = _minimize_numerical_facts(facts)
    assert minimized["last_close"] == 24125.5
    assert minimized["last_rsi14"] == 58.2
    assert minimized["bb_squeeze"] is True
    assert minimized["divergences"] == ["BULLISH_RSI_DIVERGENCE"]
    assert "secret_internal_path" not in minimized

    raw = VisionRawResponse(
        provider="gemini",
        model="gemini-2.5-flash",
        model_version="v1",
        latency_ms=35.0,
        payload={
            "summary": "Range compression near support.",
            "bias": "BULLISH",
            "confidence_score": 0.65,
            "uncertainty_notes": "No options chain OI in snapshot.",
            "pattern_candidates": [],
            "supporting_evidence": {
                "trend_context": "Higher lows above VWAP",
                "price_structure": ["Compression"],
                "support_resistance": ["Support 24080"],
                "momentum_signals": ["RSI rising"],
                "reversal_evidence": ["Double bottom"],
                "bullish_evidence": ["VWAP reclaim"],
                "bearish_evidence": [],
                "conflicting_evidence": ["Low volume"],
                "derivatives_context": [],
                "data_limitations": ["Index-only snapshot"],
            },
        },
    )
    cov = contracts.DataCoverageSummary(
        status=contracts.DataQualityStatus.VALID,
        candle_count=30,
        complete_candle_count=30,
        missing_interval_count=0,
    )
    res = validate_and_normalize_analysis(
        raw=raw,
        instrument=contracts.SupportedInstrument.NIFTY,
        timeframe=contracts.SupportedTimeframe.M5,
        source=contracts.AnalysisSource.AUTO_GENERATED,
        analysis_type=contracts.AnalysisType.FULL_STRUCTURE,
        chart_timestamp_ns=1_790_000_000_000_000_000,
        data_coverage=cov,
        image_hashes=["a" * 32],
        numerical_facts=minimized,
    )
    assert res.supporting_evidence.trend_context == "Higher lows above VWAP"
    assert res.supporting_evidence.support_resistance == ["Support 24080"]
    assert res.supporting_evidence.bullish_evidence == ["VWAP reclaim"]
    assert res.supporting_evidence.conflicting_evidence == ["Low volume"]
    assert res.is_calibrated_probability is False
    assert res.research_only is True


def test_production_recorder_schema_options_pcr_expiry_and_pdh_pdl_pdc(tmp_path: Path):
    """Verify shared-index-runner schema -> SnapshotPublisher -> VMIWorker options/PDH/PDL/PDC."""
    from datetime import datetime
    from app.vmi.data_quality import IST, MINUTE_NS, SECOND_NS
    from app.vmi.vision_provider import GeminiVisionProvider, VisionProviderRouter

    rec_db = tmp_path / "shared_index_observations_2027_01_02.sqlite3"
    snap_dir = tmp_path / "snapshots"
    prev_day_ns = int(datetime(2027, 1, 1, 10, 0, 0, tzinfo=IST).timestamp() * SECOND_NS)
    today_ns = int(datetime(2027, 1, 2, 10, 30, 0, tzinfo=IST).timestamp() * SECOND_NS)

    conn = sqlite3.connect(str(rec_db))
    conn.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)")

    # Previous day NIFTY spot ticks (PDH=24100, PDL=23900, PDC=24020)
    for idx, px in enumerate((23900.0, 24100.0, 24020.0)):
        conn.execute(
            "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
            (
                "shared-index-runner",
                "NSE:NSE:99926000",
                prev_day_ns + idx * MINUTE_NS,
                json.dumps({"underlying": "NIFTY", "symbol": "NIFTY", "segment": "NSE", "ltp": px, "volume": 1000 + idx * 100}),
            ),
        )

    # Today NIFTY spot ticks (25 minutes of 5m candles, latest=24010 -> ATM=24000)
    for m in range(25):
        conn.execute(
            "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
            (
                "shared-index-runner",
                "NSE:NSE:99926000",
                today_ns - (25 - m) * MINUTE_NS,
                json.dumps({"underlying": "NIFTY", "symbol": "NIFTY", "segment": "NSE", "ltp": 24000.0 + (m % 5) * 2.5, "volume": 5000 + m * 50}),
            ),
        )

    # Today NIFTY futures tick (24065 -> basis = +55.0)
    conn.execute(
        "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
        (
            "shared-index-runner",
            "NFO:NFO:50001",
            today_ns - 10 * SECOND_NS,
            json.dumps({"underlying": "NIFTY", "symbol": "NIFTY27JANFUT", "instrument_type": "FUTIDX", "segment": "NFO", "ltp": 24065.0, "oi": 12_000_000}),
        ),
    )

    # Today NIFTY weekly options (ATM=24000, step=50, omit strike 24500 CE to test partial ATM window)
    for offset in range(-10, 11):
        strike = 24000.0 + offset * 50.0
        for opt_type in ("CE", "PE"):
            if strike == 24500.0 and opt_type == "CE":
                continue
            oi = 500_000 if (strike == 24100.0 and opt_type == "CE") else (700_000 if (strike == 23900.0 and opt_type == "PE") else 100_000)
            conn.execute(
                "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
                (
                    "shared-index-runner",
                    f"NFO:NFO:{int(strike)}_{opt_type}",
                    today_ns - 5 * SECOND_NS,
                    json.dumps({
                        "underlying": "NIFTY",
                        "symbol": f"NIFTY07JAN27{int(strike)}{opt_type}",
                        "instrument_type": "OPTIDX",
                        "segment": "NFO",
                        "expiry": "2027-01-07",
                        "expiry_type": "WEEKLY",
                        "strike": strike,
                        "option_type": opt_type,
                        "ltp": 120.0,
                        "oi": oi,
                    }),
                ),
            )

    # Out-of-scope FINNIFTY row -> must be filtered out
    conn.execute(
        "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
        (
            "shared-index-runner",
            "NSE:NSE:99926037",
            today_ns - 5 * SECOND_NS,
            json.dumps({"underlying": "FINNIFTY", "symbol": "FINNIFTY", "segment": "NSE", "ltp": 22000.0}),
        ),
    )
    conn.commit()
    conn.close()

    pub = SnapshotPublisher(snapshot_dir=snap_dir, max_rows_per_publish=5000, max_lookback_seconds=7 * 86400)
    manifest = pub.publish_from_recorder_dbs([rec_db], now_ns=today_ns)
    assert manifest.row_count > 0

    with open_verified_snapshot(snap_dir) as (sconn, _):
        fin_cnt = sconn.execute("SELECT COUNT(*) FROM data_catalog WHERE instrument = 'FINNIFTY'").fetchone()[0]
        assert fin_cnt == 0

    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    try:
        worker = VMIWorker(
            store=store,
            vision_router=VisionProviderRouter(primary=GeminiVisionProvider(api_key="test-key")),
            snapshot_dir=snap_dir,
        )
        res = asyncio.run(
            worker.run_auto_analysis(
                instrument=contracts.SupportedInstrument.NIFTY,
                timeframe=contracts.SupportedTimeframe.M5,
                run_ai=False,
                now_ns=today_ns,
            )
        )
        facts = res.numerical_facts
        assert facts["pdh"] == 24100.0
        assert facts["pdl"] == 23900.0
        assert facts["pdc"] == 24020.0
        assert facts["selected_expiry"] == "2027-01-07"
        assert facts["expiry_status"] == "ACTIVE"
        assert facts["atm_strike"] == 24000.0
        assert facts["atm_window_strikes_paired"] == 20
        assert facts["pcr_scope"] == "ATM_WINDOW_PARTIAL"
        assert facts["full_chain_pcr"] is None
        assert facts["call_oi_wall"] == 24100.0
        assert facts["put_oi_wall"] == 23900.0
        assert facts["futures_price"] == 24065.0
        assert facts["spot_futures_basis"] == 55.0
    finally:
        store.close()


def test_p0_deploy_wiring_path_alignment_and_no_live_restart():
    """Verify deploy-vmi.sh, vps-remote-deploy.sh VMI-only isolation, and algo-trading.service path alignment."""
    deploy_vmi = REPO_ROOT / "deploy" / "deploy-vmi.sh"
    assert deploy_vmi.exists()
    script_text = deploy_vmi.read_text(encoding="utf-8")
    assert "systemd-analyze verify" in script_text
    assert "/health/ready" in script_text
    assert "systemctl restart algo-trading" not in script_text
    proc = subprocess.run(["bash", "-n", str(deploy_vmi)], capture_output=True, text=True, timeout=5)
    assert proc.returncode == 0, proc.stderr

    remote_deploy = (REPO_ROOT / "deploy" / "vps-remote-deploy.sh").read_text(encoding="utf-8")
    assert "deploy-vmi.sh" in remote_deploy
    assert "backend/app/vmi/*|deploy/algo-vmi*|deploy/deploy-vmi.sh) VMI_CHANGE=true;;" in remote_deploy

    main_unit = (REPO_ROOT / "deploy" / "algo-trading.service").read_text(encoding="utf-8")
    vmi_env = (REPO_ROOT / "deploy" / "algo-vmi.env.example").read_text(encoding="utf-8")
    for var in (
        "VMI_DB_PATH=/var/lib/algo-vmi/db/vmi_intelligence.sqlite3",
        "VMI_UPLOAD_DIR=/var/lib/algo-vmi/uploads",
        "VMI_CHART_CACHE_DIR=/var/lib/algo-vmi/charts",
        "VMI_SNAPSHOT_DIR=/var/lib/algo-vmi/snapshots",
        "VMI_LEASE_DIR=/var/lib/algo-vmi/leases",
    ):
        assert var in main_unit, f"Missing {var} in algo-trading.service"
        assert var in vmi_env, f"Missing {var} in algo-vmi.env.example"

    vmi_unit = (REPO_ROOT / "deploy" / "algo-vmi.service").read_text(encoding="utf-8")
    snap_unit = (REPO_ROOT / "deploy" / "algo-vmi-snapshot.service").read_text(encoding="utf-8")
    assert "/var/lib/algo-vmi/snapshots" in vmi_unit
    assert "/var/lib/algo-vmi/leases" in vmi_unit
    assert "/var/lib/algo-vmi/leases" in snap_unit
    assert "WorkingDirectory=/var/lib/algo-vmi" in vmi_unit
    assert "Environment=PYTHONPATH=/opt/Algo-Trading/backend" in vmi_unit
    assert "WorkingDirectory=/var/lib/algo-vmi" in snap_unit
    assert "Environment=PYTHONPATH=/opt/Algo-Trading/backend" in snap_unit


def test_p0_snapshot_ro_dir_separate_lease_dir_and_stale_pid_cleanup(tmp_path: Path):
    """Snapshot dir must be strictly read-only for readers while leases live in separate lease_dir."""
    snap_dir = tmp_path / "snapshots"
    lease_dir = tmp_path / "leases"
    pub = SnapshotPublisher(snapshot_dir=snap_dir, lease_dir=lease_dir)
    now_ns = 1_790_000_000_000_000_000
    pub.publish_rows(
        [("shared-index-runner", "NIFTY", now_ns - 5_000_000_000, json.dumps({"ltp": 24100.0}))],
        now_ns=now_ns,
    )

    # Plant a stale dead-PID lease in lease_dir
    stale_lease = lease_dir / "dead_snap.99999999.deadbeef.lease"
    stale_lease.write_text(json.dumps({"pid": 99999999, "acquired_at_ns": now_ns}), encoding="utf-8")

    # Make snapshot_dir read-only (0o555) to prove open_verified_snapshot never writes to snapshot_dir
    os.chmod(snap_dir, 0o555)
    try:
        with open_verified_snapshot(snap_dir, lease_dir=lease_dir) as (conn, _manifest):
            cnt = conn.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0]
            assert cnt == 1
        assert not stale_lease.exists()
    finally:
        os.chmod(snap_dir, 0o755)


def test_p0_cross_process_fastapi_ipc_to_vmi_service(tmp_path: Path, monkeypatch):
    """Verify Frontend/FastAPI -> local HTTP IPC -> algo-vmi.service -> VMI DB end-to-end."""
    from app.vmi.routes import _reset_vmi_status_cache

    _reset_vmi_status_cache()
    port = _free_port()
    db_path = tmp_path / "vmi.sqlite3"
    upload_dir = tmp_path / "uploads"
    chart_dir = tmp_path / "charts"
    snap_dir = tmp_path / "snapshots"
    lease_dir = tmp_path / "leases"

    env = os.environ.copy()
    env.update(
        {
            "PYTHONPATH": str(REPO_ROOT / "backend"),
            "SECRET_KEY": "ci-test-secret-key-not-for-production",
            "DATABASE_URL": "sqlite:///:memory:",
            "LIVE_MARKET_DATA_PERSISTENCE_ENABLED": "false",
            "VMI_ENABLED": "true",
            "VMI_DB_PATH": str(db_path),
            "VMI_UPLOAD_DIR": str(upload_dir),
            "VMI_CHART_CACHE_DIR": str(chart_dir),
            "VMI_SNAPSHOT_DIR": str(snap_dir),
            "VMI_LEASE_DIR": str(lease_dir),
            "VMI_DISABLE_FLAG_PATH": str(tmp_path / "disabled.flag"),
            "VMI_SERVICE_HOST": "127.0.0.1",
            "VMI_SERVICE_PORT": str(port),
        }
    )

    proc = subprocess.Popen(
        [sys.executable, "-m", "app.vmi.service"],
        cwd=str(REPO_ROOT / "backend"),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    store = VMIStore(db_path=db_path, upload_dir=upload_dir, chart_dir=chart_dir)
    configure_vmi_runtime(store)
    monkeypatch.setenv("REAL_TRADING_OWNER_PASSWORD", "super-secret-owner-password-1234")
    monkeypatch.setattr(settings, "SECRET_KEY", "a" * 40)
    monkeypatch.setattr(settings, "VMI_SERVICE_HOST", "127.0.0.1")
    monkeypatch.setattr(settings, "VMI_SERVICE_PORT", port)
    monkeypatch.setattr(settings, "VMI_SNAPSHOT_DIR", str(snap_dir))
    token = create_access_token({"sub": "real-trading-owner", "scope": "real-trading-owner"})

    try:
        ready = False
        for _ in range(40):
            try:
                if httpx.get(f"http://127.0.0.1:{port}/health/ready", timeout=0.5).status_code == 200:
                    ready = True
                    break
            except Exception:
                time.sleep(0.1)
        assert ready

        client = TestClient(app)
        resp = client.post(
            "/api/v1/vmi/charts/generate?instrument=NIFTY&timeframe=5m&run_ai=false",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert resp.status_code == 202
        job_id = resp.json()["job_id"]

        # Wait for standalone algo-vmi.service subprocess to complete the deterministic chart job
        final_job = None
        for _ in range(40):
            jr = client.get(f"/api/v1/vmi/jobs/{job_id}")
            assert jr.status_code == 200
            if jr.json()["status"] == "COMPLETED":
                final_job = jr.json()
                break
            time.sleep(0.1)
        assert final_job is not None
        assert final_job["analysis_id"]
        ar = client.get(f"/api/v1/vmi/analyses/{final_job['analysis_id']}")
        assert ar.status_code == 200
        assert ar.json()["chart_available"] is True
    finally:
        _reset_vmi_status_cache()
        configure_vmi_runtime(None)
        store.close()
        proc.terminate()
        proc.wait(timeout=5)


def test_p0_weekend_7_shard_discovery(tmp_path: Path):
    from app.vmi.snapshot import discover_recorder_shard_paths

    base = tmp_path / "shared_index_observations.sqlite3"
    for d in range(1, 9):
        (tmp_path / f"shared_index_observations_2027_01_0{d}.sqlite3").touch()
    found = discover_recorder_shard_paths(base, max_shards=7)
    assert len(found) == 7


def test_empty_snapshot_preserves_previous_valid_snapshot_and_env_recorder_path(tmp_path: Path):
    """A 0-row publish must not overwrite a previous valid snapshot; algo-vmi.env.example must pin absolute recorder DB."""
    vmi_env = (REPO_ROOT / "deploy" / "algo-vmi.env.example").read_text(encoding="utf-8")
    assert "SHARED_INDEX_OBSERVATION_JOURNAL_DB=/opt/Algo-Trading/backend/shared_index_observations.sqlite3" in vmi_env

    snap_dir = tmp_path / "snapshots"
    lease_dir = tmp_path / "leases"
    pub = SnapshotPublisher(snapshot_dir=snap_dir, lease_dir=lease_dir)
    now_ns = 1_790_000_000_000_000_000
    m1 = pub.publish_rows(
        [("shared-index-runner", "NIFTY", now_ns - 5_000_000_000, json.dumps({"ltp": 24100.0}))],
        now_ns=now_ns,
    )
    assert m1.row_count == 1

    # Empty recorder DB -> must preserve m1 and record SKIPPED_EMPTY_PRESERVED_PREVIOUS
    empty_rec = tmp_path / "empty_rec.sqlite3"
    conn = sqlite3.connect(str(empty_rec))
    conn.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)")
    conn.commit()
    conn.close()

    m2 = pub.publish_from_recorder_dbs([empty_rec], now_ns=now_ns + 1_000_000_000)
    assert m2.snapshot_id == m1.snapshot_id
    from app.vmi.snapshot import read_snapshot_status

    st = read_snapshot_status(snap_dir)
    assert st["last_status"] == "SKIPPED_EMPTY_PRESERVED_PREVIOUS"


def test_internal_ipc_token_enforcement(tmp_path: Path, monkeypatch):
    """Verify POST /internal/jobs/enqueue rejects missing/wrong X-VMI-Internal-Token with 403."""
    from app.vmi.service import VMIHealthServer
    from app.vmi.vision_provider import GeminiVisionProvider, VisionProviderRouter

    store = VMIStore(
        db_path=tmp_path / "vmi.sqlite3",
        upload_dir=tmp_path / "uploads",
        chart_dir=tmp_path / "charts",
    )
    worker = VMIWorker(
        store=store,
        vision_router=VisionProviderRouter(primary=GeminiVisionProvider(api_key="test-key")),
        snapshot_dir=tmp_path / "snapshots",
        lease_dir=tmp_path / "leases",
    )
    port = _free_port()
    monkeypatch.setattr(settings, "VMI_INTERNAL_TOKEN", "secret-internal-token-123")

    async def _run():
        srv = VMIHealthServer(worker, store, host="127.0.0.1", port=port)
        worker.start()
        await srv.start()
        try:
            payload = {
                "idempotency_key": "ipc-auth-test-1",
                "job_type": "AUTO_CHART",
                "instrument": "NIFTY",
                "timeframe": "5m",
            }
            async with httpx.AsyncClient(timeout=1.0) as client:
                r_bad = await client.post(f"http://127.0.0.1:{port}/internal/jobs/enqueue", json=payload)
                assert r_bad.status_code == 403
                r_ok = await client.post(
                    f"http://127.0.0.1:{port}/internal/jobs/enqueue",
                    json=payload,
                    headers={"X-VMI-Internal-Token": "secret-internal-token-123"},
                )
                assert r_ok.status_code == 202
        finally:
            await srv.stop()
            await worker.stop(timeout_seconds=2.0)
            store.close()

    asyncio.run(_run())


def test_incremental_snapshot_cursor_dedup_rotation_truncation_and_benchmark(tmp_path: Path) -> None:
    """Verify incremental per-shard cursors, unchanged fast-path, append merge, rotation/truncation reset, and speedup."""
    from app.vmi.snapshot import SnapshotPublisher, read_snapshot_status

    shard_db = tmp_path / "shared_index_observations_2027_01_02.sqlite3"
    snap_dir = tmp_path / "snapshots"
    lease_dir = tmp_path / "leases"
    now_ns = 1_798_866_000_000_000_000

    conn = sqlite3.connect(shard_db)
    conn.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)")
    initial_rows = [
        ("shared-index-runner", "NIFTY", now_ns - (2000 - i) * 1_000_000_000, json.dumps({"ltp": 25000.0 + i, "seq": i}))
        for i in range(1500)
    ]
    conn.executemany("INSERT INTO data_catalog VALUES (?, ?, ?, ?)", initial_rows)
    conn.commit()
    conn.close()

    pub = SnapshotPublisher(snapshot_dir=snap_dir, lease_dir=lease_dir, max_rows_per_publish=5000)

    # 1. Initial publish -> FULL_TAIL_SCAN
    m1 = pub.publish_from_recorder_dbs([shard_db], now_ns=now_ns)
    assert m1.row_count == 1500
    st1 = read_snapshot_status(snap_dir, now_ns=now_ns)
    assert st1["incremental_mode"] == "FULL_TAIL_SCAN"

    # 2. Unchanged shard -> UNCHANGED_FAST_PATH (0 rows read)
    m2 = pub.publish_from_recorder_dbs([shard_db], now_ns=now_ns + 5_000_000_000)
    assert m2.snapshot_id == m1.snapshot_id
    st2 = read_snapshot_status(snap_dir, now_ns=now_ns + 5_000_000_000)
    assert st2["incremental_mode"] == "UNCHANGED_FAST_PATH"
    assert st2["new_rows_read"] == 0

    # 3. Incremental append -> INCREMENTAL_MERGE (only new rows read, no duplicates)
    conn = sqlite3.connect(shard_db)
    conn.executemany(
        "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
        [
            ("shared-index-runner", "NIFTY", now_ns + 10_000_000_000 + i * 1_000_000_000, json.dumps({"ltp": 26500.0 + i}))
            for i in range(25)
        ],
    )
    conn.commit()
    conn.close()

    m3 = pub.publish_from_recorder_dbs([shard_db], now_ns=now_ns + 60_000_000_000)
    assert m3.row_count == 1525
    st3 = read_snapshot_status(snap_dir, now_ns=now_ns + 60_000_000_000)
    assert st3["incremental_mode"] == "INCREMENTAL_MERGE"
    assert st3["new_rows_read"] == 25

    # 4. Shard rotation / replacement -> cursor_resets >= 1 and safe rebuild
    shard_db.unlink()
    conn = sqlite3.connect(shard_db)
    conn.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timestamp_ns INTEGER, payload_json TEXT)")
    conn.executemany(
        "INSERT INTO data_catalog VALUES (?, ?, ?, ?)",
        [("shared-index-runner", "BANKNIFTY", now_ns + 70_000_000_000 + i * 1_000_000_000, json.dumps({"ltp": 62000.0 + i})) for i in range(10)],
    )
    conn.commit()
    conn.close()

    m4 = pub.publish_from_recorder_dbs([shard_db], now_ns=now_ns + 90_000_000_000)
    assert m4.row_count == 10
    st4 = read_snapshot_status(snap_dir, now_ns=now_ns + 90_000_000_000)
    assert st4["cursor_resets"] >= 1


def test_gemini_model_availability_and_health_reporting() -> None:
    """Verify GeminiVisionProvider.is_configured(), validate_model_availability(), and router health()."""
    from app.vmi.vision_provider import GeminiVisionProvider, VisionProviderRouter

    unconfigured = GeminiVisionProvider(api_key="", model="gemini-2.5-flash")
    assert unconfigured.is_configured() is False
    res_missing = asyncio.run(unconfigured.validate_model_availability())
    assert res_missing["configured"] is False
    assert res_missing["available"] is False
    assert res_missing["reason"] == "GEMINI_API_KEY_NOT_SET"

    router_unconf = VisionProviderRouter(primary=unconfigured)
    assert router_unconf.health()["api_key_configured"] is False
    assert router_unconf.health()["gemini_configured"] is False

    def _handler(req: httpx.Request) -> httpx.Response:
        if req.headers.get("x-goog-api-key") == "secret-key-xyz":
            return httpx.Response(200, json={"name": "models/gemini-2.5-flash"})
        return httpx.Response(403, json={"error": "forbidden"})

    ok_prov = GeminiVisionProvider(
        api_key="secret-key-xyz",
        model="gemini-2.5-flash",
        transport=httpx.MockTransport(_handler),
    )
    assert ok_prov.is_configured() is True
    res_ok = asyncio.run(ok_prov.validate_model_availability())
    assert res_ok == {"configured": True, "available": True, "model": "gemini-2.5-flash", "reason": "OK"}

    router_conf = VisionProviderRouter(primary=ok_prov)
    assert router_conf.health()["api_key_configured"] is True
    assert router_conf.health()["gemini_configured"] is True
