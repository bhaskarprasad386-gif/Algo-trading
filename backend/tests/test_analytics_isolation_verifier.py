import os
from pathlib import Path
import runpy
import struct


_SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "scripts"
    / "verify_analytics_service_isolation.py"
)
_HELPERS = runpy.run_path(str(_SCRIPT))
_FORBIDDEN_NAMES = _HELPERS["_forbidden_environment_names"]
_ID_QUARTET_MATCHES = _HELPERS["_id_quartet_matches"]
_PEER_CREDENTIALS_MATCH = _HELPERS["_peer_credentials_match"]
_UNIFIED_CGROUP = _HELPERS["_unified_cgroup"]
_ENVIRONMENT_VALUE = _HELPERS["_environment_value"]


def test_environment_verifier_detects_database_and_credential_names_only():
    raw = (
        b"PATH=/usr/bin\0"
        b"DATABASE_URL=postgres://user:private-value@localhost/db\0"
        b"PGPASSWORD=another-private-value\0"
        b"APP_SECRET=do-not-print-this\0"
        b"REDIS_URL=redis://private-cache\0"
        b"CACHE_ENDPOINT=redis://private-cache\0"
        b"LOG_LEVEL=INFO\0"
    )

    names = _FORBIDDEN_NAMES(raw)

    assert names == ("APP_SECRET", "CACHE_ENDPOINT", "DATABASE_URL", "PGPASSWORD", "REDIS_URL")
    assert all("private-value" not in name for name in names)
    assert all("do-not-print-this" not in name for name in names)


def test_environment_verifier_allows_non_secret_runtime_environment():
    raw = b"PATH=/usr/bin\0HOME=/opt/algo\0LANG=C.UTF-8\0LOG_LEVEL=INFO\0"

    assert _FORBIDDEN_NAMES(raw) == ()


def test_environment_verifier_handles_malformed_entries_and_non_utf8_names():
    raw = b"NO_EQUALS\0\xffTOKEN=value\0EMPTY=\0"

    assert _FORBIDDEN_NAMES(raw) == ("\ufffdTOKEN",)


def test_id_quartet_verifier_matches_current_process_uid_and_gid():
    assert _ID_QUARTET_MATCHES(os.getpid(), "Uid", os.getuid()) is True
    assert _ID_QUARTET_MATCHES(os.getpid(), "Gid", os.getgid()) is True
    assert _ID_QUARTET_MATCHES(os.getpid(), "Uid", os.getuid() + 1) is False
    assert _ID_QUARTET_MATCHES(os.getpid(), "Gid", os.getgid() + 1) is False


def test_peer_credentials_require_exact_pid_uid_and_gid():
    expected = struct.pack("3i", 1234, 2001, 3001)

    assert _PEER_CREDENTIALS_MATCH(expected, 1234, 2001, 3001)[0] is True
    assert _PEER_CREDENTIALS_MATCH(expected, 1235, 2001, 3001)[0] is False
    assert _PEER_CREDENTIALS_MATCH(expected, 1234, 2002, 3001)[0] is False
    assert _PEER_CREDENTIALS_MATCH(expected, 1234, 2001, 3002)[0] is False
    assert _PEER_CREDENTIALS_MATCH(b"short", 1234, 2001, 3001)[0] is False


def test_ipc_directory_must_be_service_owned_and_not_group_writable(tmp_path):
    import stat

    helper = _HELPERS["_ipc_directory_permissions"]
    socket_path = tmp_path / "ingress.sock"
    os.chmod(tmp_path, 0o750)

    valid, _detail = helper(socket_path, os.getuid(), os.getgid())
    assert valid is True

    os.chmod(tmp_path, 0o770)
    valid, detail = helper(socket_path, os.getuid(), os.getgid())
    assert valid is False
    assert "mode=0o770" in detail



def test_verifier_reads_exact_unified_cgroup_for_current_process():
    assert _UNIFIED_CGROUP(os.getpid()).startswith("/")


def test_verifier_reads_only_requested_environment_value():
    assert _ENVIRONMENT_VALUE(os.getpid(), "PATH") == os.environ.get("PATH")
    assert _ENVIRONMENT_VALUE(os.getpid(), "VARIABLE_THAT_DOES_NOT_EXIST") is None


def _model_environment():
    return ({
        "ANALYTICS_HANDLER": "app.analytics.model_iv_worker:run_model_iv",
        "ANALYTICS_RESULT_DELIVERY_ENABLED": "true",
        "ANALYTICS_CGROUP_PATH": "/sys/fs/cgroup/system.slice/algo-analytics.service/worker",
        "ANALYTICS_SOCKET_PATH": "/run/algo-analytics/ingress.sock",
    }, {"IV_MODEL_IV_SERVER_UID": "1234"})


def _model_checks(service, producer):
    return _HELPERS["_live_model_configuration_checks"](
        service, producer, service_uid=1234,
        socket_path="/run/algo-analytics/ingress.sock",
        worker_cgroup="/sys/fs/cgroup/system.slice/algo-analytics.service/worker",
    )


def test_live_model_preflight_checks_defaults_and_exact_identity():
    service, producer = _model_environment()
    assert all(_model_checks(service, producer).values())
    producer["IV_MODEL_IV_SERVER_UID"] = "0"
    producer["IV_MODEL_IV_SOCKET_PATH"] = "/tmp/foreign.sock"
    assert not _model_checks(service, producer)["producer pins dedicated service UID"]
    assert not _model_checks(service, producer)["producer socket path matches observed socket"]


def test_live_model_preflight_rejects_generic_handler_and_short_budget():
    service, producer = _model_environment()
    service.update(ANALYTICS_HANDLER="app.analytics.benchmark_worker:run",
                   ANALYTICS_RESULT_DELIVERY_ENABLED="false",
                   ANALYTICS_CPU_TIME_LIMIT_SECONDS="30",
                   ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS="nan")
    checks = _model_checks(service, producer)
    for key in ("dedicated model handler", "authenticated result delivery enabled",
                "session-scale finite worker CPU budget", "bounded model job watchdog"):
        assert not checks[key]
    assert all(isinstance(value, bool) for value in checks.values())


def test_live_model_kernel_cpu_limit_must_be_finite_and_match():
    check = _HELPERS["_worker_cpu_limit_matches"]
    assert check("Max cpu time   900   901   seconds", 900)
    assert check("Max cpu time   900   900   seconds", 900)
    assert not check("Max cpu time   30   31   seconds", 900)
    assert not check("Max cpu time   900   unlimited   seconds", 900)
    assert not check("Max cpu time   900   1800   seconds", 900)
    assert not check("Max open files   900   900   files", 900)
