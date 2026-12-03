import pytest

from app.core.config import Settings


def test_analytics_process_is_disabled_and_single_worker_by_default():
    settings = Settings(_env_file=None)
    assert settings.ANALYTICS_PROCESS_ENABLED is False
    assert settings.ANALYTICS_PROCESS_WORKERS == 1
    assert settings.ANALYTICS_PROCESS_QUEUE_CAPACITY == 256
    assert settings.ANALYTICS_PROCESS_MEMORY_LIMIT_MB == 512


def test_analytics_process_rejects_unverified_multi_worker_configuration():
    with pytest.raises(ValueError, match="must remain 1"):
        Settings(_env_file=None, ANALYTICS_PROCESS_WORKERS=2)


@pytest.mark.parametrize(
    "field",
    [
        "ANALYTICS_PROCESS_QUEUE_CAPACITY",
        "ANALYTICS_PROCESS_RESULT_CAPACITY",
        "ANALYTICS_PROCESS_MEMORY_LIMIT_MB",
        "ANALYTICS_PROCESS_CPU_TIME_LIMIT_SECONDS",
        "ANALYTICS_PROCESS_MAX_PAYLOAD_BYTES",
    ],
)
def test_analytics_process_requires_positive_resource_budgets(field):
    with pytest.raises(ValueError, match=field):
        Settings(_env_file=None, **{field: 0})


def test_analytics_process_restart_budget_may_be_zero_but_not_negative():
    settings = Settings(_env_file=None, ANALYTICS_PROCESS_RESTART_LIMIT=0)
    assert settings.ANALYTICS_PROCESS_RESTART_LIMIT == 0
    with pytest.raises(ValueError, match="RESTART_LIMIT"):
        Settings(_env_file=None, ANALYTICS_PROCESS_RESTART_LIMIT=-1)


def test_analytics_cannot_be_enabled_without_delegated_cgroup_v2_path():
    with pytest.raises(ValueError, match="CGROUP_PATH"):
        Settings(_env_file=None, ANALYTICS_PROCESS_ENABLED=True)


def test_analytics_cgroup_cpu_quota_must_fit_period():
    with pytest.raises(ValueError, match="CPU_QUOTA_US"):
        Settings(
            _env_file=None,
            ANALYTICS_PROCESS_CPU_QUOTA_US=100001,
            ANALYTICS_PROCESS_CPU_PERIOD_US=100000,
        )


def test_analytics_result_limit_must_fit_terminal_error_envelope():
    with pytest.raises(ValueError, match="MAX_RESULT_BYTES"):
        Settings(_env_file=None, ANALYTICS_PROCESS_MAX_RESULT_BYTES=511)



@pytest.mark.parametrize("field,value", [
    ("ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS", float("nan")),
    ("ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS", float("inf")),
    ("ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS", float("nan")),
    ("ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS", float("inf")),
])
def test_analytics_process_time_settings_must_be_finite(field, value):
    with pytest.raises(ValueError, match="finite"):
        Settings(_env_file=None, **{field: value})
