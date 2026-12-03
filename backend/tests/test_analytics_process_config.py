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
