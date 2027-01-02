"""Shadow resource priority is child-only, best-effort and observable."""
import pytest
from app.scanner.vptx_shadow_resources import apply_shadow_priority


def test_rejects_invalid_priority():
    with pytest.raises(ValueError):
        apply_shadow_priority(nice_delta=-1)
    with pytest.raises(ValueError):
        apply_shadow_priority(nice_delta=20)


def test_priority_failure_is_reported_without_crashing(monkeypatch):
    import app.scanner.vptx_shadow_resources as resources

    def fail_nice(_):
        raise OSError("denied")

    def fail_open(*args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(resources.os, "nice", fail_nice)
    monkeypatch.setattr("builtins.open", fail_open)
    result = apply_shadow_priority()
    assert result["nice_applied"] is False
    assert result["oom_score_applied"] is False
    assert len(result["errors"]) == 2
