"""No real systemd commands or host account changes in these deploy tests."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import stat

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "deploy/reconcile-model-iv-service.py"
spec = spec_from_file_location("model_iv_deploy", SCRIPT)
module = module_from_spec(spec)
spec.loader.exec_module(module)


def test_explicit_opt_in_uses_actual_distinct_uids_and_exact_cgroup(monkeypatch, tmp_path):
    backend = tmp_path / "backend.env"
    analytics = tmp_path / "analytics.env"
    backend.touch()
    analytics.touch()
    monkeypatch.setattr(module, "BACKEND_ENV", backend)
    monkeypatch.setattr(module, "ANALYTICS_ENV", analytics)
    cfg = {backend: {"IV_MODEL_IV_ENABLED": "true", "IV_MODEL_IV_SERVER_UID": "997"},
           analytics: {"ANALYTICS_ALLOWED_CLIENT_UID": "997"}}
    monkeypatch.setattr(module, "read_config", lambda path: (None, [], cfg[path]))
    monkeypatch.setattr(module, "require_last_environment_file", lambda *args: None)
    calls = []
    changes = {}
    monkeypatch.setattr(module, "replace_values", lambda path, expected, values:
                        changes.update({path: values}))
    def show(unit, key):
        return {("algo-trading.service", "User"): "root",
                ("algo-trading.service", "Slice"): "system.slice",
                ("algo-trading.service", "ControlGroup"): module.CGROUP,
                ("algo-analytics.service", "User"): "algo-analytics",
                ("algo-analytics.service", "Group"): "algo-analytics-ipc"}[(unit, key)]
    monkeypatch.setattr(module, "show", show)
    monkeypatch.setattr(module.pwd, "getpwnam", lambda name:
                        SimpleNamespace(pw_uid={"root": 0, "algo-analytics": 999}[name]))
    monkeypatch.setattr(module.grp, "getgrnam", lambda name: SimpleNamespace(gr_gid=988))
    class Socket:
        def __str__(self):
            return "/run/algo-analytics/ingress.sock"
        def lstat(self):
            return SimpleNamespace(st_mode=stat.S_IFSOCK | 0o660, st_uid=999, st_gid=988)
    monkeypatch.setattr(module, "SOCKET", Socket())
    monkeypatch.setattr(module, "effective_uid", lambda pid: 999)
    monkeypatch.setattr(module, "systemctl", lambda *args: calls.append(args))
    monkeypatch.setattr(module, "running_environment", lambda unit: (changes[analytics], 123))
    module.reconcile()
    assert changes[backend]["IV_MODEL_IV_SERVER_UID"] == "999"
    assert changes[analytics]["ANALYTICS_ALLOWED_CLIENT_UID"] == "0"
    assert changes[analytics]["ANALYTICS_ALLOWED_CLIENT_CGROUP"] == module.CGROUP
    assert changes[analytics]["ANALYTICS_SOCKET_MODE"] == "660"
    assert calls == [("enable", module.ANALYTICS_UNIT), ("restart", module.ANALYTICS_UNIT)]


def test_unprovisioned_or_disabled_does_not_touch_systemd(monkeypatch, tmp_path):
    backend = tmp_path / "backend.env"
    monkeypatch.setattr(module, "BACKEND_ENV", backend)
    monkeypatch.setattr(module, "systemctl", lambda *args: pytest.fail("unexpected systemd action"))
    module.reconcile()
    backend.touch()
    monkeypatch.setattr(module, "read_config", lambda path: (None, [], {"IV_MODEL_IV_ENABLED": "false"}))
    module.reconcile()


def test_untrusted_file_or_overridden_environment_is_rejected(monkeypatch, tmp_path):
    target = tmp_path / "target.env"
    target.write_text("IV_MODEL_IV_ENABLED=true\n")
    link = tmp_path / "link.env"
    link.symlink_to(target)
    with pytest.raises(RuntimeError, match="unsafe Model IV"):
        module.read_config(link)
    monkeypatch.setattr(module, "show", lambda *args:
                        f"{target} (ignore_errors=no)\n/etc/other.env (ignore_errors=no)")
    with pytest.raises(RuntimeError, match="does not end"):
        module.require_last_environment_file(module.BACKEND_UNIT, target)
