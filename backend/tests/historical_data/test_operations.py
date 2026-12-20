import sys
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

from app.historical_data import operations as ops


def test_delivery(tmp_path):
    notifier = Mock(configured=True)
    notifier.send_text.side_effect = [False, True, True]
    def send(text):
        return ops.operational_alert(tmp_path, text, notifier, "audit")
    assert send("partial") == "FAILED"
    assert send("partial") == "SENT"
    assert send("partial") == "UNCHANGED"
    assert send("ready") == "SENT"
    assert notifier.send_text.call_count == 3


@pytest.mark.parametrize("hour,idle,free", [(9,True,10**10),(5,False,10**10),(5,True,500)])
def test_no_transfer(tmp_path, monkeypatch, hour, idle, free):
    monkeypatch.setattr(sys, "argv", ["ops","publish","--state",str(tmp_path),
                                     "--backup-unit","archive.service"])
    monkeypatch.setattr(ops,"SystemdBackupIdleGuard",lambda units:lambda: idle)
    monkeypatch.setattr(ops,"datetime",SimpleNamespace(now=lambda tz:SimpleNamespace(
        hour=hour,date=lambda:ops_date)))
    from datetime import date
    ops_date = date(2026,12,20)
    monkeypatch.setattr(ops.shutil,"disk_usage",lambda _:SimpleNamespace(free=free))
    monkeypatch.setattr(ops,"run_daily",lambda *a,**k:pytest.fail())
    monkeypatch.delenv("HISTORY_OPS_ENABLED",raising=False)
    assert ops.main() == 75


def test_mismatched_reads(tmp_path, monkeypatch):
    from app.historical_data import benchmark
    source = iter([1,2])
    monkeypatch.setattr(benchmark, "fetch", lambda *a, **kw: [("day", [{"ltp": next(source)}])])
    with pytest.raises(ValueError):
        benchmark.benchmark(tmp_path, guard=lambda: True)
