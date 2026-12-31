from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine

class StubLane:
    def snapshot(self, *, now_ns):
        return {"authorization": "OBSERVATION_ONLY", "status": "OBSERVED",
                "last_source_ns": now_ns, "directional_confirmation": False}

class BrokenLane:
    def snapshot(self, *, now_ns):
        raise RuntimeError("offline")

class ForgedLane:
    def snapshot(self, *, now_ns):
        return {"authorization": "TRADE", "status": "OBSERVED"}

def test_vix_shadow_is_disabled_without_injection():
    engine=IVEarlyEntryAlertEngine(store=None)
    assert engine._vix_diagnostics(123)["status"]=="DISABLED"

def test_vix_shadow_is_observation_only():
    engine=IVEarlyEntryAlertEngine(store=None,india_vix_advisory=StubLane())
    result=engine._vix_diagnostics(123)
    assert result["authorization"]=="OBSERVATION_ONLY"
    assert result["directional_confirmation"] is False

def test_vix_shadow_failure_is_isolated():
    engine=IVEarlyEntryAlertEngine(store=None,india_vix_advisory=BrokenLane())
    assert engine._vix_diagnostics(123)["status"]=="SHADOW_ERROR"

def test_vix_shadow_rejects_authorizing_payload():
    engine=IVEarlyEntryAlertEngine(store=None,india_vix_advisory=ForgedLane())
    assert engine._vix_diagnostics(123)["status"]=="INVALID_SNAPSHOT"
