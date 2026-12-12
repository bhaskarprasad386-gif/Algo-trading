"""Offline tests for paired latency attribution; no production timing gates changed."""
from benchmarks.benchmark_shared_index_production_paced import paired_tail_evidence


def test_tail_attribution_keeps_actual_event_phase_pairing():
    samples = [(1.0, 0.5, 0.5)] * 98 + [(300.0, 280.0, 20.0), (400.0, 50.0, 350.0)]
    result = paired_tail_evidence(samples, 250.0)
    assert result["sample_count"] == 100
    assert result["total_p99_event"] == {"total_ms": 300.0, "dispatch_ms": 280.0, "handler_elapsed_ms": 20.0}
    assert result["over_budget"] == {
        "events": 2, "dispatch_dominant": 1, "handler_elapsed_dominant": 1,
        "equal": 0, "dispatch_alone_over_budget": 1, "handler_elapsed_alone_over_budget": 1,
    }
    assert result["total_p99_tail"]["events"] == 2


def test_tail_can_exceed_budget_without_either_phase_exceeding_it_alone():
    result = paired_tail_evidence([(300.0, 150.0, 150.0)], 250.0)
    assert result["over_budget"]["events"] == 1
    assert result["over_budget"]["equal"] == 1
    assert result["over_budget"]["dispatch_alone_over_budget"] == 0
    assert result["over_budget"]["handler_elapsed_alone_over_budget"] == 0
