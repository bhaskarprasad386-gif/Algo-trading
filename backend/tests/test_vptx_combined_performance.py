import pytest
from app.scanner.vptx_combined_research import combined_candidates
from app.scanner.vptx_early_entry import early_candidates
from benchmarks.benchmark_vptx_combined import corpus,evaluate,scanner_output

@pytest.mark.parametrize("pattern",["SWING_EXHAUSTION","COMPRESSION_REVERSAL","V_REVERSAL"])
def test_selective_detector_matches_full_outputs(pattern):
    for ticks,_,_ in corpus(15):
        full=early_candidates(ticks)
        assert early_candidates(ticks,patterns=(pattern,))==[c for c in full if c["pattern"]==pattern]

def test_combined_optimized_parity_on_seeded_corpus():
    for case in corpus(40):
        assert evaluate(case,True)==evaluate(case,False)

def test_long_context_skips_only_unused_pattern_materialization(monkeypatch):
    import app.scanner.vptx_combined_research as m
    original=m.early_candidates
    counts=[]
    def tracked(*a,**k):
        rows=original(*a,**k)
        counts.append(len(rows))
        return rows
    monkeypatch.setattr(m,"early_candidates",tracked)
    ticks=corpus(5)[-1][0]
    full=combined_candidates(ticks,selective=False)
    assert counts==[6,6]
    counts.clear()
    assert combined_candidates(ticks)==full
    assert counts==[4,2]

def test_selective_lifecycle_parity():
    assert scanner_output(True)==scanner_output(False)

def test_unknown_pattern_selection_rejected():
    with pytest.raises(ValueError):
        early_candidates(corpus(1)[0][0],patterns=("NOT_A_PATTERN",))
