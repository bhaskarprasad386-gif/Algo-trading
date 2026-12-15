import inspect
from app.backtesting.early_impulse_replay import replay_early_impulse
from app.scanner.vptx_actual_outcomes import ObserverScanner, replay_outcomes
from app.scanner.short_covering_long_unwinding.offline_replay import Replay, run
from app.scanner.short_covering_long_unwinding.research_metrics import Research


def test_replay_flags_are_explicit_and_default_off():
    assert inspect.signature(replay_early_impulse).parameters["futures_intelligence"].default is False
    assert inspect.signature(replay_outcomes).parameters["compare_futures_intelligence"].default is False
    assert inspect.signature(run).parameters["compare_futures_intelligence"].default is False
    assert not ObserverScanner(False).futures_intelligence
    assert ObserverScanner(False,futures_intelligence=True).futures_intelligence
    assert not Replay(Research()).scanner.futures_intelligence
    assert Replay(Research(),futures_intelligence=True).scanner.futures_intelligence


def test_empty_impulse_comparison_reports_no_accuracy_or_lead():
    roles={"NSE:INDEX:1":"spot","NFO:FUT:2":"future","NSE:INDEX:3":"cross"}
    for enabled in (False,True):
        report=replay_early_impulse([],roles=roles,underlying="NIFTY",
              dataset_kind="synthetic",futures_intelligence=enabled,measure_warnings=True)
        assert report["futures_intelligence"] is enabled
        assert report["live_accuracy_verified"] is False
        assert report["warning_replay"]["admitted"]==0
        assert report["warning_replay"]["mean_matched_receive_lead_ms"] is None
