from time import sleep
from app.scanner.early_impulse_feature_process import FeatureProcess
from app.scanner.early_impulse_engine import evaluate_market_features
from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure


def features():
    return {"prices":[100.,101.,100.5,101.2],"current_price":101.2,
            "volumes":[0.,10.,20.,30.],"execution_prices":[110.,111.,110.5,111.2],
            "impact_prices":[110.,111.,110.5,111.2],"future_prices":[110.,111.,110.5,111.2],
            "spot_prices":[100.,101.,100.5,101.2],"cross_prices":[200.,201.,202.,203.],
            "bid":111.1,"ask":111.3,"bid_qty":100,"ask_qty":10,
            "quote_reference_price":111.2,"feed_ready":True,"quote_age_seconds":999.,
            "entry_reference_high":102.,"entry_reference_low":99.}


def test_feature_subprocess_exact_parity_and_reuse():
    worker=FeatureProcess(startup_timeout=3.,timeout=1.)
    try:
        f=features()
        assert worker.evaluate(f)==evaluate_market_features(f,latest_available=True)
        pressure=Pressure(Evidence("OBSERVED",2,2),"PERSISTENT","BULLISH",2)
        expected=evaluate_market_features(f,latest_available=True,futures_pressure=pressure,use_futures_intelligence=True)
        assert worker.evaluate(f,pressure=pressure,futures_intelligence=True)==expected
        assert worker.snapshot()["starts"]==1
        stats=worker.snapshot()
        assert stats["completed"]==2
        assert sum(stats["completed_rpc_latency_histogram_ms"]["counts"])==2
        assert stats["request_bytes"]>0 and stats["child_scoring_cpu_ms"]>=0
        assert stats["timeout_failures"]==0
    finally:worker.close()
    assert not worker.snapshot()["running"]


def test_transport_failure_no_fallback_and_bounded_retry():
    worker=FeatureProcess(startup_timeout=3.,timeout=1.,retry_interval=.05)
    try:
        assert worker.evaluate(features()) is not None
        # Break the live IPC while the child remains owned.
        worker._socket.shutdown(2)
        assert worker.evaluate(features()) is None
        assert worker.snapshot()["failures"]==1
        assert worker.evaluate(features()) is None
        assert worker.snapshot()["retry_suppressed"]==1
        sleep(.06)
        assert worker.evaluate(features()) is not None
        assert worker.snapshot()["starts"]==2
    finally:worker.close()


def test_oversize_input_fails_closed():
    worker=FeatureProcess(startup_timeout=3.,timeout=1.)
    try:
        assert worker.evaluate({**features(),"oversize":"x"*140000}) is None
        assert worker.snapshot()["failures"]==1
    finally:worker.close()
