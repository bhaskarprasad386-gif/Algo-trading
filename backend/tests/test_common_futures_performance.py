from dataclasses import asdict
from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.common_futures_projection import pressure_projection
from app.scanner.early_impulse_futures_intelligence import BasisCache, causal_basis_series
from app.scanner.early_impulse_synchronized_snapshot import TimedQuote
from app.scanner.common_futures_compact import source_day


def test_projection_matches_recursive_reference_and_independent_calls():
    p=Pressure(Evidence("OBSERVED",1,2,price=100.,volume_delta=30),"PERSISTENT","BULLISH",2)
    assert pressure_projection(p)==asdict(p)
    copy=pressure_projection(p)
    copy["evidence"]["price"]=0
    assert pressure_projection(p)["evidence"]["price"]==100.


def test_basis_cache_parity_reuse_eviction_and_clear():
    cache=BasisCache()
    def q(n,p):
        return TimedQuote("x",n,p,exchange_timestamp_ns=n)
    f=[q(2,102.),q(4,104.)]
    s=[q(1,100.),q(3,103.)]
    assert cache.evaluate(f,s)==causal_basis_series(f,s)
    for _ in range(100):
        result=cache.evaluate(f,s)
        result[0].append(0)
    assert cache.computations==1
    f=[f[-1],q(5,105.)]
    assert cache.evaluate(f,s)==causal_basis_series(f,s)
    assert cache.computations==2
    cache.clear()
    assert cache.evaluate(f,s)==causal_basis_series(f,s)
    assert cache.computations==3


def test_ist_day_boundary():
    ns=1_000_000_000
    assert source_day((86400-19800)*ns-1)=="1970-01-01"
    assert source_day((86400-19800)*ns)=="1970-01-02"
