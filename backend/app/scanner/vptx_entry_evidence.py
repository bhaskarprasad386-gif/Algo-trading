"""Pure causal qualification rules shared by research and optional live entry."""
from math import isfinite

def finite(x):
    return type(x) in (int,float) and isfinite(x)


def liquidity_reason(direction, memory, evidence, *, require_expansion=False):
    """Fixed research policy. Unknown evidence is not positive confirmation."""
    episode=memory.get(direction)
    if not isinstance(episode,dict):
        return "RSI_VOLATILITY_UNAVAILABLE"
    if require_expansion and episode.get("expansion_seen") is not True:
        return "EXPANSION_NOT_OBSERVED"
    e=(evidence or {}).get(direction) or {}
    if e.get("continuation") is True:
        return "ADVERSE_CONTINUATION"
    if e.get("continuation") is not False:
        return "CONTINUATION_UNKNOWN"
    coverage=e.get("terminal_flow_coverage")
    if not finite(coverage) or not .6<=coverage<=1:
        return "FLOW_COVERAGE_UNAVAILABLE"
    if e.get("terminal_flow_favorable") is not True:
        return "FAVORABLE_FLOW_NOT_CONFIRMED"
    # OFI and microprice are one quote family, not two independent votes.
    # Reclaim and CVD are snapshot/inferred proxies, not exchange order events.
    if not any(e.get(k) is True for k in ("quote_pressure_agreement","sweep_reclaim","cvd_divergence_proxy")):
        return "LIQUIDITY_TRANSFER_NOT_CONFIRMED"
    return "QUALIFIED"

