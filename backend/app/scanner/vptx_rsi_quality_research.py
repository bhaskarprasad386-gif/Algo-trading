"""Detached directional RSI confirmation gate; not a live trading policy."""
from math import isfinite

POLICY = "rsi60_quality"
BULLISH_RSI = 60.0
BEARISH_RSI = 40.0


def confirmation(direction, rsi):
    if direction not in ("BUY","SELL"):
        raise ValueError("unknown reversal direction")
    threshold=BULLISH_RSI if direction=="BUY" else BEARISH_RSI
    valid=type(rsi) in (int,float) and isfinite(rsi) and 0<=rsi<=100
    ready=valid and (rsi>=threshold if direction=="BUY" else rsi<=threshold)
    return {"qualified":bool(ready),"rsi":rsi if valid else None,
            "threshold":threshold,"period":14,"bar_seconds":60,
            "source":"PROVISIONAL_FUTURES_CANDLE",
            "reason":"QUALIFIED" if ready else "RSI_DIRECTIONAL_STRENGTH" if valid else "RSI_WARMUP_OR_UNAVAILABLE"}


class RSIQualityMixin:
    rsi_quality_enabled=False

    def _armed_entry_reason(self,candidate,anchor,current,side):
        if self.rsi_quality_enabled and not candidate["reversal_quality"]["qualified"]:
            return None
        return super()._armed_entry_reason(candidate,anchor,current,side)

    def _lifecycle(self,symbol,candidate,now_ms,stamp,**kwargs):
        if not self.rsi_quality_enabled:
            return super()._lifecycle(symbol,candidate,now_ms,stamp,**kwargs)
        # Existing context is updated on this forward futures observation.
        # No synthetic RSI, no second candle computation, no age filter.
        ctx=self.advanced_context.get(symbol)
        rsi=ctx.latest.get("rsi") if ctx is not None and ctx.last_source_ms==stamp else None
        candidate={**candidate,"reversal_quality":confirmation(candidate["direction"],rsi)}
        if not candidate["reversal_quality"]["qualified"]:
            # Both entry routes must pass, without changing trade transfer
            # or manufacturing an ARMED state from an already shifted flow.
            candidate.pop("advanced_anchor",None)
        return super()._lifecycle(symbol,candidate,now_ms,stamp,**kwargs)
