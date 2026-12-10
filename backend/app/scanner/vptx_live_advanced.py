"""Optional bounded direct-entry policy. No I/O, execution or research state."""
from app.scanner.vptx_candle_context import CandleContext
from app.scanner.vptx_entry_evidence import liquidity_reason, finite
from app.scanner.vptx_liquidity_evidence import features
from app.scanner.vptx_daily_research import label


class AdvancedEntry:
    def __init__(self):
        self.candle=CandleContext()
        self.last_source_ms=None

    def observe(self,price,source_ms):
        # No age gate. A regressed source clock cannot manufacture a
        # provisional candle crossing; reset only the optional context.
        if self.last_source_ms is not None and source_ms<self.last_source_ms:
            self.candle=CandleContext()
        self.last_source_ms=source_ms
        self.candle.observe(price,source_ms)

    def annotate(self,candidates,rows,intervals,daily_view=None):
        # Compute the extra snapshot features only on a potential direct
        # transfer with a remembered RSI/volatility episode.
        memory=self.candle.memory
        if not memory:
            return
        possible=[c for c in candidates if c["direction"] in memory and
                  (c.get("pattern_geometry_shadow") or {}).get("direct_entry_ready") is True]
        if not possible:
            return
        evidence=features(rows,intervals)
        for c in possible:
            direction=c["direction"]
            historical=label(daily_view,direction)
            # Expansion route is independent of the optional daily cache.
            # Supportive observed rejection is an alternative context route;
            # explicit adverse extension blocks both advanced paths only.
            if historical=="ADVERSE_EXTENSION":
                c["advanced_entry_reason"]="ADVERSE_HISTORICAL_EXTENSION"
                continue
            reason=liquidity_reason(direction,memory,evidence)
            if reason!="QUALIFIED":
                c["advanced_entry_reason"]=reason
                continue
            expansion=memory[direction].get("expansion_seen") is True
            if not expansion and historical!="SUPPORTIVE_REJECTION":
                c["advanced_entry_reason"]="NO_EXPANSION_OR_HISTORICAL_REJECTION"
                continue
            g=c["pattern_geometry_shadow"]
            side=1 if direction=="BUY" else -1
            price,pivot,stop,limit,unit,margin=(c["price"],g["pivot"],g["invalidation"],
                g["entry_limit"],c["unit"],c["pivot_margin"])
            if not all(finite(x) for x in (price,pivot,stop,limit,unit,margin)):
                continue
            if not (unit>0 and margin>=0 and side*(price-pivot)>margin and
                    side*(limit-price)>=0 and side*(price-stop)>0):
                continue
            c["advanced_entry_reason"]="EXPANSION_LIQUIDITY" if expansion else "HISTORICAL_REJECTION_LIQUIDITY"
            c["advanced_anchor"]={"micro_pivot":pivot,"entry_limit":limit,
                "extreme_price":stop+side*c["calibration"]["invalidation_buffer"],
                "invalidation_price":stop,"unit":unit,"pivot_margin":margin,
                "calibration":c["calibration"],"armed_at_ms":None,"armed_event_key":None,
                "armed_pressure":None}
