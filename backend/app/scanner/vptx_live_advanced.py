"""Optional bounded direct-entry policy. No I/O, execution or research state."""
from app.scanner.vptx_candle_context import CandleContext, BB_PERIOD, MIN_BASELINE
from app.scanner.vptx_entry_evidence import liquidity_reason, finite
from app.scanner.vptx_liquidity_evidence import features
from app.scanner.vptx_daily_research import label


# IST has a fixed UTC offset. Session identity is based on exchange source
# date, not wall-clock age; delayed observations are never rejected by age.
def source_day(source_ms):
    return (source_ms + 19_800_000) // 86_400_000


class AdvancedEntry:
    def __init__(self):
        self.candle=CandleContext()
        self.last_source_ms=None
        self.latest={}
        self.bootstrap_observations=0
        self.recovery_status="OBSERVED_TAPE_BOOTSTRAP"
        self.observed_session_bridge=False

    def observe(self,price,source_ms):
        # No age gate. A regressed source clock cannot manufacture a
        # provisional candle crossing; reset only the optional context.
        if self.last_source_ms is not None and (source_ms<self.last_source_ms or
                source_day(source_ms)!=source_day(self.last_source_ms)):
            self.candle=CandleContext()
            self.bootstrap_observations=0
            self.recovery_status="SOURCE_BOUNDARY_RESET"
            self.observed_session_bridge=False
        self.last_source_ms=source_ms
        self.latest=self.candle.observe(price,source_ms)

    def bootstrap(self,rows):
        # Reconstruct only observed prices in the bounded current-session tape.
        # No synthetic missing candles and no entry/notification during seed.
        day=source_day(rows[-1][1])
        for price,stamp in rows:
            if source_day(stamp)==day:
                self.observe(price,stamp)
                self.bootstrap_observations+=1

    def snapshot(self):
        return {"status":"READY" if self.latest.get("ready") else "WARMING_UP",
                "completed_candles_retained":len(self.candle.closes),
                "band_baseline_samples":len(self.candle.widths),
                "minimum_baseline_samples":MIN_BASELINE,
                "minimum_completed_candles":BB_PERIOD+MIN_BASELINE-1,
                "bootstrap_observations":self.bootstrap_observations,
                "recovery_status":self.recovery_status,
                "indicator_coverage":("ACCEPTED_OBSERVATIONS_ACROSS_SESSION_BOUNDARY"
                    if self.observed_session_bridge else "OBSERVED_SESSION_ONLY"),
                "rsi":self.latest.get("rsi"),"bb_width":self.latest.get("bb_width"),
                "baseline":self.latest.get("baseline"),
                "elevated":self.latest.get("elevated",False),
                "expanding":self.latest.get("expanding",False),
                "episode_directions":sorted(self.candle.memory)}

    def annotate(self,candidates,rows,intervals,daily_view=None):
        # Compute the extra snapshot features only on a potential direct
        # transfer with a remembered RSI/volatility episode.
        memory=self.candle.memory
        possible=[]
        for c in candidates:
            if (c.get("pattern_geometry_shadow") or {}).get("direct_entry_ready") is not True:
                c["advanced_entry_blocker"]="PATTERN_GEOMETRY_NOT_READY"
            elif c["direction"] not in memory:
                c["advanced_entry_blocker"]=("RSI_VOLATILITY_EPISODE_ABSENT"
                    if self.latest.get("ready") else "CANDLE_WARMUP")
            else:
                possible.append(c)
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
                c["advanced_entry_blocker"]="ADVERSE_HISTORICAL_EXTENSION"
                continue
            reason=liquidity_reason(direction,memory,evidence)
            if reason!="QUALIFIED":
                c["advanced_entry_reason"]=reason
                c["advanced_entry_blocker"]=reason
                continue
            expansion=memory[direction].get("expansion_seen") is True
            if not expansion and historical!="SUPPORTIVE_REJECTION":
                c["advanced_entry_reason"]="NO_EXPANSION_OR_HISTORICAL_REJECTION"
                c["advanced_entry_blocker"]="NO_EXPANSION_OR_HISTORICAL_REJECTION"
                continue
            g=c["pattern_geometry_shadow"]
            side=1 if direction=="BUY" else -1
            price,pivot,stop,limit,unit,margin=(c["price"],g["pivot"],g["invalidation"],
                g["entry_limit"],c["unit"],c["pivot_margin"])
            if not all(finite(x) for x in (price,pivot,stop,limit,unit,margin)):
                c["advanced_entry_blocker"]="INVALID_ENTRY_GEOMETRY"
                continue
            if not (unit>0 and margin>=0 and side*(price-pivot)>margin and
                    side*(limit-price)>=0 and side*(price-stop)>0):
                c["advanced_entry_blocker"]="INVALID_ENTRY_GEOMETRY"
                continue
            c["advanced_entry_reason"]="EXPANSION_LIQUIDITY" if expansion else "HISTORICAL_REJECTION_LIQUIDITY"
            c["advanced_anchor"]={"micro_pivot":pivot,"entry_limit":limit,
                "extreme_price":stop+side*c["calibration"]["invalidation_buffer"],
                "invalidation_price":stop,"unit":unit,"pivot_margin":margin,
                "calibration":c["calibration"],"armed_at_ms":None,"armed_event_key":None,
                "armed_pressure":None}
