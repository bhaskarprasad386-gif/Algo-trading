export const regimes = [
  ["SHORT_COVERING", "Short covering", "Price ↑ · OI ↓", true],
  ["LONG_UNWINDING", "Long unwinding", "Price ↓ · OI ↓", false],
  ["LONG_BUILD_UP", "Long build-up", "Price ↑ · OI ↑", true],
  ["SHORT_BUILD_UP", "Short build-up", "Price ↓ · OI ↑", false],
] as const;
export const indices = ["NIFTY", "BANKNIFTY"] as const;
export type SymbolName = typeof indices[number];
export type Regime = typeof regimes[number][0];
export type Trap = { state:string; level:number|null; source:string; quality:number; penetration_units:number; reclaim_units:number; inside_observations:number; outside_observations:number };
export type EntryQuality = { arm_ready:boolean; trigger_ready:boolean; arm_reasons:string[]; trigger_reasons:string[]; directional_margin:number; pivot_distance_units:number; observed_conflict:boolean; corroboration:number; oi_confirmed_micro_entry_shadow?:boolean; futures_oi_dynamics?:string };
export type Telegram = { status:string; configured:boolean; stream_attached?:boolean; status_age_ms?:number; sent?:number; pending?:number; unknown?:number; rejected?:number; missed?:number; overflow?:number; disabled?:number; rate_limited?:number; baseline_skipped?:number; stream_restarts?:number };
export type Features = { price: number; spot_price: number|null; basis: number|null; basis_change: number|null; basis_acceleration:number|null; buy_absorption_proxy:boolean; sell_absorption_proxy:boolean; bid_depletion:number|null; ask_depletion:number|null; bid_refill:number|null; ask_refill:number|null; buy_impact:number|null; sell_impact:number|null; fast: number; slow: number; unit: number; regime: string; efficiency: number; expansion: number; low: number; high: number; bull_reclaim: boolean; bear_reclaim: boolean; flow: number|null; flow_coverage: number; imbalance: number|null; quote_quality: boolean; spread_bps: number|null; window_vwap: number|null; cross_move: number|null; window_observations: number; session_bull_reclaim?:string|null; session_bear_reclaim?:string|null; session_vwap?:number|null; bull_trap?:Trap; bear_trap?:Trap };
export type OI = { value: number|null; delta: number|null; price_delta: number|null; classification: Regime|null; source_ns: number|null; interval_start_ns: number|null; interval_seconds?:number|null; velocity?:number|null; acceleration?:number|null; change_pct?:number|null; previous_delta?:number|null; previous_velocity?:number|null; previous_classification?:Regime|null; dynamics?:string; same_quadrant_continuation?:boolean };
export type Signal = { trigger_level?:number|null; invalidation_level?:number|null; entry_limit?:number|null; ordinal: number; state: string; direction: string; positioning: Regime|null; source_ns: number; price: number; score: number; reason?:string|null };
export type Evidence = { score: number; coverage: number; groups: Record<string,number|null>; supporting_groups: number };
export type LaneHealth = { observations: number; late: number; outside_window: number; partial: number; retained: number };
export type Recovery = { missed: number; pending: number; count_matched: number; unresolved: number; status: string; replayed: number };
export type OptionsContext = { expiry:string; atm:number; session_date:string; source_ns:number; expected_pairs:number; premium_pairs:number; iv_pairs:number; oi_pairs:number; volume_pairs:number; premium_tilt:number|null; iv_tilt:number|null; coverage:number; ce_iv_change:number|null; pe_iv_change:number|null; ce_iv_acceleration:number|null; pe_iv_acceleration:number|null; ce_volume_delta:number|null; pe_volume_delta:number|null; ce_oi_delta:number|null; pe_oi_delta:number|null; ce_oi_velocity:number|null; pe_oi_velocity:number|null; ce_oi_acceleration:number|null; pe_oi_acceleration:number|null; ce_centroid_shift:number|null; pe_centroid_shift:number|null; bullish_support:number|null; bearish_support:number|null };
export type RangeJournal = { status:string; date:string|null; source:string|null; high:number|null; low:number|null; close:number|null; observations:number; pages:number; faults:number };
export type SessionContext = { status:string; session_date:string|null; high:number|null; low:number|null; open:number|null; close:number|null; observations:number; first_source_ns:number|null; last_source_ns:number|null; opening_high:number|null; opening_low:number|null; opening_status:string; opening_observations:number; opening_journal:RangeJournal|null; prior:RangeJournal|null; vwap:number|null; vwap_upper:number|null; vwap_lower:number|null; observed_volume:number; profile_coverage:number|null; profile_overflow_volume:number; profile_bin_width:number; profile_bins:number; poc:number|null; hvn:number[]; lvn:number[]; value_area_low:number|null; value_area_high:number|null; volume_resets:number; missing_volume_edges:number; gap_edges:number; late_volume_unallocated:number; bootstrap_truncated:boolean; arrival_gaps:number; partial_price:number; outside_session_observations:number };
export type IndexState = { underlying: SymbolName; status: string; futures_contract?: string; futures_expiry?: string; session_date?: string; latest_source_ns?: number; last_tick_age_ms?: number|null; features?: Features; positioning?: OI; regimes: Record<Regime,{score: number|null; status: string}>; bullish_score?: number; bearish_score?: number; conflict_score?: number; bullish_evidence?: Evidence; bearish_evidence?: Evidence; signal_state: string; signal_reason?:string|null; entry_quality?:{bullish:EntryQuality;bearish:EntryQuality}; signal_direction?: number; trigger_level?: number|null; entry_limit?:number|null; invalidation_level?: number|null; recent_alerts: Signal[]; options_status?: string; options_context?: OptionsContext|null; session_context?:SessionContext|null; evaluations?: number; faults?: number; transport_faults?:number; transport_reason?:string|null; session_rebuilds?:number; lanes?: Record<string,LaneHealth>; arrival_recovery?: Record<string,Recovery> };
export type Live = { served_at_ms:number; scanner_only:true; order_routing_enabled:false; owns_broker_websocket:false; time_freshness_gate:false; source: string; scanner_active: boolean; market_open: boolean; calendar_status?:string; runner_status: string; symbols: IndexState[]; worker_age_ms?: number; source_age_ms?: number|null; input_status?: string; telegram?:Telegram; notification_faults?:number|null; performance?: {cycles:number;reused_frames:number;cycle_cpu_ms:number;max_cpu_ms:number;input_faults:number;publication_faults:number;input_bytes:number; previous_total_cpu_ms?:number; previous_wall_ms?:number; max_total_cpu_ms?:number; max_wall_ms?:number; previous_publish_ms?:number; previous_background_ms?:number; peak_rss_kib?:number; cpu_budget_ms?:number; over_budget_cycles?:number; background_deferrals?:number; background_faults?:number; publication_fallbacks?:number; consecutive_publication_failures?:number} };

export type Connection = "waiting" | "connecting" | "connected" | "disconnected" | "paused";
export type Tone = "neutral" | "accent" | "success" | "warning" | "danger";
const isRecord = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const finite = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);
const numberOrMissing = (v: unknown) => v == null || finite(v);
const strings = (v: unknown) => Array.isArray(v) && v.length <= 32 && v.every(x => typeof x === "string");
const stringOrMissing = (v: unknown) => v == null || typeof v === "string";
const optionalRecord = (v: unknown) => v == null || isRecord(v);
const evidenceValid = (v: unknown) => v == null || (isRecord(v) && isRecord(v.groups) &&
  Object.keys(v.groups).length <= 16 && Object.values(v.groups).every(numberOrMissing));
const qualityValid = (v: unknown) => v == null || (isRecord(v) &&
  typeof v.arm_ready === "boolean" && typeof v.trigger_ready === "boolean" &&
  strings(v.arm_reasons) && strings(v.trigger_reasons));

/** Validate wire shape and safety invariants only. Age never rejects an observation. */
export function validFrame(value: unknown): value is Live {
  if (!isRecord(value) || value.source !== "SHARED_INDEX_RUNNER" ||
      value.scanner_only !== true || value.order_routing_enabled !== false ||
      value.owns_broker_websocket !== false || value.time_freshness_gate !== false ||
      typeof value.scanner_active !== "boolean" || typeof value.market_open !== "boolean" ||
      typeof value.runner_status !== "string" || !finite(value.served_at_ms) ||
      !Array.isArray(value.symbols) || value.symbols.length !== 2) return false;
  const seen = new Set<string>();
  for (const s of value.symbols) {
    if (!isRecord(s) || typeof s.underlying !== "string" ||
        !indices.includes(s.underlying as SymbolName) || seen.has(s.underlying) ||
        typeof s.status !== "string" || typeof s.signal_state !== "string" ||
        !isRecord(s.regimes) || !regimes.every(([k]) => {
          const r = (s.regimes as Record<string,unknown>)[k];
          return isRecord(r) && typeof r.status === "string" && numberOrMissing(r.score);
        }) || !Array.isArray(s.recent_alerts) || s.recent_alerts.length > 24 ||
        !s.recent_alerts.every(e => isRecord(e) && Number.isSafeInteger(e.ordinal) &&
          typeof e.state === "string" && (e.direction==="BULLISH"||e.direction==="BEARISH") &&
          finite(e.source_ns) && finite(e.price) && finite(e.score)) ||
        !evidenceValid(s.bullish_evidence) || !evidenceValid(s.bearish_evidence) ||
        !optionalRecord(s.features) || !optionalRecord(s.positioning) || !optionalRecord(s.options_context) ||
        !optionalRecord(s.session_context) || !optionalRecord(s.lanes) || !optionalRecord(s.arrival_recovery) ||
        !stringOrMissing(s.session_date) || !stringOrMissing(s.futures_expiry)) return false;
    if (isRecord(s.options_context) && (!stringOrMissing(s.options_context.expiry) || !stringOrMissing(s.options_context.session_date))) return false;
    if (s.entry_quality != null && (!isRecord(s.entry_quality) ||
        !qualityValid(s.entry_quality.bullish) || !qualityValid(s.entry_quality.bearish))) return false;
    if (isRecord(s.session_context)) {
      for (const k of ["hvn", "lvn"]) {
        const values = s.session_context[k];
        if (values != null && (!Array.isArray(values) || values.length > 257 || !values.every(finite))) return false;
      }
    }
    if (isRecord(s.lanes) && (Object.keys(s.lanes).length > 2 || !Object.values(s.lanes).every(isRecord))) return false;
    seen.add(s.underlying);
  }
  return optionalRecord(value.performance) && optionalRecord(value.telegram);
}

export const fmt = new Intl.NumberFormat("en-IN", { maximumFractionDigits:2 });
const clock = new Intl.DateTimeFormat("en-IN", {timeZone:"Asia/Kolkata",hour12:false,hour:"2-digit",minute:"2-digit",second:"2-digit"});
export const n = (v?: number|null) => finite(v) ? fmt.format(v) : "—";
export const signed = (v?: number|null) => finite(v) ? (v > 0 ? "+" : "") + fmt.format(v) : "—";
export const pct = (v?: number|null) => finite(v) ? Math.round(v*100)+"%" : "—";
export const stamp = (v?: number|null) => finite(v) && v>0 && v/1e6<=8640000000000000 ? clock.format(v/1e6) : "—";
export const age = (v?: number|null) => finite(v) && v>=0 ? v>=3600000 ? n(v/3600000)+" h" : v>=60000 ? n(v/60000)+" min" : n(v/1000)+" s" : "—";
export const human = (v?: string|null) => typeof v==="string" ? v.replaceAll("_"," ") : "—";
export const meter = (v?:number|null) => finite(v) ? Math.min(100,Math.max(0,v)) : 0;

export function presentation(data:Live|null, connection:Connection, row?:IndexState) {
  const market = !data ? "UNKNOWN" : data.calendar_status==="UNVERIFIED_YEAR" ? "UNVERIFIED" : data.market_open ? "OPEN" : "CLOSED";
  const current = connection==="connected" && market==="OPEN" && data?.scanner_active===true && ["AUTO ON","PARTIAL_FRAME"].includes(data.runner_status) && row?.status==="CALCULATED" && finite(row.features?.price);
  const snapshot = current ? "LIVE OBSERVATION" : row?.status==="CALCULATED" ? "LAST RECEIVED SNAPSHOT" : data ? "NO CALCULATED DATA" : "AWAITING SNAPSHOT";
  const label = market==="CLOSED" ? "NO LIVE TICKS" : market==="UNVERIFIED" ? "CALENDAR UNVERIFIED" :
    current ? "TRACKING" : connection!=="connected" && data ? "LAST KNOWN" : human(row?.status??"WAITING FOR DATA");
  return {market,current,snapshot,label};
}

const phases = [
  {label:"Set-up",detail:"LOCATION",states:["PRECONDITION","PRESSURE_BUILDING"]},
  {label:"Early watch",detail:"PRE-IMPULSE",states:["PRE_IMPULSE"]},
  {label:"Break",detail:"TRIGGERED",states:["TRIGGERED"]},
  {label:"Follow-through",detail:"ACTIVE",states:["ACTIVE","ACCELERATION","EXHAUSTION"]},
];
export function phaseView(state?:string) {
  const index=phases.findIndex(p=>state && p.states.includes(state));
  const terminal = ["MISSED","INVALIDATED","CONFLICT","EXHAUSTION"].includes(state??"");
  return {steps:phases.map((p,i)=>({...p,active:i===index,completed:index>=0&&i<index&&!terminal})), terminal};
}

export function recentEvents(data:Live|null, filter:SymbolName|"ALL"="ALL") {
  return (data?.symbols??[]).filter(s=>filter==="ALL"||s.underlying===filter)
    .flatMap(s=>s.recent_alerts.map(event=>({underlying:s.underlying,event})))
    .sort((a,b)=>b.event.source_ns-a.event.source_ns||b.event.ordinal-a.event.ordinal||a.underlying.localeCompare(b.underlying));
}
