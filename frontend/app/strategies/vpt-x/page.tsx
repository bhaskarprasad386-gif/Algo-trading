"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { Activity, RefreshCw, ShieldAlert, ArrowUpRight, ArrowDownRight, BellRing } from "lucide-react";
import { getDashboardWsUrl } from "@/lib/config";
import { hasCalculatedIndex, groupActiveAlerts, usableLiveFrame } from "@/lib/vptx-live-model.mjs";

type Pressure = { state: string; absorption: boolean; failed_continuation: boolean; control_transfer: boolean; withdrawal: boolean; adverse_impact_decay: number | null; slow_flow_coverage: number; fast_flow_coverage: number; micro_flow_coverage: number; micro_signed_share: number; recent_adverse_bursts: number; micro_favorable_bursts: number; latest_favorable_volume: number; latest_adverse_volume: number; local_known_intervals: number };
type Calibration = { regime: string; unit: number; pivot_margin: number; typical_move: number; upper_move: number; typical_spread: number; path_efficiency: number; movement_intervals: number; reference_intervals: number };
type TelegramStatus = { status: string; configured: boolean; stream_attached?: boolean; last_ordinal?: number; baseline_skipped?: number; stream_restarts?: number; pending?: number; sent?: number; unknown?: number; rejected?: number; missed?: number; overflow?: number; disabled?: number; rate_limited?: number };
type Signal = { signal_id: string; pattern: string; direction: string; score: number; status: string; stage: string; last_price: number; invalidation_price: number; updated_at: string; armed_at_ms?: number | null; entry_at_ms?: number | null; entry_price?: number | null; entry_limit?: number; micro_pivot?: number; evidence?: string[]; pressure?: Pressure; entry_pressure?: Pressure | null; calibration?: Calibration; pivot_margin?: number; anchor?: { armed_pressure?: Pressure | null; calibration?: Calibration | null } | null };
type Layer = { quality: string; [key: string]: string | number | boolean | null };
type AlertEvent = { signal_id: string; underlying: string; pattern: string; direction: string; status: "ARMED" | "TRIGGERED"; source_at_ms: number; observed_at_ms: number; reference_price: number; micro_pivot: number; entry_limit: number; pressure?: Pressure | null };
type RecoveryLane = { missed: number; count_matched: number; replayed: number; unresolved: number; pending: number; status: string; last_ordinal?: number; delivered?: number; identity_fenced?: number; partial_price?: number; calculation_failed?: number };
type IndexState = { underlying: string; status: string; reason?: string; feed_connected: boolean; quote_age_ms?: number | null; spot_age_ms?: number | null; tick_count?: number; evaluations?: number; observations?: number; history_revisions?: number; possible_buffer_gaps?: number; arrival_recovery?: Record<string, RecoveryLane>; late_outside_window?: number; quote_quality?: string; spot_price?: number; futures_price?: number; futures_contract?: string; futures_expiry?: string; layers?: Record<string, Layer>; candidates: Signal[]; recent_alerts?: AlertEvent[] };
type RuntimeHealth = { input_status: string; input_faults: number; symbol_faults: Record<string, number>; publication_failures: number };
type Live = { runtime_health?: RuntimeHealth; runner_status: string; scanner_active: boolean; market_open?: boolean; worker_heartbeat_ok?: boolean; source_heartbeat_ok?: boolean; published_at_ms?: number; served_at_ms?: number; processing_ms?: number; telegram?: TelegramStatus; symbols: IndexState[] };
const symbols = ["NIFTY", "BANKNIFTY"];
const patterns = [
  ["SWING_EXHAUSTION", "Swing / exhaustion", "Sweep → force decay → failed continuation → micro-pivot"],
  ["COMPRESSION_REVERSAL", "Impulse + compression", "Range compression → opposing control → pivot break"],
  ["V_REVERSAL", "Immediate V reversal", "Sharp impulse → collapse in impact → opposing pressure"],
];
const layerNames: Record<string, string> = { liquidity_vacuum: "Liquidity vacuum", book_resiliency: "Book resiliency", persistence: "Buyer / seller persistence", flow_toxicity: "Flow toxicity / traps", positioning: "Positioning / OI transition", cross_market: "Cross-market context", control_transfer: "Control transfer" };
const human = (s?: string | null) => s?.replaceAll("_", " ") ?? "—";
const price = (n?: number | null) => typeof n === "number" ? n.toLocaleString("en-IN", { maximumFractionDigits: 2 }) : "—";
const pct = (n?: number | null) => typeof n === "number" ? (n * 100).toFixed(0) + "%" : "—";
const path = "/api/v1/scanner/vpt-x/live/ws";
const CONNECTION_HEALTH_MS = 4000;

export default function VptXPage() {
  const [data, setData] = useState<Live | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [selected, setSelected] = useState("NIFTY");
  const [now, setNow] = useState(0);
  const [receivedAt, setReceivedAt] = useState(0);
  const refreshRef = useRef<() => void>(() => {});
  const refresh = useCallback(() => refreshRef.current(), []);
  useEffect(() => {
    let disposed = false;
    let socket: WebSocket | null = null;
    let reconnect: ReturnType<typeof setTimeout> | undefined;
    let deadline: ReturnType<typeof setTimeout> | undefined;
    let failures = 0;
    const clearDeadline = () => clearTimeout(deadline);
    const disconnect = () => {
      clearDeadline();
      const old = socket;
      socket = null;
      if (old) old.close();
      // Keep the last calculated result visible as last known; health is separate.
    };
    const retry = (message: string) => {
      disconnect();
      setErr(message);
      setBusy(false);
      clearTimeout(reconnect);
      if (!disposed && document.visibilityState !== "hidden") {
        const delay = Math.min(15000, 1000 * 2 ** Math.min(failures++, 4));
        reconnect = setTimeout(connect, delay + Math.random() * 250);
      }
    };
    const connect = () => {
      if (disposed || socket || document.visibilityState === "hidden") return;
      clearTimeout(reconnect);
      setBusy(true);
      setErr(null);
      let active: WebSocket;
      try {
        active = new WebSocket(getDashboardWsUrl() + path);
      } catch {
        retry("Live connection unavailable");
        return;
      }
      socket = active;
      const valid = () => !disposed && socket === active;
      deadline = setTimeout(() => { if (valid()) retry("Connection timed out"); }, 5000);
      active.onmessage = (event) => {
        if (!valid()) return;
        try {
          const next: Live = JSON.parse(event.data);
          if (!usableLiveFrame(next)) throw new Error("Invalid live response");
          clearDeadline();
          const received = Date.now();
          setData(next);
          setReceivedAt(received);
          setNow(received);
          setErr(null);
          setBusy(false);
          failures = 0;
        } catch {
          retry("Invalid live response");
        }
      };
      active.onerror = active.onclose = () => { if (valid()) retry("Live connection interrupted"); };
    };
    refreshRef.current = () => { disconnect(); failures = 0; connect(); };
    const visibility = () => {
      if (document.visibilityState === "visible") {
        failures = 0;
        connect();
      } else {
        clearTimeout(reconnect);
        disconnect();
        setBusy(false);
      }
    };
    const clock = setInterval(() => setNow(Date.now()), 500);
    document.addEventListener("visibilitychange", visibility);
    connect();
    return () => {
      disposed = true;
      clearTimeout(reconnect);
      clearDeadline();
      clearInterval(clock);
      const old = socket;
      socket = null;
      old?.close();
      document.removeEventListener("visibilitychange", visibility);
      refreshRef.current = () => {};
    };
  }, []);

  // The clock is only for diagnostics. No age can expire a calculation,
  // PRE-ARM or entry. A disconnected browser retains a labeled last result.
  const current = !!data?.scanner_active;
  const active = current ? data.symbols.find(s => s.underlying === selected) : undefined;
  const age = active?.quote_age_ms == null ? null : active.quote_age_ms + Math.max(0, now - receivedAt);
  const calculated = hasCalculatedIndex(active);
  const transportHealthy = !err && !busy && receivedAt > 0 && now - receivedAt <= CONNECTION_HEALTH_MS &&
    data?.worker_heartbeat_ok === true && data?.source_heartbeat_ok === true;
  const live = calculated && transportHealthy && data?.market_open === true;
  const candidates = calculated ? (active?.candidates ?? []) : [];
  const alerts = groupActiveAlerts(current ? data.symbols.flatMap(index => {
    if (!hasCalculatedIndex(index)) return [];
    return index.candidates.filter(c => c.status === "ARMED" || c.status === "TRIGGERED").map(c => ({...c, underlying: index.underlying}));
  }) : []);
  const recent = current ? data.symbols.flatMap(index => index.recent_alerts ?? []).sort((a,b) => b.observed_at_ms - a.observed_at_ms).slice(0, 12) : [];
  const fmtTime = (stamp?: number | null) => stamp ? new Date(stamp).toLocaleTimeString("en-IN", { timeZone: "Asia/Kolkata", hour12: false }) : "—";

  return <main className="space-y-4">
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-4 sm:p-5 border-b theme-border flex justify-between items-start gap-3">
        <div><div className="text-xs uppercase font-bold tracking-widest theme-accent flex items-center gap-2"><Activity size={15}/> Isolated reversal engine</div>
          <h1 className="text-2xl sm:text-3xl font-black mt-1">VPT-X REVERSAL SCANNER</h1>
          <p className="text-xs theme-muted mt-1">NIFTY & BANKNIFTY · Shared Runner only · Scanner-only</p></div>
        <button onClick={refresh} disabled={busy} className="rounded-lg border theme-border theme-surface-2 p-2" aria-label="Refresh live scanner"><RefreshCw size={16} className={busy ? "animate-spin" : ""}/></button>
      </div>
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 p-3">
        <Metric label="Feed" value={data?.market_open === false ? "MARKET CLOSED" : live ? "LIVE" : calculated ? "LAST CALCULATED" : active?.status === "DEGRADED" ? "DEGRADED" : active?.feed_connected ? "WARMING UP" : "NO LIVE TICKS"}/>
        <Metric label="Runner" value={transportHealthy ? "AUTO ON" : current ? "CHECK CONNECTION" : data || err ? "UNAVAILABLE" : "CONNECTING"}/>
        <Metric label="Last futures tick" value={age == null ? "—" : (Math.max(0, age) / 1000).toFixed(1) + "s"}/>
        <Metric label="Orders" value="OFF"/>
      </div>
      <div className="grid grid-cols-2 gap-2 px-3 pb-3">
        {symbols.map(symbol => {
          const index = current ? data.symbols.find(s => s.underlying === symbol) : undefined;
          const indexAvailable = index?.futures_price != null || index?.spot_price != null;
          return <button key={symbol} onClick={() => setSelected(symbol)} className={"rounded-xl p-3 border text-left " + (selected === symbol ? "border-cyan-500 theme-surface-2" : "theme-border")}>
            <div className="flex justify-between gap-2"><b className="text-sm">{symbol}</b><span className="text-[10px] theme-muted">{index?.status === "DEGRADED" ? "DEGRADED" : indexAvailable ? (transportHealthy && data?.market_open ? human(index?.status) : "LAST CALCULATED") : "NO LIVE TICKS"}</span></div>
            <div className="font-bold text-lg mt-1">{indexAvailable ? price(index?.futures_price) : "—"}</div><div className="text-[10px] theme-muted">Futures · Spot {indexAvailable ? price(index?.spot_price) : "—"}</div>
          </button>;
        })}
      </div>
    </section>
    <div className="rounded-xl border border-cyan-500/30 bg-cyan-500/5 p-3 text-xs flex gap-2"><ShieldAlert size={16} className="shrink-0"/><div><b>Read-only shared data • No broker connection</b><p className="mt-1 theme-muted">{err ? "Live push unavailable: " + err : !current ? "Independent scanner result unavailable." : active?.reason ? human(active.reason) : live ? "Current futures microstructure with spot context. Signed trade volume is inferred, not exchange aggressor flags." : "Waiting for observations or connection; last calculated data remains visible."} Transport: WebSocket push · Processing: {current ? price(data.processing_ms) + " ms" : "—"} · Tape: {active?.tick_count ?? 0} intervals · Processed: {active?.observations ?? 0} observations · History updates: {active?.history_revisions ?? 0} · Possible buffer gaps: {active?.possible_buffer_gaps ?? 0}. Tick age is informational only.</p>{data?.runtime_health && <p className="mt-1 theme-muted">Input: {human(data.runtime_health.input_status)} · Input faults {data.runtime_health.input_faults} · NIFTY / BANKNIFTY faults {data.runtime_health.symbol_faults?.NIFTY ?? 0} / {data.runtime_health.symbol_faults?.BANKNIFTY ?? 0} · Result write faults {data.runtime_health.publication_failures}. A transport fault preserves the setup privately until valid data resumes; counters reset on worker restart.</p>}</div></div>

    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Accepted tick coverage · {selected}</h2><p className="text-xs theme-muted">512 arrival records per lane. Historical recovery is evidence only; it never creates backdated live entries.</p></div>
      <div className="grid grid-cols-2 gap-2 p-3">{["index","future"].map(kind => {
        const r = active?.arrival_recovery?.[kind];
        return <article key={kind} className="rounded-xl border theme-border theme-surface-2 p-3">
          <b className="text-xs">{kind === "index" ? "SPOT" : "FUTURES"}</b><p className="text-[10px] theme-muted mt-1">{human(r?.status)}</p>
          <div className="mt-2 space-y-1 text-xs"><div>Accepted ordinal <b>{r?.last_ordinal ?? "—"}</b></div><div>Delivered <b>{r?.delivered ?? "—"}</b></div><div>Missed arrival ordinals <b>{r?.missed ?? "—"}</b></div><div>Journal count matched <b>{r?.count_matched ?? "—"}</b></div><div>Historical calculations <b>{r?.replayed ?? "—"}</b></div><div>Pending <b>{r?.pending ?? "—"}</b> · Unresolved <b>{r?.unresolved ?? "—"}</b></div><div>Other identity / partial price / calc failure: <b>{r?.identity_fenced ?? 0} / {r?.partial_price ?? 0} / {r?.calculation_failed ?? 0}</b></div></div>
        </article>
      })}</div>
      <p className="px-3 pb-3 text-[10px] theme-muted">Late events outside current feature window: {active?.late_outside_window ?? 0}. No age cutoff. Journal rows may precede live-state acceptance; count match is not proof of exact live membership.</p>
    </section>

    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border flex justify-between gap-2"><div><h2 className="font-bold">Telegram delivery · Both indices</h2><p className="text-xs theme-muted">PRE-ARM and EARLY ENTRY · Separate sender · No trade execution</p></div><b className="text-xs">{human(data?.telegram?.status ?? "UNAVAILABLE")}</b></div>
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 p-3">
        <Metric label="Sent" value={String(data?.telegram?.sent ?? "—")}/><Metric label="Pending" value={String(data?.telegram?.pending ?? "—")}/>
        <Metric label="Unknown / rejected" value={data?.telegram ? `${data.telegram.unknown ?? 0} / ${data.telegram.rejected ?? 0}` : "—"}/>
        <Metric label="Missed / overflow" value={data?.telegram ? `${data.telegram.missed ?? 0} / ${data.telegram.overflow ?? 0}` : "—"}/>
      </div><p className="px-3 pb-3 text-[10px] theme-muted">Stream: {data?.telegram?.stream_attached ? "ATTACHED" : "WAITING"} · Last ordinal {data?.telegram?.last_ordinal ?? "—"} · Initial baseline skipped {data?.telegram?.baseline_skipped ?? 0} · Worker stream restarts {data?.telegram?.stream_restarts ?? 0} · Existing server Telegram configuration. Repeated snapshots do not resend. Uncertain provider delivery is not automatically retried; source and observed times are in each message.</p>
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold flex items-center gap-2"><BellRing size={16}/> Early alerts · Both indices {(!transportHealthy || data?.market_open === false) && <span className="text-xs theme-muted">· Last calculated</span>}</h2><p className="text-xs theme-muted">Signals change with market evidence, never a fixed timer. PRE-ARM is a warning, not entry. EARLY ENTRY is the first qualified control shift; late expansion is never a new entry. Same index + direction alerts are grouped; each pattern stays independent.</p></div>
      {alerts.length ? <div className="grid sm:grid-cols-2 gap-2 p-3">{alerts.map(({key, primary: a, members}) => <button key={key} onClick={() => setSelected(a.underlying)} className={"rounded-xl border p-3 text-left " + (a.status === "TRIGGERED" ? "border-emerald-500/70 bg-emerald-500/10" : "border-amber-500/60 bg-amber-500/10")}>
        <div className="flex justify-between gap-2 items-center"><b className="text-xs">{a.underlying} · {a.direction}</b><span className="text-xs font-bold">{a.status === "TRIGGERED" ? "EARLY ENTRY" : "PRE-ARM ALERT"}</span></div>
        <div className="mt-1 text-xs">{human(a.pattern)} · {fmtTime(a.entry_at_ms ?? a.armed_at_ms)}</div>
        {(a.status === "TRIGGERED" ? a.entry_pressure : a.anchor?.armed_pressure) && <p className="mt-1 text-[10px] theme-muted">Observed evidence: {human((a.status === "TRIGGERED" ? a.entry_pressure : a.anchor?.armed_pressure)?.state)} · Impact decay {pct((a.status === "TRIGGERED" ? a.entry_pressure : a.anchor?.armed_pressure)?.adverse_impact_decay)}</p>}
        {members.length > 1 && <p className="mt-1 text-[10px] theme-muted">Also: {members.slice(1).map(m => human(m.pattern) + " (" + (m.status === "TRIGGERED" ? "entry" : "pre-arm") + ")").join(" · ")}</p>}
        <div className="mt-2 grid grid-cols-2 gap-2 text-xs"><div>Reference pivot <b>{price(a.micro_pivot)}</b></div><div>{a.status === "TRIGGERED" ? "Entry observed " : "No-chase boundary "}<b>{price(a.status === "TRIGGERED" ? a.entry_price : a.entry_limit)}</b></div></div>
      </button>)}</div> : <div className="p-4 text-center text-xs theme-muted">No qualified early alerts in the calculated tape.</div>}
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Recent alert transitions · Both indices</h2><p className="text-xs theme-muted">Historical observations from the current continuous tape only. Not active entries or order instructions.</p></div>
      {recent.length ? <div className="divide-y theme-border">{recent.map(a => <div key={a.signal_id} className="p-3 flex justify-between gap-2 text-xs">
        <div><b>{a.underlying} · {a.direction}</b><p className="theme-muted">{human(a.pattern)} · {a.status === "ARMED" ? "PRE-ARM" : "EARLY ENTRY OBSERVED"}</p></div>
        <div className="text-right"><b>{price(a.reference_price)}</b><p className="theme-muted">{fmtTime(a.source_at_ms)} · Source</p><p className="theme-muted">{fmtTime(a.observed_at_ms)} · Observed</p></div>
      </div>)}</div> : <p className="p-3 text-center text-xs theme-muted">No alert transitions in the current healthy tape.</p>}
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Live candidates · {selected}</h2><p className="text-xs theme-muted">Stage 2 is the target. Market evidence drives transitions, not elapsed time. No synthetic signals or late entry chasing.</p></div>
      {candidates.length ? <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-2 p-3">{candidates.map(c => <article key={c.signal_id} className="rounded-xl border theme-border theme-surface-2 p-3">
        <div className="flex justify-between items-start gap-2"><b className="text-xs">{human(c.pattern)}</b><span className={"text-xs font-bold " + (c.direction === "BUY" ? "text-emerald-600" : "text-rose-600")}>{c.direction === "BUY" ? <ArrowUpRight size={14} className="inline"/> : <ArrowDownRight size={14} className="inline"/>}{c.direction}</span></div>
        <div className="mt-2 flex justify-between items-center"><b className="text-2xl">{c.score}<span className="text-xs theme-muted">/100</span></b><span className="text-xs font-bold rounded border theme-border p-1">{human(c.status)}</span></div>
        <div className="grid grid-cols-2 gap-2 mt-2 text-xs"><div><div className="theme-muted">Futures price</div><b>{price(c.last_price)}</b></div><div><div className="theme-muted">Invalidation</div><b>{price(c.invalidation_price)}</b></div></div>
        <p className="text-[10px] theme-muted mt-2">{human(c.stage)} · {new Date(c.updated_at).toLocaleTimeString("en-IN", { timeZone: "Asia/Kolkata" })} · PRE-ARM {fmtTime(c.armed_at_ms)} · Entry {fmtTime(c.entry_at_ms)}</p>
        {c.calibration && <div className="mt-2 rounded-lg border theme-border p-2 text-[10px] space-y-1">
          <div className="font-bold">Adaptive geometry · {human(c.calibration.regime)}</div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Typical move / spread</span><b>{price(c.calibration.typical_move)} / {price(c.calibration.typical_spread)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Price noise / frozen pivot margin</span><b>{price(c.calibration.unit)} / {price(c.pivot_margin)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Observed path efficiency</span><b>{pct(c.calibration.path_efficiency)}</b></div>
        </div>}
        {c.pressure && <div className="mt-2 rounded-lg border theme-border px-2 py-2 text-[10px] space-y-1">
          <div className="font-bold">{human(c.pressure.state)} · Trade-volume proxy</div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Adverse impact decay</span><b>{pct(c.pressure.adverse_impact_decay)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Absorption / failed continuation</span><b>{c.pressure.absorption ? "YES" : "NO"} / {c.pressure.failed_continuation ? "YES" : "NO"}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Latest favorable / adverse volume</span><b>{price(c.pressure.latest_favorable_volume)} / {price(c.pressure.latest_adverse_volume)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Local signed-flow share</span><b>{pct(c.pressure.micro_signed_share)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Classified flow (slow / fast / micro)</span><b>{pct(c.pressure.slow_flow_coverage)} / {pct(c.pressure.fast_flow_coverage)} / {pct(c.pressure.micro_flow_coverage)}</b></div>
          <div className="flex justify-between gap-2"><span className="theme-muted">Known volume intervals (micro)</span><b>{c.pressure.local_known_intervals}/4</b></div>
        </div>}
        {c.evidence?.length ? <p className="text-[10px] theme-muted mt-1">{c.evidence.map(human).join(" · ")}</p> : null}
      </article>)}</div> : <div className="p-6 text-center text-sm theme-muted">No current live candidates. {active?.reason ? human(active.reason) : "Waiting for qualified data."}</div>}
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Pattern coverage · 3 independent engines</h2><p className="text-xs theme-muted">Mirrored BUY and SELL, separate pattern gates.</p></div>
      <div className="grid sm:grid-cols-3 gap-2 p-3">{patterns.map(([id, name, desc]) => <article key={id} className="rounded-xl border theme-border theme-surface-2 p-3"><b className="text-xs">{name}</b><p className="text-[11px] theme-muted mt-1">{desc}</p><div className="flex gap-2 mt-2 text-xs"><span className="text-emerald-600">BUY</span><span className="text-rose-600">SELL</span></div></article>)}</div>
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Shared hidden intelligence · 7 layers</h2><p className="text-xs theme-muted">Live measured proxies. Unavailable depth events, dealer IV and breadth are not fabricated.</p></div>
      <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-2 p-3">{Object.entries(layerNames).map(([key, name]) => {
        const layer = calculated ? active?.layers?.[key] : undefined;
        return <article key={key} className="rounded-xl border theme-border theme-surface-2 p-3"><b className="text-xs">{name}</b><p className="text-[10px] theme-accent mt-1">{layer ? human(layer.quality) : "WAITING DATA"}</p>{layer && Object.entries(layer).filter(([k]) => k !== "quality").map(([k, v]) => <div key={k} className="flex justify-between gap-2 text-[11px] mt-1"><span className="theme-muted">{human(k)}</span><b>{typeof v === "boolean" ? (v ? "YES" : "NO") : typeof v === "number" ? price(v) : v ?? "—"}</b></div>)}</article>;
      })}</div>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3"><h2 className="font-bold">Entry intelligence · 3 stages</h2><div className="grid sm:grid-cols-3 gap-2 mt-2">{[["PRE-ARM", "Adverse impulse weakening near a qualified extreme; alert only"], ["EARLY ENTRY", "First opposing flow + frozen micro-pivot break within the no-chase zone"], ["EXPANSION", "Price moved beyond the no-chase boundary — no new entry"]].map(([a,b]) => <div key={a} className="rounded-xl border theme-border theme-surface-2 p-3"><b className="text-xs">{a}</b><p className="text-[11px] theme-muted mt-1">{b}</p></div>)}</div><p className="mt-3 text-xs theme-muted">All available admitted ticks participate in count-based calculations regardless of age or gaps. Missing quote/flow is displayed as partial evidence, not fabricated. Entry uses observed flow and price structure. Thresholds require live replay calibration. No execution, paper trading or broker subscriptions.</p></section>
  </main>;
}

function Metric({ label, value }: { label: string; value: string }) {
  return <div className="rounded-xl border theme-border theme-surface-2 p-3"><div className="text-[10px] uppercase font-bold theme-muted">{label}</div><div className="text-sm font-bold mt-1">{value}</div></div>;
}
