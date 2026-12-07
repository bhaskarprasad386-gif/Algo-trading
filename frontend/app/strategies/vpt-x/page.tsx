"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { Activity, RefreshCw, ShieldAlert, ArrowUpRight, ArrowDownRight, BellRing } from "lucide-react";
import { getDashboardWsUrl } from "@/lib/config";
import { displaySignal, freshIndex, groupActiveAlerts, usableLiveFrame } from "@/lib/vptx-live-model.mjs";

type Signal = { signal_id: string; pattern: string; direction: string; score: number; status: string; stage: string; last_price: number; invalidation_price: number; updated_at: string; armed_at_ms?: number | null; entry_at_ms?: number | null; entry_price?: number | null; entry_limit?: number; micro_pivot?: number; evidence?: string[] };
type Layer = { quality: string; [key: string]: string | number | boolean | null };
type AlertEvent = { signal_id: string; underlying: string; pattern: string; direction: string; status: "ARMED" | "TRIGGERED"; source_at_ms: number; observed_at_ms: number; reference_price: number; micro_pivot: number; entry_limit: number };
type IndexState = { underlying: string; status: string; reason?: string; feed_connected: boolean; quote_age_ms?: number | null; spot_age_ms?: number | null; tick_count?: number; evaluations?: number; spot_price?: number; futures_price?: number; futures_contract?: string; futures_expiry?: string; layers?: Record<string, Layer>; candidates: Signal[]; recent_alerts?: AlertEvent[] };
type Live = { runner_status: string; scanner_active: boolean; market_open?: boolean; published_at_ms?: number; served_at_ms?: number; processing_ms?: number; symbols: IndexState[] };
const symbols = ["NIFTY", "BANKNIFTY"];
const patterns = [
  ["SWING_EXHAUSTION", "Swing / exhaustion", "Sweep → force decay → failed continuation → micro-pivot"],
  ["COMPRESSION_REVERSAL", "Impulse + compression", "Range compression → opposing control → pivot break"],
  ["V_REVERSAL", "Immediate V reversal", "Sharp impulse → collapse in impact → opposing pressure"],
];
const layerNames: Record<string, string> = { liquidity_vacuum: "Liquidity vacuum", book_resiliency: "Book resiliency", persistence: "Buyer / seller persistence", flow_toxicity: "Flow toxicity / traps", positioning: "Positioning / OI transition", cross_market: "Cross-market context", control_transfer: "Control transfer" };
const human = (s?: string | null) => s?.replaceAll("_", " ") ?? "—";
const price = (n?: number | null) => typeof n === "number" ? n.toLocaleString("en-IN", { maximumFractionDigits: 2 }) : "—";
const path = "/api/v1/scanner/vpt-x/live/ws";
const HEARTBEAT_MS = 2500;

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
      setReceivedAt(0);
      setData(null);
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
      let lastServed = 0;
      let bestOffset = Infinity;
      active.onmessage = (event) => {
        if (!valid()) return;
        try {
          const next: Live = JSON.parse(event.data);
          if (!usableLiveFrame(next) || !next.served_at_ms || next.served_at_ms < lastServed) throw new Error("Invalid live response");
          lastServed = next.served_at_ms;
          clearDeadline();
          deadline = setTimeout(() => { if (valid()) retry("Live heartbeat timed out"); }, HEARTBEAT_MS);
          const received = Date.now();
          // Do not rebase the source clock on every delayed packet. Track the
          // lowest observed server/local offset on this connection, so a
          // newly delivered but queued packet still ages from its send time.
          bestOffset = Math.min(bestOffset, received - next.served_at_ms);
          const sampledAt = next.served_at_ms + bestOffset;
          if (received - sampledAt > HEARTBEAT_MS) throw new Error("Stale push frame");
          setData(next);
          setReceivedAt(sampledAt);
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

  // Never present old candidates as live during API loss, device sleep, or a
  // disconnected worker. An age display does not require additional requests.
  const current = !err && data?.scanner_active && receivedAt > 0 && now >= receivedAt && now - receivedAt <= HEARTBEAT_MS;
  const active = current ? data.symbols.find(s => s.underlying === selected) : undefined;
  const age = active?.quote_age_ms == null ? null : active.quote_age_ms + Math.max(0, now - receivedAt);
  const live = freshIndex(active, Math.max(0, now - receivedAt));
  const serverNow = (data?.served_at_ms ?? data?.published_at_ms ?? 0) + Math.max(0, now - receivedAt);
  // Independent client-side age fence; no HTTP requests needed.
  const candidates = live ? (active?.candidates ?? []).map(c => displaySignal(c, serverNow)) : [];
  const alerts = groupActiveAlerts(current ? data.symbols.flatMap(index => {
    if (!freshIndex(index, Math.max(0, now - receivedAt))) return [];
    return index.candidates.map(c => displaySignal(c, serverNow)).filter(c => c.status === "ARMED" || c.status === "TRIGGERED").map(c => ({...c, underlying: index.underlying}));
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
        <Metric label="Feed" value={live ? "LIVE" : active?.feed_connected && age !== null && age <= 5000 ? "WARMING UP" : "NO LIVE TICKS"}/>
        <Metric label="Runner" value={current ? "AUTO ON" : data || err ? "UNAVAILABLE" : "CONNECTING"}/>
        <Metric label="Last futures tick" value={age == null ? "—" : (Math.max(0, age) / 1000).toFixed(1) + "s"}/>
        <Metric label="Orders" value="OFF"/>
      </div>
      <div className="grid grid-cols-2 gap-2 px-3 pb-3">
        {symbols.map(symbol => {
          const index = current ? data.symbols.find(s => s.underlying === symbol) : undefined;
          const indexAge = index?.quote_age_ms == null ? null : index.quote_age_ms + Math.max(0, now - receivedAt);
          const indexSpotAge = index?.spot_age_ms == null ? null : index.spot_age_ms + Math.max(0, now - receivedAt);
          const indexFresh = indexAge !== null && indexAge <= 5000 && (index?.status !== "LIVE" || (indexSpotAge !== null && indexSpotAge <= 5000));
          return <button key={symbol} onClick={() => setSelected(symbol)} className={"rounded-xl p-3 border text-left " + (selected === symbol ? "border-cyan-500 theme-surface-2" : "theme-border")}>
            <div className="flex justify-between gap-2"><b className="text-sm">{symbol}</b><span className="text-[10px] theme-muted">{indexFresh ? human(index?.status) : "NO LIVE TICKS"}</span></div>
            <div className="font-bold text-lg mt-1">{indexFresh ? price(index?.futures_price) : "—"}</div><div className="text-[10px] theme-muted">Futures · Spot {indexFresh ? price(index?.spot_price) : "—"}</div>
          </button>;
        })}
      </div>
    </section>
    <div className="rounded-xl border border-cyan-500/30 bg-cyan-500/5 p-3 text-xs flex gap-2"><ShieldAlert size={16} className="shrink-0"/><div><b>Read-only shared data • No broker connection</b><p className="mt-1 theme-muted">{err ? "Live push unavailable: " + err : !current ? "Independent scanner heartbeat unavailable." : active?.reason ? human(active.reason) : live ? "Current futures microstructure with spot context. Signed trade volume is inferred, not exchange aggressor flags." : "Waiting for fresh, continuous spot and futures tape."} Transport: WebSocket push · Processing: {current ? price(data.processing_ms) + " ms" : "—"} · Tape: {active?.tick_count ?? 0} observations.</p></div></div>

    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold flex items-center gap-2"><BellRing size={16}/> Early alerts · Both indices</h2><p className="text-xs theme-muted">PRE-ARM is a warning, not entry. EARLY ENTRY is the first qualified control shift; late expansion is never a new entry. Same index + direction alerts are grouped; each pattern stays independent.</p></div>
      {alerts.length ? <div className="grid sm:grid-cols-2 gap-2 p-3">{alerts.map(({key, primary: a, members}) => <button key={key} onClick={() => setSelected(a.underlying)} className={"rounded-xl border p-3 text-left " + (a.status === "TRIGGERED" ? "border-emerald-500/70 bg-emerald-500/10" : "border-amber-500/60 bg-amber-500/10")}>
        <div className="flex justify-between gap-2 items-center"><b className="text-xs">{a.underlying} · {a.direction}</b><span className="text-xs font-bold">{a.status === "TRIGGERED" ? "EARLY ENTRY" : "PRE-ARM ALERT"}</span></div>
        <div className="mt-1 text-xs">{human(a.pattern)} · {fmtTime(a.entry_at_ms ?? a.armed_at_ms)}</div>
        {members.length > 1 && <p className="mt-1 text-[10px] theme-muted">Also: {members.slice(1).map(m => human(m.pattern) + " (" + (m.status === "TRIGGERED" ? "entry" : "pre-arm") + ")").join(" · ")}</p>}
        <div className="mt-2 grid grid-cols-2 gap-2 text-xs"><div>Reference pivot <b>{price(a.micro_pivot)}</b></div><div>{a.status === "TRIGGERED" ? "Entry observed " : "No-chase boundary "}<b>{price(a.status === "TRIGGERED" ? a.entry_price : a.entry_limit)}</b></div></div>
      </button>)}</div> : <div className="p-4 text-center text-xs theme-muted">No qualified early alerts in the current entry window.</div>}
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Recent alert transitions · Both indices</h2><p className="text-xs theme-muted">Historical observations from the current continuous tape only. Not active entries or order instructions.</p></div>
      {recent.length ? <div className="divide-y theme-border">{recent.map(a => <div key={a.signal_id} className="p-3 flex justify-between gap-2 text-xs">
        <div><b>{a.underlying} · {a.direction}</b><p className="theme-muted">{human(a.pattern)} · {a.status === "ARMED" ? "PRE-ARM" : "EARLY ENTRY OBSERVED"}</p></div>
        <div className="text-right"><b>{price(a.reference_price)}</b><p className="theme-muted">{fmtTime(a.source_at_ms)} · History</p></div>
      </div>)}</div> : <p className="p-3 text-center text-xs theme-muted">No alert transitions in the current healthy tape.</p>}
    </section>
    <section className="rounded-2xl border theme-border theme-surface overflow-hidden">
      <div className="p-3 border-b theme-border"><h2 className="font-bold">Live candidates · {selected}</h2><p className="text-xs theme-muted">Stage 2 is the target. No synthetic signals or late entry chasing.</p></div>
      {candidates.length ? <div className="grid sm:grid-cols-2 lg:grid-cols-3 gap-2 p-3">{candidates.map(c => <article key={c.signal_id} className="rounded-xl border theme-border theme-surface-2 p-3">
        <div className="flex justify-between items-start gap-2"><b className="text-xs">{human(c.pattern)}</b><span className={"text-xs font-bold " + (c.direction === "BUY" ? "text-emerald-600" : "text-rose-600")}>{c.direction === "BUY" ? <ArrowUpRight size={14} className="inline"/> : <ArrowDownRight size={14} className="inline"/>}{c.direction}</span></div>
        <div className="mt-2 flex justify-between items-center"><b className="text-2xl">{c.score}<span className="text-xs theme-muted">/100</span></b><span className="text-xs font-bold rounded border theme-border p-1">{human(c.status)}</span></div>
        <div className="grid grid-cols-2 gap-2 mt-2 text-xs"><div><div className="theme-muted">Futures price</div><b>{price(c.last_price)}</b></div><div><div className="theme-muted">Invalidation</div><b>{price(c.invalidation_price)}</b></div></div>
        <p className="text-[10px] theme-muted mt-2">{human(c.stage)} · {new Date(c.updated_at).toLocaleTimeString("en-IN", { timeZone: "Asia/Kolkata" })} · PRE-ARM {fmtTime(c.armed_at_ms)} · Entry {fmtTime(c.entry_at_ms)}</p>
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
        const layer = live ? active?.layers?.[key] : undefined;
        return <article key={key} className="rounded-xl border theme-border theme-surface-2 p-3"><b className="text-xs">{name}</b><p className="text-[10px] theme-accent mt-1">{layer ? human(layer.quality) : "WAITING DATA"}</p>{layer && Object.entries(layer).filter(([k]) => k !== "quality").map(([k, v]) => <div key={k} className="flex justify-between gap-2 text-[11px] mt-1"><span className="theme-muted">{human(k)}</span><b>{typeof v === "boolean" ? (v ? "YES" : "NO") : typeof v === "number" ? price(v) : v ?? "—"}</b></div>)}</article>;
      })}</div>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3"><h2 className="font-bold">Entry intelligence · 3 stages</h2><div className="grid sm:grid-cols-3 gap-2 mt-2">{[["PRE-ARM", "Adverse impulse weakening near a qualified extreme; alert only"], ["EARLY ENTRY", "First opposing flow + frozen micro-pivot break within the no-chase zone"], ["EXPANSION", "Entry expired or price moved too far — no new entry"]].map(([a,b]) => <div key={a} className="rounded-xl border theme-border theme-surface-2 p-3"><b className="text-xs">{a}</b><p className="text-[11px] theme-muted mt-1">{b}</p></div>)}</div><p className="mt-3 text-xs theme-muted">Fresh contiguous tape, executable quote, usable signed-volume coverage and source/session identity are mandatory. Thresholds require live replay calibration. No execution, paper trading or broker subscriptions.</p></section>
  </main>;
}

function Metric({ label, value }: { label: string; value: string }) {
  return <div className="rounded-xl border theme-border theme-surface-2 p-3"><div className="text-[10px] uppercase font-bold theme-muted">{label}</div><div className="text-sm font-bold mt-1">{value}</div></div>;
}
