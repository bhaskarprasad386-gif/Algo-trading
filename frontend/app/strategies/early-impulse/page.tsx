"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { Activity, ArrowDown, ArrowUp, RefreshCw, ShieldAlert, ShieldCheck, Target, Waves } from "lucide-react";
import { appConfig } from "@/lib/config";
import { usePagePush } from "@/components/page-push-provider";
import { acceptEarlyImpulsePage, canShowEarlyImpulseLive, validEarlyImpulsePage, isFreshEarlyImpulsePage, type EarlyImpulsePageModel, type EarlyImpulsePageSource } from "@/lib/early-impulse-page-state.mjs";

type Engine = { id: string; name: string; weight: number; status: string; score?: number | null; role?: string; detail?: string };
type OptionPairSelection = { underlying?: string; strike?: number; expiry?: string; expiry_type?: string; ce_key?: string; pe_key?: string };
type Status = {
  strategy?: string;
  indices?: Record<string, Status>;
  telegram?: { configured?: boolean; running?: boolean; sent?: number; failed?: number; overflow?: number; health_sent?: number; health_failed?: number; health_overflow?: number; health?: { indices?: Record<string, { status?: string; last_queued?: string | null }> } };
  status?: string;
  feed_connected?: boolean;
  scanner_active?: boolean;
  signal_count?: number;
  feed_epoch?: number;
  latest_signal?: unknown;
  market_regime?: string;
  consumer_generation?: number | null;
  primary_window_seconds?: number | null;
  age_policy?: string | null;
  calculation_window_samples?: number | null;
  time_windows?: Record<string, { ready: boolean; coverage_seconds: number; samples: number; span_seconds?: number; spot_move_bps?: number; basis_change?: number }> | null;
  confirmation_only_enabled?: boolean;
  current_evaluation?: { decision_policy?: string; confirmation_gates?: Record<string, boolean>; noise_floor?: number; score: number | null; grade?: string; direction?: string; eligible: boolean; publication_ready?: boolean; rejection_reasons?: string[] } | null;
  impulse_lifecycle?: { status?: string; active?: { direction: string; entry: number; invalidation: number; target_1: number } | null; suppressed_evaluations?: number; admitted?: number; target_observations?: number; invalidation_observations?: number; exhaustion_observations?: number; uncertain_terminal_observations?: number };
  order_routing_enabled?: boolean;
  iv_scanner_dependency?: boolean;
  engines?: Engine[];
  notes?: string[];
  signal_history_capacity?: number;
  suppressed_duplicate_count?: number;
  option_pair_ready?: boolean;
  option_pair_frame_aligned?: boolean;
  option_pair_frame_received_ns?: string | number | null;
  option_fresh_quote_count?: number;
  option_available_quote_count?: number;
  role_age_seconds?: Record<string, { receive: number | null; exchange: number | null }>;
  option_invalid_quote_count?: number;
  option_rejection_reasons?: Record<string, string>;
  option_invalidation_reasons?: Record<string, string>;
  option_context?: { selection?: Record<string, OptionPairSelection> };
};
type Signal = {
  underlying?: string; direction?: string; feed_epoch?: number; consumer_generation?: number;
  option_pair_selection?: OptionPairSelection | null; option_pair_evaluation_usable?: boolean;
  option_pair_frame_received_ns?: string | number | null; score?: number; grade?: string; decision_policy?: string;
  timestamp?: string; entry?: number; invalidation?: number; target_1?: number;
  reason?: string; scanner_only?: boolean; primary_window_seconds?: number | null;
};
type SignalHistory = { signals?: Signal[]; signal_count?: number; capacity?: number; suppressed_duplicate_count?: number; cooldown_seconds?: number; scanner_only?: boolean; order_routing_enabled?: boolean; };

const engineDetails: Engine[] = [
  { id: "absorption", name: "Absorption Detection", weight: 30, status: "WAITING", role: "Entry-location engine", detail: "Futures displayed top-of-book imbalance and price response (absorption proxy, not executed trade flow)." },
  { id: "synthetic_spot", name: "Synthetic Future vs Spot", weight: 20, status: "WAITING", role: "Early pressure", detail: "Latest available index futures and spot basis / lead-lag; CE/PE is separate corroboration." },
  { id: "failed_auction", name: "Failed Auction / Rejection", weight: 15, status: "WAITING", role: "Trap filter", detail: "Sweep, failed breakout, reclaim or rejection. Avoids chasing a move after price has extended." },
  { id: "market_impact", name: "Market Impact Efficiency", weight: 20, status: "WAITING", role: "Pressure quality", detail: "Futures price progress relative to aligned cumulative traded-volume changes." },
  { id: "cross_instrument", name: "Cross-Instrument Confirmation", weight: 15, status: "WAITING", role: "Validation", detail: "Spot and futures context. Confirmation is a quality filter, not a late mandatory trigger." },
];

const fmtTime = (value?: string | null) => value ? new Date(value).toLocaleTimeString("en-IN", { timeZone: "Asia/Kolkata" }) : "—";

function Metric({ title, value, subtitle }: { title: string; value: string; subtitle?: string }) {
  return <div className="min-w-0 rounded-xl border theme-border theme-surface p-3 sm:p-4">
    <div className="text-[10px] font-semibold uppercase tracking-wider theme-muted">{title}</div>
    <div className="mt-1 truncate text-lg font-bold theme-text">{value}</div>
    {subtitle && <div className="mt-1 text-[11px] theme-muted">{subtitle}</div>}
  </div>;
}

export default function EarlyImpulsePage() {
  const pageTitle = "EARLY IMPULSE PRO";
  const pageSubtitle = "Pre-move pressure, location-aware entry and liquidity-trap protection. Existing IV Scanner is not used.";
  const pagePush = usePagePush("early-impulse");
  const [model, setModel] = useState<EarlyImpulsePageModel | null>(null);
  const current = useRef<EarlyImpulsePageModel | null>(null);
  const mounted = useRef(false);
  const request = useRef<AbortController | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [now, setNow] = useState(() => Date.now());
  const [selectedIndex, setSelectedIndex] = useState<"NIFTY" | "BANKNIFTY">("NIFTY");

  const accept = useCallback((value: unknown, source: EarlyImpulsePageSource) => {
    const receivedAt = Date.now();
    if (!mounted.current || !validEarlyImpulsePage(value) ||
        !acceptEarlyImpulsePage(current.current, value, source, receivedAt)) return false;
    const next = { value, source };
    current.current = next;
    setModel(next);
    setNow(receivedAt);
    setError(null);
    return true;
  }, []);

  const refresh = useCallback(async () => {
    if (!mounted.current || request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setLoading(true);
    const timeout = window.setTimeout(() => controller.abort(), 5000);
    const before = current.current;
    try {
      const base = appConfig.apiBaseUrl.replace(/\/$/, "");
      const response = await fetch(base + "/api/v1/early-impulse/page", {
        cache: "no-store", signal: controller.signal,
      });
      if (!response.ok) throw new Error("API returned HTTP " + response.status);
      const body: unknown = await response.json();
      if (!validEarlyImpulsePage(body) || !isFreshEarlyImpulsePage(body, Date.now())) {
        throw new Error("Invalid or stale scanner snapshot");
      }
      if (!controller.signal.aborted) accept(body, "rest");
    } catch (err) {
      if (mounted.current && request.current === controller && current.current === before) {
        setError(err instanceof Error ? err.message : "Status request failed");
      }
    } finally {
      window.clearTimeout(timeout);
      if (request.current === controller) {
        request.current = null;
        if (mounted.current) setLoading(false);
      }
    }
  }, [accept]);

  useEffect(() => {
    mounted.current = true;
    const tick = window.setInterval(() => setNow(Date.now()), 1000);
    return () => {
      mounted.current = false;
      window.clearInterval(tick);
      request.current?.abort();
      request.current = null;
    };
  }, []);

  useEffect(() => {
    if (pagePush.status === "LIVE" && pagePush.data) accept(pagePush.data, "push");
  }, [pagePush.status, pagePush.data, accept]);

  const liveView = canShowEarlyImpulseLive(model, pagePush.status, now);
  const healthyPush = liveView && model?.source === "push" && pagePush.status === "LIVE";
  useEffect(() => {
    if (healthyPush) return;
    void refresh();
    const timer = window.setInterval(() => void refresh(), 2000);
    return () => window.clearInterval(timer);
  }, [healthyPush, refresh]);

  const manualRefresh = () => {
    if (healthyPush) pagePush.resync();
    else void refresh();
  };

  const rootStatus = model?.value.status as Status | undefined;
  const status = rootStatus?.indices?.[selectedIndex] ?? rootStatus;
  const signalHistory = model?.value.history as SignalHistory | undefined;
  const updatedAt = model ? new Date(model.value.generated_at_ms).toISOString() : null;
  const engines = liveView && status?.engines ? status.engines : engineDetails;
  const feedReady = liveView && status?.feed_connected === true;
  const liveSignals = signalHistory?.signal_count ?? status?.signal_count ?? 0;
  const recentSignals = signalHistory?.signals ?? [];
  const currentOptionPair = Object.values(status?.option_context?.selection ?? {})[0] ?? null;
  const statusForSignal = (signal: Signal) => rootStatus?.indices
    ? rootStatus.indices[signal.underlying ?? ""] : status;
  const isCurrentSignalContext = (signal: Signal) => {
    const signalStatus = statusForSignal(signal);
    const pair = signal.option_pair_selection;
    const activePair = Object.values(signalStatus?.option_context?.selection ?? {})[0] ?? null;
    return signal.option_pair_evaluation_usable === true && liveView
      && signalStatus?.option_pair_ready === true && signalStatus?.option_pair_frame_aligned === true
      && !!pair && !!activePair
      && pair.underlying === activePair.underlying
      && pair.strike === activePair.strike
      && pair.expiry === activePair.expiry
      && pair.expiry_type === activePair.expiry_type
      && pair.ce_key === activePair.ce_key
      && pair.pe_key === activePair.pe_key
      && signal.feed_epoch != null && signal.feed_epoch === signalStatus?.feed_epoch
      && signal.consumer_generation != null
      && signal.consumer_generation === signalStatus?.consumer_generation
      && signalStatus?.feed_connected === true;
  };
  const backendUnavailable = !liveView;
  const optionPairReady = liveView && status?.option_pair_ready === true;
  const optionFrameAligned = liveView && status?.option_pair_frame_aligned === true;
  const evaluation = feedReady ? status?.current_evaluation : null;
  const confirmationOnly = status?.confirmation_only_enabled === true;
  const optionFrameState = !status ? "WAITING" : optionPairReady && optionFrameAligned ? "ALIGNED" : optionPairReady ? "MISALIGNED" : "WAITING";
  const optionRejectionEntries = Object.entries(liveView ? status?.option_rejection_reasons ?? {} : {});
  const optionInvalidationEntries = Object.entries(liveView ? status?.option_invalidation_reasons ?? {} : {});

  return <main className="space-y-4">
    <section className="overflow-hidden rounded-2xl border theme-border theme-surface">
      <div className="border-b theme-border p-4 sm:p-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="min-w-0">
            <div className="flex items-center gap-2 text-xs font-bold uppercase tracking-[0.12em] theme-accent"><Activity size={15}/> Independent Strategy</div>
            <h1 className="mt-1 text-2xl font-extrabold tracking-tight sm:text-3xl">{pageTitle}</h1>
            <p className="mt-1 max-w-3xl text-sm theme-muted">{pageSubtitle}</p>
          </div>
          <button onClick={manualRefresh} disabled={loading} className="inline-flex min-h-10 items-center gap-2 rounded-lg border theme-border theme-surface-2 px-3 text-xs font-semibold theme-text disabled:opacity-60"><RefreshCw size={15} className={loading ? "animate-spin" : ""}/> Refresh</button>
        </div>
        <div className="grid grid-cols-2 gap-2 px-3 pt-3 sm:px-4">
          {(["NIFTY", "BANKNIFTY"] as const).map(index => {
            const row = rootStatus?.indices?.[index];
            const selected = selectedIndex === index;
            return <button key={index} onClick={() => setSelectedIndex(index)} aria-pressed={selected}
              className={`rounded-xl border p-3 text-left transition ${selected ? "border-emerald-500 theme-surface-2" : "theme-border theme-surface"}`}>
              <div className="text-sm font-bold theme-text">{index}</div>
              <div className="mt-1 text-xs theme-muted">{!liveView || !row ? "WAITING" : row.feed_connected ? "LIVE" : row.scanner_active ? "WAITING FOR DATA" : "NO LIVE TICKS"}</div>
              <div className="mt-1 text-lg font-bold theme-text">{liveView ? row?.confirmation_only_enabled ? row.current_evaluation?.publication_ready ? "CONFIRMED" : "WAIT" : row?.current_evaluation?.score ?? "—" : "—"}</div>
              <div className="text-xs theme-muted">{row?.confirmation_only_enabled ? "Confirmation" : "Score"} · {row?.signal_count ?? 0} retained signals</div>
            </button>;
          })}
        </div>
        <div className="grid grid-cols-2 gap-2 p-3 sm:grid-cols-4 sm:p-4">
          <Metric title="Feed" value={feedReady ? "CONNECTED" : "WAITING"} subtitle={feedReady ? "All core roles available" : "Waiting for Shared Runner observations"}/>
          <Metric title="Scanner" value={!liveView ? "UNKNOWN" : status?.scanner_active ? "ACTIVE" : "NO LIVE TICKS"} subtitle={selectedIndex + " · Auto-selected"}/>
          <Metric title="Telegram" value={!liveView ? "UNKNOWN" : rootStatus?.telegram?.configured && rootStatus.telegram.running ? "READY" : "UNAVAILABLE"} subtitle={`${rootStatus?.telegram?.sent ?? 0} sent · ${(rootStatus?.telegram?.failed ?? 0) + (rootStatus?.telegram?.overflow ?? 0)} failed/dropped`}/>
          <Metric title="Health alert" value={!liveView ? "UNKNOWN" : (rootStatus?.telegram?.health?.indices?.[selectedIndex]?.status ?? "UNKNOWN").replace(/_/g, " ")} subtitle={`${rootStatus?.telegram?.health_sent ?? 0} sent · ${(rootStatus?.telegram?.health_failed ?? 0) + (rootStatus?.telegram?.health_overflow ?? 0)} failed/dropped`}/>
          <Metric title="Impulse lifecycle" value={!liveView ? "UNKNOWN" : (status?.impulse_lifecycle?.status ?? "WAITING").replace(/_/g, " ")} subtitle={status?.impulse_lifecycle?.active ? `${status.impulse_lifecycle.active.direction} · ${status.impulse_lifecycle.active.entry.toFixed(2)} reference` : `${status?.impulse_lifecycle?.suppressed_evaluations ?? 0} candidates suppressed`}/>
          <Metric title="Session entries" value={String(status?.impulse_lifecycle?.admitted ?? 0)} subtitle="Since scanner session start"/>
          <Metric title="Observed outcomes" value={`${status?.impulse_lifecycle?.target_observations ?? 0} / ${status?.impulse_lifecycle?.invalidation_observations ?? 0} / ${status?.impulse_lifecycle?.exhaustion_observations ?? 0}`} subtitle={`Target / invalidation / exhaustion · ${status?.impulse_lifecycle?.uncertain_terminal_observations ?? 0} boundary-uncertain`}/>
          <Metric title="Recent signals" value={String(liveSignals)} subtitle="Retained signal history (TTL)"/>
          <Metric title="Market Regime" value={liveView ? status?.market_regime ?? "UNKNOWN" : "UNKNOWN"} subtitle="Not calibrated"/><Metric title="Feed epoch" value={status?.feed_epoch == null ? "—" : String(status.feed_epoch)} subtitle="Reconnect generation"/>
        </div>
      </div>
      {backendUnavailable && <div className="m-3 rounded-xl border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-700 dark:text-amber-300"><strong>Status unavailable:</strong> {error ?? "Waiting for a fresh server snapshot"}. The page will not display simulated live signals.</div>}
      {!backendUnavailable && !feedReady && <div className="m-3 flex items-start gap-2 rounded-xl border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-700 dark:text-amber-300"><ShieldAlert size={16} className="mt-0.5 shrink-0"/><div><strong>Waiting for market observations.</strong> The scanner is wired to the existing Shared Runner local feed, but one or more required broker roles are not yet available. No simulated signals or broker orders are sent.</div></div>}
      <div className="grid grid-cols-2 gap-2 p-3 pt-0 sm:grid-cols-3 sm:px-4">
        <Metric title="ATM CE/PE Pair" value={optionPairReady ? "READY" : "WAITING"} subtitle={`${liveView ? status?.option_available_quote_count ?? status?.option_fresh_quote_count ?? 0 : 0} usable • ${liveView ? status?.option_invalid_quote_count ?? 0 : 0} invalid`}/>
        <Metric title="Option Frame" value={optionFrameState} subtitle={optionFrameState === "MISALIGNED" ? "Pair unavailable for current contract" : optionFrameState === "ALIGNED" ? "Exact selected CE/PE pair available" : "Waiting for valid CE/PE quotes"}/>
        <Metric title="Frame Clock (monotonic ns)" value={!liveView || status?.option_pair_frame_received_ns == null ? "—" : String(status.option_pair_frame_received_ns)} subtitle="Monotonic receive timestamp; not wall-clock time"/>
      </div>
      {optionFrameState === "MISALIGNED" && <div role="alert" className="mx-3 mb-3 flex items-start gap-2 rounded-xl border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-700 dark:text-amber-300 sm:mx-4"><ShieldAlert size={16} className="mt-0.5 shrink-0"/><div><strong>Option pair rejected for this frame.</strong> The selected option context is unavailable for this evaluation. Do not treat this option context as valid confirmation.</div></div>}
      {(optionRejectionEntries.length > 0 || optionInvalidationEntries.length > 0) && <div className="mx-3 mb-3 rounded-xl border theme-border p-3 text-xs sm:mx-4"><div className="font-bold">Option rejection diagnostics</div>{optionRejectionEntries.length > 0 && <div className="mt-2"><span className="theme-muted">Pair / frame:</span><ul className="mt-1 space-y-1">{optionRejectionEntries.map(([key, reason]) => <li key={key}><span className="font-semibold">{key}:</span> {reason}</li>)}</ul></div>}{optionInvalidationEntries.length > 0 && <div className="mt-2"><span className="theme-muted">Rejected quote refreshes:</span><ul className="mt-1 space-y-1">{optionInvalidationEntries.map(([key, reason]) => <li key={key}><span className="font-semibold">{key}:</span> {reason}</li>)}</ul></div>}</div>}
      <div className="grid grid-cols-3 gap-2 p-3 pt-0 sm:px-4">
        {[30, 60, 180].map((horizon) => {
          const window = liveView ? status?.time_windows?.[String(horizon)] : null;
          const coverage = window?.coverage_seconds ?? 0;
          return <Metric key={horizon} title={`${horizon}s coverage`} value={!feedReady ? "WAITING" : window?.ready ? "COVERED" : "PARTIAL"} subtitle={`${coverage.toFixed(1)}s / ${horizon}s actual coverage (info only)`}/>;
        })}
      </div>
      {liveView && status?.age_policy === "INFORMATION_ONLY" && <div className="px-3 pb-2 text-xs theme-muted sm:px-4">Latest available broker values · up to {status.calculation_window_samples ?? 120} actual observations per instrument · time is information only.
        {Object.entries(status?.role_age_seconds ?? {}).map(([role, age]) => <span key={role} className="ml-2">{role}: receive {age.receive == null ? "—" : age.receive.toFixed(1) + "s"}, source {age.exchange == null ? "—" : age.exchange.toFixed(1) + "s"}</span>)}
      </div>}
      <div className="px-3 pb-3 text-[10px] theme-muted sm:px-4">Last server snapshot: {fmtTime(updatedAt)} IST • {healthyPush ? "LIVE PAGE PUSH" : liveView ? "REST FALLBACK" : "RECONNECTING / STALE"} • Scanner-only</div>
    </section>

    <section className="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
      <div className="rounded-xl border theme-border theme-surface p-3 sm:p-4 xl:col-span-2">
        <div className="flex items-center gap-2 text-sm font-bold"><Target size={17}/> Strategy logic</div>
        <div className="mt-3 space-y-2 text-xs theme-muted">
          <div className="flex items-start gap-2"><ArrowUp className="mt-0.5 text-emerald-600" size={15}/><span><strong className="theme-text">BUY:</strong> early bullish pressure, selling absorbed, reclaim/acceptance, positive price impact and no hard opposite conflict.</span></div>
          <div className="flex items-start gap-2"><ArrowDown className="mt-0.5 text-rose-600" size={15}/><span><strong className="theme-text">SELL:</strong> early bearish pressure, buying absorbed, rejection/acceptance lower, negative price impact and no hard opposite conflict.</span></div>
          <div className="flex items-start gap-2"><Waves size={15} className="mt-0.5"/><span><strong className="theme-text">Range mode:</strong> seek setups at range edges; suppress mid-range entries. Switch to breakout mode only after price acceptance.</span></div>
        </div>
      </div>
      <div className="rounded-xl border theme-border theme-surface p-3 sm:p-4">
        <div className="flex items-center gap-2 text-sm font-bold"><ShieldCheck size={17}/> Safety gates</div>
        <ul className="mt-3 space-y-2 text-xs theme-muted">
          <li>• Latest valid broker observations</li><li>• Valid spread / executable quotes</li><li>• Entry not extended</li><li>• Structure-based invalidation defined</li><li>• No strong opposite absorption</li><li>• Scanner-only, order routing OFF</li>
        </ul>
      </div>
      <div className="rounded-xl border theme-border theme-surface p-3 sm:p-4">
        <div className="text-sm font-bold">{confirmationOnly ? "Final confirmation" : "Signal score"}</div>
        <div className="mt-3 text-3xl font-extrabold">{confirmationOnly ? evaluation?.publication_ready ? "CONFIRMED" : "WAIT" : (evaluation?.score ?? "—") + " / 100"}</div>
        <div className="mt-1 text-xs theme-muted">{evaluation ? `${evaluation.direction} · ${evaluation.grade} · ${evaluation.eligible ? "ELIGIBLE" : "NOT ELIGIBLE"}` : "Waiting for sufficient actual broker observations"}</div>
        {!confirmationOnly && <div className="mt-3 h-2 overflow-hidden rounded-full bg-slate-300/50 dark:bg-slate-700"><div className="h-full rounded-full bg-emerald-500" style={{ width: `${evaluation?.score ?? 0}%` }}/></div>}
        {!!evaluation?.rejection_reasons?.length && <p className="mt-2 text-[10px] theme-muted">{evaluation.rejection_reasons.join(" · ")}</p>}
      </div>
    </section>

    <section className="rounded-2xl border theme-border theme-surface">
      <div className="border-b theme-border p-3 sm:p-4">
        <h2 className="text-base font-bold">{confirmationOnly ? "Mandatory evidence gates" : "5 Signal Engines"}</h2>
        <p className="mt-1 text-xs theme-muted">{confirmationOnly ? "All required evidence must agree; no weighted admission score." : "Separate modules, weighted score contract, no IV Scanner dependency."}</p>
      </div>
      <div className="divide-y theme-border">
        {confirmationOnly ? Object.entries(evaluation?.confirmation_gates ?? {}).map(([name, pass]) => <div key={name} className="flex justify-between p-3 text-sm"><span>{name.replace(/_/g, " ").toUpperCase()}</span><strong className={pass ? "text-emerald-600" : "theme-muted"}>{pass ? "CONFIRMED" : "WAIT"}</strong></div>) : engineDetails.map((engine) => {
          const current = engines.find((item) => item.id === engine.id);
          return <div key={engine.id} className="grid gap-2 p-3 sm:grid-cols-[minmax(0,1fr)_100px] sm:items-center sm:p-4">
            <div className="min-w-0"><div className="flex flex-wrap items-center gap-2"><span className="text-sm font-bold theme-text">{engine.name}</span><span className="rounded-md theme-surface-2 px-2 py-0.5 text-[10px] theme-muted">{engine.role}</span></div><p className="mt-1 text-xs theme-muted">{engine.detail}</p></div>
            <div className="flex items-center justify-between gap-2 sm:justify-end"><span className="text-xs font-semibold theme-muted">{engine.weight}% weight</span><span className="rounded-md border theme-border px-2 py-1 text-[10px] font-semibold theme-muted">{current?.status ?? "WAITING"}{current?.score != null ? ` · ${current.score}/100` : ""}</span></div>
          </div>;
        })}
      </div>
    </section>

    <section className="rounded-2xl border theme-border theme-surface">
      <div className="border-b theme-border p-3 sm:p-4"><h2 className="text-base font-bold">Live Signals</h2><p className="mt-1 text-xs theme-muted">Only backend-generated, validated signals. Quote age is informational; disconnected feeds and stale server snapshots are not presented as live.</p></div>
      <div className="space-y-3 p-3 sm:p-4">
        <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
          <Metric title="History capacity" value={String(signalHistory?.capacity ?? status?.signal_history_capacity ?? "—")} subtitle="Bounded records"/>
          <Metric title="Duplicate suppressed" value={String(signalHistory?.suppressed_duplicate_count ?? status?.suppressed_duplicate_count ?? 0)} subtitle="Cooldown filter"/>
          <Metric title="Cooldown" value={`${signalHistory?.cooldown_seconds ?? 30}s`} subtitle="Per exact option pair / direction"/>
          <Metric title="Routing" value={signalHistory?.order_routing_enabled === false ? "OFF" : "OFF"} subtitle="Scanner only"/>
        </div>
        {recentSignals.length ? <div className="overflow-x-auto"><table className="w-full min-w-[1050px] text-left text-xs"><thead className="theme-muted"><tr><th className="p-2">Time</th><th className="p-2">Feed / Consumer</th><th className="p-2">Underlying</th><th className="p-2">Direction</th><th className="p-2">Option evidence</th><th className="p-2">Original CE/PE pair</th><th className="p-2">Decision</th><th className="p-2">Evidence</th><th className="p-2">Entry</th><th className="p-2">Invalidation</th><th className="p-2">Target</th></tr></thead><tbody className="divide-y theme-border">{recentSignals.map((signal, i) => {
          const pair = signal.option_pair_selection;
          const currentContext = isCurrentSignalContext(signal);
          const usablePair = signal.option_pair_evaluation_usable === true && !!pair;
          return <tr key={`${signal.underlying}-${signal.direction}-${signal.timestamp ?? i}-${signal.feed_epoch ?? "no-epoch"}-${signal.consumer_generation ?? "no-generation"}`}>
            <td className="p-2">{fmtTime(signal.timestamp)}</td>
            <td className="p-2"><div className="font-semibold">E{signal.feed_epoch ?? "?"}{signal.feed_epoch != null && signal.feed_epoch === statusForSignal(signal)?.feed_epoch && liveView && statusForSignal(signal)?.feed_connected ? " · same epoch" : " · historical"}</div><div className="theme-muted">G{signal.consumer_generation ?? "?"}</div></td>
            <td className="p-2 font-semibold theme-text">{signal.underlying ?? "—"}</td>
            <td className="p-2 font-bold">{signal.direction ?? "—"}</td>
            <td className="p-2"><span className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${currentContext ? "text-emerald-700 dark:text-emerald-300" : usablePair ? "text-amber-700 dark:text-amber-300" : "theme-muted"}`}>{currentContext ? "SAME ACTIVE CONTRACT" : usablePair ? "HISTORICAL PAIR" : "NO CONFIRMATION"}</span>{usablePair && signal.option_pair_frame_received_ns != null && <div className="mt-1 theme-muted">Frame ns {signal.option_pair_frame_received_ns}</div>}</td>
            <td className="p-2"><div className="font-semibold">{pair ? `${pair.underlying ?? signal.underlying ?? "?"} ${pair.strike ?? "?"}` : "No pair captured"}</div>{pair && <><div>{pair.expiry ?? "—"} · {pair.expiry_type ?? "—"}</div><div className="theme-muted">CE {pair.ce_key ?? "—"} / PE {pair.pe_key ?? "—"}</div></>}</td>
            <td className="p-2">{signal.decision_policy === "CONFIRMATION_ONLY_V1" ? "CONFIRMED" : signal.score ?? "—"}</td><td className="p-2">{signal.decision_policy === "CONFIRMATION_ONLY_V1" ? "GATES PASSED" : signal.grade ?? "—"}</td><td className="p-2">{signal.entry ?? "—"}</td><td className="p-2">{signal.invalidation ?? "—"}</td><td className="p-2">{signal.target_1 ?? "—"}</td>
          </tr>;
        })}</tbody></table></div> : <div className="p-8 text-center"><Activity size={28} className="mx-auto theme-muted"/><div className="mt-2 text-sm font-semibold theme-text">No live signals</div><p className="mt-1 text-xs theme-muted">Live feed/scanner is not active; history is empty by design. No demo signals.</p></div>}
      </div>
    </section>

    <section className="rounded-xl border theme-border theme-surface p-3 text-xs theme-muted">
      <strong className="theme-text">Isolation:</strong> Existing IV Scanner, IV runner, settings and subscriptions remain untouched. Early Impulse Pro has no broker order routing and no paper execution enabled in this first integration.
    </section>
  </main>;
}


