"use client";

import { useCallback, useEffect, useMemo, useState, type ChangeEvent, type FormEvent } from "react";
import { AlertTriangle, CheckCircle2, Eye, GitCompare, HeartPulse, ImagePlus, RefreshCw, ShieldAlert, Upload } from "lucide-react";
import { Card, PageTitle, StatusDot } from "@/components/ui";
import { appConfig } from "@/lib/config";

type Instrument = "NIFTY" | "BANKNIFTY";
type Timeframe = "1m" | "5m" | "15m" | "1h" | "1d";
type AnalysisType = "FULL_STRUCTURE" | "DIVERGENCE" | "BREAKOUT_REVERSAL";
type TabId = "auto" | "manual" | "results" | "compare" | "health";

interface PatternCandidate {
  pattern: string;
  direction: string;
  confidence_score: number;
  region_label: string;
  evidence: string;
  uncertainty: string;
}

interface VMIAnalysisResult {
  analysis_id: string;
  instrument: Instrument;
  timeframe: Timeframe;
  source: "AUTO_GENERATED" | "MANUAL_VISUAL";
  analysis_type: AnalysisType;
  chart_timestamp_ns: number;
  analysis_timestamp_ns: number;
  provider: { provider: string; model: string; model_version: string };
  data_coverage: {
    status: string;
    candle_count: number;
    complete_candle_count: number;
    missing_interval_count: number;
    freshness_seconds: number | null;
    has_derivatives: boolean;
    derivatives_scope: string;
    notes: string[];
  };
  summary: string;
  bias: string;
  pattern_candidates: PatternCandidate[];
  supporting_evidence: {
    price_structure: string[];
    momentum_signals: string[];
    derivatives_context: string[];
    data_limitations: string[];
    trend_context?: string;
    support_resistance?: string[];
    reversal_evidence?: string[];
    bullish_evidence?: string[];
    bearish_evidence?: string[];
    conflicting_evidence?: string[];
  };
  numerical_validation: {
    status: string;
    checked_claims: number;
    discrepancies: string[];
    notes: string;
  };
  confidence_score: number;
  uncertainty_notes: string;
  is_calibrated_probability: boolean;
  research_only: boolean;
  image_hash: string;
  chart_available: boolean;
  numerical_facts: Record<string, unknown>;
}

interface VMIStatusResponse {
  enabled: boolean;
  service_reachable?: boolean;
  degraded?: boolean;
  degraded_reasons?: string[];
  snapshot_status?: string;
  snapshot_metrics?: {
    last_status?: string;
    last_success_ns?: number | null;
    publish_duration_ms?: number | null;
    snapshot_age_seconds?: number | null;
    row_count?: number | null;
    incremental_mode?: string | null;
    defer_or_fail_reason?: string | null;
  };
  auto_enabled: boolean;
  auto_shadow_mode: boolean;
  manual_enabled: boolean;
  ai_scanner_influence_enabled: boolean;
  auto_trading_enabled: boolean;
  auto_queue_depth: number;
  auto_queue_max: number;
  dropped_auto_jobs: number;
  skipped_under_pressure: number;
  completed_auto: number;
  completed_manual: number;
  last_error: string | null;
  system_pressure: {
    cpu_count: number;
    load_1m: number;
    load_ratio: number;
    mem_available_mb: number | null;
    under_pressure: boolean;
  };
  provider_health: {
    primary_provider: string;
    primary_model: string;
    api_key_configured?: boolean;
    gemini_configured?: boolean;
    fallback_configured: boolean;
    circuit_breaker: { state: string; consecutive_failures: number; cooldown_remaining_seconds: number };
    quota: { rpm_used: number; rpm_limit: number; rpd_used: number; rpd_limit: number };
    cache_entries: number;
  };
}

interface CompareResponse {
  instrument: Instrument;
  timeframe: Timeframe;
  auto: VMIAnalysisResult | null;
  manual: VMIAnalysisResult | null;
  comparison: {
    both_available: boolean;
    bias_aligned: boolean | null;
    shared_patterns: string[];
    auto_only_patterns: string[];
    manual_only_patterns: string[];
    research_only: boolean;
  };
}

function fmtIst(ns: number): string {
  if (!ns) return "—";
  return new Date(ns / 1_000_000).toLocaleString("en-IN", { timeZone: "Asia/Kolkata" }) + " IST";
}

function statusTone(status: string): string {
  if (status === "VALID" || status === "VERIFIED" || status === "CLOSED") return "theme-success";
  if (status === "PARTIAL" || status === "INSUFFICIENT_HISTORY" || status === "VISUAL_ONLY") return "theme-warning";
  return "theme-danger";
}

export default function VisualIntelligencePage() {
  const [tab, setTab] = useState<TabId>("auto");
  const [instrument, setInstrument] = useState<Instrument>("NIFTY");
  const [timeframe, setTimeframe] = useState<Timeframe>("5m");
  const [sourceFilter, setSourceFilter] = useState<"ALL" | "AUTO_GENERATED" | "MANUAL_VISUAL">("ALL");

  const [statusData, setStatusData] = useState<VMIStatusResponse | null>(null);
  const [analyses, setAnalyses] = useState<VMIAnalysisResult[]>([]);
  const [compareData, setCompareData] = useState<CompareResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  // Manual Upload state
  const [authToken, setAuthToken] = useState("");
  const [analysisType, setAnalysisType] = useState<AnalysisType>("FULL_STRUCTURE");
  const [chartTimestampIso, setChartTimestampIso] = useState("");
  const [selectedFiles, setSelectedFiles] = useState<File[]>([]);
  const [previews, setPreviews] = useState<string[]>([]);
  const [uploading, setUploading] = useState(false);
  const [manualResult, setManualResult] = useState<VMIAnalysisResult | null>(null);
  const [manualError, setManualError] = useState<string | null>(null);

  useEffect(() => {
    try {
      const saved = window.sessionStorage.getItem("vmi_owner_token");
      if (saved) setAuthToken(saved);
    } catch {
      // ignore storage errors
    }
  }, []);

  const refreshAll = useCallback(async () => {
    setLoading(true);
    setErrorMsg(null);
    try {
      const [statusRes, listRes, cmpRes] = await Promise.all([
        fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/status`, { cache: "no-store" }),
        fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/analyses?instrument=${instrument}&timeframe=${timeframe}&limit=25`, { cache: "no-store" }),
        fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/compare?instrument=${instrument}&timeframe=${timeframe}`, { cache: "no-store" }),
      ]);
      if (statusRes.ok) setStatusData(await statusRes.json());
      if (listRes.ok) setAnalyses(await listRes.json());
      if (cmpRes.ok) setCompareData(await cmpRes.json());
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to reach VMI backend");
    } finally {
      setLoading(false);
    }
  }, [instrument, timeframe]);

  useEffect(() => {
    void refreshAll();
  }, [refreshAll]);

  useEffect(() => {
    const urls = selectedFiles.map((f) => URL.createObjectURL(f));
    setPreviews(urls);
    return () => {
      urls.forEach((u) => URL.revokeObjectURL(u));
    };
  }, [selectedFiles]);

  const handleFileChange = (e: ChangeEvent<HTMLInputElement>) => {
    setManualError(null);
    const files = Array.from(e.target.files ?? []).slice(0, 3);
    setSelectedFiles(files);
  };

  const handleManualSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setManualError(null);
    setManualResult(null);
    if (selectedFiles.length === 0) {
      setManualError("Select 1 to 3 PNG, JPEG, or WEBP chart screenshots.");
      return;
    }
    if (!authToken.trim()) {
      setManualError("Bearer access token is required for manual chart upload.");
      return;
    }
    try {
      window.sessionStorage.setItem("vmi_owner_token", authToken.trim());
    } catch {
      // ignore
    }

    const form = new FormData();
    form.append("instrument", instrument);
    form.append("timeframe", timeframe);
    form.append("analysis_type", analysisType);
    if (chartTimestampIso.trim()) {
      form.append("chart_timestamp_iso", chartTimestampIso.trim());
    }
    selectedFiles.forEach((f) => form.append("files", f));

    setUploading(true);
    try {
      const res = await fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/manual/upload`, {
        method: "POST",
        headers: { Authorization: `Bearer ${authToken.trim()}` },
        body: form,
      });
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        throw new Error(body.detail || `Upload rejected (HTTP ${res.status})`);
      }
      const payload = await res.json();
      if (payload && typeof payload.job_id === "string") {
        // Poll queued job processed by isolated algo-vmi.service
        const deadline = Date.now() + 45_000;
        let finalJob = payload;
        while (
          Date.now() < deadline &&
          !["COMPLETED", "FAILED", "CANCELLED"].includes(String(finalJob.status))
        ) {
          await new Promise((r) => setTimeout(r, 800));
          const jobRes = await fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/jobs/${finalJob.job_id}`, {
            cache: "no-store",
          });
          if (jobRes.ok) {
            finalJob = await jobRes.json();
          }
        }
        if (finalJob.status === "COMPLETED" && finalJob.analysis_id) {
          const analysisRes = await fetch(
            `${appConfig.apiBaseUrl}/api/v1/vmi/analyses/${finalJob.analysis_id}`,
            { cache: "no-store" },
          );
          if (analysisRes.ok) {
            setManualResult(await analysisRes.json());
          }
        } else if (finalJob.status === "FAILED" || finalJob.status === "CANCELLED") {
          throw new Error(finalJob.last_error || `VMI job ${finalJob.status.toLowerCase()}`);
        } else {
          setManualError("Upload queued for isolated VMI worker; refresh shortly to view result.");
        }
      } else {
        setManualResult(payload as VMIAnalysisResult);
      }
      await refreshAll();
    } catch (err) {
      setManualError(err instanceof Error ? err.message : "Manual upload failed");
    } finally {
      setUploading(false);
    }
  };

  const handleGenerateAutoChart = async (runAi: boolean) => {
    if (!authToken.trim()) {
      setErrorMsg("Enter a Bearer access token in the Manual Upload tab to trigger on-demand chart generation.");
      return;
    }
    setLoading(true);
    setErrorMsg(null);
    try {
      const res = await fetch(
        `${appConfig.apiBaseUrl}/api/v1/vmi/charts/generate?instrument=${instrument}&timeframe=${timeframe}&run_ai=${runAi}`,
        {
          method: "POST",
          headers: { Authorization: `Bearer ${authToken.trim()}` },
        },
      );
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        throw new Error(body.detail || `Chart generation failed (HTTP ${res.status})`);
      }
      const payload = await res.json();
      if (payload && typeof payload.job_id === "string") {
        const deadline = Date.now() + 30_000;
        let finalJob = payload;
        while (
          Date.now() < deadline &&
          !["COMPLETED", "FAILED", "CANCELLED"].includes(String(finalJob.status))
        ) {
          await new Promise((r) => setTimeout(r, 700));
          const jobRes = await fetch(`${appConfig.apiBaseUrl}/api/v1/vmi/jobs/${finalJob.job_id}`, {
            cache: "no-store",
          });
          if (jobRes.ok) {
            finalJob = await jobRes.json();
          }
        }
        if (finalJob.status === "FAILED") {
          throw new Error(finalJob.last_error || "VMI chart job failed");
        }
      }
      await refreshAll();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Chart generation failed");
    } finally {
      setLoading(false);
    }
  };

  const latestAuto = useMemo(
    () => analyses.find((a) => a.source === "AUTO_GENERATED") ?? null,
    [analyses],
  );

  const filteredAnalyses = useMemo(
    () => (sourceFilter === "ALL" ? analyses : analyses.filter((a) => a.source === sourceFilter)),
    [analyses, sourceFilter],
  );

  const tabs: { id: TabId; label: string; icon: typeof Eye }[] = [
    { id: "auto", label: "Automatic Charts", icon: Eye },
    { id: "manual", label: "Manual Upload", icon: Upload },
    { id: "results", label: "AI Analysis Results", icon: CheckCircle2 },
    { id: "compare", label: "Manual vs Auto", icon: GitCompare },
    { id: "health", label: "Data Quality & Health", icon: HeartPulse },
  ];

  return (
    <div className="space-y-5">
      <PageTitle
        eyebrow="Research-Only Visual Layer"
        title="Visual Market Intelligence (VMI)"
        description="Unified candlestick rendering, strict data-quality validation, and Gemini Vision analysis for NIFTY & BANKNIFTY. Live scanners, Angel One feed, and order routing remain completely isolated."
      />

      {statusData && (!statusData.enabled || statusData.degraded || statusData.service_reachable === false) && (
        <div className="rounded-xl border border-amber-500/40 bg-amber-500/10 px-4 py-2.5 text-xs theme-warning">
          {!statusData.enabled
            ? "VMI is currently DISABLED. Live feed, scanners, and historical recorder continue unaffected."
            : statusData.service_reachable === false
              ? "Isolated algo-vmi.service is currently unreachable (degraded). Queued jobs will resume when service recovers; live scanners remain unaffected."
              : `VMI is running in DEGRADED mode (${(statusData.degraded_reasons ?? []).join(", ") || "check provider/snapshot health"}).`}
        </div>
      )}

      {/* Safety & Filter Bar */}
      <Card className="p-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2">
            {(["NIFTY", "BANKNIFTY"] as Instrument[]).map((inst) => (
              <button
                key={inst}
                onClick={() => setInstrument(inst)}
                className={`rounded-lg border px-3 py-1.5 text-xs font-semibold transition ${
                  instrument === inst ? "theme-accent-bg theme-accent theme-border" : "theme-surface-2 theme-muted theme-border"
                }`}
              >
                {inst}
              </button>
            ))}
            <span className="mx-1 h-4 w-px theme-border" />
            {(["1m", "5m", "15m", "1h", "1d"] as Timeframe[]).map((tf) => (
              <button
                key={tf}
                onClick={() => setTimeframe(tf)}
                className={`rounded-lg border px-3 py-1.5 text-xs font-semibold transition ${
                  timeframe === tf ? "theme-accent-bg theme-accent theme-border" : "theme-surface-2 theme-muted theme-border"
                }`}
              >
                {tf.toUpperCase()}
              </button>
            ))}
          </div>

          <div className="flex flex-wrap items-center gap-2 text-[11px]">
            <span className={`inline-flex items-center gap-1.5 rounded-full border theme-border theme-surface-2 px-3 py-1 font-semibold ${statusData?.provider_health?.api_key_configured ? "theme-success" : "theme-danger"}`}>
              {statusData?.provider_health?.api_key_configured ? "GEMINI CONFIGURED" : "GEMINI UNAVAILABLE (NO KEY)"}
            </span>
            {statusData?.snapshot_metrics?.snapshot_age_seconds != null && (
              <span className="inline-flex items-center gap-1.5 rounded-full border theme-border theme-surface-2 px-3 py-1 font-semibold theme-muted">
                Snapshot: {statusData.snapshot_metrics.snapshot_age_seconds}s ({statusData.snapshot_metrics.row_count ?? 0} rows)
              </span>
            )}
            <span className="inline-flex items-center gap-1.5 rounded-full border theme-border theme-surface-2 px-3 py-1 font-semibold theme-warning">
              <ShieldAlert size={13} />
              {statusData?.auto_shadow_mode ? "SHADOW MODE" : "ACTIVE"} · LIVE ORDERS OFF
            </span>
            <button
              onClick={() => void refreshAll()}
              disabled={loading}
              className="inline-flex items-center gap-1.5 rounded-lg border theme-border theme-surface-2 px-3 py-1.5 font-semibold theme-text hover:opacity-90"
            >
              <RefreshCw size={13} className={loading ? "animate-spin" : ""} />
              Refresh
            </button>
          </div>
        </div>

        <div className="mt-4 flex flex-wrap gap-2 border-t theme-border pt-3">
          {tabs.map((t) => {
            const Icon = t.icon;
            const active = tab === t.id;
            return (
              <button
                key={t.id}
                onClick={() => setTab(t.id)}
                className={`inline-flex items-center gap-2 rounded-xl px-3.5 py-2 text-xs font-semibold transition ${
                  active ? "theme-accent-bg theme-accent" : "theme-surface-2 theme-muted hover:theme-text"
                }`}
              >
                <Icon size={14} />
                {t.label}
              </button>
            );
          })}
        </div>
      </Card>

      {errorMsg ? (
        <Card className="border-red-500/40 p-4 text-xs theme-danger">
          <div className="flex flex-wrap items-center justify-between gap-2 font-semibold">
            <span className="flex items-center gap-2">
              <AlertTriangle size={15} /> {errorMsg}
            </span>
            <button
              onClick={() => void refreshAll()}
              className="rounded-lg border border-red-500/40 px-2.5 py-1 text-[11px] font-semibold hover:opacity-90"
            >
              Retry
            </button>
          </div>
        </Card>
      ) : null}

      {/* 1. Automatic Charts */}
      {tab === "auto" && (
        <Card className="p-5 space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h2 className="text-base font-semibold theme-text">
                Automatic Chart — {instrument} ({timeframe.toUpperCase()})
              </h2>
              <p className="text-xs theme-muted">
                Generated from recorded market observations and approved shared-cache snapshots.
              </p>
            </div>
            <div className="flex flex-wrap gap-2">
              <button
                onClick={() => void handleGenerateAutoChart(false)}
                className="rounded-lg border theme-border theme-surface-2 px-3 py-1.5 text-xs font-semibold theme-text"
              >
                Render Chart Only
              </button>
              <button
                onClick={() => void handleGenerateAutoChart(true)}
                className="rounded-lg theme-accent-bg px-3 py-1.5 text-xs font-semibold theme-accent"
              >
                Render + Run Vision AI
              </button>
            </div>
          </div>

          {latestAuto ? (
            <div className="space-y-4">
              {latestAuto.data_coverage.status !== "VALID" && (
                <div className="flex items-center gap-2 rounded-xl border border-amber-500/40 bg-amber-500/10 p-3 text-xs theme-warning">
                  <AlertTriangle size={15} />
                  <span>
                    Data Quality: <strong>{latestAuto.data_coverage.status}</strong> — {latestAuto.data_coverage.notes.join(" ")}
                  </span>
                </div>
              )}

              {latestAuto.chart_available ? (
                <div className="overflow-hidden rounded-xl border theme-border bg-[#07111F]">
                  {/* eslint-disable-next-line @next/next/no-img-element */}
                  <img
                    src={`${appConfig.apiBaseUrl}/api/v1/vmi/charts/image/${latestAuto.analysis_id}`}
                    alt={`${instrument} ${timeframe} VMI Chart`}
                    className="w-full h-auto object-contain"
                  />
                </div>
              ) : (
                <div className="rounded-xl border theme-border theme-surface-2 p-6 text-center text-xs theme-muted">
                  No PNG image stored for this record.
                </div>
              )}

              <div className="grid gap-4 md:grid-cols-3">
                <div className="rounded-xl border theme-border theme-surface-2 p-3 text-xs">
                  <div className="theme-subtle">Data Coverage</div>
                  <div className={`mt-1 text-sm font-bold ${statusTone(latestAuto.data_coverage.status)}`}>
                    {latestAuto.data_coverage.status}
                  </div>
                  <div className="mt-1 theme-muted">
                    Candles: {latestAuto.data_coverage.complete_candle_count} complete · Gaps: {latestAuto.data_coverage.missing_interval_count}
                  </div>
                </div>
                <div className="rounded-xl border theme-border theme-surface-2 p-3 text-xs">
                  <div className="theme-subtle">AI Bias &amp; Numerical Check</div>
                  <div className="mt-1 text-sm font-bold theme-text">{latestAuto.bias}</div>
                  <div className={`mt-1 font-semibold ${statusTone(latestAuto.numerical_validation.status)}`}>
                    {latestAuto.numerical_validation.status}
                  </div>
                </div>
                <div className="rounded-xl border theme-border theme-surface-2 p-3 text-xs">
                  <div className="theme-subtle">Timestamps</div>
                  <div className="mt-1 theme-text">Chart: {fmtIst(latestAuto.chart_timestamp_ns)}</div>
                  <div className="mt-1 theme-muted">Analyzed: {fmtIst(latestAuto.analysis_timestamp_ns)}</div>
                </div>
              </div>
            </div>
          ) : (
            <div className="rounded-xl border theme-border theme-surface-2 p-8 text-center text-xs theme-muted">
              No automatic VMI chart generated yet for {instrument} ({timeframe.toUpperCase()}).
            </div>
          )}
        </Card>
      )}

      {/* 2. Manual Upload */}
      {tab === "manual" && (
        <Card className="p-5 space-y-5">
          <div>
            <h2 className="text-base font-semibold theme-text">Manual Chart Screenshot Upload</h2>
            <p className="text-xs theme-muted">
              Upload 1–3 PNG, JPEG, or WEBP screenshots from TradingView or Angel One. Results are marked{" "}
              <strong className="theme-warning">MANUAL_VISUAL</strong> and remain research-only (no live orders or Telegram entry alerts).
            </p>
          </div>

          <form onSubmit={handleManualSubmit} className="grid gap-4 md:grid-cols-2">
            <div className="space-y-3">
              <label className="block text-xs">
                <span className="font-semibold theme-text">Owner / API Bearer Token</span>
                <input
                  type="password"
                  value={authToken}
                  onChange={(e) => setAuthToken(e.target.value)}
                  placeholder="Enter Bearer token"
                  className="mt-1 w-full rounded-lg border theme-border theme-surface-2 px-3 py-2 text-xs theme-text outline-none"
                />
              </label>

              <div className="grid grid-cols-2 gap-3">
                <label className="block text-xs">
                  <span className="font-semibold theme-text">Analysis Type</span>
                  <select
                    value={analysisType}
                    onChange={(e) => setAnalysisType(e.target.value as AnalysisType)}
                    className="mt-1 w-full rounded-lg border theme-border theme-surface-2 px-3 py-2 text-xs theme-text"
                  >
                    <option value="FULL_STRUCTURE">Full Structure</option>
                    <option value="DIVERGENCE">Divergence</option>
                    <option value="BREAKOUT_REVERSAL">Breakout / Reversal</option>
                  </select>
                </label>

                <div className="block text-xs">
                  <span className="font-semibold theme-text">Historical Date &amp; Time (IST, optional)</span>
                  <div className="mt-1 flex gap-1.5">
                    <input
                      type="date"
                      aria-label="Historical Analysis Date"
                      value={chartTimestampIso.slice(0, 10)}
                      onChange={(e) => {
                        const d = e.target.value;
                        const t = chartTimestampIso.length >= 16 ? chartTimestampIso.slice(11, 16) : "15:15";
                        setChartTimestampIso(d ? `${d}T${t}:00+05:30` : "");
                      }}
                      className="w-full rounded-lg border theme-border theme-surface-2 px-2 py-2 text-xs theme-text"
                    />
                    <input
                      type="time"
                      aria-label="Historical Analysis Time"
                      value={chartTimestampIso.length >= 16 ? chartTimestampIso.slice(11, 16) : ""}
                      onChange={(e) => {
                        const t = e.target.value;
                        const d = chartTimestampIso.length >= 10 ? chartTimestampIso.slice(0, 10) : new Date().toISOString().slice(0, 10);
                        setChartTimestampIso(t ? `${d}T${t}:00+05:30` : "");
                      }}
                      className="w-28 rounded-lg border theme-border theme-surface-2 px-2 py-2 text-xs theme-text"
                    />
                  </div>
                </div>
              </div>

              <label className="flex cursor-pointer flex-col items-center justify-center rounded-xl border border-dashed theme-border theme-surface-2 p-5 text-center hover:opacity-90">
                <ImagePlus size={22} className="theme-accent" />
                <span className="mt-2 text-xs font-semibold theme-text">
                  Select up to 3 chart images (PNG / JPEG / WEBP, max 5 MB each)
                </span>
                <input
                  type="file"
                  accept="image/png,image/jpeg,image/webp"
                  multiple
                  onChange={handleFileChange}
                  className="hidden"
                />
              </label>

              <button
                type="submit"
                disabled={uploading}
                className="w-full rounded-xl theme-accent-bg px-4 py-2.5 text-xs font-bold theme-accent disabled:opacity-50"
              >
                {uploading ? "Validating & Analyzing..." : `Analyze ${instrument} (${timeframe.toUpperCase()}) Screenshot`}
              </button>

              {manualError ? (
                <div className="rounded-xl border border-red-500/40 bg-red-500/10 p-3 text-xs theme-danger">
                  {manualError}
                </div>
              ) : null}
            </div>

            <div className="space-y-3">
              <div className="text-xs font-semibold theme-text">Preview ({previews.length}/3)</div>
              {previews.length > 0 ? (
                <div className="grid gap-3">
                  {previews.map((src, idx) => (
                    <div key={src} className="overflow-hidden rounded-xl border theme-border bg-[#07111F] p-2">
                      {/* eslint-disable-next-line @next/next/no-img-element */}
                      <img src={src} alt={`Upload preview ${idx + 1}`} className="max-h-48 w-full object-contain" />
                    </div>
                  ))}
                </div>
              ) : (
                <div className="rounded-xl border theme-border theme-surface-2 p-8 text-center text-xs theme-muted">
                  Selected screenshots will appear here before submission.
                </div>
              )}
            </div>
          </form>

          {manualResult ? (
            <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-2 text-xs">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="font-bold theme-text">
                  {manualResult.source} · {manualResult.instrument} {manualResult.timeframe.toUpperCase()} · Bias: {manualResult.bias}
                </span>
                <span className="rounded-full border theme-border px-2.5 py-0.5 font-semibold theme-warning">
                  {manualResult.numerical_validation.status} (Research-Only)
                </span>
              </div>
              <p className="theme-text">{manualResult.summary}</p>
              <p className="theme-muted">Uncertainty: {manualResult.uncertainty_notes}</p>
            </div>
          ) : null}
        </Card>
      )}

      {/* 3. AI Analysis Results */}
      {tab === "results" && (
        <Card className="p-5 space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <h2 className="text-base font-semibold theme-text">AI Analysis History</h2>
            <div className="flex gap-2">
              {(["ALL", "AUTO_GENERATED", "MANUAL_VISUAL"] as const).map((src) => (
                <button
                  key={src}
                  onClick={() => setSourceFilter(src)}
                  className={`rounded-lg border px-3 py-1 text-[11px] font-semibold ${
                    sourceFilter === src ? "theme-accent-bg theme-accent theme-border" : "theme-surface-2 theme-muted theme-border"
                  }`}
                >
                  {src}
                </button>
              ))}
            </div>
          </div>

          <div className="space-y-3">
            {filteredAnalyses.length === 0 ? (
              <div className="rounded-xl border theme-border theme-surface-2 p-6 text-center text-xs theme-muted">
                No VMI analysis records found for this filter.
              </div>
            ) : (
              filteredAnalyses.map((item) => (
                <div key={item.analysis_id} className="rounded-xl border theme-border theme-surface-2 p-4 space-y-2 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="rounded-md border theme-border px-2 py-0.5 font-bold theme-accent">{item.source}</span>
                      <span className="font-bold theme-text">
                        {item.instrument} · {item.timeframe.toUpperCase()} · {item.bias}
                      </span>
                      <span className={`font-semibold ${statusTone(item.numerical_validation.status)}`}>
                        {item.numerical_validation.status}
                      </span>
                    </div>
                    <span className="theme-muted">{fmtIst(item.analysis_timestamp_ns)}</span>
                  </div>
                  <p className="theme-text">{item.summary}</p>
                  {item.pattern_candidates.length > 0 && (
                    <div className="flex flex-wrap gap-1.5 pt-1">
                      {item.pattern_candidates.map((p, idx) => (
                        <span key={`${p.pattern}-${idx}`} className="rounded-md border theme-border theme-surface px-2 py-0.5 text-[11px] theme-text">
                          {p.pattern} ({p.direction}) · {(p.confidence_score * 100).toFixed(0)}%
                        </span>
                      ))}
                    </div>
                  )}
                  {(item.supporting_evidence.trend_context ||
                    (item.supporting_evidence.support_resistance?.length ?? 0) > 0 ||
                    (item.supporting_evidence.bullish_evidence?.length ?? 0) > 0 ||
                    (item.supporting_evidence.bearish_evidence?.length ?? 0) > 0 ||
                    (item.supporting_evidence.conflicting_evidence?.length ?? 0) > 0) && (
                    <div className="grid gap-2 pt-1 text-[11px] md:grid-cols-2">
                      {item.supporting_evidence.trend_context && (
                        <div className="theme-muted"><span className="font-semibold theme-text">Trend:</span> {item.supporting_evidence.trend_context}</div>
                      )}
                      {(item.supporting_evidence.support_resistance?.length ?? 0) > 0 && (
                        <div className="theme-muted"><span className="font-semibold theme-text">S/R:</span> {item.supporting_evidence.support_resistance?.join("; ")}</div>
                      )}
                      {(item.supporting_evidence.bullish_evidence?.length ?? 0) > 0 && (
                        <div className="theme-success"><span className="font-semibold">Bullish:</span> {item.supporting_evidence.bullish_evidence?.join("; ")}</div>
                      )}
                      {(item.supporting_evidence.bearish_evidence?.length ?? 0) > 0 && (
                        <div className="theme-danger"><span className="font-semibold">Bearish:</span> {item.supporting_evidence.bearish_evidence?.join("; ")}</div>
                      )}
                      {(item.supporting_evidence.conflicting_evidence?.length ?? 0) > 0 && (
                        <div className="theme-warning"><span className="font-semibold">Conflicting:</span> {item.supporting_evidence.conflicting_evidence?.join("; ")}</div>
                      )}
                    </div>
                  )}
                  <div className="text-[11px] theme-muted">
                    Options/PCR:{" "}
                    {item.data_coverage.has_derivatives
                      ? `${String(item.numerical_facts?.pcr_scope ?? item.data_coverage.derivatives_scope)} (PCR=${String(item.numerical_facts?.local_pcr ?? "N/A")}, ATM=${String(item.numerical_facts?.atm_strike ?? "N/A")}, Expiry=${String(item.numerical_facts?.selected_expiry ?? "UNAVAILABLE")})`
                      : `UNAVAILABLE (${item.data_coverage.derivatives_scope})`}
                    {item.numerical_facts?.pdh != null && (
                      <> · Prev Day H/L/C: {String(item.numerical_facts.pdh)} / {String(item.numerical_facts.pdl)} / {String(item.numerical_facts.pdc)}</>
                    )}
                  </div>
                  <div className="text-[11px] theme-muted">
                    Model: {item.provider.provider}/{item.provider.model} ({item.provider.model_version}) · Uncertainty: {item.uncertainty_notes}
                  </div>
                </div>
              ))
            )}
          </div>
        </Card>
      )}

      {/* 4. Manual vs Auto Comparison */}
      {tab === "compare" && (
        <Card className="p-5 space-y-4">
          <h2 className="text-base font-semibold theme-text">
            Manual vs Automatic Comparison — {instrument} ({timeframe.toUpperCase()})
          </h2>
          {compareData ? (
            <div className="space-y-4 text-xs">
              <div className="grid gap-3 md:grid-cols-3">
                <div className="rounded-xl border theme-border theme-surface-2 p-3">
                  <div className="theme-subtle">Both Modes Available</div>
                  <div className="mt-1 text-sm font-bold theme-text">
                    {compareData.comparison.both_available ? "YES" : "NO"}
                  </div>
                </div>
                <div className="rounded-xl border theme-border theme-surface-2 p-3">
                  <div className="theme-subtle">Bias Alignment</div>
                  <div className="mt-1 text-sm font-bold theme-text">
                    {compareData.comparison.bias_aligned === null
                      ? "N/A"
                      : compareData.comparison.bias_aligned
                        ? "ALIGNED"
                        : "DIVERGENT"}
                  </div>
                </div>
                <div className="rounded-xl border theme-border theme-surface-2 p-3">
                  <div className="theme-subtle">Shared Patterns</div>
                  <div className="mt-1 font-semibold theme-text">
                    {compareData.comparison.shared_patterns.join(", ") || "None"}
                  </div>
                </div>
              </div>

              <div className="grid gap-4 md:grid-cols-2">
                <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-2">
                  <div className="font-bold theme-accent">Latest AUTO_GENERATED</div>
                  {compareData.auto ? (
                    <>
                      <div className="font-semibold theme-text">Bias: {compareData.auto.bias} ({compareData.auto.numerical_validation.status})</div>
                      <p className="theme-muted">{compareData.auto.summary}</p>
                    </>
                  ) : (
                    <p className="theme-muted">No automatic analysis available.</p>
                  )}
                </div>
                <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-2">
                  <div className="font-bold theme-warning">Latest MANUAL_VISUAL (Research-Only)</div>
                  {compareData.manual ? (
                    <>
                      <div className="font-semibold theme-text">Bias: {compareData.manual.bias} ({compareData.manual.numerical_validation.status})</div>
                      <p className="theme-muted">{compareData.manual.summary}</p>
                    </>
                  ) : (
                    <p className="theme-muted">No manual analysis uploaded.</p>
                  )}
                </div>
              </div>
            </div>
          ) : (
            <div className="text-xs theme-muted">Loading comparison...</div>
          )}
        </Card>
      )}

      {/* 5. Data Quality & Provider Health */}
      {tab === "health" && (
        <Card className="p-5 space-y-4">
          <h2 className="text-base font-semibold theme-text">VMI Isolation, Data Quality &amp; Provider Health</h2>
          {statusData ? (
            <div className="grid gap-4 md:grid-cols-3 text-xs">
              <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-1.5">
                <div className="font-bold theme-text flex items-center gap-2">
                  <StatusDot live={statusData.enabled} /> Worker &amp; Safety Flags
                </div>
                <div className="theme-muted">Auto Shadow Mode: {String(statusData.auto_shadow_mode)}</div>
                <div className="theme-muted">AI Scanner Influence: {String(statusData.ai_scanner_influence_enabled)}</div>
                <div className="theme-muted">Auto Trading: {String(statusData.auto_trading_enabled)}</div>
                <div className="theme-muted">Queue: {statusData.auto_queue_depth}/{statusData.auto_queue_max} (dropped: {statusData.dropped_auto_jobs})</div>
              </div>
              <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-1.5">
                <div className="font-bold theme-text">System Resource Guard</div>
                <div className="theme-muted">CPUs: {statusData.system_pressure.cpu_count} · Load 1m: {statusData.system_pressure.load_1m}</div>
                <div className="theme-muted">Free RAM: {statusData.system_pressure.mem_available_mb ?? "N/A"} MB</div>
                <div className="theme-muted">Pressure Skips: {statusData.skipped_under_pressure}</div>
                <div className={statusData.system_pressure.under_pressure ? "theme-danger font-semibold" : "theme-success font-semibold"}>
                  {statusData.system_pressure.under_pressure ? "UNDER PRESSURE (Auto VMI Paused)" : "HEALTHY"}
                </div>
              </div>
              <div className="rounded-xl border theme-border theme-surface-2 p-4 space-y-1.5">
                <div className="font-bold theme-text">Vision Provider &amp; Snapshot</div>
                <div className="theme-muted">Primary: {statusData.provider_health?.primary_provider ?? "gemini"} ({statusData.provider_health?.primary_model ?? "N/A"})</div>
                <div className={`font-semibold ${statusData.provider_health?.api_key_configured ? "theme-success" : "theme-danger"}`}>
                  Gemini API Key: {statusData.provider_health?.api_key_configured ? "CONFIGURED" : "NOT SET (UNAVAILABLE)"}
                </div>
                <div className={`font-semibold ${statusTone(statusData.provider_health?.circuit_breaker?.state ?? "UNKNOWN")}`}>
                  Circuit Breaker: {statusData.provider_health?.circuit_breaker?.state ?? "UNKNOWN"}
                </div>
                <div className="theme-muted">
                  Quota: {statusData.provider_health?.quota?.rpm_used ?? 0}/{statusData.provider_health?.quota?.rpm_limit ?? 0} RPM ·{" "}
                  {statusData.provider_health?.quota?.rpd_used ?? 0}/{statusData.provider_health?.quota?.rpd_limit ?? 0} RPD
                </div>
                <div className="theme-muted">
                  Snapshot: {statusData.snapshot_metrics?.last_status ?? statusData.snapshot_status ?? "UNKNOWN"} · Age:{" "}
                  {statusData.snapshot_metrics?.snapshot_age_seconds != null ? `${statusData.snapshot_metrics.snapshot_age_seconds}s` : "N/A"} · Rows:{" "}
                  {statusData.snapshot_metrics?.row_count ?? 0}
                </div>
                {statusData.snapshot_metrics?.last_success_ns ? (
                  <div className="theme-muted">
                    Last Snapshot: {fmtIst(statusData.snapshot_metrics.last_success_ns)}
                  </div>
                ) : null}
              </div>
            </div>
          ) : (
            <div className="text-xs theme-muted">Loading provider health...</div>
          )}
        </Card>
      )}
    </div>
  );
}
