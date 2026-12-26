"use client";

import { useEffect, useRef, useState } from "react";
import { Activity, Bell, Clock3, Database, Gauge, Radio, TriangleAlert, TrendingDown, TrendingUp, LayoutDashboard } from "lucide-react";
import Link from "next/link";
import { Card, PageTitle } from "@/components/ui";
import { appConfig, getDashboardWsUrl } from "@/lib/config";

import { sampleAge, expired, validNumber, quoteHealth, groupHealth, socketHealth, dashboardSampleTime, acceptDashboardSample, canApplyRecovery, commonSocketStatus, socketDeliveryHealth } from "@/lib/dashboard-health";

const markets = ["NIFTY", "BANKNIFTY"];

export default function HomePage() {
  const [apiStatus, setApiStatus] = useState<"checking" | "connected" | "degraded" | "error">("checking");
  const [apiDetail, setApiDetail] = useState("Waiting for health response");
  const [wsStatus, setWsStatus] = useState<"connecting" | "connected" | "error">("connecting");
  const [indexLtps, setIndexLtps] = useState<Record<string, { ltp: number | null; previousClose: number | null; changePercent: number | null; status: string; age: number | null }>>({});
  const [marketSession, setMarketSession] = useState<"OPEN" | "CLOSED" | "UNKNOWN">("UNKNOWN");
  const [feedMarketSession, setFeedMarketSession] = useState<"OPEN" | "CLOSED" | "UNKNOWN">("UNKNOWN");
  const [feedHealthCheckedAt, setFeedHealthCheckedAt] = useState<string | null>(null);
  const [marketCheckedAt, setMarketCheckedAt] = useState<string | null>(null);
  const [marketOverviewError, setMarketOverviewError] = useState(false);
  const [ivHealth, setIvHealth] = useState<any>(null);
  const [runtimeFetchFailed, setRuntimeFetchFailed] = useState(false);
  const [runtimeLastSuccessAt, setRuntimeLastSuccessAt] = useState<number | null>(null);
  const [lastDashboardMessageAt, setLastDashboardMessageAt] = useState<number | null>(null);
  const [operationsSource, setOperationsSource] = useState<"push" | "rest" | null>(null);
  const [feedStatus, setFeedStatus] = useState<"checking" | "live" | "stale" | "no-data" | "closed" | "error">("checking");
  const [feedAge, setFeedAge] = useState<number | null>(null);
  const [feedClockNow, setFeedClockNow] = useState(() => Date.now());
  const [exchangeTickSamples, setExchangeTickSamples] = useState<Record<string, { timestampNs: number | null; ageSeconds: number | null; sampledAtMs: number }>>({});
  const [runtime, setRuntime] = useState<{ticks: number; runtimeStartedAt: number | null; activeInstruments: number; socketGroups: number; connectedGroups: number; connectedGroupNames: string[]; requiredSocketGroups: string[]; requiredSocketGroupCount: number | null; missingSocketGroups: string[]; disconnectedGroups: string[]; maxSocketSessions: number; lastConnectFailure: any; lastSocketFailure: any; retiredTransportCount: number; brokerCooldownRemaining: number; failureRecoveryGroups: string[]; transportCloseTimedOutGroups: string[]; socketHealthByGroup: Record<string, any>; consumers: string[]; deliveryErrors: number; normalizerErrors: number; runners: Record<string, {running: boolean; detail: string; updates: number; payloads: number; instruments: number}>}>({ticks: 0, runtimeStartedAt: null, activeInstruments: 0, socketGroups: 0, connectedGroups: 0, connectedGroupNames: [], requiredSocketGroups: [], requiredSocketGroupCount: null, missingSocketGroups: [], disconnectedGroups: [], maxSocketSessions: 3, lastConnectFailure: null, lastSocketFailure: null, retiredTransportCount: 0, brokerCooldownRemaining: 0, failureRecoveryGroups: [], transportCloseTimedOutGroups: [], socketHealthByGroup: {}, consumers: [], deliveryErrors: 0, normalizerErrors: 0, runners: {}});
  const healthFailureCountRef = useRef(0);
  const lastReadinessCheckAtRef = useRef(0);
  const lastDashboardServerSnapshotTimeRef = useRef<number | null>(null);
  const sharedRunnerTickSampleRef = useRef<{ accepted: number; sampledAt: number } | null>(null);
  const [sharedRunnerTickActivity, setSharedRunnerTickActivity] = useState<{ total: number; delta: number | null; perSecond: number | null }>({ total: 0, delta: null, perSecond: null });
  const [runtimeServerTimestamp, setRuntimeServerTimestamp] = useState<string | null>(null);
  const [sharedRunner, setSharedRunner] = useState<any>(null);
  const [sharedRunnerLastSuccessAt, setSharedRunnerLastSuccessAt] = useState<number | null>(null);
  const [sharedRunnerFetchFailed, setSharedRunnerFetchFailed] = useState(false);
  const [diagnosticErrors, setDiagnosticErrors] = useState<any[]>([]);
  const [diagnosticCount, setDiagnosticCount] = useState(0);
  const [diagnosticsLastSuccessAt, setDiagnosticsLastSuccessAt] = useState<number | null>(null);
  const [diagnosticsFetchFailed, setDiagnosticsFetchFailed] = useState(false);
  const [diagnosticsApiReachable, setDiagnosticsApiReachable] = useState<boolean | null>(null);
  const [dismissedAlertIds, setDismissedAlertIds] = useState<string[]>([]);

  useEffect(() => {
    let cancelled = false;
    let timer: number | undefined;
    const base = appConfig.apiBaseUrl.replace(/\/$/, "");
    const checkServer = async () => {
      // Liveness and database readiness are different signals. A busy database
      // must not make a running API process look offline in the dashboard.
      let processReachable = false;
      try {
        const liveResponse = await fetch(base + "/health/live", {
          cache: "no-store",
          signal: AbortSignal.timeout(2500),
        });
        if (!liveResponse.ok) throw new Error("liveness HTTP " + liveResponse.status);
        const liveBody = await liveResponse.json();
        if (liveBody?.status !== "ok") throw new Error("invalid liveness response");
        processReachable = true;
        // If liveness recovered after the UI declared the API unreachable,
        // force a fresh readiness sample now. Otherwise the 30-second
        // readiness throttle can leave the red UNREACHABLE state stuck even
        // though /health/live is responding again.
        const recoveredAfterFailures = healthFailureCountRef.current > 0;
        healthFailureCountRef.current = 0;
        if (recoveredAfterFailures) {
          lastReadinessCheckAtRef.current = 0;
        }
      } catch (error) {
        healthFailureCountRef.current += 1;
        if (!cancelled) {
          const failures = healthFailureCountRef.current;
          if (failures >= 3) {
            setApiStatus("error");
            setApiDetail("API process liveness probe failed after 3 consecutive attempts: " +
              (error instanceof DOMException && (error.name === "TimeoutError" || error.name === "AbortError")
                ? "process probe timed out after 2.5 seconds"
                : "network/HTTP failure"));
          } else {
            setApiStatus("degraded");
            setApiDetail("API process probe missed (" + failures + "/3); retrying");
          }
        }
      }

      // Readiness performs a real database checkout/SELECT 1. Keep the
      // process liveness signal frequent, but do not turn the dashboard into
      // a five-second database load generator. The last readiness result stays
      // visible between samples; a new DB probe runs at most every 30 seconds.
      if (processReachable && Date.now() - lastReadinessCheckAtRef.current >= 30000) {
        lastReadinessCheckAtRef.current = Date.now();
        try {
          const readyResponse = await fetch(base + "/health", {
            cache: "no-store",
            signal: AbortSignal.timeout(2000),
          });
          let readyBody: any = {};
          try { readyBody = await readyResponse.json(); } catch { /* retain HTTP status as diagnostic */ }
          const ready = readyResponse.ok &&
            readyBody?.status === "ok" &&
            String(readyBody?.database ?? "").toLowerCase() === "connected";
          const pool = readyBody?.database_pool;
          const poolSummary = pool && typeof pool === "object"
            ? " • DB pool " +
              (Number.isFinite(pool.checkedout) ? String(pool.checkedout) : "?") + "/" +
              (Number.isFinite(pool.capacity) ? String(pool.capacity) : "unbounded/unknown") +
              " checked out • long-held " +
              (Number.isFinite(pool.long_checkout_count) ? String(pool.long_checkout_count) : "?") +
              " • oldest " +
              (Number.isFinite(pool.oldest_checkout_seconds) ? Number(pool.oldest_checkout_seconds).toFixed(1) + "s" : "—")
            : "";
          if (!cancelled) {
            setApiStatus(ready ? "connected" : "degraded");
            setApiDetail(ready
              ? "API process and database readiness healthy" + poolSummary
              : "API process reachable; database readiness degraded (" +
                String(readyBody?.database_error_class ?? readyBody?.database ?? ("HTTP " + readyResponse.status)) + ")" + poolSummary);
          }
        } catch (error) {
          if (!cancelled) {
            setApiStatus("degraded");
            setApiDetail("API process reachable; database readiness probe " +
              (error instanceof DOMException && (error.name === "TimeoutError" || error.name === "AbortError")
                ? "timed out after 2 seconds"
                : "could not be confirmed"));
          }
        }
      }
      // Schedule after both probes settle; never overlap health requests.
      if (!cancelled) timer = window.setTimeout(() => { void checkServer(); }, 5000);
    };
    void checkServer();
    return () => {
      cancelled = true;
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, []);

  useEffect(() => {
    const timer = window.setInterval(() => setFeedClockNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    let cancelled = false;
    let socket: WebSocket | null = null;
    let retryTimer: number | undefined;
    let connectionTimer: number | undefined;
    let watchdog: number | undefined;
    let recoveryTimer: number | undefined;
    let recoveryDelayMs = 2500;
    let retryMs = 1000;
    let lastFrameAt = 0;
    let lastUsablePushAt = 0;
    let lastOperationsAt: number | null = null;
    let pushLive = false;
    let epoch = 0;
    let recoveryAbort: AbortController | null = null;

    const markUnconfirmed = () => {
      setRuntimeFetchFailed(true);
      setSharedRunnerFetchFailed(true);
      setMarketOverviewError(true);
      setFeedStatus("error");
    };
    const applyOperations = (body: any, sampledAt: number, source: "push" | "rest") => {
      setOperationsSource(source);
      const overview = body.overview;
      const shared = body.shared_runner;
      const feed = shared?.lifecycle?.shared_websocket ?? {};
      const session = overview.market_session;
      setMarketSession(session);
      setFeedMarketSession(session);
      setMarketCheckedAt(body.checked_at);
      setFeedHealthCheckedAt(body.checked_at);
      setMarketOverviewError(false);
      const next: Record<string, {ltp: number | null; previousClose: number | null; changePercent: number | null; status: string; age: number | null}> = {};
      for (const row of overview.indices) {
        if (!markets.includes(row?.symbol)) continue;
        const ltp = validNumber(row.ltp);
        const previousClose = validNumber(row.close);
        next[row.symbol] = {ltp, previousClose, changePercent: ltp != null && previousClose != null && previousClose > 0 ? (ltp - previousClose) / previousClose * 100 : null, status: String(row.status ?? "NO_DATA"), age: validNumber(row.quote_cache_age_seconds)};
      }
      setIndexLtps(next);
      const runtimeFeed = body.runtime_feed;
      setFeedAge(validNumber(runtimeFeed.age_seconds));
      setFeedStatus(session === "CLOSED" ? "closed" : runtimeFeed.status === "LIVE" ? "live" : runtimeFeed.status === "STALE" ? "stale" : "no-data");
      const samples: Record<string, { timestampNs: number | null; ageSeconds: number | null; sampledAtMs: number }> = {};
      for (const exchange of ["NSE", "NFO"]) {
        const item = runtimeFeed.exchange_freshness?.[exchange];
        samples[exchange] = {timestampNs: validNumber(item?.latest_tick_timestamp_ns), ageSeconds: validNumber(item?.age_seconds), sampledAtMs: sampledAt};
      }
      setExchangeTickSamples(samples);
      setRuntimeServerTimestamp(body.checked_at);
      setRuntimeLastSuccessAt(sampledAt);
      setRuntimeFetchFailed(false);
      setIvHealth(body.iv_runner);
        setRuntime({
          ticks: Number(feed.ticks_received ?? 0),
          runtimeStartedAt: feed.runtime_started_at == null ? null : Number(feed.runtime_started_at),
          activeInstruments: Number(feed.active_instruments ?? 0),
          socketGroups: Number(feed.socket_groups ?? 0),
          connectedGroups: Array.isArray(feed.connected_groups) ? feed.connected_groups.length : 0,
          connectedGroupNames: Array.isArray(feed.connected_groups) ? feed.connected_groups : [],
          requiredSocketGroups: Array.isArray(feed.required_socket_groups) ? feed.required_socket_groups : [],
          requiredSocketGroupCount: Number.isFinite(Number(feed.required_socket_group_count)) ? Number(feed.required_socket_group_count) : null,
          missingSocketGroups: Array.isArray(feed.missing_socket_groups) ? feed.missing_socket_groups : [],
          disconnectedGroups: Array.isArray(feed.disconnected_groups) ? feed.disconnected_groups : [],
          lastConnectFailure: feed.last_connect_failure ?? null,
          lastSocketFailure: feed.last_socket_failure ?? null,
          retiredTransportCount: Number(feed.retired_transport_count ?? 0),
          brokerCooldownRemaining: Number(feed.broker_cooldown_remaining_seconds ?? 0),
          failureRecoveryGroups: Array.isArray(feed.failure_recovery_groups) ? feed.failure_recovery_groups : [],
          transportCloseTimedOutGroups: Array.isArray(feed.transport_close_timed_out_groups) ? feed.transport_close_timed_out_groups : [],
          socketHealthByGroup: feed.socket_health_by_group && typeof feed.socket_health_by_group === "object" ? feed.socket_health_by_group : {},
          maxSocketSessions: Number(feed.max_socket_sessions ?? 3),
          consumers: Array.isArray(feed.consumers) ? feed.consumers : [],
          deliveryErrors: Number(feed.delivery_errors ?? 0),
          normalizerErrors: Number(feed.normalizer_errors ?? 0),
          runners: {},
        });
      const accepted = validNumber(shared?.state?.accepted_ticks);
      const previous = sharedRunnerTickSampleRef.current;
      if (accepted != null) {
        const elapsed = previous && sampledAt > previous.sampledAt ? (sampledAt - previous.sampledAt) / 1000 : null;
        const delta = previous && elapsed != null && accepted >= previous.accepted ? accepted - previous.accepted : null;
        setSharedRunnerTickActivity({total: accepted, delta, perSecond: delta != null && elapsed != null ? delta / elapsed : null});
        sharedRunnerTickSampleRef.current = {accepted, sampledAt};
      }
      setSharedRunner(shared);
      setSharedRunnerLastSuccessAt(sampledAt);
      setSharedRunnerFetchFailed(false);
      lastOperationsAt = sampledAt;
    };

    // Keep one lightweight consolidated fallback active until valid push resumes.
    // Never overlap REST requests; failures back off and never extend source age.
    const scheduleRecovery = (delay: number) => {
      if (cancelled || pushLive || recoveryAbort || recoveryTimer !== undefined) return;
      recoveryTimer = window.setTimeout(() => {
        recoveryTimer = undefined;
        void recover();
      }, delay);
    };
    const recover = async () => {
      if (cancelled || pushLive || recoveryAbort) return;
      const startedEpoch = epoch;
      const controller = new AbortController();
      recoveryAbort = controller;
      let usable = false;
      const timeout = window.setTimeout(() => controller.abort(), 4500);
      try {
        const response = await fetch(appConfig.apiBaseUrl.replace(/\/$/, "") + "/api/v1/dashboard/operations", {cache:"no-store", signal:controller.signal});
        if (!response.ok) throw new Error("Recovery unavailable");
        const body = await response.json();
        if (cancelled || !canApplyRecovery(startedEpoch, epoch, pushLive)) return;
        const sampledAt = dashboardSampleTime(body, Date.now());
        if (sampledAt == null || (lastOperationsAt != null && sampledAt < lastOperationsAt)) throw new Error("Recovery sample invalid or older");
        usable = true;
        if (acceptDashboardSample(sampledAt, lastOperationsAt)) applyOperations(body, sampledAt, "rest");
        else setOperationsSource("rest"); // Same cached sample never renews source time or counters.
      } catch {
        if (!cancelled && canApplyRecovery(startedEpoch, epoch, pushLive) && expired(sampleAge(Date.now(), lastOperationsAt), 6)) markUnconfirmed();
      } finally {
        window.clearTimeout(timeout);
        if (recoveryAbort === controller) recoveryAbort = null;
        if (!cancelled && !pushLive) {
          // A new outage may start while the previous recovery is aborting.
          // Fence that old result but still arrange the new outage's retry.
          if (startedEpoch !== epoch) recoveryDelayMs = 2500;
          else recoveryDelayMs = usable ? 2500 : Math.min(15000, recoveryDelayMs * 2);
          scheduleRecovery(recoveryDelayMs);
        }
      }
    };
    const outage = () => {
      if (pushLive) {
        pushLive = false;
        epoch++;
        recoveryDelayMs = 2500;
      }
      if (expired(sampleAge(Date.now(), lastOperationsAt), 6)) markUnconfirmed();
      scheduleRecovery(0);
    };
    const connect = () => {
      if (cancelled) return;
      setWsStatus("connecting");
      try {
        socket = new WebSocket(getDashboardWsUrl() + "/ws/dashboard");
      } catch {
        setWsStatus("error");
        outage();
        retryTimer = window.setTimeout(connect, retryMs);
        retryMs = Math.min(15000, retryMs * 2);
        return;
      }
      const current = socket;
      connectionTimer = window.setTimeout(() => current.close(), 12000);
      current.onopen = () => {
        if (cancelled || current !== socket) return;
        window.clearTimeout(connectionTimer);
        lastFrameAt = Date.now();
        lastDashboardServerSnapshotTimeRef.current = null;
        watchdog = window.setInterval(() => {
          if (cancelled || current !== socket) return;
          if (pushLive && Date.now() - lastUsablePushAt > 4000) {
            setWsStatus("error");
            outage();
          }
          if (Date.now() - lastFrameAt > 15000) current.close();
        }, 1000);
      };
      current.onmessage = event => {
        if (cancelled || current !== socket) return;
        try {
          const message = JSON.parse(event.data);
          if (message?.type !== "dashboard_snapshot") return;
          const now = Date.now();
          const frameTime = Date.parse(message.timestamp);
          if (!Number.isFinite(frameTime) || frameTime > now + 5000 || now - frameTime > 15000 ||
              (lastDashboardServerSnapshotTimeRef.current != null && frameTime <= lastDashboardServerSnapshotTimeRef.current)) return;
          lastDashboardServerSnapshotTimeRef.current = frameTime;
          lastFrameAt = now;
          const sampleTime = dashboardSampleTime(message.operations, now);
          if (sampleTime == null) {
            setWsStatus("error");
            outage();
            return;
          }
          if (lastOperationsAt != null && sampleTime < lastOperationsAt) return;
          // Same cached sample can acknowledge transport but cannot reset quote age or counters.
          pushLive = true;
          lastUsablePushAt = now;
          setLastDashboardMessageAt(now);
          epoch++;
          recoveryDelayMs = 2500;
          window.clearTimeout(recoveryTimer);
          recoveryTimer = undefined;
          recoveryAbort?.abort();
          retryMs = 1000;
          setWsStatus("connected");
          if (acceptDashboardSample(sampleTime, lastOperationsAt)) applyOperations(message.operations, sampleTime, "push");
          else setOperationsSource("push");
        } catch { /* malformed frames do not refresh the watchdog */ }
      };
      current.onerror = () => { if (!cancelled && socket === current) current.close(); };
      current.onclose = () => {
        if (current !== socket) return;
        window.clearTimeout(connectionTimer);
        window.clearInterval(watchdog);
        if (cancelled) return;
        setWsStatus("error");
        outage();
        retryTimer = window.setTimeout(connect, retryMs);
        retryMs = Math.min(15000, retryMs * 2);
      };
    };
    connect();
    scheduleRecovery(2500);
    return () => {
      cancelled = true;
      epoch++;
      recoveryAbort?.abort();
      window.clearTimeout(recoveryTimer);
      window.clearTimeout(retryTimer);
      window.clearTimeout(connectionTimer);
      window.clearInterval(watchdog);
      socket?.close();
    };
  }, []);

  useEffect(() => {
    let cancelled = false;
    let timer: number | undefined;
    const loadDiagnosticErrors = async () => {
      try {
        const response = await fetch("/server-diagnostics/api/errors?limit=100", {
          cache: "no-store",
          signal: AbortSignal.timeout(2500),
          headers: { Accept: "application/json" },
        });
        if (!response.ok) throw new Error("independent diagnostics collector unavailable");
        const body = await response.json();
        if (!body || typeof body !== "object" || !Array.isArray(body.errors)) throw new Error("diagnostics schema incomplete");
        if (!cancelled) {
          setDiagnosticsLastSuccessAt(Date.now());
          setDiagnosticsFetchFailed(false);
          setDiagnosticsApiReachable(body.api_process_reachable === true);
          setDiagnosticErrors(body.errors);
          setDiagnosticCount(Number.isFinite(Number(body.count)) ? Number(body.count) : body.errors.length);
        }
      } catch {
        if (!cancelled) setDiagnosticsFetchFailed(true);
        // Keep last successful server events when either the API or collector route is unavailable.
      } finally {
        if (!cancelled) timer = window.setTimeout(() => { void loadDiagnosticErrors(); }, 15000);
      }
    };
    void loadDiagnosticErrors();
    return () => { cancelled = true; if (timer !== undefined) window.clearTimeout(timer); };
  }, []);

  const feedSampleAgeSeconds = sampleAge(Date.now(), feedHealthCheckedAt == null ? null : Date.parse(feedHealthCheckedAt));
  const calculatedFeedAge = feedAge == null || feedSampleAgeSeconds == null || !Number.isFinite(feedSampleAgeSeconds) || feedSampleAgeSeconds < 0 || !Number.isFinite(feedAge) || feedAge < 0 ? null : feedAge + feedSampleAgeSeconds;
  const effectiveFeedAge = calculatedFeedAge != null && Number.isFinite(calculatedFeedAge) ? calculatedFeedAge : null;
  // Age the last feed-health sample between polls; invalid/future sample times are never considered fresh.
  const effectiveFeedStatus = expired(feedSampleAgeSeconds, 6) ? "error" : feedStatus === "live" && (effectiveFeedAge == null || effectiveFeedAge > 5) ? "stale" : feedStatus;
  const feedLabel = effectiveFeedStatus === "live" ? "LIVE" : effectiveFeedStatus === "stale" ? "STALE" : effectiveFeedStatus === "no-data" ? "NO DATA" : effectiveFeedStatus === "closed" ? "MARKET CLOSED" : effectiveFeedStatus === "error" ? "HEALTH UNAVAILABLE" : "CHECKING";
  const feedAgeLabel = effectiveFeedAge == null ? "Not available" : effectiveFeedAge >= 3600 ? `${Math.floor(effectiveFeedAge / 3600)}h ${Math.floor((effectiveFeedAge % 3600) / 60)}m` : effectiveFeedAge >= 60 ? `${Math.floor(effectiveFeedAge / 60)}m ${Math.floor(effectiveFeedAge % 60)}s` : `${effectiveFeedAge.toFixed(1)}s`;
  const dashboardMessageAge = lastDashboardMessageAt == null ? null : Math.max(0, (Date.now() - lastDashboardMessageAt) / 1000);
  const runtimeUnknown = runtimeFetchFailed || expired(sampleAge(Date.now(), runtimeLastSuccessAt), 6);
  const browserStreamLabel = wsStatus === "connected" && operationsSource === "push" && !runtimeUnknown && dashboardMessageAge != null && dashboardMessageAge <= 6 ? "PUSH LIVE" : operationsSource === "rest" && !runtimeUnknown ? "REST FALLBACK" : !runtimeUnknown ? "RECONNECTING • LAST SAMPLE" : wsStatus === "connecting" ? "CONNECTING" : "UNCONFIRMED";
  const commonSocketState = runtimeUnknown ? "UNKNOWN" : commonSocketStatus(sharedRunner?.lifecycle?.shared_websocket);
  const connectedRequiredGroupCount = runtime.requiredSocketGroups.filter((group) => runtime.connectedGroupNames.includes(group)).length;
  const overviewAge = sampleAge(Date.now(), marketCheckedAt == null ? null : Date.parse(marketCheckedAt));
  const overviewCurrent = !marketOverviewError && !expired(overviewAge, 6);
  const feedSessionCurrent = feedStatus !== "error" && !expired(feedSampleAgeSeconds, 6);
  const effectiveMarketSession = overviewCurrent && marketSession !== "UNKNOWN" ? marketSession : feedSessionCurrent ? feedMarketSession : "UNKNOWN";
  const liveFeedAlerts = diagnosticErrors.filter((e) => {
    const eventTime = new Date(e.time).getTime();
    const id = String(e.id ?? "");
    return id && !dismissedAlertIds.includes(id) && Number.isFinite(eventTime) && Date.now() - eventTime >= 0 && Date.now() - eventTime <= 120000 && /bid.?ask|quote.?missing|missing.?quote|cooldown|429|connection limit/i.test(String(e.message ?? "") + " " + String(e.error_type ?? "") + " " + String(e.component ?? ""));
  }).slice(0, 3);
  const liveFeedAlertKey = liveFeedAlerts.map((e) => String(e.id)).join("|");
  useEffect(() => {
    if (!liveFeedAlertKey) return;
    const ids = liveFeedAlertKey.split("|");
    const timer = window.setTimeout(() => setDismissedAlertIds((current) => Array.from(new Set([...current, ...ids])).slice(-100)), 8000);
    return () => window.clearTimeout(timer);
  }, [liveFeedAlertKey]);

  const sharedLifecycle = sharedRunner?.lifecycle ?? {};
  const sharedWebSocket = sharedLifecycle?.shared_websocket ?? {};
  const socketHealthByGroup = sharedWebSocket?.socket_health_by_group ?? {};
  const socketRoster = Array.isArray(sharedWebSocket?.subscription_roster) ? sharedWebSocket.subscription_roster : [];
  const requiredSocketIds: string[] = Array.isArray(sharedWebSocket?.required_socket_groups) ? sharedWebSocket.required_socket_groups.map(String) : [];
  const actualSocketIds = Object.keys(socketHealthByGroup);
  const sharedSocketIds = Array.from(new Set([...requiredSocketIds, ...actualSocketIds])).sort().slice(0, 3);
  const sharedSocketCards = Array.from({ length: 3 }, (_, index) => {
    const group = sharedSocketIds[index] ?? null;
    const health = group ? socketHealthByGroup[group] ?? null : null;
    const subscriptions = group ? socketRoster.filter((item: any) => String(item.socket_group) === group) : [];
    const consumers: string[] = group && Array.isArray(sharedWebSocket?.subscription_consumers_by_group?.[group]) ? sharedWebSocket.subscription_consumers_by_group[group] : Array.from(new Set<string>(subscriptions.flatMap((item: any) => Array.isArray(item.consumer) ? item.consumer : [])));
    const connected = health?.connected === true && health?.stopping !== true;
    const heartbeat = health?.heartbeat_state ? String(health.heartbeat_state).toUpperCase() : "UNKNOWN";
    const subscriptionRejections = Number(health?.subscription_rejection_count ?? 0);
    const subscriptionResponse = health?.subscription_response_state ? String(health.subscription_response_state).toUpperCase() : "UNKNOWN";
    const transportThreadAlive = health?.transport_thread_alive == null ? null : health.transport_thread_alive === true;
    const heartbeatDegraded = /STALE|TIMEOUT|FAILED|ERROR|DEGRADED|UNHEALTHY|NO_PONG/.test(heartbeat) || health?.transport_close_timed_out === true;
    const subscriptionDegraded = subscriptionRejections > 0 || health?.initial_subscribe_success === false || subscriptionResponse === "REJECTED";
    const status = sharedRunnerFetchFailed || expired(sampleAge(Date.now(), sharedRunnerLastSuccessAt), 6) ? "HEALTH UNKNOWN" : !group ? "NOT ASSIGNED" : socketHealth(health);
    const progress = group ? sharedWebSocket?.socket_delivery_progress_by_group?.[group] : null;
    const progressSampleAge = sampleAge(Date.now(), sharedRunnerLastSuccessAt);
    const deliveryStatus = status === "CONNECTED" ? socketDeliveryHealth(effectiveMarketSession, progress, progressSampleAge) : "DELIVERY UNCONFIRMED";
    const deliveryAge = status === "CONNECTED" && validNumber(progress?.callback_delivery_age_seconds) != null && progressSampleAge != null ? progress.callback_delivery_age_seconds + progressSampleAge : null;
    return { label: "SOCKET " + (index + 1), group: group ?? "No required group", status, deliveryStatus, deliveryAge, heartbeat, subscriptionResponse, transportThreadAlive, pongAge: health?.last_pong_age_seconds != null && Number.isFinite(Number(health.last_pong_age_seconds)) ? Number(health.last_pong_age_seconds) : null, reconnects: Number(health?.reconnect_count ?? 0), errors: Number(health?.error_count ?? 0), subscriptionRejections, subscriptions: group ? validNumber(sharedWebSocket?.subscription_counts_by_group?.[group]) : null, consumers: consumers.slice(0, 3).join(" • ") || "No active consumer roster" };
  });
  const sharedRunnerEnabled = sharedRunner?.enabled === true;
  const sharedRunnerReady = sharedRunner?.live_data_ready === true;
  const sharedRunnerReadiness = sharedRunner?.readiness ?? {};
  const coreMarketDataReady = sharedRunner?.core_market_data_ready === true || sharedRunnerReadiness?.core_market_data_ready === true;
  const optionQuoteCoverage = sharedRunner?.option_quote_coverage ?? sharedRunnerReadiness?.option_quote_coverage ?? null;
  const optionQuoteTotal = optionQuoteCoverage?.total != null && Number.isFinite(Number(optionQuoteCoverage.total)) ? Number(optionQuoteCoverage.total) : null;
  const optionCoverageKnown = optionQuoteTotal != null;
  const readinessReason = String(sharedRunner?.readiness_reason ?? sharedRunnerReadiness?.readiness_reason ?? "UNKNOWN");
  const optionCoverageLabel = optionCoverageKnown && !runtimeUnknown
    ? String(optionQuoteCoverage?.fresh ?? "?") + "/" + optionQuoteTotal!.toLocaleString("en-IN") + " fresh at sample"
    : "option universe count unavailable";
  const sharedRunnerUnavailable = !sharedRunner || sharedRunner.state === "UNAVAILABLE" || sharedRunner.state === "NOT_INITIALIZED";
  const sharedRunnerSampleAge = sampleAge(Date.now(), sharedRunnerLastSuccessAt);
  const sharedRunnerSampleUnavailable = sharedRunnerFetchFailed || expired(sharedRunnerSampleAge, 6);
  const coreFreshNow = ["NIFTY:index", "BANKNIFTY:index", "NIFTY:future", "BANKNIFTY:future"].every(key => {
    const age = validNumber(sharedRunner?.feed_health_by_group?.[key]?.max_age_seconds);
    return age != null && sharedRunnerSampleAge != null && age + sharedRunnerSampleAge <= (validNumber(sharedRunner?.state?.max_age_seconds) ?? 5);
  });
  const feedOperational = !sharedRunnerSampleUnavailable && sharedRunnerEnabled && coreFreshNow && sharedRunnerReadiness?.core_market_data_fresh === true && commonSocketState === "CONNECTED";
  const ivStatus = runtimeUnknown ? "HEALTH UNKNOWN" : String(ivHealth?.health?.status ?? "UNKNOWN");
  const operationStatus = apiStatus === "error" ? "API UNREACHABLE" : apiStatus !== "connected" || runtimeUnknown || sharedRunnerSampleUnavailable ? "HEALTH UNCONFIRMED" : commonSocketState !== "CONNECTED" || !sharedRunnerEnabled || sharedRunner?.last_error || !sharedRunner?.initial_option_bootstrap_done || sharedRunner?.pipeline_observability?.status === "DEGRADED" || ivStatus !== "RUNNING" ? "DEGRADED" : effectiveMarketSession === "CLOSED" ? "MARKET CLOSED • SYSTEM AVAILABLE" : effectiveMarketSession !== "OPEN" ? "SESSION UNKNOWN" : feedOperational ? "CORE FEED LIVE" : "FEED NOT FRESH";
  const sharedRunnerTickDeltaLabel = sharedRunnerSampleUnavailable || effectiveMarketSession === "UNKNOWN" ? "Unknown" : effectiveMarketSession === "CLOSED" ? "Market closed" : sharedRunnerTickActivity.delta == null
    ? "Waiting for next sample"
    : "+" + sharedRunnerTickActivity.delta.toLocaleString("en-IN") + " since last sample";
  const sharedRunnerTickRateLabel = sharedRunnerSampleUnavailable || effectiveMarketSession !== "OPEN" || sharedRunnerTickActivity.perSecond == null
    ? "—" : sharedRunnerTickActivity.perSecond.toFixed(1) + " ticks/s";
  const sharedRunnerStatus = !sharedRunner && !sharedRunnerFetchFailed ? "CHECKING" : sharedRunnerSampleUnavailable ? "HEALTH UNKNOWN" : !sharedRunner ? "CHECKING" : sharedRunner.state === "UNAVAILABLE" ? "UNAVAILABLE" : sharedRunner.state === "NOT_INITIALIZED" ? "NOT INITIALIZED" : !sharedRunnerEnabled ? "STOPPED" : sharedRunner.last_error ? "RUNNING • ERROR REPORTED" : effectiveMarketSession === "CLOSED" ? "RUNNING • MARKET CLOSED" : sharedRunner.initial_option_bootstrap_done ? "RUNNING" : "RUNNING • BOOTSTRAPPING";
  const sharedFeedGroups = sharedRunner?.feed_health_by_group ?? {};
  const getRecordFeed = (underlying: string, kind: string) => {
    const group = sharedFeedGroups[underlying + ":" + kind] ?? null;
    const rows = Number(group?.count ?? 0);
    const rawAge = validNumber(group?.max_age_seconds);
    const lastTickAge = rawAge == null || sharedRunnerSampleAge == null ? null : rawAge + sharedRunnerSampleAge;
    const expected = kind === "future" ? 1 : Number(sharedRunnerReadiness?.option_side_freshness?.[underlying]?.CE?.total ?? 0) + Number(sharedRunnerReadiness?.option_side_freshness?.[underlying]?.PE?.total ?? 0);
    const baseStatus = sharedRunnerUnavailable ? "UNAVAILABLE" : !sharedRunnerEnabled ? "RUNNER STOPPED" : groupHealth(effectiveMarketSession, rows, validNumber(group?.fresh_count), expected, lastTickAge, validNumber(sharedRunner?.state?.max_age_seconds) ?? 5);
    const status = sharedRunnerSampleUnavailable ? "HEALTH UNKNOWN • LAST SAMPLE" : baseStatus;
    return { rows, lastTickAge, status, expected, fresh: validNumber(group?.fresh_count), ce: validNumber(group?.ce_count), pe: validNumber(group?.pe_count) };
  };
  const getSpotFeed = (underlying: string) => {
    const spot = sharedRunner?.latest_spots?.[underlying];
    const age = Number(spot?.age_seconds);
    const validAge = validNumber(spot?.age_seconds) == null || sharedRunnerSampleAge == null || validNumber(spot?.timestamp_ns) == null || spot.timestamp_ns / 1e6 > Date.now() ? null : age + sharedRunnerSampleAge;
    const baseStatus = sharedRunnerUnavailable ? "UNAVAILABLE" : !sharedRunnerEnabled ? "RUNNER STOPPED" : quoteHealth(effectiveMarketSession, validAge, typeof spot?.price === "number" && Number.isFinite(spot.price) && spot.price > 0);
    const status = sharedRunnerSampleUnavailable ? "HEALTH UNKNOWN • LAST SAMPLE" : baseStatus;
    return { status, age: validAge, price: spot?.price != null && Number.isFinite(Number(spot.price)) ? Number(spot.price) : null };
  };
  const sharedFeedCards = [
    { label: "NIFTY SPOT", detail: "NSE index spot", ...getSpotFeed("NIFTY") },
    { label: "BANKNIFTY SPOT", detail: "NSE index spot", ...getSpotFeed("BANKNIFTY") },
    { label: "NIFTY WEEKLY OPTIONS", detail: "NFO • CE + PE chain", ...getRecordFeed("NIFTY", "option") },
    { label: "BANKNIFTY MONTHLY OPTIONS", detail: "NFO • CE + PE chain", ...getRecordFeed("BANKNIFTY", "option") },
    { label: "NIFTY FUTURES", detail: "NFO • index futures", ...getRecordFeed("NIFTY", "future") },
    { label: "BANKNIFTY FUTURES", detail: "NFO • index futures", ...getRecordFeed("BANKNIFTY", "future") },
  ];

  return (
    <div className="dashboard-page space-y-3">
      <div className="mb-2 flex flex-col gap-1.5 rounded-xl border theme-border theme-surface-2 px-2.5 py-2 sm:flex-row sm:items-center sm:justify-between"><div className="flex min-w-0 items-center gap-2"><span className="grid h-8 w-8 shrink-0 place-items-center rounded-lg theme-accent-bg theme-accent"><LayoutDashboard size={16} /></span><div className="min-w-0"><div className="text-[9px] font-bold uppercase tracking-[0.16em] theme-accent">ALGO TRADING · LIVE MARKET OPERATIONS</div><h1 className="text-base font-bold leading-tight sm:text-lg">Trading Dashboard</h1><p className="mt-0.5 text-[10px] leading-4 theme-subtle">Connectivity does not confirm valid quotes or a trade opportunity.</p></div></div><div className="flex items-center gap-1.5 self-start rounded-full border theme-border px-2.5 py-1.5 text-[9px] font-bold sm:self-auto"><span className={"h-2 w-2 rounded-full "+(apiStatus === "error" ? "theme-danger-bg" : apiStatus === "connected" && commonSocketState === "CONNECTED" && effectiveMarketSession === "OPEN" && feedLabel === "LIVE" ? "theme-success-bg" : "theme-warning-bg")}></span>{apiStatus === "error" ? "API UNREACHABLE" : apiStatus === "degraded" ? "SERVER DEGRADED" : apiStatus !== "connected" ? "CHECKING SERVER" : commonSocketState === "DISCONNECTED" ? "WEBSOCKET DISCONNECTED" : commonSocketState === "DEGRADED" ? "WEBSOCKET DEGRADED" : commonSocketState === "UNKNOWN" ? "WEBSOCKET HEALTH UNKNOWN" : commonSocketState === "CONNECTED" ? "WEBSOCKET CONNECTED • LAST TICK AGE " + feedAgeLabel : "WEBSOCKET STATUS UNKNOWN • LAST TICK AGE " + feedAgeLabel}</div></div>
      <section aria-label="Operations summary" className="rounded-2xl border theme-border theme-surface-2 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div><div className="text-[10px] font-bold uppercase tracking-widest theme-subtle">Operations control</div><h2 className="mt-1 text-lg font-bold">{operationStatus}</h2></div>
          <span className="rounded-full border theme-border px-3 py-1 text-xs font-bold">LIVE ORDERS OFF</span>
        </div>
        <div className="mt-3 grid grid-cols-1 gap-2 sm:grid-cols-3">
          <div className="rounded-xl border theme-border p-3"><div className="text-xs theme-subtle">Browser dashboard stream</div><div className="mt-1 font-bold">{browserStreamLabel}</div><div className="text-xs theme-subtle">{browserStreamLabel === "REST FALLBACK" ? "Browser push unavailable; refreshing via API" : "Separate from broker sockets"}</div></div>
          <div className="rounded-xl border theme-border p-3"><div className="text-xs theme-subtle">IV scanner worker</div><div className="mt-1 font-bold">{ivStatus}</div><div className="break-words text-xs theme-subtle">{runtimeUnknown ? "Runtime sample unavailable" : ivHealth?.health?.reason ?? "No worker report"}</div></div>
          <div className="rounded-xl border theme-border p-3"><div className="text-xs theme-subtle">Option freshness coverage</div><div className="mt-1 text-lg font-bold tabular-nums">{sharedRunnerSampleUnavailable ? "—" : optionCoverageLabel}</div><div className="text-xs theme-subtle">{effectiveMarketSession === "CLOSED" ? "Market closed; fresh quotes not expected" : "Diagnostic only; does not gate signals"}</div></div>
        </div>
        <div className="mt-3 grid gap-2 sm:grid-cols-2">
          {["NIFTY", "BANKNIFTY"].map(symbol => {
            const key = symbol === "NIFTY" ? "NIFTY_WEEKLY" : "BANKNIFTY_MONTHLY";
            const chain = ivHealth?.broker_iv?.chains?.[key] ?? ivHealth?.broker_iv?.chains?.[symbol];
            const chainHealth = ivHealth?.chain_health?.[key];
            const expiry = sharedRunner?.option_expiry_selection?.[symbol];
            const errorCategory = chain?.error_category ?? chain?.failure_class ?? chain?.error;
            const brokerStatus = chain?.status ?? chainHealth?.status ?? "NOT REPORTED";
            const displayStatus = effectiveMarketSession === "CLOSED" && errorCategory === "BROKER_NO_DATA" && ["ERROR", "DEGRADED"].includes(brokerStatus)
              ? "BROKER NO DATA • MARKET CLOSED" : brokerStatus;
            const expected = chain?.expected_contracts ?? chainHealth?.universe_contracts;
            return <div key={symbol} className="rounded-xl border theme-border p-3">
              <div className="text-xs font-bold">{symbol} • Broker IV</div>
              <div className="mt-1 text-sm">{runtimeUnknown ? "HEALTH UNKNOWN" : displayStatus} • {runtimeUnknown ? "—" : chain?.fresh_contracts ?? "—"}/{runtimeUnknown ? "—" : expected ?? "—"} fresh</div>
              <div className="break-words text-xs theme-subtle">{runtimeUnknown ? "Last sample unconfirmed" : errorCategory ? `Broker: ${String(errorCategory)}${chain?.broker_error_code ? " • " + chain.broker_error_code : ""}` : "Broker IV is separate from Model IV"}</div>
              {!runtimeUnknown && chainHealth && <div className="break-words text-xs theme-subtle">Universe: {chainHealth.status}{chainHealth.error_code ? " • " + chainHealth.error_code : ""}</div>}
              {!runtimeUnknown && chain?.request_in_flight && <div className="text-xs theme-subtle">Broker refresh in progress</div>}
              {!runtimeUnknown && validNumber(chain?.consecutive_failures) !== null && chain.consecutive_failures > 0 && <div className="text-xs theme-subtle">Consecutive broker failures: {chain.consecutive_failures}</div>}
              {!sharedRunnerSampleUnavailable && expiry ? <div className="text-xs theme-subtle">Expiry: {String(expiry.selected_expiry ?? expiry.expiry ?? "unconfirmed")}</div> : null}
            </div>;
          })}
        </div>
        <div className="mt-3 rounded-xl border theme-border p-3">
          <div className="flex flex-wrap justify-between gap-2"><h3 className="text-xs font-bold">Event transport and consumer isolation</h3><span className="text-xs font-bold">{sharedRunnerSampleUnavailable ? "HEALTH UNKNOWN" : sharedRunner?.pipeline_observability?.status ?? "NOT REPORTED"}</span></div>
          <div className="mt-2 grid gap-2 sm:grid-cols-3">
          {["spot", "options", "futures"].map(lane => {const data = sharedRunner?.event_transport?.lanes?.[lane]; return <div key={lane} className="rounded-lg border theme-border p-2"><div className="text-xs font-bold uppercase">{lane}</div><div className="text-xs theme-subtle">{sharedRunnerSampleUnavailable ? "Unknown" : data?.status ?? "Not reported"}</div><div className="text-xs theme-subtle">Queue: {sharedRunnerSampleUnavailable ? "—" : data?.queue_depth ?? "—"} • Handler errors: {sharedRunnerSampleUnavailable ? "—" : data?.handler_errors ?? "—"}</div></div>;})}
          </div><div className="mt-2 text-xs theme-subtle">Durable admissions: {sharedRunnerSampleUnavailable ? "—" : sharedRunner?.pipeline_observability?.state_admission?.durable_admitted_ticks ?? "—"} • Admission errors: {sharedRunnerSampleUnavailable ? "—" : sharedRunner?.pipeline_observability?.state_admission?.admission_errors ?? "—"} • Cumulative counters are not drop-rate estimates.</div>
        </div>
        <div className="mt-3 flex flex-wrap gap-x-4 gap-y-1 text-xs theme-subtle"> <span>Recovery groups: {runtimeUnknown ? "—" : runtime.failureRecoveryGroups.length}</span><span>Retired transports: {runtimeUnknown ? "—" : runtime.retiredTransportCount}</span><span>Delivery errors (total): {runtimeUnknown ? "—" : runtime.deliveryErrors}</span><span>Normalizer errors (total): {runtimeUnknown ? "—" : runtime.normalizerErrors}</span></div>
      </section>
      <section aria-label="Market and connection status">
        <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 xl:grid-cols-4">
          {[
            { label: "NSE EQUITY", value: effectiveMarketSession, detail: "09:15–15:30 IST", Icon: Activity },
            { label: "API SERVER", value: apiStatus === "connected" ? "ONLINE" : apiStatus === "degraded" ? "DEGRADED" : apiStatus === "error" ? "UNREACHABLE" : "CHECKING", detail: apiDetail, Icon: Database },
            { label: "COMMON WEBSOCKET", value: commonSocketState, detail: `${connectedRequiredGroupCount}/${runtime.requiredSocketGroupCount == null ? "?" : runtime.requiredSocketGroupCount} required groups connected • ${runtime.socketGroups} active sockets • cap ${runtime.maxSocketSessions} • ${effectiveMarketSession === "CLOSED" ? "market closed" : sharedSocketCards.filter(s => s.deliveryStatus === "CALLBACK DELIVERY ACTIVE").length + " delivering callbacks"}`, Icon: Radio },
          ].map((item) => {
            const Icon = item.Icon;
            const positive = item.label === "API SERVER" ? apiStatus === "connected" : item.label === "COMMON WEBSOCKET" ? commonSocketState === "CONNECTED" : item.label === "NSE EQUITY" ? item.value === "OPEN" : false;
            const warning = item.value === "CLOSED" || item.value === "UNKNOWN" || item.value === "DEGRADED" || item.value === "UNKNOWN" || item.value === "NO SUBSCRIPTIONS" || item.value === "CHECKING";
            return <Card key={item.label} className="flex min-h-[62px] items-center gap-2 rounded-lg border theme-border theme-surface-2 px-2.5 py-2">
              <span className={`grid h-8 w-8 shrink-0 place-items-center rounded-full ${positive ? "theme-success-bg theme-success" : warning ? "theme-warning-bg theme-warning" : "theme-danger-bg theme-danger"}`}><Icon size={15} /></span>
              <div className="min-w-0">
                <div className="text-[9px] font-bold uppercase tracking-[0.12em] theme-subtle">{item.label}</div>
                <div className={`mt-1 text-[12px] font-extrabold ${positive ? "theme-success" : warning ? "theme-warning" : "theme-danger"}`}>{item.value}</div>
                <div className="mt-0.5 text-[9px] theme-subtle">{item.detail}</div>
              </div>
            </Card>;
          })}
        </div>
        <div className="mt-1.5 flex flex-wrap items-center justify-between gap-1.5 rounded-lg border theme-border theme-surface-2 px-2.5 py-1.5">
          <div className="text-[9px] leading-4 theme-subtle">Market Overview uses only the Shared Runner NIFTY/BANKNIFTY spot feed. Quote age is measured from the source tick.</div>
          <div className={`inline-flex shrink-0 items-center gap-2 rounded-full px-2.5 py-1 text-[10px] font-semibold ${feedLabel === "LIVE" ? "theme-success-bg theme-success" : feedLabel === "MARKET CLOSED" ? "theme-warning-bg theme-warning" : feedLabel === "NO DATA" ? "theme-warning-bg theme-warning" : "theme-danger-bg theme-danger"}`}><Radio size={12} /> {commonSocketState === "CONNECTED" ? "COMMON NSE/NFO WEBSOCKET CONNECTED" : "COMMON NSE/NFO WEBSOCKET " + commonSocketState} • {feedLabel} • LAST TICK {feedAgeLabel}</div>
        </div>
      </section>

      <section aria-label="Market overview">
        <div className="mb-1.5 flex items-center gap-1.5"><Activity size={13} className="theme-accent" /><h2 className="text-xs font-semibold">Market Overview</h2></div>
        <div className="grid max-w-full grid-cols-2 gap-1.5 sm:grid-cols-2 xl:grid-cols-2">
          {markets.map((symbol) => {
            const quote = indexLtps[symbol];
            const quoteAvailable = quote?.ltp != null && Number.isFinite(quote.ltp) && quote.ltp > 0;
            const quoteLabel = !overviewCurrent ? "LAST SAMPLE • HEALTH UNKNOWN" : effectiveMarketSession === "OPEN" && quote?.status !== "LIVE" && quoteAvailable ? "LAST KNOWN • NOT LIVE" : quoteHealth(effectiveMarketSession, quote?.age == null || overviewAge == null ? null : quote.age + overviewAge, quoteAvailable);
            const quoteUnavailableReason = marketOverviewError ? "Market API unavailable" : "No broker quote received";
            const change = quoteAvailable ? quote?.changePercent : null;
            const positive = quoteLabel === "LIVE" && change != null && change > 0;
            const negative = quoteLabel === "LIVE" && change != null && change < 0;
            return (
                <Card key={symbol} className="relative min-w-0 overflow-hidden rounded-md p-1 sm:p-1.5">
                  <span className="absolute inset-y-0 left-0 w-1 theme-accent-bg" />
                  <div className="pl-1">
                    <div className="flex items-center justify-between"><span className="text-[10px] font-bold tracking-wide">{symbol}</span>{effectiveMarketSession === "CLOSED" ? <span className="rounded-full theme-warning-bg theme-warning px-2 py-0.5 text-[9px] font-bold">CLOSED</span> : null}{positive ? <TrendingUp size={15} className="theme-success" /> : negative ? <TrendingDown size={15} className="theme-danger" /> : <Activity size={15} className="theme-subtle" />}</div>
                    <div className="mt-1 flex items-center justify-between gap-1">
                      <div className={"break-words text-[11px] font-bold sm:text-xs " + (positive ? "theme-success" : negative ? "theme-danger" : "theme-text")}>{!quoteAvailable || quote?.ltp == null ? quoteUnavailableReason : quote.ltp.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</div>
                      {(!quoteAvailable || quote?.ltp == null) && <Radio size={14} className="theme-warning" aria-label="No verified quote" />}
                    </div>
                    <div className={"mt-0.5 text-[10px] font-bold sm:text-[11px] " + (positive ? "theme-success" : negative ? "theme-danger" : "theme-muted")}>{change == null ? "No live change" : (change > 0 ? "+" : "") + change.toFixed(2) + "%"}</div>
                    <div className="mt-0.5 break-words text-[9px] theme-subtle">{!quoteAvailable || quote?.previousClose == null ? (quoteAvailable ? "Previous close unavailable" : quoteUnavailableReason) : effectiveMarketSession === "CLOSED" ? "Previous session close (not live): " + quote.previousClose.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : "Prev close: " + quote.previousClose.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</div>
                    <div className="mt-0.5 flex items-center justify-between gap-1 border-t theme-border pt-0.5 text-[8px] font-semibold theme-muted">
                      <span>{quoteAvailable ? (quoteLabel) : quoteUnavailableReason}</span><span>{quoteAvailable ? (quoteLabel === "LIVE" && quote?.status === "LIVE" ? "SOURCE VERIFIED" : "NOT LIVE") : marketOverviewError ? "API ERROR" : "NO DATA"}</span>
                    </div>
                  </div>
                </Card>
            );
          })}
        </div>
      </section>

      <div className="mt-4 grid gap-3 xl:grid-cols-[minmax(0,1.35fr)_minmax(280px,0.85fr)]">
        <div className="min-w-0">
        <section aria-label="System health" className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2"><Gauge size={16} className="theme-accent" /><h2 className="text-[15px] font-semibold">System Health</h2></div>
            <div className="text-right text-[10px] theme-subtle">{operationsSource === "push" ? "Push" : operationsSource === "rest" ? "REST fallback" : "No sample"} • Source sample: {runtimeServerTimestamp ? new Date(runtimeServerTimestamp).toLocaleTimeString("en-IN", { hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "Asia/Kolkata" }) : "unavailable"}</div>
          </div>

          <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 xl:grid-cols-3">
            <Card className="min-w-0 rounded-xl border theme-border theme-surface-2 p-3">
              <div className="flex items-center justify-between gap-2"><div className="text-[10px] font-bold uppercase tracking-wide theme-subtle">API SERVER</div><span className={"rounded-full px-2 py-1 text-[9px] font-extrabold " + (apiStatus === "connected" ? "theme-success-bg theme-success" : apiStatus === "error" ? "theme-danger-bg theme-danger" : "theme-warning-bg theme-warning")}>{apiStatus === "connected" ? "ONLINE" : apiStatus === "degraded" ? "DEGRADED" : apiStatus === "error" ? "UNREACHABLE" : "CHECKING"}</span></div>
              <div className="mt-2 break-words text-[11px] theme-muted">{apiDetail}</div>
            </Card>
            <Card className="min-w-0 rounded-xl border theme-border theme-surface-2 p-3">
              <div className="flex items-center justify-between gap-2"><div className="text-[10px] font-bold uppercase tracking-wide theme-subtle">SHARED INDEX RUNNER</div><span className={"rounded-full px-2 py-1 text-[9px] font-extrabold " + (sharedRunnerReady && !sharedRunnerSampleUnavailable && effectiveMarketSession === "OPEN" && feedOperational ? "theme-success-bg theme-success" : sharedRunnerEnabled || sharedRunnerUnavailable || sharedRunnerFetchFailed ? "theme-warning-bg theme-warning" : "theme-danger-bg theme-danger")}>{sharedRunnerStatus}</span></div>
              <div className="mt-2 break-words text-[11px] theme-muted">{sharedRunner?.runner || "shared-index-market-data"} • {sharedRunner?.initial_option_bootstrap_done ? "Option bootstrap complete" : "Option bootstrap pending"}</div>
              <div className="mt-1 break-words text-[10px] theme-muted">Core spot + futures: {sharedRunnerSampleUnavailable ? "unknown" : coreMarketDataReady ? "observed (not necessarily fresh)" : "not confirmed"} • {optionCoverageLabel}</div>
              <div className="mt-1 break-words text-[9px] theme-subtle">Readiness gate: {readinessReason.replace(/_/g, " ")}</div>
              <div className="mt-1 text-[9px] theme-subtle">Last health sample: {sharedRunnerSampleAge == null ? "Not received" : sharedRunnerSampleAge.toFixed(1) + "s ago"}{sharedRunner?.last_error ? " • Start error: " + String(sharedRunner.last_error).slice(0, 140) : ""}</div>
            </Card>
            <Card className="min-w-0 rounded-xl border theme-border theme-surface-2 p-3">
              <div className="flex items-center justify-between gap-2"><div className="text-[10px] font-bold uppercase tracking-wide theme-subtle">LIVE TICK ACTIVITY</div><span className="rounded-full px-2 py-1 text-[9px] font-extrabold theme-warning-bg theme-warning">RUNNER COUNTER</span></div>
              <div className="mt-2 grid grid-cols-3 gap-2">
                <div><div className="text-[9px] theme-subtle">Accepted total</div><div className="mt-0.5 text-base font-extrabold tabular-nums">{sharedRunnerTickActivity.total.toLocaleString("en-IN")}</div></div>
                <div><div className="text-[9px] theme-subtle">New ticks</div><div className="mt-0.5 text-base font-extrabold tabular-nums theme-success">{sharedRunnerTickDeltaLabel}</div></div>
                <div><div className="text-[9px] theme-subtle">Average rate</div><div className="mt-0.5 text-base font-extrabold tabular-nums">{sharedRunnerTickRateLabel}</div></div>
              </div>
              <div className="mt-1 text-[9px] theme-subtle">Accepted normalized runner ticks • sampled on dashboard stream • not raw broker frames</div>
            </Card>
          </div>

          <div className="rounded-2xl border theme-border theme-surface-2 p-3">
            <div className="mb-2 flex flex-wrap items-center justify-between gap-2"><div className="text-[10px] font-bold uppercase tracking-wide theme-subtle">Three WebSocket Sessions • Individual Transport Health</div><div className="text-[9px] theme-subtle">{sharedSocketIds.length}/3 required groups reported</div></div>
            <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
              {sharedSocketCards.map((socket) => {
                const good = socket.status === "CONNECTED";
                const warning = socket.status === "UNKNOWN" || socket.status === "HEALTH UNKNOWN" || socket.status === "STOPPING" || socket.status === "CONNECTING" || socket.status === "NOT ASSIGNED" || socket.status === "DEGRADED";
                return <div key={socket.label} className="min-w-0 rounded-xl border theme-border p-3">
                  <div className="flex items-center justify-between gap-2"><div className="text-[10px] font-bold">{socket.label}</div><span className={"rounded-full px-2 py-1 text-[9px] font-extrabold " + (good ? "theme-success-bg theme-success" : warning ? "theme-warning-bg theme-warning" : "theme-danger-bg theme-danger")}>{socket.status}</span></div>
                  <div className="mt-1 text-[9px] theme-subtle">Group: {socket.group}</div>
                  <div className="mt-2 rounded-lg border theme-border p-2 text-[10px]">
                    <div className={"font-bold " + (socket.deliveryStatus === "CALLBACK DELIVERY ACTIVE" ? "theme-success" : "theme-warning")}>{socket.deliveryStatus}</div>
                    <div className="theme-subtle">Last accepted callback: {socket.deliveryAge == null ? "—" : socket.deliveryAge.toFixed(1) + "s"} • not a durable commit</div>
                  </div>
                  <div className="mt-2 grid grid-cols-1 gap-2 break-words text-[10px] lg:grid-cols-2"><div><span className="theme-subtle">Heartbeat</span><div className="mt-0.5 font-bold">{socket.heartbeat}</div><span className="theme-subtle">Transport thread</span><div className="mt-0.5 font-bold">{socket.transportThreadAlive == null ? "UNKNOWN" : socket.transportThreadAlive ? "ALIVE" : "DOWN"}</div><span className="theme-subtle">Subscribe response</span><div className="mt-0.5 font-bold">{socket.subscriptionResponse}</div></div><div><span className="theme-subtle">Last pong age</span><div className="mt-0.5 font-bold tabular-nums">{socket.pongAge == null ? "—" : socket.pongAge.toFixed(1) + "s"}</div></div><div><span className="theme-subtle">Subscriptions</span><div className="mt-0.5 font-bold tabular-nums">{socket.subscriptions ?? "—"}</div></div><div><span className="theme-subtle">Reconnects / errors</span><div className="mt-0.5 font-bold tabular-nums">{socket.reconnects} / {socket.errors}</div><span className="theme-subtle">Subscription rejects</span><div className="mt-0.5 font-bold tabular-nums">{socket.subscriptionRejections}</div></div></div>
                  <div className="mt-2 break-words text-[9px] leading-4 theme-subtle">{socket.consumers}</div>
                </div>;
              })}
            </div>
          </div>

          <div className="rounded-2xl border theme-border theme-surface-2 p-3">
            <div className="mb-2 flex flex-wrap items-center justify-between gap-2"><div className="text-[10px] font-bold uppercase tracking-wide theme-subtle">Shared Runner Feed Health • Source Identified</div><div className="text-[9px] theme-subtle">Freshness threshold: 5 seconds</div></div>
            <div className="mb-2 grid grid-cols-1 gap-2 sm:grid-cols-2">
              {(["NSE", "NFO"] as const).map((exchange) => {
                const sample = exchangeTickSamples[exchange];
                const elapsed = sampleAge(Date.now(), sample?.sampledAtMs ?? null);
                const age = sample?.ageSeconds == null || elapsed == null ? null : sample.ageSeconds + elapsed;
                const tickMs = sample?.timestampNs == null ? null : sample.timestampNs / 1_000_000;
                const validTime = tickMs != null && Number.isFinite(tickMs) && tickMs > 0 && tickMs <= Date.now();
                const status = !feedSessionCurrent ? "HEALTH UNKNOWN" : quoteHealth(effectiveMarketSession, validNumber(age), validTime && age != null);
                return <div key={exchange} className="min-w-0 rounded-xl border theme-border p-3">
                  <div className="flex items-center justify-between gap-2"><div className="text-[10px] font-bold">{exchange} • LAST SOURCE TICK</div><span className={"rounded-full px-2 py-1 text-[9px] font-extrabold " + (status === "LIVE" ? "theme-success-bg theme-success" : "theme-warning-bg theme-warning")}>{status}</span></div>
                  <div className="mt-1 text-[10px] tabular-nums theme-muted">{validTime ? new Date(tickMs!).toLocaleTimeString("en-IN", { hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "Asia/Kolkata" }) + " IST" : "Timestamp unavailable"} • age {age == null ? "—" : age.toFixed(1) + "s"}</div>
                </div>;
              })}
            </div>
            <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 xl:grid-cols-3">
              {sharedFeedCards.map((feed) => {
                const good = feed.status === "LIVE";
                const closed = feed.status.includes("CLOSED") || /UNKNOWN|WAITING|PARTIAL/.test(feed.status);
                const lastSample = feed.status.startsWith("LAST SAMPLE");
                const detail = "rows" in feed ? feed.rows + "/" + (feed.expected || "?") + " observed • " + (feed.fresh ?? "?") + " fresh at sample • oldest quote age " + (feed.lastTickAge == null ? "—" : feed.lastTickAge.toFixed(1) + "s") : ("price" in feed && feed.price != null ? "LTP " + feed.price.toLocaleString("en-IN", { maximumFractionDigits: 2 }) + " • " : "") + "last tick age " + (feed.age == null ? "—" : feed.age.toFixed(1) + "s");
                return <div key={feed.label} className="min-w-0 rounded-xl border theme-border p-3">
                  <div className="flex items-start justify-between gap-2"><div className="min-w-0"><div className="break-words text-[10px] font-bold">{feed.label}</div><div className="mt-0.5 text-[9px] theme-subtle">{feed.detail}</div></div><span className={"max-w-[55%] break-words rounded-full px-2 py-1 text-[9px] font-extrabold " + (good ? "theme-success-bg theme-success" : closed || lastSample ? "theme-warning-bg theme-warning" : "theme-danger-bg theme-danger")}>{feed.status}</span></div>
                  <div className="mt-2 text-[10px] font-semibold tabular-nums theme-muted">{detail}</div>{ "ce" in feed && feed.label.includes("OPTIONS") ? <div className="mt-1 text-xs theme-subtle">CE {feed.ce ?? "—"} • PE {feed.pe ?? "—"}</div> : null }

                </div>;
              })}
            </div>
          </div>
          <p className="px-1 text-[9px] leading-4 theme-subtle">Socket status reports transport and heartbeat only; it does not prove broker authentication or fresh market quotes. Each feed above is labelled by its actual source and contract family. Market-closed periods are not incorrectly treated as expected live ticks.</p>
        </section>
        </div>

      </div>

      <section aria-label="Error Diagnostics" className="mt-4">
        <Card className="rounded-2xl border theme-border theme-surface-2 p-3">
          <div className="grid grid-cols-[1fr_auto] items-center gap-3">
            <div className="flex min-w-0 items-center gap-3">
              <span className={diagnosticsFetchFailed || expired(sampleAge(Date.now(), diagnosticsLastSuccessAt), 30) ? "grid h-10 w-10 shrink-0 place-items-center rounded-xl theme-warning-bg theme-warning" : diagnosticErrors.length ? "grid h-10 w-10 shrink-0 place-items-center rounded-xl theme-danger-bg theme-danger" : "grid h-10 w-10 shrink-0 place-items-center rounded-xl theme-success-bg theme-success"}>
                <TriangleAlert size={18} />
              </span>
              <div className="min-w-0">
                <div className="text-[13px] font-bold">Error Diagnostics</div>
                <div className="mt-0.5 text-[10px] theme-subtle">
                  {diagnosticsLastSuccessAt == null ? "No verified diagnostic sample" : diagnosticCount ? `${diagnosticCount.toLocaleString("en-IN")} latest persisted VPS events • journal + API runtime` : "No persisted VPS error events in the current sample"}{diagnosticsFetchFailed ? " • Collector route unreachable; retaining last sample" : diagnosticsApiReachable === false ? " • API unreachable; VPS log history remains available" : diagnosticsApiReachable === true ? " • API process reachable" : ""}
                </div>
              </div>
            </div>
            <Link href="/errors" className="inline-flex min-h-10 items-center justify-center rounded-xl theme-accent-bg px-4 text-[11px] font-bold theme-accent">
              View Errors
            </Link>
          </div>
        </Card>
      </section>
      {liveFeedAlerts.length ? <div role="status" aria-live="polite" className="fixed bottom-[calc(env(safe-area-inset-bottom)+6rem)] right-3 z-50 max-h-[calc(100dvh-8rem-env(safe-area-inset-bottom))] w-[min(92vw,360px)] overflow-y-auto overscroll-contain rounded-xl border theme-warning-bg p-3 shadow-xl sm:bottom-[calc(env(safe-area-inset-bottom)+1rem)] sm:right-4 sm:max-h-[calc(100dvh-2rem-env(safe-area-inset-bottom))]"><div className="mb-2 flex items-center justify-between gap-2 text-[10px] font-bold uppercase"><span><TriangleAlert size={13} className="mr-1 inline" />Live feed alerts</span><div className="flex items-center gap-2"><span>{liveFeedAlerts.length} recent • auto-hide 8s</span><button type="button" aria-label="Dismiss live feed alerts" title="Close alerts" onClick={() => setDismissedAlertIds((current) => Array.from(new Set([...current, ...liveFeedAlerts.map((e) => String(e.id))])).slice(-100))} className="inline-flex h-9 w-9 shrink-0 touch-manipulation items-center justify-center rounded-full border theme-border text-xl font-bold leading-none theme-text hover:theme-surface active:scale-95" style={{ WebkitTapHighlightColor: "transparent" }}>×</button></div></div>{liveFeedAlerts.map((e) => <div key={e.id} className="border-t theme-border py-2"><div className="text-[10px] font-bold">{e.component} • {e.severity}</div><div className="mt-1 text-[11px]">{e.message}</div><div className="mt-1 text-[9px] theme-subtle">{e.time ? new Date(e.time).toLocaleTimeString("en-IN") : "Time unavailable"}</div></div>)}</div> : null}
    </div>
  );
}
