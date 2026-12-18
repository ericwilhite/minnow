"use client";
/**
 * Interactive Concurrency & Resiliency Stress Benchmark.
 *
 * Supports two execution modes:
 * 1. Single-tab multi-client mode: 1-click instant stress run spawning N independent
 *    MinnowDatabaseClient instances sharing one elected owner worker over OPFS or IndexedDB.
 * 2. Real multi-tab / multi-window mode: coordinates synchronized stress runs across
 *    multiple open browser tabs over BroadcastChannel, measuring cross-tab live-query
 *    propagation latency, throughput, contention, and live owner-crash failover recovery.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ClientStatus } from "@minnowdb/core/client";
import {
  connectTrackedMinnowClient,
  type TrackedMinnowClient,
} from "@/bench/concurrency/client-factory";
import {
  aggregateRunSummary,
  concurrencyChannelName,
  sharedWallNowMs,
  type ConcurrencyBroadcastMessage,
  type ConcurrencyDurability,
  type ConcurrencyMode,
  type ConcurrencyRunConfig,
  type ConcurrencyRunSummary,
  type ConcurrencyStorage,
  type FailoverEvent,
  type PeerPresence,
  type TabRunReport,
} from "@/bench/concurrency/protocol";
import {
  initializeLedger,
  runPeerWorkload,
  verifyDatabaseLedger,
} from "@/bench/concurrency/workload";
import { ConcurrencyResults } from "./concurrency-results";

const ACCOUNTS_COUNT = 8;
const INITIAL_BALANCE = 10_000;
const EXPECTED_TOTAL_BALANCE = ACCOUNTS_COUNT * INITIAL_BALANCE;
const PEER_STALE_MS = 4_500;

function shortId(prefix: string): string {
  const bytes = new Uint8Array(4);
  crypto.getRandomValues(bytes);
  const hex = [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
  return `${prefix}-${hex}`;
}

function parseQueryMode(): { isCompanion: boolean; sessionId: string | null } {
  if (typeof window === "undefined") return { isCompanion: false, sessionId: null };
  const params = new URLSearchParams(window.location.search);
  return {
    isCompanion: params.get("mode") === "companion",
    sessionId: params.get("session"),
  };
}

export function ConcurrencyBenchPageClient() {
  const [routeState, setRouteState] = useState<{
    ready: boolean;
    isCompanion: boolean;
    sessionId: string;
  }>({
    ready: false,
    isCompanion: false,
    sessionId: "",
  });

  useEffect(() => {
    const parsed = parseQueryMode();
    setRouteState({
      ready: true,
      isCompanion: parsed.isCompanion && parsed.sessionId !== null && parsed.sessionId.length > 0,
      sessionId:
        parsed.sessionId !== null && parsed.sessionId.length > 0
          ? parsed.sessionId
          : shortId("sess"),
    });
  }, []);

  if (!routeState.ready) {
    return (
      <div className="rounded-xl border border-fd-border p-6 text-sm text-fd-muted-foreground">
        Initializing concurrency benchmark…
      </div>
    );
  }

  if (routeState.isCompanion) {
    return <CompanionTabRunner sessionId={routeState.sessionId} />;
  }

  return <ControllerBenchRunner sessionId={routeState.sessionId} />;
}

// --- Companion Tab View -------------------------------------------------------------------------

function CompanionTabRunner({ sessionId }: { sessionId: string }) {
  const tabId = useMemo(() => shortId("tab"), []);
  const label = useMemo(() => `Companion (${tabId.slice(-4)})`, [tabId]);

  const channelRef = useRef<BroadcastChannel | null>(null);
  const trackedRef = useRef<TrackedMinnowClient | null>(null);
  const stopFlagRef = useRef(false);
  const activeConfigRef = useRef<ConcurrencyRunConfig | null>(null);
  const activeRunIdRef = useRef<string | null>(null);
  const telemetryRef = useRef({ commits: 0, reads: 0, retries: 0, liveUpdates: 0 });
  const statusRef = useRef<ClientStatus>("connecting");

  const [phase, setPhase] = useState<"waiting" | "preparing" | "ready" | "running" | "reporting">(
    "waiting",
  );
  const [clientStatus, setClientStatus] = useState<string>("idle");
  const [hostingOwner, setHostingOwner] = useState(false);
  const [ownerBoots, setOwnerBoots] = useState(0);
  const [counters, setCounters] = useState({ commits: 0, reads: 0, retries: 0, liveUpdates: 0 });
  const [lastNote, setLastNote] = useState<string>(
    "Connected to controller tab. Leave this tab open — it will start automatically when you click Run in the main tab.",
  );

  const post = useCallback((message: ConcurrencyBroadcastMessage) => {
    channelRef.current?.postMessage(message);
  }, []);

  const sendHeartbeat = useCallback(() => {
    post({
      type: "heartbeat",
      tabId,
      label,
      role: "companion",
      status: statusRef.current,
      hostingOwner: trackedRef.current?.isHostingOwner() ?? false,
      ownerBoots: trackedRef.current?.ownerBootCount() ?? 0,
      liveCommits: telemetryRef.current.commits,
      liveReads: telemetryRef.current.reads,
      liveRetries: telemetryRef.current.retries,
      liveEvents: telemetryRef.current.liveUpdates,
      ts: Date.now(),
    });
  }, [label, post, tabId]);

  const triggerLocalCrash = useCallback(() => {
    const tracked = trackedRef.current;
    if (!tracked?.isHostingOwner()) return false;
    const crashed = tracked.terminateActiveOwnerWorker();
    if (crashed) {
      setHostingOwner(false);
      setLastNote("Abruptly terminated this tab's owner worker — failover in progress!");
      if (activeRunIdRef.current !== null) {
        post({
          type: "owner-crashed",
          runId: activeRunIdRef.current,
          crashedTabId: tabId,
          crashedLabel: label,
          crashedAtMs: sharedWallNowMs(),
        });
      }
    }
    return crashed;
  }, [label, post, tabId]);

  useEffect(() => {
    const channel = new BroadcastChannel(concurrencyChannelName(sessionId));
    channelRef.current = channel;

    const announceHello = () => {
      post({
        type: "hello",
        tabId,
        label,
        role: "companion",
        status: statusRef.current,
        hostingOwner: trackedRef.current?.isHostingOwner() ?? false,
        ownerBoots: trackedRef.current?.ownerBootCount() ?? 0,
        ts: Date.now(),
      });
    };

    channel.onmessage = (event: MessageEvent<ConcurrencyBroadcastMessage>) => {
      const msg = event.data;
      if (msg.type === "hello" && msg.tabId !== tabId) {
        sendHeartbeat();
        return;
      }

      if (msg.type === "prepare") {
        // Ignore runs where this companion tab was opened after Run was pressed and not invited.
        if (
          msg.config.participantTabIds !== undefined &&
          !msg.config.participantTabIds.includes(tabId)
        ) {
          return;
        }
        void (async () => {
          stopFlagRef.current = false;
          activeConfigRef.current = msg.config;
          activeRunIdRef.current = msg.config.runId;
          telemetryRef.current = { commits: 0, reads: 0, retries: 0, liveUpdates: 0 };
          setCounters({ commits: 0, reads: 0, retries: 0, liveUpdates: 0 });
          setPhase("preparing");
          setLastNote(`Connecting to ${msg.config.dbName} (${msg.config.storage})…`);
          try {
            await trackedRef.current?.close().catch(() => undefined);
            trackedRef.current = null;
            const tracked = await connectTrackedMinnowClient({
              database: msg.config.dbName,
              storage: msg.config.storage,
              durability: msg.config.durability,
              onStatusChange: (status) => {
                statusRef.current = status;
                setClientStatus(status);
              },
              onOwnerStateChange: (owner) => {
                setHostingOwner(owner.hostingOwner);
                setOwnerBoots(owner.ownerBoots);
              },
            });
            trackedRef.current = tracked;
            await tracked.client.ready();
            statusRef.current = tracked.client.status;
            setClientStatus(tracked.client.status);
            setHostingOwner(tracked.isHostingOwner());
            setOwnerBoots(tracked.ownerBootCount());
            setPhase("ready");
            setLastNote("Ready — waiting for synchronized start signal.");
            post({ type: "ready", runId: msg.config.runId, tabId });
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error);
            setPhase("waiting");
            setLastNote(`Failed to prepare: ${message}`);
            post({ type: "prepare-error", runId: msg.config.runId, tabId, message });
          }
        })();
        return;
      }

      if (msg.type === "start") {
        const config = activeConfigRef.current;
        const tracked = trackedRef.current;
        if (config?.runId !== msg.runId || tracked === null) return;
        void (async () => {
          setPhase("running");
          setLastNote("Executing concurrent transactions, lock-free reads, and live queries…");
          const waitMs = Math.max(0, msg.startAtMs - sharedWallNowMs());
          if (waitMs > 0) await new Promise((resolve) => setTimeout(resolve, waitMs));
          const report = await runPeerWorkload({
            client: tracked.client,
            tabId,
            label,
            role: "companion",
            accountsCount: config.accountsCount,
            expectedTotalBalance: config.accountsCount * config.initialBalance,
            writers: config.writersPerTab,
            readers: config.readersPerTab,
            stopAtMs: msg.stopAtMs,
            shouldStop: () => stopFlagRef.current,
            isHostingOwner: tracked.isHostingOwner,
            ownerBootCount: tracked.ownerBootCount,
            onTelemetry: (snap) => {
              telemetryRef.current = snap;
              setCounters(snap);
              sendHeartbeat();
            },
          });
          setPhase("reporting");
          post({ type: "report", runId: config.runId, report });
          setLastNote(
            `Run complete: ${String(report.commits)} commits, ${String(report.reads)} reads, ${String(report.liveUpdates)} live pushes.`,
          );
          setPhase("waiting");
          await tracked.close().catch(() => undefined);
          if (trackedRef.current === tracked) trackedRef.current = null;
          setHostingOwner(false);
        })();
        return;
      }

      if (msg.type === "stop" && msg.runId === activeRunIdRef.current) {
        stopFlagRef.current = true;
        return;
      }

      if (msg.type === "crash-owner" && msg.runId === activeRunIdRef.current) {
        triggerLocalCrash();
      }
    };

    announceHello();
    const timer = setInterval(sendHeartbeat, 1_000);
    const onUnload = () => {
      post({ type: "bye", tabId });
    };
    window.addEventListener("beforeunload", onUnload);

    return () => {
      stopFlagRef.current = true;
      clearInterval(timer);
      window.removeEventListener("beforeunload", onUnload);
      post({ type: "bye", tabId });
      channel.close();
      channelRef.current = null;
      void trackedRef.current?.close().catch(() => undefined);
      trackedRef.current = null;
    };
  }, [label, post, sendHeartbeat, sessionId, tabId, triggerLocalCrash]);

  return (
    <div
      data-concurrency-companion="active"
      className="flex flex-col gap-5 rounded-xl border border-fd-border p-6"
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div className="flex items-center gap-2">
            <h2 className="text-xl font-semibold">{label}</h2>
            {hostingOwner ? (
              <span className="rounded-md bg-fd-primary px-2 py-0.5 text-xs font-semibold text-fd-primary-foreground">
                OWNER HOST #{String(ownerBoots)}
              </span>
            ) : (
              <span className="rounded-md bg-fd-muted px-2 py-0.5 text-xs text-fd-muted-foreground">
                Companion Peer
              </span>
            )}
          </div>
          <p className="mt-1 text-xs text-fd-muted-foreground">
            Session <code className="font-mono">{sessionId}</code> · phase:{" "}
            <strong className="font-mono">{phase}</strong> · client status:{" "}
            <strong className="font-mono">{clientStatus}</strong>
          </p>
        </div>
        <div className="flex flex-wrap gap-2">
          {hostingOwner ? (
            <button
              type="button"
              onClick={triggerLocalCrash}
              className="rounded-lg border border-amber-500/60 bg-amber-500/10 px-3 py-1.5 text-xs font-medium text-amber-700 hover:bg-amber-500/20 dark:text-amber-300"
            >
              Crash owner worker
            </button>
          ) : null}
          <button
            type="button"
            onClick={() => window.close()}
            className="rounded-lg border border-red-500/40 bg-red-500/5 px-3 py-1.5 text-xs font-medium text-red-600 hover:bg-red-500/15 dark:text-red-400"
          >
            Close this tab (simulate abrupt kill)
          </button>
        </div>
      </div>

      <p className="text-sm text-fd-muted-foreground">{lastNote}</p>

      <div className="grid gap-3 sm:grid-cols-4">
        <div className="rounded-lg border border-fd-border p-3">
          <div className="text-xs text-fd-muted-foreground">Commits</div>
          <div className="mt-0.5 text-xl font-semibold tabular-nums">
            {counters.commits.toLocaleString("en-US")}
          </div>
        </div>
        <div className="rounded-lg border border-fd-border p-3">
          <div className="text-xs text-fd-muted-foreground">Lock-free reads</div>
          <div className="mt-0.5 text-xl font-semibold tabular-nums">
            {counters.reads.toLocaleString("en-US")}
          </div>
        </div>
        <div className="rounded-lg border border-fd-border p-3">
          <div className="text-xs text-fd-muted-foreground">Live query pushes</div>
          <div className="mt-0.5 text-xl font-semibold tabular-nums">
            {counters.liveUpdates.toLocaleString("en-US")}
          </div>
        </div>
        <div className="rounded-lg border border-fd-border p-3">
          <div className="text-xs text-fd-muted-foreground">Failover retries</div>
          <div className="mt-0.5 text-xl font-semibold tabular-nums">
            {counters.retries.toLocaleString("en-US")}
          </div>
        </div>
      </div>
    </div>
  );
}

// --- Controller View ----------------------------------------------------------------------------

function ControllerBenchRunner({ sessionId }: { sessionId: string }) {
  const tabId = useMemo(() => shortId("ctrl"), []);
  const controllerLabel = "Controller Tab";

  const [mode, setMode] = useState<ConcurrencyMode>("single-tab");
  const [storage, setStorage] = useState<ConcurrencyStorage>("auto");
  const [durability, setDurability] = useState<ConcurrencyDurability>("strict");
  const [durationSec, setDurationSec] = useState(5);
  const [virtualClients, setVirtualClients] = useState(4);
  const [writersPerTab, setWritersPerTab] = useState(2);
  const [readersPerTab, setReadersPerTab] = useState(2);
  const [autoCrashOwner, setAutoCrashOwner] = useState(true);
  const [copiedUrl, setCopiedUrl] = useState(false);

  const [running, setRunning] = useState(false);
  const [statusMessage, setStatusMessage] = useState<string>("");
  const [progressPct, setProgressPct] = useState(0);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const [summary, setSummary] = useState<ConcurrencyRunSummary | null>(null);
  const [peers, setPeers] = useState<PeerPresence[]>([]);
  const [liveStats, setLiveStats] = useState({ commits: 0, reads: 0, retries: 0, liveUpdates: 0 });

  const channelRef = useRef<BroadcastChannel | null>(null);
  const stopFlagRef = useRef(false);
  const activeRunIdRef = useRef<string | null>(null);
  const activeHandlesRef = useRef<Array<{ label: string; tracked: TrackedMinnowClient }>>([]);
  const pendingFailoverRef = useRef<FailoverEvent | null>(null);
  const failoversRef = useRef<FailoverEvent[]>([]);
  const readyWaitersRef = useRef<Map<string, { resolve: () => void; reject: (e: Error) => void }>>(
    new Map(),
  );
  const reportCollectorRef = useRef<{
    runId: string;
    expectedTabIds: Set<string>;
    reports: Map<string, TabRunReport>;
    onAllReceived?: () => void;
  } | null>(null);

  const companionUrl = useMemo(() => {
    if (typeof window === "undefined") return "";
    const url = new URL(window.location.href);
    url.searchParams.set("mode", "companion");
    url.searchParams.set("session", sessionId);
    return url.toString();
  }, [sessionId]);

  // Maintain live BroadcastChannel peer presence for real multi-tab mode.
  useEffect(() => {
    const channel = new BroadcastChannel(concurrencyChannelName(sessionId));
    channelRef.current = channel;

    const sendHello = () => {
      const msg: ConcurrencyBroadcastMessage = {
        type: "hello",
        tabId,
        label: controllerLabel,
        role: "controller",
        status: running ? "running" : "ready",
        hostingOwner: activeHandlesRef.current.some((h) => h.tracked.isHostingOwner()),
        ownerBoots: activeHandlesRef.current.reduce((s, h) => s + h.tracked.ownerBootCount(), 0),
        ts: Date.now(),
      };
      channel.postMessage(msg);
    };

    channel.onmessage = (event: MessageEvent<ConcurrencyBroadcastMessage>) => {
      const msg = event.data;
      if (msg.type === "hello" && msg.tabId !== tabId) {
        setPeers((prev) => {
          const next: PeerPresence = {
            tabId: msg.tabId,
            label: msg.label,
            role: msg.role,
            status: msg.status,
            hostingOwner: msg.hostingOwner,
            ownerBoots: msg.ownerBoots,
            lastSeenMs: Date.now(),
            liveCommits: 0,
            liveReads: 0,
            liveRetries: 0,
            liveEvents: 0,
          };
          return [...prev.filter((p) => p.tabId !== msg.tabId), next];
        });
        sendHello();
        return;
      }

      if (msg.type === "heartbeat" && msg.tabId !== tabId) {
        setPeers((prev) => {
          const next: PeerPresence = {
            tabId: msg.tabId,
            label: msg.label,
            role: msg.role,
            status: msg.status,
            hostingOwner: msg.hostingOwner,
            ownerBoots: msg.ownerBoots,
            lastSeenMs: Date.now(),
            liveCommits: msg.liveCommits,
            liveReads: msg.liveReads,
            liveRetries: msg.liveRetries,
            liveEvents: msg.liveEvents,
          };
          return [...prev.filter((p) => p.tabId !== msg.tabId), next];
        });
        return;
      }

      if (msg.type === "bye") {
        setPeers((prev) => prev.filter((p) => p.tabId !== msg.tabId));
        return;
      }

      if (msg.type === "ready") {
        const waiter = readyWaitersRef.current.get(`${msg.runId}:${msg.tabId}`);
        waiter?.resolve();
        return;
      }

      if (msg.type === "prepare-error") {
        const waiter = readyWaitersRef.current.get(`${msg.runId}:${msg.tabId}`);
        waiter?.reject(new Error(`${msg.tabId}: ${msg.message}`));
        return;
      }

      if (msg.type === "owner-crashed" && msg.runId === activeRunIdRef.current) {
        if (pendingFailoverRef.current === null) {
          const eventRecord: FailoverEvent = {
            triggeredAtMs: msg.crashedAtMs,
            recoveredAtMs: null,
            recoveryMs: null,
            crashedHostLabel: msg.crashedLabel,
            recoveredByLabel: null,
          };
          pendingFailoverRef.current = eventRecord;
          failoversRef.current.push(eventRecord);
        } else {
          // Anchor failover timing to the confirmed worker termination timestamp on the host tab.
          pendingFailoverRef.current.triggeredAtMs = msg.crashedAtMs;
          pendingFailoverRef.current.crashedHostLabel = msg.crashedLabel;
        }
        return;
      }

      if (msg.type === "report") {
        const collector = reportCollectorRef.current;
        if (
          collector !== null &&
          collector.runId === msg.runId &&
          collector.expectedTabIds.has(msg.report.tabId)
        ) {
          collector.reports.set(msg.report.tabId, msg.report);
          if (collector.reports.size >= collector.expectedTabIds.size) {
            collector.onAllReceived?.();
          }
        }
      }
    };

    sendHello();
    const prune = setInterval(() => {
      const cutoff = Date.now() - PEER_STALE_MS;
      setPeers((prev) => prev.filter((p) => p.lastSeenMs >= cutoff));
    }, 1_500);

    return () => {
      clearInterval(prune);
      channel.close();
      channelRef.current = null;
    };
  }, [running, sessionId, tabId]);

  useEffect(() => {
    return () => {
      stopFlagRef.current = true;
      for (const entry of activeHandlesRef.current) {
        void entry.tracked.close().catch(() => undefined);
      }
      activeHandlesRef.current = [];
    };
  }, []);

  const markFailoverRecovered = useCallback(
    (commitStartedWallMs: number, commitFinishedWallMs: number, fallbackLabel: string) => {
      if (
        pendingFailoverRef.current === null &&
        failoversRef.current.every((e) => e.recoveredAtMs !== null)
      )
        return;
      const ownerEntry = activeHandlesRef.current.find((h) => h.tracked.isHostingOwner());
      let resolvedAny = false;
      for (const event of failoversRef.current) {
        if (event.recoveredAtMs !== null) continue;
        // Only count commits that started after the confirmed kill timestamp so pre-kill in-flight
        // replies from the old owner cannot falsely close failover recovery in ~1 ms.
        if (commitStartedWallMs < event.triggeredAtMs) continue;
        event.recoveredAtMs = commitFinishedWallMs;
        event.recoveryMs = Math.max(0, commitFinishedWallMs - event.triggeredAtMs);
        event.recoveredByLabel = ownerEntry?.label ?? fallbackLabel;
        resolvedAny = true;
      }
      if (resolvedAny && pendingFailoverRef.current?.recoveredAtMs !== null) {
        pendingFailoverRef.current = null;
      }
    },
    [],
  );

  const triggerOwnerCrash = useCallback(() => {
    const runId = activeRunIdRef.current;
    if (runId === null) return;
    const now = sharedWallNowMs();

    // First check if any local client handle hosts the active owner worker.
    const localHost = activeHandlesRef.current.find((entry) => entry.tracked.isHostingOwner());
    if (localHost !== undefined) {
      const killed = localHost.tracked.terminateActiveOwnerWorker();
      if (killed) {
        const killedAtMs = sharedWallNowMs();
        const record: FailoverEvent = {
          triggeredAtMs: killedAtMs,
          recoveredAtMs: null,
          recoveryMs: null,
          crashedHostLabel: localHost.label,
          recoveredByLabel: null,
        };
        pendingFailoverRef.current = record;
        failoversRef.current.push(record);
        setStatusMessage(
          `Owner worker on ${localHost.label} abruptly terminated — measuring failover recovery…`,
        );
        return;
      }
    }

    // Otherwise broadcast crash request only if a connected companion tab hosts the owner.
    const peerHost = peers.find((peer) => peer.hostingOwner);
    if (peerHost === undefined) {
      setStatusMessage("No active owner worker currently hosted to terminate.");
      return;
    }
    setStatusMessage(`Sending abrupt owner-crash signal to ${peerHost.label}…`);
    channelRef.current?.postMessage({
      type: "crash-owner",
      runId,
      requestedByTabId: tabId,
      requestedAtMs: now,
    } satisfies ConcurrencyBroadcastMessage);
  }, [peers, tabId]);

  const openCompanionTab = useCallback(() => {
    if (companionUrl.length === 0) return;
    window.open(companionUrl, "_blank");
  }, [companionUrl]);

  const copyCompanionUrl = useCallback(async () => {
    if (companionUrl.length === 0) return;
    try {
      await navigator.clipboard.writeText(companionUrl);
      setCopiedUrl(true);
      setTimeout(() => setCopiedUrl(false), 2_000);
    } catch {
      // Clipboard may be restricted; the URL input remains selectable.
    }
  }, [companionUrl]);

  const stopRun = useCallback(() => {
    stopFlagRef.current = true;
    const runId = activeRunIdRef.current;
    if (runId !== null) {
      channelRef.current?.postMessage({
        type: "stop",
        runId,
      } satisfies ConcurrencyBroadcastMessage);
    }
  }, []);

  const runBenchmark = useCallback(async () => {
    if (activeRunIdRef.current !== null) return;
    setRunning(true);
    setErrorMessage(null);
    setSummary(null);
    setProgressPct(5);
    setLiveStats({ commits: 0, reads: 0, retries: 0, liveUpdates: 0 });
    stopFlagRef.current = false;
    pendingFailoverRef.current = null;
    failoversRef.current = [];

    const runId = shortId("run");
    const dbName = `minnow-conc-${runId}`;
    const durationMs = durationSec * 1_000;
    activeRunIdRef.current = runId;

    const createdHandles: Array<{ id: string; label: string; tracked: TrackedMinnowClient }> = [];
    let progressTimer: ReturnType<typeof setInterval> | undefined;
    let autoCrashTimer: ReturnType<typeof setTimeout> | undefined;

    try {
      if (mode === "single-tab") {
        const usesBroker = typeof SharedWorker === "function";
        const clientCount = usesBroker ? virtualClients : 1;
        setStatusMessage(
          usesBroker
            ? `Connecting ${String(clientCount)} concurrent clients through SharedWorker broker…`
            : "Connecting worker client (SharedWorker unavailable in this browser context)…",
        );

        for (let i = 0; i < clientCount; i += 1) {
          const label = `Client ${String(i + 1)}`;
          const tracked = await connectTrackedMinnowClient({
            database: dbName,
            storage,
            durability,
          });
          createdHandles.push({ id: `client-${String(i + 1)}`, label, tracked });
        }
        activeHandlesRef.current = createdHandles.map(({ label, tracked }) => ({ label, tracked }));
        await Promise.all(createdHandles.map((entry) => entry.tracked.client.ready()));

        const primary = createdHandles[0];
        if (primary === undefined) throw new Error("No clients connected");

        setStatusMessage("Seeding 8-account $80,000 ledger…");
        await initializeLedger(primary.tracked.client, {
          accountsCount: ACCOUNTS_COUNT,
          initialBalance: INITIAL_BALANCE,
        });

        const startedWall = sharedWallNowMs();
        const stopAtMs = startedWall + durationMs;
        const telemetryMap = new Map<
          string,
          { commits: number; reads: number; retries: number; liveUpdates: number }
        >();

        setStatusMessage(
          `Running ${String(clientCount)} concurrent clients for ${String(durationSec)} s…`,
        );
        progressTimer = setInterval(() => {
          const pct = Math.min(
            95,
            Math.round(((sharedWallNowMs() - startedWall) / durationMs) * 90) + 5,
          );
          setProgressPct(pct);
          let commits = 0;
          let reads = 0;
          let retries = 0;
          let liveUpdates = 0;
          for (const snap of telemetryMap.values()) {
            commits += snap.commits;
            reads += snap.reads;
            retries += snap.retries;
            liveUpdates += snap.liveUpdates;
          }
          setLiveStats({ commits, reads, retries, liveUpdates });
        }, 200);

        if (autoCrashOwner) {
          autoCrashTimer = setTimeout(
            () => {
              if (!stopFlagRef.current) triggerOwnerCrash();
            },
            Math.floor(durationMs * 0.45),
          );
        }

        const reports = await Promise.all(
          createdHandles.map((entry) =>
            runPeerWorkload({
              client: entry.tracked.client,
              tabId: entry.id,
              label: entry.label,
              role: "virtual-client",
              accountsCount: ACCOUNTS_COUNT,
              expectedTotalBalance: EXPECTED_TOTAL_BALANCE,
              writers: writersPerTab,
              readers: readersPerTab,
              stopAtMs,
              shouldStop: () => stopFlagRef.current,
              isHostingOwner: entry.tracked.isHostingOwner,
              ownerBootCount: entry.tracked.ownerBootCount,
              onTelemetry: (snap) => {
                telemetryMap.set(entry.id, snap);
              },
              onPostCrashCommit: (startedAtMs, finishedAtMs) => {
                markFailoverRecovered(startedAtMs, finishedAtMs, entry.label);
              },
            }),
          ),
        );

        clearInterval(progressTimer);
        clearTimeout(autoCrashTimer);
        setProgressPct(96);
        setStatusMessage("Verifying ledger invariants and running db.checkIntegrity()…");

        const elapsedMs = Math.max(1, sharedWallNowMs() - startedWall);
        const integrity = await verifyDatabaseLedger(
          primary.tracked.client,
          EXPECTED_TOTAL_BALANCE,
          reports,
          [],
          { durability, hadFailover: failoversRef.current.length > 0 },
        );
        const result = aggregateRunSummary({
          runId,
          mode: "single-tab",
          storage,
          durability,
          elapsedMs,
          reports,
          failovers: failoversRef.current,
          integrity,
        });
        setSummary(result);
        setProgressPct(100);
        setStatusMessage("Complete");
      } else {
        // Real Multi-Tab / Multi-Window Mode
        const activePeers = peers.filter((p) => p.role === "companion");
        const config: ConcurrencyRunConfig = {
          runId,
          dbName,
          storage,
          durability,
          accountsCount: ACCOUNTS_COUNT,
          initialBalance: INITIAL_BALANCE,
          durationMs,
          writersPerTab,
          readersPerTab,
          participantTabIds: activePeers.map((p) => p.tabId),
        };

        setStatusMessage(
          `Connecting controller + ${String(activePeers.length)} companion tab${activePeers.length === 1 ? "" : "s"}…`,
        );

        const controllerTracked = await connectTrackedMinnowClient({
          database: dbName,
          storage,
          durability,
        });
        createdHandles.push({ id: tabId, label: controllerLabel, tracked: controllerTracked });
        activeHandlesRef.current = [{ label: controllerLabel, tracked: controllerTracked }];
        await controllerTracked.client.ready();
        await initializeLedger(controllerTracked.client, {
          accountsCount: ACCOUNTS_COUNT,
          initialBalance: INITIAL_BALANCE,
        });

        // Tell all companion tabs to connect to the same database and wait until ready.
        const peerReadyPromises = activePeers.map(
          (peer) =>
            new Promise<void>((resolve, reject) => {
              const key = `${runId}:${peer.tabId}`;
              const timeout = setTimeout(() => {
                readyWaitersRef.current.delete(key);
                reject(new Error(`Companion ${peer.label} did not become ready in time`));
              }, 10_000);
              readyWaitersRef.current.set(key, {
                resolve: () => {
                  clearTimeout(timeout);
                  readyWaitersRef.current.delete(key);
                  resolve();
                },
                reject: (err) => {
                  clearTimeout(timeout);
                  readyWaitersRef.current.delete(key);
                  reject(err);
                },
              });
            }),
        );

        channelRef.current?.postMessage({
          type: "prepare",
          config,
        } satisfies ConcurrencyBroadcastMessage);

        await Promise.all(peerReadyPromises);

        const expectedPeerIds = new Set(activePeers.map((p) => p.tabId));
        let resolveReports: (() => void) | undefined;
        const reportsReceived = new Promise<void>((resolve) => {
          resolveReports = resolve;
        });
        reportCollectorRef.current = {
          runId,
          expectedTabIds: expectedPeerIds,
          reports: new Map(),
          onAllReceived: () => resolveReports?.(),
        };

        const startAtMs = sharedWallNowMs() + 150;
        const stopAtMs = startAtMs + durationMs;
        channelRef.current?.postMessage({
          type: "start",
          runId,
          startAtMs,
          stopAtMs,
        } satisfies ConcurrencyBroadcastMessage);

        setStatusMessage(
          `Running synchronized stress across ${String(activePeers.length + 1)} tab${activePeers.length === 0 ? "" : "s"}…`,
        );

        const controllerTelemetry = { commits: 0, reads: 0, retries: 0, liveUpdates: 0 };
        progressTimer = setInterval(() => {
          const pct = Math.min(
            95,
            Math.round(((sharedWallNowMs() - startAtMs) / durationMs) * 90) + 5,
          );
          setProgressPct(Math.max(5, pct));
          setLiveStats({ ...controllerTelemetry });
        }, 200);

        if (autoCrashOwner) {
          autoCrashTimer = setTimeout(
            () => {
              if (!stopFlagRef.current) triggerOwnerCrash();
            },
            Math.floor(durationMs * 0.45) + 150,
          );
        }

        const waitMs = Math.max(0, startAtMs - sharedWallNowMs());
        if (waitMs > 0) await new Promise((resolve) => setTimeout(resolve, waitMs));

        const controllerReport = await runPeerWorkload({
          client: controllerTracked.client,
          tabId,
          label: controllerLabel,
          role: "controller",
          accountsCount: ACCOUNTS_COUNT,
          expectedTotalBalance: EXPECTED_TOTAL_BALANCE,
          writers: writersPerTab,
          readers: readersPerTab,
          stopAtMs,
          shouldStop: () => stopFlagRef.current,
          isHostingOwner: controllerTracked.isHostingOwner,
          ownerBootCount: controllerTracked.ownerBootCount,
          onTelemetry: (snap) => {
            Object.assign(controllerTelemetry, snap);
          },
          onPostCrashCommit: (startedAtMs, finishedAtMs) => {
            markFailoverRecovered(startedAtMs, finishedAtMs, controllerLabel);
          },
        });

        clearInterval(progressTimer);
        clearTimeout(autoCrashTimer);
        setProgressPct(94);
        setStatusMessage("Collecting peer tab reports and verifying invariants…");

        if (expectedPeerIds.size > 0) {
          await Promise.race([
            reportsReceived,
            new Promise<void>((resolve) => setTimeout(resolve, 3_000)),
          ]);
        }

        const peerReports = [...reportCollectorRef.current.reports.values()];
        const reportedIds = new Set(peerReports.map((r) => r.tabId));
        const closedTabIds = [...expectedPeerIds].filter((id) => !reportedIds.has(id));
        const allReports = [controllerReport, ...peerReports];

        const elapsedMs = Math.max(1, sharedWallNowMs() - startAtMs);
        const integrity = await verifyDatabaseLedger(
          controllerTracked.client,
          EXPECTED_TOTAL_BALANCE,
          allReports,
          closedTabIds,
          { durability, hadFailover: failoversRef.current.length > 0 },
        );
        const result = aggregateRunSummary({
          runId,
          mode: "multi-tab",
          storage,
          durability,
          elapsedMs,
          reports: allReports,
          failovers: failoversRef.current,
          integrity,
        });
        setSummary(result);
        setProgressPct(100);
        setStatusMessage(
          closedTabIds.length > 0
            ? `Complete (${String(closedTabIds.length)} companion tab closed mid-run — surviving tabs verified!)`
            : "Complete",
        );
      }
    } catch (error) {
      setErrorMessage(error instanceof Error ? error.message : String(error));
      setStatusMessage("Failed");
    } finally {
      clearInterval(progressTimer);
      clearTimeout(autoCrashTimer);
      activeRunIdRef.current = null;
      reportCollectorRef.current = null;
      activeHandlesRef.current = [];
      await Promise.all(createdHandles.map((h) => h.tracked.close().catch(() => undefined)));
      // Best-effort cleanup of the ephemeral benchmark database once all handles close.
      void import("@minnowdb/core/storage/auto")
        .then(({ deleteDatabase }) => deleteDatabase(dbName))
        .catch(() => undefined);
      setRunning(false);
    }
  }, [
    autoCrashOwner,
    durability,
    durationSec,
    markFailoverRecovered,
    mode,
    peers,
    readersPerTab,
    storage,
    tabId,
    triggerOwnerCrash,
    virtualClients,
    writersPerTab,
  ]);

  const companionPeers = peers.filter((p) => p.role === "companion");

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-wrap gap-2">
        {(
          [
            {
              id: "single-tab",
              label: "Single-Tab Multi-Client",
              note: "Instant 1-click stress with N independent clients on this tab",
            },
            {
              id: "multi-tab",
              label: `Real Multi-Tab / Multi-Window (${String(companionPeers.length + 1)} tab${companionPeers.length === 0 ? "" : "s"})`,
              note: "Open companion tabs and coordinate a synchronized cross-tab stress run",
            },
          ] as const
        ).map((choice) => (
          <button
            key={choice.id}
            type="button"
            disabled={running}
            aria-pressed={mode === choice.id}
            title={choice.note}
            onClick={() => setMode(choice.id)}
            className={
              mode === choice.id
                ? "rounded-lg border border-fd-primary bg-fd-primary/10 px-3.5 py-2 text-sm font-medium text-fd-primary"
                : "rounded-lg border border-fd-border px-3.5 py-2 text-sm hover:bg-fd-accent disabled:opacity-50"
            }
          >
            {choice.label}
          </button>
        ))}
      </div>

      {mode === "multi-tab" ? (
        <div className="flex flex-col gap-3 rounded-xl border border-fd-border bg-fd-muted/30 p-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h3 className="text-sm font-semibold">
                Connected browser tabs: {String(companionPeers.length + 1)}
              </h3>
              <p className="text-xs text-fd-muted-foreground">
                Open 1–3 companion tabs (or drag one into a separate window). All tabs coordinate
                over <code>BroadcastChannel</code> and share one Minnow owner worker via Web Locks +
                SharedWorker.
              </p>
            </div>
            <div className="flex flex-wrap gap-2">
              <button
                type="button"
                disabled={running}
                onClick={openCompanionTab}
                className="rounded-lg bg-fd-primary px-3.5 py-1.5 text-xs font-medium text-fd-primary-foreground disabled:opacity-50"
              >
                + Open companion tab
              </button>
              <button
                type="button"
                onClick={() => void copyCompanionUrl()}
                className="rounded-lg border border-fd-border px-3 py-1.5 text-xs font-medium hover:bg-fd-accent"
              >
                {copiedUrl ? "Copied!" : "Copy companion URL"}
              </button>
            </div>
          </div>

          <div className="flex items-center gap-2">
            <input
              type="text"
              readOnly
              aria-label="Companion tab URL"
              value={companionUrl}
              onFocus={(event) => event.currentTarget.select()}
              className="w-full rounded-md border border-fd-border bg-fd-background px-2.5 py-1 font-mono text-xs text-fd-muted-foreground"
            />
          </div>

          <div className="grid gap-2 sm:grid-cols-3">
            <div className="flex items-center justify-between rounded-lg border border-fd-border bg-fd-background px-3 py-2 text-xs">
              <div>
                <div className="font-semibold">{controllerLabel} (this tab)</div>
                <div className="text-fd-muted-foreground">Coordinator + worker</div>
              </div>
              <span className="rounded bg-emerald-500/15 px-2 py-0.5 font-medium text-emerald-700 dark:text-emerald-400">
                Connected
              </span>
            </div>
            {companionPeers.map((peer) => (
              <div
                key={peer.tabId}
                className="flex items-center justify-between rounded-lg border border-fd-border bg-fd-background px-3 py-2 text-xs"
              >
                <div>
                  <div className="font-semibold">{peer.label}</div>
                  <div className="text-fd-muted-foreground tabular-nums">
                    {String(peer.liveCommits)} writes · {String(peer.liveReads)} reads
                  </div>
                </div>
                {peer.hostingOwner ? (
                  <span className="rounded bg-fd-primary/15 px-2 py-0.5 font-medium text-fd-primary">
                    Owner Host
                  </span>
                ) : (
                  <span className="rounded bg-fd-muted px-2 py-0.5 text-fd-muted-foreground">
                    Peer
                  </span>
                )}
              </div>
            ))}
          </div>
        </div>
      ) : null}

      <div className="grid gap-5 rounded-xl border border-fd-border p-5 sm:grid-cols-3">
        <fieldset>
          <legend className="mb-2 text-sm font-semibold">Storage &amp; Durability</legend>
          <div className="flex flex-wrap gap-1.5">
            {(
              [
                { id: "auto", label: "Auto (OPFS/IDB)" },
                { id: "opfs", label: "OPFS" },
                { id: "indexeddb", label: "IndexedDB" },
              ] as const
            ).map((choice) => (
              <button
                key={choice.id}
                type="button"
                disabled={running}
                aria-pressed={storage === choice.id}
                onClick={() => setStorage(choice.id)}
                className={
                  storage === choice.id
                    ? "rounded-md border border-fd-primary bg-fd-primary/10 px-2.5 py-1 text-xs font-medium text-fd-primary"
                    : "rounded-md border border-fd-border px-2.5 py-1 text-xs hover:bg-fd-accent disabled:opacity-50"
                }
              >
                {choice.label}
              </button>
            ))}
          </div>
          <div className="mt-2.5 flex flex-wrap gap-1.5">
            {(
              [
                { id: "strict", label: "Strict WAL flush" },
                { id: "relaxed", label: "Relaxed durability" },
              ] as const
            ).map((choice) => (
              <button
                key={choice.id}
                type="button"
                disabled={running}
                aria-pressed={durability === choice.id}
                onClick={() => setDurability(choice.id)}
                className={
                  durability === choice.id
                    ? "rounded-md border border-fd-primary bg-fd-primary/10 px-2.5 py-1 text-xs font-medium text-fd-primary"
                    : "rounded-md border border-fd-border px-2.5 py-1 text-xs hover:bg-fd-accent disabled:opacity-50"
                }
              >
                {choice.label}
              </button>
            ))}
          </div>
        </fieldset>

        <fieldset>
          <legend className="mb-2 text-sm font-semibold">Concurrency Workload</legend>
          <div className="flex flex-col gap-2 text-xs">
            {mode === "single-tab" ? (
              <div className="flex items-center gap-2">
                <span className="w-24 text-fd-muted-foreground">Clients</span>
                {[2, 4, 8].map((count) => (
                  <button
                    key={count}
                    type="button"
                    disabled={running}
                    aria-pressed={virtualClients === count}
                    onClick={() => setVirtualClients(count)}
                    className={
                      virtualClients === count
                        ? "rounded border border-fd-primary bg-fd-primary/10 px-2 py-0.5 font-medium text-fd-primary"
                        : "rounded border border-fd-border px-2 py-0.5 hover:bg-fd-accent disabled:opacity-50"
                    }
                  >
                    {String(count)}
                  </button>
                ))}
              </div>
            ) : null}
            <div className="flex items-center gap-2">
              <span className="w-24 text-fd-muted-foreground">Writers / tab</span>
              {[1, 2, 4].map((count) => (
                <button
                  key={count}
                  type="button"
                  disabled={running}
                  aria-pressed={writersPerTab === count}
                  onClick={() => setWritersPerTab(count)}
                  className={
                    writersPerTab === count
                      ? "rounded border border-fd-primary bg-fd-primary/10 px-2 py-0.5 font-medium text-fd-primary"
                      : "rounded border border-fd-border px-2 py-0.5 hover:bg-fd-accent disabled:opacity-50"
                  }
                >
                  {String(count)}
                </button>
              ))}
            </div>
            <div className="flex items-center gap-2">
              <span className="w-24 text-fd-muted-foreground">Readers / tab</span>
              {[1, 2, 4].map((count) => (
                <button
                  key={count}
                  type="button"
                  disabled={running}
                  aria-pressed={readersPerTab === count}
                  onClick={() => setReadersPerTab(count)}
                  className={
                    readersPerTab === count
                      ? "rounded border border-fd-primary bg-fd-primary/10 px-2 py-0.5 font-medium text-fd-primary"
                      : "rounded border border-fd-border px-2 py-0.5 hover:bg-fd-accent disabled:opacity-50"
                  }
                >
                  {String(count)}
                </button>
              ))}
            </div>
          </div>
        </fieldset>

        <fieldset>
          <legend className="mb-2 text-sm font-semibold">Duration &amp; Resiliency</legend>
          <div className="flex flex-wrap gap-1.5">
            {[3, 5, 10, 20].map((sec) => (
              <button
                key={sec}
                type="button"
                disabled={running}
                aria-pressed={durationSec === sec}
                onClick={() => setDurationSec(sec)}
                className={
                  durationSec === sec
                    ? "rounded-md border border-fd-primary bg-fd-primary/10 px-2.5 py-1 text-xs font-medium text-fd-primary"
                    : "rounded-md border border-fd-border px-2.5 py-1 text-xs hover:bg-fd-accent disabled:opacity-50"
                }
              >
                {String(sec)} s
              </button>
            ))}
          </div>
          <label className="mt-3 flex items-start gap-2 text-xs">
            <input
              type="checkbox"
              className="mt-0.5"
              checked={autoCrashOwner}
              disabled={running}
              onChange={(event) => setAutoCrashOwner(event.currentTarget.checked)}
            />
            <span>
              <strong>Owner-kill resiliency mode:</strong> abruptly terminate the elected owner
              worker mid-flight and measure failover recovery + zero lost commits.
            </span>
          </label>
        </fieldset>
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <button
          type="button"
          onClick={running ? stopRun : () => void runBenchmark()}
          className="rounded-lg bg-fd-primary px-4 py-2 text-sm font-medium text-fd-primary-foreground"
        >
          {running ? "Stop" : "Run stress benchmark"}
        </button>
        {running ? (
          <button
            type="button"
            onClick={triggerOwnerCrash}
            className="rounded-lg border border-amber-500/60 bg-amber-500/10 px-3.5 py-2 text-sm font-medium text-amber-700 hover:bg-amber-500/20 dark:text-amber-300"
          >
            Crash active owner worker now
          </button>
        ) : null}
        {running ? (
          <div className="flex flex-1 items-center gap-3">
            <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-fd-border">
              <div
                className="h-full bg-fd-primary transition-[width] duration-200"
                style={{ width: `${String(progressPct)}%` }}
              />
            </div>
            <span className="text-xs text-fd-muted-foreground tabular-nums">
              {statusMessage} ({String(liveStats.commits)} writes · {String(liveStats.reads)} reads)
            </span>
          </div>
        ) : statusMessage.length > 0 ? (
          <span className="text-xs text-fd-muted-foreground">{statusMessage}</span>
        ) : null}
      </div>

      {errorMessage !== null ? (
        <p className="rounded-lg border border-red-500/40 bg-red-500/5 p-3 text-sm text-red-500">
          {errorMessage}
        </p>
      ) : null}

      {summary !== null ? <ConcurrencyResults summary={summary} /> : null}
    </div>
  );
}
