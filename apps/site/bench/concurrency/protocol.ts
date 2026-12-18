/**
 * Shared protocol, invariant verification, and latency statistics for the Minnow
 * concurrency demo and multi-tab / multi-window resiliency stress benchmark.
 */

export type ConcurrencyStorage = "auto" | "opfs" | "indexeddb";
export type ConcurrencyDurability = "strict" | "relaxed";
export type ConcurrencyMode = "single-tab" | "multi-tab";

export interface LatencySummary {
  count: number;
  minMs: number;
  p50Ms: number;
  p95Ms: number;
  p99Ms: number;
  maxMs: number;
}

export interface ConcurrencyRunConfig {
  runId: string;
  dbName: string;
  storage: ConcurrencyStorage;
  durability: ConcurrencyDurability;
  accountsCount: number;
  initialBalance: number;
  durationMs: number;
  writersPerTab: number;
  readersPerTab: number;
  /** Explicit companion tab IDs invited to this run; uninvited late tabs ignore prepare/start. */
  participantTabIds?: string[];
}

export interface CommittedTransferRecord {
  transferId: string;
  tabId: string;
  seq: number;
  amount: number;
  committedAtMs: number;
}

export interface TabRunReport {
  tabId: string;
  label: string;
  role: "controller" | "companion" | "virtual-client";
  hostedOwner: boolean;
  ownerBoots: number;
  commits: number;
  reads: number;
  retries: number;
  errors: number;
  tornReads: number;
  liveUpdates: number;
  durationMs: number;
  commitLatenciesMs: number[];
  readLatenciesMs: number[];
  livePropagationLatenciesMs: number[];
  committedTransfers: CommittedTransferRecord[];
  lastError?: string;
}

export interface FailoverEvent {
  triggeredAtMs: number;
  recoveredAtMs: number | null;
  recoveryMs: number | null;
  crashedHostLabel: string;
  recoveredByLabel: string | null;
}

export interface IntegrityVerification {
  passed: boolean;
  expectedTotalBalance: number;
  observedTotalBalance: number;
  balanceConserved: boolean;
  expectedTransfers: number;
  observedTransfers: number;
  distinctTransfers: number;
  missingCommitIds: string[];
  duplicateTransfers: number;
  unexpectedExtraTransfers: number;
  nonRetryableErrors: number;
  survivingClosedTabCommits: number;
  nonMonotonicPeers: string[];
  tornReads: number;
  storageCheckOk: boolean | null;
  storageCheckIssues: string[];
  /** True when missing commits are expected un-flushed tail commits under relaxed durability + abrupt crash. */
  relaxedCrashLossAllowed?: boolean;
}

export interface ConcurrencyRunSummary {
  runId: string;
  mode: ConcurrencyMode;
  storage: ConcurrencyStorage;
  durability: ConcurrencyDurability;
  elapsedMs: number;
  tabCount: number;
  totalCommits: number;
  totalReads: number;
  totalOps: number;
  aggregateOpsPerSec: number;
  commitsPerSec: number;
  readsPerSec: number;
  totalRetries: number;
  retryRatePct: number;
  totalErrors: number;
  totalLiveUpdates: number;
  commitLatency: LatencySummary;
  readLatency: LatencySummary;
  livePropagationLatency: LatencySummary;
  failovers: FailoverEvent[];
  tabs: TabRunReport[];
  integrity: IntegrityVerification;
}

export interface PeerPresence {
  tabId: string;
  label: string;
  role: "controller" | "companion";
  status: string;
  hostingOwner: boolean;
  ownerBoots: number;
  lastSeenMs: number;
  liveCommits: number;
  liveReads: number;
  liveRetries: number;
  liveEvents: number;
}

export type ConcurrencyBroadcastMessage =
  | {
      type: "hello";
      tabId: string;
      label: string;
      role: "controller" | "companion";
      status: string;
      hostingOwner: boolean;
      ownerBoots: number;
      ts: number;
    }
  | {
      type: "heartbeat";
      tabId: string;
      label: string;
      role: "controller" | "companion";
      status: string;
      hostingOwner: boolean;
      ownerBoots: number;
      liveCommits: number;
      liveReads: number;
      liveRetries: number;
      liveEvents: number;
      ts: number;
    }
  | {
      type: "bye";
      tabId: string;
    }
  | {
      type: "prepare";
      config: ConcurrencyRunConfig;
    }
  | {
      type: "ready";
      runId: string;
      tabId: string;
    }
  | {
      type: "prepare-error";
      runId: string;
      tabId: string;
      message: string;
    }
  | {
      type: "start";
      runId: string;
      startAtMs: number;
      stopAtMs: number;
    }
  | {
      type: "stop";
      runId: string;
    }
  | {
      type: "crash-owner";
      runId: string;
      requestedByTabId: string;
      requestedAtMs: number;
    }
  | {
      type: "owner-crashed";
      runId: string;
      crashedTabId: string;
      crashedLabel: string;
      crashedAtMs: number;
    }
  | {
      type: "report";
      runId: string;
      report: TabRunReport;
    };

export const CONCURRENCY_CHANNEL_PREFIX = "minnow-concurrency-bench:";

export function concurrencyChannelName(sessionId: string): string {
  return `${CONCURRENCY_CHANNEL_PREFIX}${sessionId}`;
}

/** High-resolution epoch timestamp comparable across same-origin tabs. */
export function sharedWallNowMs(): number {
  if (typeof performance !== "undefined" && typeof performance.timeOrigin === "number") {
    return performance.timeOrigin + performance.now();
  }
  return Date.now();
}

export function summarizeLatencies(samples: readonly number[]): LatencySummary {
  if (samples.length === 0) {
    return { count: 0, minMs: 0, p50Ms: 0, p95Ms: 0, p99Ms: 0, maxMs: 0 };
  }
  const sorted = [...samples]
    .filter((value) => Number.isFinite(value) && value >= 0)
    .sort((a, b) => a - b);
  if (sorted.length === 0) {
    return { count: 0, minMs: 0, p50Ms: 0, p95Ms: 0, p99Ms: 0, maxMs: 0 };
  }
  const pick = (fraction: number): number => {
    const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(sorted.length * fraction) - 1));
    return sorted[idx] ?? 0;
  };
  return {
    count: sorted.length,
    minMs: sorted[0] ?? 0,
    p50Ms: pick(0.5),
    p95Ms: pick(0.95),
    p99Ms: pick(0.99),
    maxMs: sorted[sorted.length - 1] ?? 0,
  };
}

export interface StoredTransferRow {
  transferId: string;
  tabId: string;
  seq: number;
}

export function verifyLedgerIntegrity(input: {
  expectedTotalBalance: number;
  observedTotalBalance: number;
  reports: readonly TabRunReport[];
  storedTransfers: readonly StoredTransferRow[];
  storageCheckOk: boolean | null;
  storageCheckIssues?: readonly string[];
  closedTabIds?: readonly string[];
  durability?: ConcurrencyDurability;
  hadFailover?: boolean;
}): IntegrityVerification {
  const expectedById = new Map<string, CommittedTransferRecord>();
  const nonMonotonicPeers = new Set<string>();
  const closedTabs = new Set(input.closedTabIds ?? []);

  for (const report of input.reports) {
    let lastSeq = 0;
    for (const commit of report.committedTransfers) {
      if (commit.seq <= lastSeq) nonMonotonicPeers.add(report.label);
      lastSeq = commit.seq;
      expectedById.set(commit.transferId, commit);
    }
  }

  const storedIds = new Set<string>();
  let duplicateTransfers = 0;
  let survivingClosedTabCommits = 0;
  let unexpectedExtraTransfers = 0;
  for (const row of input.storedTransfers) {
    if (storedIds.has(row.transferId)) {
      duplicateTransfers += 1;
    } else {
      storedIds.add(row.transferId);
      if (!expectedById.has(row.transferId)) {
        if (closedTabs.has(row.tabId)) {
          survivingClosedTabCommits += 1;
        } else {
          unexpectedExtraTransfers += 1;
        }
      }
    }
  }

  const missingCommitIds: string[] = [];
  for (const transferId of expectedById.keys()) {
    if (!storedIds.has(transferId)) {
      missingCommitIds.push(transferId);
    }
  }

  const tornReads = input.reports.reduce((total, report) => total + report.tornReads, 0);
  const nonRetryableErrors = input.reports.reduce((total, report) => total + report.errors, 0);
  const hasCommits = expectedById.size > 0 || survivingClosedTabCommits > 0;
  const balanceConserved = input.observedTotalBalance === input.expectedTotalBalance;
  const storageCheckIssues = [...(input.storageCheckIssues ?? [])];
  const relaxedCrashLossAllowed = input.durability === "relaxed" && input.hadFailover === true;
  const durabilityOk = missingCommitIds.length === 0 || relaxedCrashLossAllowed;
  const passed =
    balanceConserved &&
    hasCommits &&
    nonRetryableErrors === 0 &&
    durabilityOk &&
    duplicateTransfers === 0 &&
    unexpectedExtraTransfers === 0 &&
    nonMonotonicPeers.size === 0 &&
    tornReads === 0 &&
    input.storageCheckOk !== false;

  return {
    passed,
    expectedTotalBalance: input.expectedTotalBalance,
    observedTotalBalance: input.observedTotalBalance,
    balanceConserved,
    expectedTransfers: expectedById.size,
    observedTransfers: input.storedTransfers.length,
    distinctTransfers: storedIds.size,
    missingCommitIds,
    duplicateTransfers,
    unexpectedExtraTransfers,
    nonRetryableErrors,
    survivingClosedTabCommits,
    nonMonotonicPeers: [...nonMonotonicPeers],
    tornReads,
    storageCheckOk: input.storageCheckOk,
    storageCheckIssues,
    ...(relaxedCrashLossAllowed ? { relaxedCrashLossAllowed: true } : {}),
  };
}

export function aggregateRunSummary(input: {
  runId: string;
  mode: ConcurrencyMode;
  storage: ConcurrencyStorage;
  durability: ConcurrencyDurability;
  elapsedMs: number;
  reports: readonly TabRunReport[];
  failovers: readonly FailoverEvent[];
  integrity: IntegrityVerification;
}): ConcurrencyRunSummary {
  const totalCommits = input.reports.reduce((sum, r) => sum + r.commits, 0);
  const totalReads = input.reports.reduce((sum, r) => sum + r.reads, 0);
  const totalOps = totalCommits + totalReads;
  const totalRetries = input.reports.reduce((sum, r) => sum + r.retries, 0);
  const totalErrors = input.reports.reduce((sum, r) => sum + r.errors, 0);
  const totalLiveUpdates = input.reports.reduce((sum, r) => sum + r.liveUpdates, 0);
  const seconds = Math.max(input.elapsedMs / 1_000, 0.001);

  const commitSamples = input.reports.flatMap((r) => r.commitLatenciesMs);
  const readSamples = input.reports.flatMap((r) => r.readLatenciesMs);
  const liveSamples = input.reports.flatMap((r) => r.livePropagationLatenciesMs);
  const writeAttempts = totalCommits + totalRetries;

  return {
    runId: input.runId,
    mode: input.mode,
    storage: input.storage,
    durability: input.durability,
    elapsedMs: input.elapsedMs,
    tabCount: input.reports.length,
    totalCommits,
    totalReads,
    totalOps,
    aggregateOpsPerSec: totalOps / seconds,
    commitsPerSec: totalCommits / seconds,
    readsPerSec: totalReads / seconds,
    totalRetries,
    retryRatePct: writeAttempts > 0 ? (totalRetries / writeAttempts) * 100 : 0,
    totalErrors,
    totalLiveUpdates,
    commitLatency: summarizeLatencies(commitSamples),
    readLatency: summarizeLatencies(readSamples),
    livePropagationLatency: summarizeLatencies(liveSamples),
    failovers: [...input.failovers],
    tabs: [...input.reports],
    integrity: input.integrity,
  };
}

export const LEDGER_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS accounts (
    account_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    balance INTEGER NOT NULL CHECK (balance >= 0),
    version INTEGER NOT NULL DEFAULT 0
  )`,
  `CREATE TABLE IF NOT EXISTS transfers (
    transfer_id TEXT PRIMARY KEY,
    tab_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    from_id INTEGER NOT NULL,
    to_id INTEGER NOT NULL,
    amount INTEGER NOT NULL,
    created_at BIGINT NOT NULL
  )`,
];

export function numericCell(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "string" && value.length > 0) return Number(value);
  return 0;
}
