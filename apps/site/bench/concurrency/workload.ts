"use client";
/**
 * Real Minnow 1.0 concurrent workload executor used by both single-tab multi-client mode
 * and real multi-tab / multi-window stress runs.
 */
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import {
  LEDGER_SCHEMA_SQL,
  numericCell,
  sharedWallNowMs,
  verifyLedgerIntegrity,
  type CommittedTransferRecord,
  type IntegrityVerification,
  type StoredTransferRow,
  type TabRunReport,
} from "./protocol";

export interface LedgerInitOptions {
  accountsCount: number;
  initialBalance: number;
}

export async function initializeLedger(
  client: MinnowDatabaseClient,
  options: LedgerInitOptions,
): Promise<void> {
  for (const ddl of LEDGER_SCHEMA_SQL) {
    await client.execute(ddl);
  }
  await client.transaction(async (tx) => {
    await tx.execute("DELETE FROM transfers");
    await tx.execute("DELETE FROM accounts");
    for (let id = 1; id <= options.accountsCount; id += 1) {
      await tx.execute(
        "INSERT INTO accounts (account_id, name, balance, version) VALUES ($1, $2, $3, 0)",
        [id, `Account ${String(id)}`, options.initialBalance],
      );
    }
  });
}

function isRetryableFailoverError(error: unknown): {
  retryable: boolean;
  effect: "none" | "unknown";
} {
  if (typeof error !== "object" || error === null) {
    return { retryable: false, effect: "unknown" };
  }
  const name = "name" in error ? String(error.name) : "";
  const code = "code" in error ? String(error.code) : "";
  const effect =
    "effect" in error && (error.effect === "none" || error.effect === "unknown")
      ? error.effect
      : "unknown";
  if (
    name === "SessionLostError" ||
    name === "OutcomeUnknownError" ||
    name === "OwnerUnreachableError" ||
    name === "OwnerUnresponsiveError" ||
    name === "RequestExpiredError" ||
    code === "MINNOW_SESSION_LOST" ||
    code === "MINNOW_OUTCOME_UNKNOWN" ||
    code === "MINNOW_OWNER_UNREACHABLE" ||
    code === "MINNOW_OWNER_UNRESPONSIVE" ||
    code === "MINNOW_REQUEST_EXPIRED"
  ) {
    return { retryable: true, effect };
  }
  return { retryable: false, effect: "unknown" };
}

/**
 * Waits until the client reconnects to a live owner (unlike `client.ready()`, which resolves
 * immediately once the initial connection succeeded). Bounded by `stopAtMs` / `shouldStop`.
 */
async function waitForClientReady(
  client: MinnowDatabaseClient,
  stopAtMs?: number,
  shouldStop?: () => boolean,
): Promise<void> {
  if (client.status === "ready") return;
  if (client.status === "closed" || shouldStop?.() === true) return;
  const remaining =
    stopAtMs === undefined ? 2_000 : Math.max(25, Math.min(2_000, stopAtMs - sharedWallNowMs()));
  await new Promise<void>((resolve) => {
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      unsub();
      resolve();
    };
    const timer = setTimeout(finish, remaining);
    const unsub = client.onStatusChange((status) => {
      if (status === "ready" || status === "closed") finish();
    });
    if (client.status === "ready" || client.status === "closed") finish();
  });
}

export async function executeAtomicTransfer(
  client: MinnowDatabaseClient,
  params: {
    tabId: string;
    seq: number;
    accountsCount: number;
    amount: number;
    seedOffset?: number;
  },
): Promise<
  | { outcome: "committed"; record: CommittedTransferRecord; latencyMs: number }
  | { outcome: "retried"; latencyMs: number }
> {
  const transferId = `${params.tabId}:${String(params.seq)}`;
  const started = performance.now();
  const base = Math.abs(params.seq + (params.seedOffset ?? 0));
  let fromId = (base % params.accountsCount) + 1;
  let toId =
    ((base + 1 + (base % Math.max(1, params.accountsCount - 1))) % params.accountsCount) + 1;
  if (toId === fromId) toId = (fromId % params.accountsCount) + 1;
  let committedAtMs = Math.round(sharedWallNowMs());

  try {
    await client.transaction(async (tx) => {
      const fromRes = await tx.query<{ balance: number }>(
        "SELECT balance FROM accounts WHERE account_id = $1",
        [fromId],
      );
      const fromBal = numericCell(fromRes.rows()[0]?.balance);
      if (fromBal < params.amount) {
        const richest = await tx.query<{ account_id: number }>(
          "SELECT account_id FROM accounts ORDER BY balance DESC, account_id ASC LIMIT 1",
        );
        const alt = numericCell(richest.rows()[0]?.account_id);
        if (alt > 0 && alt !== toId) {
          fromId = alt;
        } else {
          const swap = fromId;
          fromId = toId;
          toId = swap;
        }
      }
      await tx.execute(
        "UPDATE accounts SET balance = balance - $1, version = version + 1 WHERE account_id = $2",
        [params.amount, fromId],
      );
      await tx.execute(
        "UPDATE accounts SET balance = balance + $1, version = version + 1 WHERE account_id = $2",
        [params.amount, toId],
      );
      // Stamp right before the final INSERT + COMMIT so propagation latency excludes lock wait,
      // balance reads, and the two account UPDATEs.
      committedAtMs = Math.round(sharedWallNowMs());
      await tx.execute(
        "INSERT INTO transfers (transfer_id, tab_id, seq, from_id, to_id, amount, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        [transferId, params.tabId, params.seq, fromId, toId, params.amount, committedAtMs],
      );
    });
    return {
      outcome: "committed",
      latencyMs: performance.now() - started,
      record: {
        transferId,
        tabId: params.tabId,
        seq: params.seq,
        amount: params.amount,
        committedAtMs,
      },
    };
  } catch (error) {
    const info = isRetryableFailoverError(error);
    if (!info.retryable) throw error;
    // Wait for automatic owner failover and inspect the ledger if effect was unknown.
    await waitForClientReady(client);
    if (info.effect === "unknown") {
      try {
        const check = await client.query<{ transfer_id: string }>(
          "SELECT transfer_id FROM transfers WHERE transfer_id = $1",
          [transferId],
        );
        if (check.rows().length > 0) {
          return {
            outcome: "committed",
            latencyMs: performance.now() - started,
            record: {
              transferId,
              tabId: params.tabId,
              seq: params.seq,
              amount: params.amount,
              committedAtMs,
            },
          };
        }
      } catch {
        // Still reconnecting; let the caller count this as a retry.
      }
    }
    return { outcome: "retried", latencyMs: performance.now() - started };
  }
}

export interface RunPeerWorkloadOptions {
  client: MinnowDatabaseClient;
  tabId: string;
  label: string;
  role: TabRunReport["role"];
  accountsCount: number;
  expectedTotalBalance: number;
  writers: number;
  readers: number;
  stopAtMs: number;
  shouldStop: () => boolean;
  isHostingOwner: () => boolean;
  ownerBootCount: () => number;
  onTelemetry?: (snapshot: {
    commits: number;
    reads: number;
    retries: number;
    liveUpdates: number;
  }) => void;
  onPostCrashCommit?: (commitStartedWallMs: number, commitFinishedWallMs: number) => void;
}

export async function runPeerWorkload(options: RunPeerWorkloadOptions): Promise<TabRunReport> {
  const startedAt = performance.now();
  const commitLatenciesMs: number[] = [];
  const readLatenciesMs: number[] = [];
  const livePropagationLatenciesMs: number[] = [];
  const committedTransfers: CommittedTransferRecord[] = [];

  let commits = 0;
  let reads = 0;
  let retries = 0;
  let errors = 0;
  let tornReads = 0;
  let liveUpdates = 0;
  let nextSeq = 0;
  let lastError: string | undefined;
  let everHostedOwner = options.isHostingOwner();

  // Subscribe to a real live query over transfers to measure cross-client / cross-tab propagation latency.
  const liveStore = options.client.liveQuery(
    "SELECT COUNT(*) AS cnt, MAX(created_at) AS latest_at FROM transfers",
  );
  let lastSeenCount = -1;
  const unsubLive = liveStore.subscribe(() => {
    const snap = liveStore.getSnapshot();
    if (snap.status !== "ready") return;
    const row = snap.rows[0];
    const count = numericCell(row?.cnt);
    const latestAt = numericCell(row?.latest_at);
    if (lastSeenCount === -1) {
      lastSeenCount = count;
      return;
    }
    if (count > lastSeenCount) {
      lastSeenCount = count;
      liveUpdates += 1;
      if (latestAt > 0) {
        const delta = sharedWallNowMs() - latestAt;
        if (Number.isFinite(delta) && delta >= 0 && delta < 30_000) {
          livePropagationLatenciesMs.push(delta);
        }
      }
    }
  });

  // Wait briefly for the initial live query snapshot so subsequent commits register as real deltas.
  await new Promise<void>((resolve) => {
    const snap = liveStore.getSnapshot();
    if (snap.status === "ready") {
      resolve();
      return;
    }
    const timer = setTimeout(resolve, 1_000);
    const stopWait = liveStore.subscribe(() => {
      if (liveStore.getSnapshot().status === "ready") {
        clearTimeout(timer);
        stopWait();
        resolve();
      }
    });
  });

  const telemetryInterval = setInterval(() => {
    if (options.isHostingOwner()) everHostedOwner = true;
    options.onTelemetry?.({ commits, reads, retries, liveUpdates });
  }, 200);

  const running = (): boolean => !options.shouldStop() && sharedWallNowMs() < options.stopAtMs;

  const writerLoop = async (workerIndex: number): Promise<void> => {
    while (running()) {
      const seq = ++nextSeq;
      const attemptStartedWallMs = sharedWallNowMs();
      try {
        const res = await executeAtomicTransfer(options.client, {
          tabId: options.tabId,
          seq,
          accountsCount: options.accountsCount,
          amount: 1 + ((seq + workerIndex) % 25),
          seedOffset: workerIndex * 7,
        });
        if (options.isHostingOwner()) everHostedOwner = true;
        if (res.outcome === "committed") {
          commits += 1;
          commitLatenciesMs.push(res.latencyMs);
          committedTransfers.push(res.record);
          options.onPostCrashCommit?.(attemptStartedWallMs, sharedWallNowMs());
        } else {
          retries += 1;
        }
      } catch (error) {
        const info = isRetryableFailoverError(error);
        if (info.retryable) {
          retries += 1;
          await waitForClientReady(options.client, options.stopAtMs, options.shouldStop);
        } else {
          errors += 1;
          lastError = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
          // Brief backoff on unexpected errors so we don't tight-spin.
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
    }
  };

  const readerLoop = async (): Promise<void> => {
    while (running()) {
      const t0 = performance.now();
      try {
        const res = await options.client.query<{ total: number }>(
          "SELECT SUM(balance) AS total FROM accounts",
        );
        const dt = performance.now() - t0;
        const total = numericCell(res.rows()[0]?.total);
        reads += 1;
        readLatenciesMs.push(dt);
        if (total !== options.expectedTotalBalance) {
          tornReads += 1;
        }
      } catch (error) {
        const info = isRetryableFailoverError(error);
        if (info.retryable) {
          retries += 1;
          await waitForClientReady(options.client, options.stopAtMs, options.shouldStop);
        } else {
          errors += 1;
          lastError = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
    }
  };

  try {
    const tasks: Array<Promise<void>> = [];
    for (let i = 0; i < options.writers; i += 1) tasks.push(writerLoop(i));
    for (let i = 0; i < options.readers; i += 1) tasks.push(readerLoop());
    await Promise.all(tasks);
  } finally {
    clearInterval(telemetryInterval);
    unsubLive();
    await liveStore.close().catch(() => undefined);
  }

  // Ensure monotonic sort order on committedTransfers (concurrent writer loops on the same tab
  // can finish out of seq order when multiple writers per tab race).
  committedTransfers.sort((a, b) => a.seq - b.seq);

  return {
    tabId: options.tabId,
    label: options.label,
    role: options.role,
    hostedOwner: everHostedOwner || options.isHostingOwner(),
    ownerBoots: options.ownerBootCount(),
    commits,
    reads,
    retries,
    errors,
    tornReads,
    liveUpdates,
    durationMs: performance.now() - startedAt,
    commitLatenciesMs,
    readLatenciesMs,
    livePropagationLatenciesMs,
    committedTransfers,
    ...(lastError === undefined ? {} : { lastError }),
  };
}

export async function verifyDatabaseLedger(
  client: MinnowDatabaseClient,
  expectedTotalBalance: number,
  reports: readonly TabRunReport[],
  closedTabIds: readonly string[] = [],
  options?: {
    durability?: "strict" | "relaxed";
    hadFailover?: boolean;
  },
): Promise<IntegrityVerification> {
  await client.ready();
  await waitForClientReady(client);
  const [balanceRes, transfersRes] = await Promise.all([
    client.query<{ total: number }>("SELECT SUM(balance) AS total FROM accounts"),
    client.query<{ transfer_id: string; tab_id: string; seq: number }>(
      "SELECT transfer_id, tab_id, seq FROM transfers",
    ),
  ]);
  const observedTotalBalance = numericCell(balanceRes.rows()[0]?.total);
  const storedTransfers: StoredTransferRow[] = transfersRes.rows().map((row) => ({
    transferId: row.transfer_id,
    tabId: row.tab_id,
    seq: numericCell(row.seq),
  }));

  let storageCheckOk: boolean | null;
  let storageCheckIssues: string[];
  try {
    const report = await client.checkIntegrity();
    storageCheckOk = report.ok;
    storageCheckIssues = [...report.issues];
  } catch (error) {
    storageCheckOk = false;
    storageCheckIssues = [error instanceof Error ? error.message : String(error)];
  }

  return verifyLedgerIntegrity({
    expectedTotalBalance,
    observedTotalBalance,
    reports,
    storedTransfers,
    storageCheckOk,
    storageCheckIssues,
    closedTabIds,
    ...(options?.durability === undefined ? {} : { durability: options.durability }),
    ...(options?.hadFailover === undefined ? {} : { hadFailover: options.hadFailover }),
  });
}
