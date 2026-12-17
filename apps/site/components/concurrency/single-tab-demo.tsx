"use client";
/**
 * Live single-tab concurrency demonstration embedded in the docs.
 *
 * Connects three independent `MinnowDatabaseClient` handles (`Writer A`, `Writer B`,
 * `Live Reader`) to one shared database on the same tab through Minnow's SharedWorker broker
 * and single elected owner worker. Proves MVCC snapshot isolation, lock-free reads during
 * open write transactions, automatic live-query delivery without polling, and owner failover.
 */
import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import type { ClientStatus } from "@minnowdb/core/client";
import {
  connectTrackedMinnowClient,
  type TrackedMinnowClient,
} from "@/bench/concurrency/client-factory";
import { numericCell, sharedWallNowMs, summarizeLatencies } from "@/bench/concurrency/protocol";
import { executeAtomicTransfer, initializeLedger } from "@/bench/concurrency/workload";
import { formatMs } from "@/components/bench/config";

const DEMO_DB = "minnow-docs-concurrency-demo";
const ACCOUNTS = ["Alice", "Bob", "Carol", "Dave"] as const;
const INITIAL_BALANCE = 1_000;
const EXPECTED_TOTAL = ACCOUNTS.length * INITIAL_BALANCE;

interface AccountRow {
  accountId: number;
  name: string;
  balance: number;
  version: number;
}

interface ClientInfo {
  id: "writer-a" | "writer-b" | "reader";
  label: string;
  status: ClientStatus;
  hostingOwner: boolean;
  ownerBoots: number;
}

interface LogEntry {
  id: number;
  time: string;
  tone: "info" | "ok" | "warn";
  text: string;
}

interface BurstProof {
  commits: number;
  reads: number;
  tornReads: number;
  commitP50Ms: number;
  readP50Ms: number;
  liveUpdatesDuringBurst: number;
}

function nowTimeLabel(): string {
  const now = new Date();
  return now.toTimeString().slice(0, 8);
}

export function ConcurrencyDemo() {
  const handlesRef = useRef<{
    writerA?: TrackedMinnowClient;
    writerB?: TrackedMinnowClient;
    reader?: TrackedMinnowClient;
  }>({});
  const inFlightHandlesRef = useRef<Set<TrackedMinnowClient>>(new Set());
  const seqRef = useRef({ a: 0, b: 0, log: 0 });
  const liveCountRef = useRef(0);

  const [bootState, setBootState] = useState<"idle" | "booting" | "ready" | "error">("idle");
  const [errorMessage, setErrorMessage] = useState<string>();
  const [usesBroker, setUsesBroker] = useState(true);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [accounts, setAccounts] = useState<AccountRow[]>(
    ACCOUNTS.map((name, idx) => ({
      accountId: idx + 1,
      name,
      balance: INITIAL_BALANCE,
      version: 0,
    })),
  );
  const [transferCount, setTransferCount] = useState(0);
  const [liveUpdates, setLiveUpdates] = useState(0);
  const [lastLiveLatencyMs, setLastLiveLatencyMs] = useState<number | null>(null);
  const [lastFailoverMs, setLastFailoverMs] = useState<number | null>(null);
  const [burstProof, setBurstProof] = useState<BurstProof | null>(null);
  const [events, setEvents] = useState<LogEntry[]>([]);
  const [clients, setClients] = useState<ClientInfo[]>([
    { id: "writer-a", label: "Writer A", status: "connecting", hostingOwner: false, ownerBoots: 0 },
    { id: "writer-b", label: "Writer B", status: "connecting", hostingOwner: false, ownerBoots: 0 },
    {
      id: "reader",
      label: "Live Reader",
      status: "connecting",
      hostingOwner: false,
      ownerBoots: 0,
    },
  ]);

  const appendLog = useCallback((tone: LogEntry["tone"], text: string) => {
    seqRef.current.log += 1;
    const entry: LogEntry = { id: seqRef.current.log, time: nowTimeLabel(), tone, text };
    setEvents((prev) => [entry, ...prev].slice(0, 8));
  }, []);

  const updateClientMeta = useCallback(
    (
      id: ClientInfo["id"],
      patch: Partial<Pick<ClientInfo, "status" | "hostingOwner" | "ownerBoots">>,
    ) => {
      setClients((prev) => prev.map((item) => (item.id === id ? { ...item, ...patch } : item)));
    },
    [],
  );

  const teardown = useCallback(async () => {
    const { writerA, writerB, reader } = handlesRef.current;
    handlesRef.current = {};
    const inFlight = [...inFlightHandlesRef.current];
    inFlightHandlesRef.current.clear();
    const unique = new Set(
      [writerA, writerB, reader, ...inFlight].filter(
        (handle): handle is TrackedMinnowClient => handle !== undefined,
      ),
    );
    await Promise.all([...unique].map((handle) => handle.close().catch(() => undefined)));
  }, []);

  const mountedRef = useRef(true);
  const bootIdRef = useRef(0);
  const bootingRef = useRef(false);
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      bootIdRef.current += 1;
      void teardown();
    };
  }, [teardown]);

  const startDemo = useCallback(async () => {
    if (bootingRef.current) return;
    bootingRef.current = true;
    const bootId = ++bootIdRef.current;
    const isStale = (): boolean => !mountedRef.current || bootIdRef.current !== bootId;
    const created = new Set<TrackedMinnowClient>();
    const closeCreated = async (): Promise<void> => {
      const toClose = [...created];
      created.clear();
      for (const handle of toClose) inFlightHandlesRef.current.delete(handle);
      await Promise.all(toClose.map((handle) => handle.close().catch(() => undefined)));
    };

    setBootState("booting");
    setErrorMessage(undefined);
    setBurstProof(null);
    setLastFailoverMs(null);
    setLiveUpdates(0);
    liveCountRef.current = 0;

    try {
      await teardown();
      if (isStale()) return;

      const makeClient = async (id: ClientInfo["id"]): Promise<TrackedMinnowClient> => {
        const handle = await connectTrackedMinnowClient({
          database: DEMO_DB,
          storage: "auto",
          durability: "strict",
          onStatusChange: (status) => {
            if (!isStale()) updateClientMeta(id, { status });
          },
          onOwnerStateChange: (owner) => {
            if (!isStale()) updateClientMeta(id, owner);
          },
        });
        if (isStale()) {
          await handle.close().catch(() => undefined);
          throw new Error("Demo startup cancelled");
        }
        created.add(handle);
        inFlightHandlesRef.current.add(handle);
        return handle;
      };

      const writerA = await makeClient("writer-a");
      if (isStale()) {
        await closeCreated();
        return;
      }
      await writerA.client.ready();
      if (isStale()) {
        await closeCreated();
        return;
      }
      const brokerActive = writerA.usesBroker;
      setUsesBroker(brokerActive);

      let writerB: TrackedMinnowClient;
      let reader: TrackedMinnowClient;
      if (brokerActive) {
        [writerB, reader] = await Promise.all([makeClient("writer-b"), makeClient("reader")]);
        if (isStale()) {
          await closeCreated();
          return;
        }
        await Promise.all([writerB.client.ready(), reader.client.ready()]);
      } else {
        // Without SharedWorker, share one worker client across the three logical roles.
        writerB = writerA;
        reader = writerA;
        updateClientMeta("writer-b", { status: "ready", hostingOwner: false, ownerBoots: 0 });
        updateClientMeta("reader", { status: "ready", hostingOwner: false, ownerBoots: 0 });
      }
      if (isStale()) {
        await closeCreated();
        return;
      }

      await initializeLedger(writerA.client, {
        accountsCount: ACCOUNTS.length,
        initialBalance: INITIAL_BALANCE,
      });
      if (isStale()) {
        await closeCreated();
        return;
      }
      await writerA.client.transaction(async (tx) => {
        for (let i = 0; i < ACCOUNTS.length; i += 1) {
          await tx.execute("UPDATE accounts SET name = $1 WHERE account_id = $2", [
            ACCOUNTS[i] ?? `Account ${String(i + 1)}`,
            i + 1,
          ]);
        }
      });
      if (isStale()) {
        await closeCreated();
        return;
      }

      handlesRef.current = { writerA, writerB, reader };
      for (const handle of created) inFlightHandlesRef.current.delete(handle);

      const accountsLive = reader.client.liveQuery(
        "SELECT account_id, name, balance, version FROM accounts ORDER BY account_id",
      );
      const transfersLive = reader.client.liveQuery(
        "SELECT COUNT(*) AS cnt, MAX(created_at) AS latest_at FROM transfers",
      );

      accountsLive.subscribe(() => {
        const snap = accountsLive.getSnapshot();
        if (snap.status !== "ready") return;
        const rows = snap.rows.map((row) => ({
          accountId: numericCell(row.account_id),
          name: String(row.name ?? ""),
          balance: numericCell(row.balance),
          version: numericCell(row.version),
        }));
        if (rows.length > 0) setAccounts(rows);
      });

      let sawInitialTransfers = false;
      transfersLive.subscribe(() => {
        const snap = transfersLive.getSnapshot();
        if (snap.status !== "ready") return;
        const row = snap.rows[0];
        const count = numericCell(row?.cnt);
        const latestAt = numericCell(row?.latest_at);
        setTransferCount(count);
        if (!sawInitialTransfers) {
          sawInitialTransfers = true;
          return;
        }
        liveCountRef.current += 1;
        setLiveUpdates(liveCountRef.current);
        if (latestAt > 0) {
          const delta = sharedWallNowMs() - latestAt;
          if (Number.isFinite(delta) && delta >= 0 && delta < 30_000) {
            setLastLiveLatencyMs(delta);
          }
        }
      });

      setBootState("ready");
      appendLog(
        "ok",
        brokerActive
          ? "Connected 3 independent clients (Writer A, Writer B, Live Reader) over 1 elected owner worker."
          : "Connected single-tab worker client (SharedWorker unavailable in this browser context).",
      );
    } catch (error) {
      bootIdRef.current += 1;
      handlesRef.current = {};
      await closeCreated();
      if (mountedRef.current) {
        setErrorMessage(error instanceof Error ? error.message : String(error));
        setBootState("error");
      }
    } finally {
      bootingRef.current = false;
    }
  }, [appendLog, teardown, updateClientMeta]);

  const runConcurrentBurst = useCallback(async () => {
    const { writerA, writerB, reader } = handlesRef.current;
    if (writerA === undefined || writerB === undefined || reader === undefined) return;
    setBusyAction("burst");
    const liveBefore = liveCountRef.current;
    const commitSamples: number[] = [];
    const readSamples: number[] = [];
    let tornReads = 0;
    let commits = 0;

    try {
      const writeWorker = async (
        client: TrackedMinnowClient,
        tabId: string,
        counterKey: "a" | "b",
        count: number,
      ) => {
        for (let i = 0; i < count; i += 1) {
          seqRef.current[counterKey] += 1;
          const res = await executeAtomicTransfer(client.client, {
            tabId,
            seq: seqRef.current[counterKey],
            accountsCount: ACCOUNTS.length,
            amount: 5 + ((i * 7) % 40),
            seedOffset: counterKey === "a" ? 0 : 13,
          });
          if (res.outcome === "committed") {
            commits += 1;
            commitSamples.push(res.latencyMs);
          }
        }
      };

      const readWorker = async (count: number) => {
        for (let i = 0; i < count; i += 1) {
          const t0 = performance.now();
          const res = await reader.client.query<{ total: number }>(
            "SELECT SUM(balance) AS total FROM accounts",
          );
          readSamples.push(performance.now() - t0);
          if (numericCell(res.rows()[0]?.total) !== EXPECTED_TOTAL) tornReads += 1;
        }
      };

      await Promise.all([
        writeWorker(writerA, "demo-a", "a", 20),
        writeWorker(writerB, "demo-b", "b", 20),
        readWorker(60),
      ]);

      const commitStats = summarizeLatencies(commitSamples);
      const readStats = summarizeLatencies(readSamples);
      const liveDelta = Math.max(0, liveCountRef.current - liveBefore);

      setBurstProof({
        commits,
        reads: readSamples.length,
        tornReads,
        commitP50Ms: commitStats.p50Ms,
        readP50Ms: readStats.p50Ms,
        liveUpdatesDuringBurst: liveDelta,
      });
      appendLog(
        tornReads === 0 ? "ok" : "warn",
        `Burst finished: ${String(commits)} atomic transfers (p50 ${formatMs(commitStats.p50Ms)}) + ${String(readSamples.length)} lock-free reads (p50 ${formatMs(readStats.p50Ms)}), ${String(tornReads)} torn reads, ${String(liveDelta)} live pushes.`,
      );
    } catch (error) {
      appendLog("warn", `Burst error: ${error instanceof Error ? error.message : String(error)}`);
    } finally {
      setBusyAction(null);
    }
  }, [appendLog]);

  const runOpenTxSnapshotCheck = useCallback(async () => {
    const { writerA, reader } = handlesRef.current;
    if (writerA === undefined || reader === undefined) return;
    setBusyAction("snapshot");
    try {
      let midFlightTotal = 0;
      let midFlightReadMs = 0;
      let aliceDuringTx = 0;

      appendLog(
        "info",
        "Writer A opened a transaction, debited Alice $250, and paused 450 ms before crediting Bob…",
      );

      let debitApplied!: () => void;
      let debitFailed!: (error: unknown) => void;
      const debitReady = new Promise<void>((resolve, reject) => {
        debitApplied = resolve;
        debitFailed = reject;
      });

      const txPromise = writerA.client
        .transaction(async (tx) => {
          await tx.execute(
            "UPDATE accounts SET balance = balance - 250, version = version + 1 WHERE account_id = 1",
          );
          const inside = await tx.query<{ balance: number }>(
            "SELECT balance FROM accounts WHERE account_id = 1",
          );
          aliceDuringTx = numericCell(inside.rows()[0]?.balance);
          debitApplied();
          await new Promise((resolve) => setTimeout(resolve, 450));
          await tx.execute(
            "UPDATE accounts SET balance = balance + 250, version = version + 1 WHERE account_id = 2",
          );
          seqRef.current.a += 1;
          await tx.execute(
            "INSERT INTO transfers (transfer_id, tab_id, seq, from_id, to_id, amount, created_at) VALUES ($1, $2, $3, 1, 2, 250, $4)",
            [
              `demo-tx:${String(seqRef.current.a)}`,
              "demo-a",
              seqRef.current.a,
              Math.round(sharedWallNowMs()),
            ],
          );
        })
        .catch((error: unknown) => {
          debitFailed(error);
          throw error;
        });

      await debitReady;
      const t0 = performance.now();
      const snapshotRes = await reader.client.query<{ total: number }>(
        "SELECT SUM(balance) AS total FROM accounts",
      );
      midFlightReadMs = performance.now() - t0;
      midFlightTotal = numericCell(snapshotRes.rows()[0]?.total);

      appendLog(
        midFlightTotal === EXPECTED_TOTAL ? "ok" : "warn",
        `While Writer A saw Alice at $${String(aliceDuringTx)} (uncommitted), Live Reader completed lock-free in ${formatMs(midFlightReadMs)} and observed exact snapshot total $${midFlightTotal.toLocaleString("en-US")}.`,
      );

      await txPromise;
      appendLog("ok", "Writer A committed — Live Reader updated automatically via liveQuery.");
    } catch (error) {
      appendLog(
        "warn",
        `Open-tx demo error: ${error instanceof Error ? error.message : String(error)}`,
      );
    } finally {
      setBusyAction(null);
    }
  }, [appendLog]);

  const crashOwnerWorker = useCallback(async () => {
    const { writerA, writerB, reader } = handlesRef.current;
    const all = [
      { label: "Writer A", handle: writerA },
      { label: "Writer B", handle: writerB },
      { label: "Live Reader", handle: reader },
    ];
    const host = all.find((entry) => entry.handle?.isHostingOwner());
    if (host?.handle === undefined || writerA === undefined || reader === undefined) {
      appendLog("warn", "No active owner worker found to terminate.");
      return;
    }
    setBusyAction("crash");
    const crashedAt = performance.now();
    try {
      const beforeRes = await reader.client.query<{ cnt: number }>(
        "SELECT COUNT(*) AS cnt FROM transfers",
      );
      const beforeCount = numericCell(beforeRes.rows()[0]?.cnt);

      appendLog("warn", `Abruptly terminating owner worker hosted by ${host.label}…`);
      host.handle.terminateActiveOwnerWorker();

      // Issue a write right away: Minnow detects lock loss, elects a fresh owner, replays the WAL,
      // and commits seamlessly.
      seqRef.current.b += 1;
      const writeResult = await executeAtomicTransfer((writerB ?? writerA).client, {
        tabId: "demo-failover",
        seq: seqRef.current.b,
        accountsCount: ACCOUNTS.length,
        amount: 10,
      });
      if (writeResult.outcome === "retried") {
        seqRef.current.b += 1;
        await executeAtomicTransfer((writerB ?? writerA).client, {
          tabId: "demo-failover",
          seq: seqRef.current.b,
          accountsCount: ACCOUNTS.length,
          amount: 10,
        });
      }
      const recoveryMs = performance.now() - crashedAt;
      setLastFailoverMs(recoveryMs);

      const afterRes = await reader.client.query<{ total: number; cnt: number }>(
        "SELECT (SELECT SUM(balance) FROM accounts) AS total, (SELECT COUNT(*) FROM transfers) AS cnt",
      );
      const total = numericCell(afterRes.rows()[0]?.total);
      const afterCount = numericCell(afterRes.rows()[0]?.cnt);
      const survived = afterCount >= beforeCount + 1 && total === EXPECTED_TOTAL;
      appendLog(
        survived ? "ok" : "warn",
        survived
          ? `Failover complete in ${formatMs(recoveryMs)}: new owner elected, WAL replayed, ${String(afterCount)} transfers intact (0 lost), balance $${total.toLocaleString("en-US")}.`
          : `Failover check warning after ${formatMs(recoveryMs)}: expected at least ${String(beforeCount + 1)} transfers and $${EXPECTED_TOTAL.toLocaleString("en-US")}, observed ${String(afterCount)} transfers and $${total.toLocaleString("en-US")}.`,
      );
    } catch (error) {
      appendLog(
        "warn",
        `Failover error: ${error instanceof Error ? error.message : String(error)}`,
      );
    } finally {
      setBusyAction(null);
    }
  }, [appendLog]);

  const totalBalance = accounts.reduce((sum, row) => sum + row.balance, 0);
  const conserved = totalBalance === EXPECTED_TOTAL;

  return (
    <div
      data-minnow-concurrency-demo="single-tab"
      className="not-prose my-6 flex flex-col gap-4 rounded-xl border border-fd-border bg-fd-card p-5"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h4 className="text-base font-semibold">
            Live single-tab concurrency demo (3 independent clients, 1 owner worker)
          </h4>
          <p className="mt-1 text-sm text-fd-muted-foreground">
            Runs real Minnow 1.0 clients on this tab over durable storage with MVCC snapshot
            isolation, automatic live queries (no polling), and instant owner failover.
          </p>
        </div>
        <Link
          href="/benchmarks/concurrency/"
          className="rounded-md border border-fd-border px-3 py-1.5 text-xs font-medium hover:bg-fd-accent"
        >
          Multi-tab stress benchmark →
        </Link>
      </div>

      {bootState === "idle" || bootState === "error" || bootState === "booting" ? (
        <div className="flex flex-wrap items-center gap-3">
          <button
            type="button"
            disabled={bootState === "booting"}
            onClick={() => void startDemo()}
            className="rounded-lg bg-fd-primary px-4 py-2 text-sm font-medium text-fd-primary-foreground disabled:opacity-50"
          >
            {bootState === "booting" ? "Starting…" : "Start live concurrency demo"}
          </button>
          {bootState === "booting" ? (
            <span className="text-sm text-fd-muted-foreground">
              Electing owner worker and connecting 3 clients…
            </span>
          ) : errorMessage !== undefined ? (
            <span className="text-sm text-red-500">{errorMessage}</span>
          ) : (
            <span className="text-xs text-fd-muted-foreground">
              Connects Writer A, Writer B, and Live Reader to a shared $4,000 ledger in your
              browser.
            </span>
          )}
        </div>
      ) : (
        <>
          <div className="grid gap-2 sm:grid-cols-3">
            {clients.map((client) => (
              <div
                key={client.id}
                className="flex items-center justify-between rounded-lg border border-fd-border bg-fd-muted/40 px-3 py-2 text-xs"
              >
                <div>
                  <div className="font-semibold text-fd-foreground">{client.label}</div>
                  <div className="text-fd-muted-foreground">
                    status: <span className="font-mono">{client.status}</span>
                  </div>
                </div>
                {client.hostingOwner ? (
                  <span className="rounded bg-fd-primary/15 px-2 py-0.5 font-medium text-fd-primary">
                    Owner Host #{String(client.ownerBoots)}
                  </span>
                ) : (
                  <span className="rounded bg-fd-muted px-2 py-0.5 text-fd-muted-foreground">
                    {usesBroker ? "Broker Peer" : "Shared Client"}
                  </span>
                )}
              </div>
            ))}
          </div>

          <div className="grid gap-2 sm:grid-cols-4">
            {accounts.map((account) => (
              <div
                key={account.accountId}
                className="rounded-lg border border-fd-border px-3 py-2 text-sm"
              >
                <div className="flex items-center justify-between text-xs text-fd-muted-foreground">
                  <span>{account.name}</span>
                  <span className="font-mono">v{String(account.version)}</span>
                </div>
                <div className="mt-0.5 text-lg font-semibold tabular-nums">
                  ${account.balance.toLocaleString("en-US")}
                </div>
              </div>
            ))}
          </div>

          <div className="flex flex-wrap items-center gap-x-5 gap-y-1.5 rounded-lg border border-fd-border bg-fd-muted/30 px-3 py-2 text-xs">
            <span>
              Balance invariant:{" "}
              <strong
                className={conserved ? "text-emerald-600 dark:text-emerald-400" : "text-red-500"}
              >
                ${totalBalance.toLocaleString("en-US")} / ${EXPECTED_TOTAL.toLocaleString("en-US")}{" "}
                {conserved ? "✓" : "MISMATCH"}
              </strong>
            </span>
            <span>
              Transfers: <strong className="tabular-nums">{String(transferCount)}</strong>
            </span>
            <span>
              Live updates pushed: <strong className="tabular-nums">{String(liveUpdates)}</strong>
            </span>
            {lastLiveLatencyMs !== null ? (
              <span>
                Last live push:{" "}
                <strong className="tabular-nums">{formatMs(lastLiveLatencyMs)}</strong>
              </span>
            ) : null}
            {lastFailoverMs !== null ? (
              <span>
                Last failover: <strong className="tabular-nums">{formatMs(lastFailoverMs)}</strong>
              </span>
            ) : null}
          </div>

          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              disabled={busyAction !== null}
              onClick={() => void runConcurrentBurst()}
              className="rounded-lg bg-fd-primary px-3.5 py-1.5 text-xs font-medium text-fd-primary-foreground disabled:opacity-50"
            >
              {busyAction === "burst"
                ? "Running burst…"
                : "Run concurrent burst (40 writes + 60 reads)"}
            </button>
            <button
              type="button"
              disabled={busyAction !== null}
              onClick={() => void runOpenTxSnapshotCheck()}
              className="rounded-lg border border-fd-border px-3.5 py-1.5 text-xs font-medium hover:bg-fd-accent disabled:opacity-50"
            >
              {busyAction === "snapshot" ? "Holding tx…" : "Hold open tx + read lock-free"}
            </button>
            <button
              type="button"
              disabled={busyAction !== null}
              onClick={() => void crashOwnerWorker()}
              className="rounded-lg border border-amber-500/50 bg-amber-500/10 px-3.5 py-1.5 text-xs font-medium text-amber-700 hover:bg-amber-500/20 disabled:opacity-50 dark:text-amber-300"
            >
              {busyAction === "crash" ? "Recovering owner…" : "Crash owner worker (failover)"}
            </button>
            <button
              type="button"
              disabled={busyAction !== null}
              onClick={() => void startDemo()}
              className="ml-auto rounded-lg border border-fd-border px-3 py-1.5 text-xs hover:bg-fd-accent disabled:opacity-50"
            >
              Reset
            </button>
          </div>

          {burstProof !== null ? (
            <div className="grid gap-2 rounded-lg border border-emerald-500/30 bg-emerald-500/5 px-3 py-2 text-xs sm:grid-cols-4">
              <div>
                <div className="text-fd-muted-foreground">Atomic commits</div>
                <div className="font-semibold tabular-nums">
                  {String(burstProof.commits)} (p50 {formatMs(burstProof.commitP50Ms)})
                </div>
              </div>
              <div>
                <div className="text-fd-muted-foreground">Lock-free reads</div>
                <div className="font-semibold tabular-nums">
                  {String(burstProof.reads)} (p50 {formatMs(burstProof.readP50Ms)})
                </div>
              </div>
              <div>
                <div className="text-fd-muted-foreground">Snapshot consistency</div>
                <div className="font-semibold tabular-nums">
                  {burstProof.tornReads === 0
                    ? `${String(burstProof.reads)}/${String(burstProof.reads)} exact ($4,000)`
                    : `${String(burstProof.tornReads)} torn reads`}
                </div>
              </div>
              <div>
                <div className="text-fd-muted-foreground">Auto live pushes</div>
                <div className="font-semibold tabular-nums">
                  {String(burstProof.liveUpdatesDuringBurst)} (zero polling)
                </div>
              </div>
            </div>
          ) : null}

          {events.length > 0 ? (
            <ul className="flex flex-col gap-1 rounded-lg border border-fd-border bg-fd-muted/20 p-3 font-mono text-xs">
              {events.map((entry) => (
                <li
                  key={entry.id}
                  className={
                    entry.tone === "ok"
                      ? "text-emerald-700 dark:text-emerald-400"
                      : entry.tone === "warn"
                        ? "text-amber-700 dark:text-amber-300"
                        : "text-fd-muted-foreground"
                  }
                >
                  <span className="mr-2 opacity-60">{entry.time}</span>
                  {entry.text}
                </li>
              ))}
            </ul>
          ) : null}
        </>
      )}
    </div>
  );
}
