"use client";
/**
 * Renders the completed metrics, latency percentiles, failover recovery timings,
 * per-tab breakdown, and data-integrity invariant proof for a concurrency stress run.
 */
import type { ConcurrencyRunSummary, LatencySummary } from "@/bench/concurrency/protocol";
import { formatMs } from "./config";

function LatencyRow({ label, summary }: { label: string; summary: LatencySummary }) {
  return (
    <tr className="border-b border-fd-border last:border-0">
      <td className="px-3 py-2 font-medium">{label}</td>
      <td className="px-3 py-2 text-right tabular-nums">{summary.count.toLocaleString("en-US")}</td>
      <td className="px-3 py-2 text-right tabular-nums">
        {summary.count === 0 ? "—" : formatMs(summary.p50Ms)}
      </td>
      <td className="px-3 py-2 text-right tabular-nums">
        {summary.count === 0 ? "—" : formatMs(summary.p95Ms)}
      </td>
      <td className="px-3 py-2 text-right tabular-nums">
        {summary.count === 0 ? "—" : formatMs(summary.p99Ms)}
      </td>
      <td className="px-3 py-2 text-right tabular-nums">
        {summary.count === 0 ? "—" : formatMs(summary.maxMs)}
      </td>
    </tr>
  );
}

function InvariantBadge({ ok, label, detail }: { ok: boolean; label: string; detail: string }) {
  return (
    <div
      className={`rounded-lg border px-3 py-2 text-xs ${
        ok ? "border-emerald-500/30 bg-emerald-500/5" : "border-red-500/40 bg-red-500/5"
      }`}
    >
      <div className="flex items-center justify-between gap-2">
        <span className="font-semibold text-fd-foreground">{label}</span>
        <span
          className={
            ok
              ? "font-mono font-semibold text-emerald-600 dark:text-emerald-400"
              : "font-mono font-semibold text-red-500"
          }
        >
          {ok ? "PASS" : "FAIL"}
        </span>
      </div>
      <div className="mt-1 text-fd-muted-foreground">{detail}</div>
    </div>
  );
}

export function ConcurrencyResults({ summary }: { summary: ConcurrencyRunSummary }) {
  const { integrity } = summary;
  return (
    <div className="flex flex-col gap-6" data-concurrency-results="ready">
      <section className="flex flex-col gap-3">
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <h2 className="text-xl font-semibold">Run summary</h2>
          <span className="text-xs text-fd-muted-foreground">
            {summary.mode === "multi-tab" ? "Multi-tab" : "Single-tab multi-client"} ·{" "}
            {summary.storage.toUpperCase()} · {summary.durability} durability ·{" "}
            {(summary.elapsedMs / 1_000).toFixed(2)} s · {String(summary.tabCount)}{" "}
            {summary.mode === "multi-tab" ? "tabs" : "clients"}
          </span>
        </div>

        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
          <div className="rounded-xl border border-fd-border p-3.5">
            <div className="text-xs text-fd-muted-foreground">Aggregate throughput</div>
            <div className="mt-1 text-2xl font-semibold tabular-nums">
              {Math.round(summary.aggregateOpsPerSec).toLocaleString("en-US")}{" "}
              <span className="text-xs font-normal text-fd-muted-foreground">ops/s</span>
            </div>
            <div className="mt-0.5 text-xs text-fd-muted-foreground tabular-nums">
              {Math.round(summary.commitsPerSec).toLocaleString("en-US")} writes/s ·{" "}
              {Math.round(summary.readsPerSec).toLocaleString("en-US")} reads/s
            </div>
          </div>

          <div className="rounded-xl border border-fd-border p-3.5">
            <div className="text-xs text-fd-muted-foreground">Commit latency (p50 / p95)</div>
            <div className="mt-1 text-2xl font-semibold tabular-nums">
              {summary.commitLatency.count === 0 ? "—" : formatMs(summary.commitLatency.p50Ms)}
            </div>
            <div className="mt-0.5 text-xs text-fd-muted-foreground tabular-nums">
              p95 {summary.commitLatency.count === 0 ? "—" : formatMs(summary.commitLatency.p95Ms)}{" "}
              · p99{" "}
              {summary.commitLatency.count === 0 ? "—" : formatMs(summary.commitLatency.p99Ms)}
            </div>
          </div>

          <div className="rounded-xl border border-fd-border p-3.5">
            <div className="text-xs text-fd-muted-foreground">Live-query propagation (p50)</div>
            <div className="mt-1 text-2xl font-semibold tabular-nums">
              {summary.livePropagationLatency.count === 0
                ? "—"
                : formatMs(summary.livePropagationLatency.p50Ms)}
            </div>
            <div className="mt-0.5 text-xs text-fd-muted-foreground tabular-nums">
              {summary.totalLiveUpdates.toLocaleString("en-US")} pushes · p95{" "}
              {summary.livePropagationLatency.count === 0
                ? "—"
                : formatMs(summary.livePropagationLatency.p95Ms)}
            </div>
          </div>

          <div className="rounded-xl border border-fd-border p-3.5">
            <div className="text-xs text-fd-muted-foreground">Contention / failover retries</div>
            <div className="mt-1 text-2xl font-semibold tabular-nums">
              {summary.totalRetries.toLocaleString("en-US")}
            </div>
            <div className="mt-0.5 text-xs text-fd-muted-foreground tabular-nums">
              {summary.retryRatePct.toFixed(2)}% retry rate · {String(summary.totalErrors)} errors
            </div>
          </div>

          <div
            className={`rounded-xl border p-3.5 ${
              integrity.passed
                ? "border-emerald-500/40 bg-emerald-500/5"
                : "border-red-500/50 bg-red-500/5"
            }`}
          >
            <div className="text-xs text-fd-muted-foreground">Data integrity invariants</div>
            <div
              className={`mt-1 text-2xl font-semibold ${
                integrity.passed ? "text-emerald-600 dark:text-emerald-400" : "text-red-500"
              }`}
            >
              {integrity.passed ? "ALL PASSED" : "FAILED"}
            </div>
            <div className="mt-0.5 text-xs text-fd-muted-foreground">
              {String(integrity.missingCommitIds.length)} lost commits ·{" "}
              {String(integrity.tornReads)} torn reads
            </div>
          </div>
        </div>
      </section>

      <section className="flex flex-col gap-2">
        <h3 className="text-lg font-semibold">Data integrity verification</h3>
        <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
          <InvariantBadge
            ok={integrity.balanceConserved}
            label="Conservation of balance"
            detail={`Observed $${integrity.observedTotalBalance.toLocaleString("en-US")} vs expected $${integrity.expectedTotalBalance.toLocaleString("en-US")}`}
          />
          <InvariantBadge
            ok={
              integrity.missingCommitIds.length === 0 || integrity.relaxedCrashLossAllowed === true
            }
            label={
              integrity.relaxedCrashLossAllowed === true && integrity.missingCommitIds.length > 0
                ? "Crash-atomic relaxed durability"
                : "Zero lost commits"
            }
            detail={
              integrity.relaxedCrashLossAllowed === true && integrity.missingCommitIds.length > 0
                ? `${integrity.observedTransfers.toLocaleString("en-US")} of ${integrity.expectedTransfers.toLocaleString("en-US")} confirmed commits persisted (${String(integrity.missingCommitIds.length)} un-flushed tail commits rolled back atomically on abrupt crash — expected under relaxed durability)`
                : `${integrity.expectedTransfers.toLocaleString("en-US")} confirmed commits verified on disk (${String(integrity.missingCommitIds.length)} missing)${
                    integrity.survivingClosedTabCommits > 0
                      ? ` + ${String(integrity.survivingClosedTabCommits)} pre-close commits survived from closed tab`
                      : ""
                  }`
            }
          />
          <InvariantBadge
            ok={integrity.duplicateTransfers === 0 && integrity.unexpectedExtraTransfers === 0}
            label="Exactly-once ledger"
            detail={`${integrity.distinctTransfers.toLocaleString("en-US")} distinct transfer IDs (${String(integrity.duplicateTransfers)} duplicates, ${String(integrity.unexpectedExtraTransfers)} unexpected)`}
          />
          <InvariantBadge
            ok={integrity.nonRetryableErrors === 0 && summary.totalCommits > 0}
            label="Error-free write progress"
            detail={(() => {
              const firstErr = summary.tabs.find((tab) => tab.lastError !== undefined)?.lastError;
              const base = `${summary.totalCommits.toLocaleString("en-US")} committed transfers, ${String(integrity.nonRetryableErrors)} non-retryable errors`;
              return firstErr === undefined ? base : `${base} — ${firstErr}`;
            })()}
          />
          <InvariantBadge
            ok={integrity.nonMonotonicPeers.length === 0}
            label="Monotonic peer sequences"
            detail={
              integrity.nonMonotonicPeers.length === 0
                ? "Every peer committed strictly increasing sequence numbers"
                : `Out-of-order peers: ${integrity.nonMonotonicPeers.join(", ")}`
            }
          />
          <InvariantBadge
            ok={integrity.tornReads === 0}
            label="MVCC snapshot isolation"
            detail={`${summary.totalReads.toLocaleString("en-US")} concurrent lock-free reads observed exact total (${String(integrity.tornReads)} torn)`}
          />
          <InvariantBadge
            ok={integrity.storageCheckOk === true}
            label="Storage & index checkIntegrity()"
            detail={
              integrity.storageCheckOk === true
                ? "Storage checksums and live indexes verified OK"
                : integrity.storageCheckIssues.join("; ") || "Integrity check did not pass"
            }
          />
        </div>
      </section>

      {summary.failovers.length > 0 ? (
        <section className="flex flex-col gap-2">
          <h3 className="text-lg font-semibold">Owner failover resiliency</h3>
          <div className="overflow-x-auto rounded-lg border border-fd-border">
            <table className="w-full min-w-[34rem] text-sm">
              <thead>
                <tr className="border-b border-fd-border bg-fd-muted">
                  <th className="px-3 py-2 text-left font-medium">Event</th>
                  <th className="px-3 py-2 text-left font-medium">Terminated owner host</th>
                  <th className="px-3 py-2 text-left font-medium">Recovered by</th>
                  <th className="px-3 py-2 text-right font-medium">Failover recovery time</th>
                </tr>
              </thead>
              <tbody>
                {summary.failovers.map((event, index) => (
                  <tr key={event.triggeredAtMs} className="border-b border-fd-border last:border-0">
                    <td className="px-3 py-2 font-medium">Crash #{String(index + 1)}</td>
                    <td className="px-3 py-2">{event.crashedHostLabel}</td>
                    <td className="px-3 py-2">{event.recoveredByLabel ?? "Auto-elected peer"}</td>
                    <td className="px-3 py-2 text-right font-semibold tabular-nums text-fd-primary">
                      {event.recoveryMs === null ? "Pending" : formatMs(event.recoveryMs)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      ) : null}

      <section className="flex flex-col gap-2">
        <h3 className="text-lg font-semibold">Latency distribution</h3>
        <div className="overflow-x-auto rounded-lg border border-fd-border">
          <table className="w-full min-w-[34rem] text-sm">
            <thead>
              <tr className="border-b border-fd-border bg-fd-muted">
                <th className="px-3 py-2 text-left font-medium">Metric</th>
                <th className="px-3 py-2 text-right font-medium">Samples</th>
                <th className="px-3 py-2 text-right font-medium">p50</th>
                <th className="px-3 py-2 text-right font-medium">p95</th>
                <th className="px-3 py-2 text-right font-medium">p99</th>
                <th className="px-3 py-2 text-right font-medium">Max</th>
              </tr>
            </thead>
            <tbody>
              <LatencyRow label="Atomic transfer commit" summary={summary.commitLatency} />
              <LatencyRow label="Lock-free snapshot read" summary={summary.readLatency} />
              <LatencyRow label="Live-query propagation" summary={summary.livePropagationLatency} />
            </tbody>
          </table>
        </div>
      </section>

      <section className="flex flex-col gap-2">
        <h3 className="text-lg font-semibold">
          Per-{summary.mode === "multi-tab" ? "tab" : "client"} breakdown
        </h3>
        <div className="overflow-x-auto rounded-lg border border-fd-border">
          <table className="w-full min-w-[42rem] text-sm">
            <thead>
              <tr className="border-b border-fd-border bg-fd-muted">
                <th className="px-3 py-2 text-left font-medium">Participant</th>
                <th className="px-3 py-2 text-right font-medium">Commits</th>
                <th className="px-3 py-2 text-right font-medium">Reads</th>
                <th className="px-3 py-2 text-right font-medium">Ops/sec</th>
                <th className="px-3 py-2 text-right font-medium">Commit p50</th>
                <th className="px-3 py-2 text-right font-medium">Live pushes</th>
                <th className="px-3 py-2 text-right font-medium">Retries</th>
                <th className="px-3 py-2 text-right font-medium">Owner boots</th>
              </tr>
            </thead>
            <tbody>
              {summary.tabs.map((tab) => {
                const sec = Math.max(tab.durationMs / 1_000, 0.001);
                const opsPerSec = (tab.commits + tab.reads) / sec;
                const commitP50 = summarizeLatenciesForRow(tab.commitLatenciesMs);
                return (
                  <tr key={tab.tabId} className="border-b border-fd-border last:border-0">
                    <td className="px-3 py-2">
                      <span className="font-medium">{tab.label}</span>
                      {tab.hostedOwner ? (
                        <span className="ml-2 rounded bg-fd-primary/10 px-1.5 py-0.5 text-xs font-medium text-fd-primary">
                          Owner Host
                        </span>
                      ) : null}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">
                      {tab.commits.toLocaleString("en-US")}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">
                      {tab.reads.toLocaleString("en-US")}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">
                      {Math.round(opsPerSec).toLocaleString("en-US")}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">
                      {commitP50 === null ? "—" : formatMs(commitP50)}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">
                      {tab.liveUpdates.toLocaleString("en-US")}
                    </td>
                    <td className="px-3 py-2 text-right tabular-nums">{String(tab.retries)}</td>
                    <td className="px-3 py-2 text-right tabular-nums">{String(tab.ownerBoots)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}

function summarizeLatenciesForRow(samples: readonly number[]): number | null {
  if (samples.length === 0) return null;
  const sorted = [...samples].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)] ?? null;
}
