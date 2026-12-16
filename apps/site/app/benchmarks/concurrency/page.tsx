import type { Metadata } from "next";
import { BenchTabs } from "@/components/bench/bench-tabs";
import { ConcurrencyBenchPageClient } from "@/components/bench/concurrency-runner";

export const metadata: Metadata = {
  title: "Concurrency & Resiliency Benchmark",
  description:
    "Stress-test Minnow's single-owner Web Locks election, lock-free MVCC reads, cross-tab live queries, and abrupt owner-crash failover right in your browser.",
};

export default function ConcurrencyBenchmarkPage() {
  return (
    <main className="mx-auto flex w-full max-w-6xl flex-1 flex-col gap-8 px-4 py-10">
      <BenchTabs active="concurrency" />

      <header className="max-w-3xl">
        <h1 className="text-3xl font-semibold tracking-tight">
          Concurrency &amp; Resiliency Stress Benchmark
        </h1>
        <p className="mt-3 text-fd-muted-foreground">
          Measure Minnow 1.0 under real concurrent write transactions, lock-free MVCC reads, live
          query subscriptions, and abrupt owner-worker crashes — either immediately on one tab with
          multiple independent clients, or across real browser tabs and windows coordinated over{" "}
          <code>BroadcastChannel</code>.
        </p>
      </header>

      <ConcurrencyBenchPageClient />

      <section className="max-w-3xl text-sm text-fd-muted-foreground">
        <h2 className="mb-2 text-base font-semibold text-fd-foreground">What is verified</h2>
        <ul className="list-disc space-y-1.5 pl-5">
          <li>
            <strong>Conservation of balance:</strong> 8 accounts start at $10,000 ($80,000 total).
            Every writer executes atomic debit/credit/ledger transfers inside{" "}
            <code>db.transaction()</code>. After all peers finish, <code>SUM(balance)</code> must
            equal exactly $80,000.
          </li>
          <li>
            <strong>Zero lost commits &amp; exactly-once ledger:</strong> every transfer confirmed
            committed by any tab or client is verified against the durable <code>transfers</code>{" "}
            table on disk — including commits completed right before an abrupt owner worker
            termination.
          </li>
          <li>
            <strong>MVCC snapshot isolation:</strong> concurrent lock-free{" "}
            <code>db.query(&quot;SELECT SUM(balance) FROM accounts&quot;)</code> loops run alongside
            active writers and verify zero torn reads.
          </li>
          <li>
            <strong>Cross-tab live-query propagation:</strong> every participant registers a real{" "}
            <code>db.liveQuery()</code> subscription and records propagation latency from writer
            commit timestamp to subscriber notification.
          </li>
          <li>
            <strong>Owner-kill failover recovery:</strong> terminating the active owner Web Worker
            (or closing the tab hosting it) releases the Web Lock immediately; surviving clients
            elect a new owner, replay the WAL, reconnect, and continue with zero lost committed
            writes, followed by a full <code>db.checkIntegrity()</code> check.
          </li>
        </ul>
      </section>
    </main>
  );
}
