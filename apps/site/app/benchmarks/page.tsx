import type { Metadata } from "next";
import { BenchTabs } from "@/components/bench/bench-tabs";
import { BenchRunner } from "@/components/bench/runner";

export const metadata: Metadata = {
  title: "Benchmarks",
  description:
    "Run Minnow against SQLite WASM, PGlite, and DuckDB-Wasm (OPFS) in your own browser, on a dataset size you choose.",
};

export default function BenchmarksPage() {
  return (
    <main className="mx-auto flex w-full max-w-6xl flex-1 flex-col gap-8 px-4 py-10">
      <BenchTabs active="engines" />

      <header className="max-w-3xl">
        <h1 className="text-3xl font-semibold tracking-tight">Benchmarks</h1>
        <p className="mt-3 text-fd-muted-foreground">
          There are no published numbers on this page. Pick the engines, the suites, and the dataset
          size, and every selected database is built and measured here, in your browser, on your
          machine — which is the only place a browser database&rsquo;s performance means anything.
          The initial selection compares Minnow on IndexedDB and OPFS with SQLite using primary keys
          only at 5× scale; 1×, 2×, 5×, and 10× are available, while secondary indexes, PGlite, and
          DuckDB-Wasm are opt-in.
        </p>
        <p className="mt-3 text-fd-muted-foreground">
          Reads and writes stay split by OLTP and OLAP throughout, because a blended score hides the
          trade-off: selective lookups, scans, bulk loads, and small writes can favor different
          engines. Performance depends on the workload and browser. Every result is checked against
          an independent oracle before its timing counts, and an engine that got the wrong answer
          reports no number at all.
        </p>
      </header>

      <BenchRunner />

      <section className="max-w-3xl text-sm text-fd-muted-foreground">
        <h2 className="mb-2 text-base font-semibold text-fd-foreground">How it works</h2>
        <p className="mb-2">
          The dataset is a deterministic 50-table commerce schema generated from a closed-form
          function of the row index, which is what makes the oracles possible: every expected answer
          is recomputed in JavaScript from the same inputs the engines were given, rather than read
          back out of one of them.
        </p>
        <p className="mb-2">
          The harness uses matching declared schemas and indexes and leaves query-planner and memory
          settings at their shipped defaults. SQLite runs PRAGMA optimize after loading; PGlite and
          DuckDB-Wasm run ANALYZE. Minnow uses a write-ahead log and packed columnar extents with
          selectable durability (strict by default: WAL flush per commit); PGlite flushes IDBFS
          strictly on writes (and on reads in strict mode, switching reads to relaxed IDBFS only
          when relaxed durability is selected); SQLite keeps its default durability (flushing on{" "}
          <code>xSync</code>); DuckDB-Wasm (v1.32.0, vendored locally with zero CDN fetches and
          extension autoloading disabled) opens an OPFS database file (<code>opfs://</code> in{" "}
          <code>READ_WRITE</code> mode), runs <code>CHECKPOINT</code> on load and close, closes and
          reopens the file in a fresh worker to verify non-zero OPFS bytes and surviving rows, and
          commits each timed write transaction to its OPFS WAL. Note that DuckDB-Wasm 1.32.0&rsquo;s
          OPFS worker leaves <code>syncFile()</code> as a no-op, so OS-level flush happens on close
          rather than per write. If a browser context cannot open an OPFS file, DuckDB-Wasm reports
          itself unavailable rather than silently falling back to <code>:memory:</code>. These
          storage guarantees differ across engines, so write timings reflect each engine&rsquo;s
          real browser persistence path rather than isolated executor costs. Each database persists
          to browser storage (OPFS or IndexedDB), named per engine above and measured from its
          actual persisted storage (OPFS file bytes for Minnow OPFS, SQLite, and DuckDB-Wasm;
          IndexedDB object-store payload bytes for Minnow IndexedDB; <code>pg_database_size()</code>{" "}
          for PGlite). The workload declares the same primary keys and foreign-key secondary indexes
          for all engines. Bulk inserts and post-load index builds are reported separately, so an
          index cannot make a read faster by hiding its build cost in the load number. Choose
          primary keys only to measure the same workload without those secondary indexes. The
          storage table separates table data from index bytes. Only each engine&rsquo;s own call is
          timed; reshaping rows into the form each API wants is the harness&rsquo;s cost and is
          excluded.
        </p>
        <p className="mb-2">
          All comparison engines run inside the benchmark&rsquo;s dedicated web worker, comparing
          their direct engine calls on an equal footing. DuckDB-Wasm communicates with its own OPFS
          worker using Arrow IPC streams. The live-query suite measures{" "}
          <code>database.liveQuery()</code> inside the benchmark worker from commit to{" "}
          <code>onChange</code> snapshot delivery.
        </p>
        <p className="mb-2">
          Timings are taken by the batch. Clock resolution varies by browser and origin isolation,
          so fast reads are repeated inside a timed window and divided by the execution count. Each
          cell reports the median of those windows after an untimed warm-up. Every engine executes
          every query without a query-result cache. The live suite measures only Minnow&rsquo;s
          implemented subscription drivers; SQLite, PGlite, and DuckDB-Wasm are reported as
          unmeasured in that suite.
        </p>
        <p>
          Running a suite writes real data to your browser&rsquo;s storage for this origin. Use one
          tab at a time — PGlite allows only one open instance per data directory, and OPFS
          SyncAccessHandle locks are exclusive.
        </p>
      </section>
    </main>
  );
}
