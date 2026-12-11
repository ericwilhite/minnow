import { expect, type Page } from "@playwright/test";
import { test, requireWorkerOpfs } from "./fixtures.js";

/**
 * Real-browser multi-tab concurrency & failover stress suite over the 1.0 native owner
 * (`connectNativeWorkerClient` + `installNativeOwnerWorker`) on both OPFS and IndexedDB:
 *
 * 1. Lock-free read concurrency: same-client `Promise.all` reads do not FIFO-serialize behind a
 *    long-running query, and concurrent Tab A + Tab B reads proceed without wedging while Tab A
 *    executes bulk DML inserts/updates and verifies read-your-own-writes consistency.
 * 2. Mid-flight owner worker crash/termination during active multi-tab reads and writes:
 *    verifies automatic owner re-election, WAL/ledger durability of every acknowledged write,
 *    zero unhandled rejections/page errors, and continued reads + writes on both tabs.
 */
type Run = typeof import("../browser/next-owner/multitab-run.js");
const RUN = "/packages/core/browser/next-owner/multitab-run.ts";

interface UnhandledCollector {
  readonly pageErrors: string[];
  readonly unhandledRejections: string[];
}

async function attachErrorCollectors(page: Page): Promise<UnhandledCollector> {
  const pageErrors: string[] = [];
  const unhandledRejections: string[] = [];
  page.on("pageerror", (error) => {
    pageErrors.push(error.stack ?? error.message);
  });
  await page.addInitScript(() => {
    const rejections: string[] = [];
    (window as unknown as { __minnowRejections: string[] }).__minnowRejections = rejections;
    window.addEventListener("unhandledrejection", (event) => {
      const reason = event.reason as unknown;
      rejections.push(reason instanceof Error ? (reason.stack ?? reason.message) : String(reason));
    });
  });
  return {
    pageErrors,
    get unhandledRejections() {
      return unhandledRejections;
    },
  };
}

async function readUnhandledRejections(page: Page): Promise<string[]> {
  return page.evaluate(
    () => (window as unknown as { __minnowRejections?: string[] }).__minnowRejections ?? [],
  );
}

async function installWorkerTracker(page: Page): Promise<void> {
  await page.addInitScript(() => {
    const RealWorker = window.Worker;
    const workers: Worker[] = [];
    (window as unknown as { __minnowWorkers: Worker[] }).__minnowWorkers = workers;
    window.Worker = class TrackedWorker extends RealWorker {
      constructor(scriptURL: string | URL, options?: WorkerOptions) {
        super(scriptURL, options);
        workers.push(this);
      }
    };
  });
}

async function crashHostedOwnerWorker(
  page: Page,
  mode: "error" | "silent" = "error",
): Promise<boolean> {
  return page.evaluate((killMode) => {
    const win = window as unknown as {
      __minnowWorkers?: Worker[];
      __minnowKilled?: WeakSet<Worker>;
    };
    const killed = (win.__minnowKilled ??= new WeakSet<Worker>());
    const workers = win.__minnowWorkers ?? [];
    for (let i = workers.length - 1; i >= 0; i--) {
      const worker = workers[i];
      if (worker === undefined || killed.has(worker)) continue;
      killed.add(worker);
      worker.terminate();
      if (killMode === "error") {
        // Simulate an immediate crash event; `"silent"` omits the event to exercise real
        // silence-probe detection after `terminate()` / OOM kills.
        worker.dispatchEvent(
          new ErrorEvent("error", { message: "Simulated mid-flight owner worker crash" }),
        );
      }
      return true;
    }
    return false;
  }, mode);
}

async function tab(page: Page, trackWorkers = false): Promise<Page> {
  if (trackWorkers) await installWorkerTracker(page);
  await page.goto("/packages/core/browser/next-owner/blank.html");
  return page;
}

function call<K extends keyof Run>(
  page: Page,
  name: K,
  ...args: Parameters<Run[K]>
): Promise<Awaited<ReturnType<Run[K]>>> {
  return page.evaluate(
    async ({ url, name, args }) => {
      const run = (await import(url)) as Record<string, (...values: unknown[]) => unknown>;
      return run[name]?.(...args);
    },
    { url: RUN, name, args: [...args] as unknown[] },
  ) as Promise<Awaited<ReturnType<Run[K]>>>;
}

const dbName = (label: string, store: string) =>
  `${label}-${store}-${String(Date.now())}-${String(Math.random()).slice(2, 7)}`;

const record = (scenario: string, data: Record<string, unknown>) => {
  console.log(`STRESS ${scenario} ${JSON.stringify(data)}`);
};

test.describe.configure({ timeout: 120_000 });

for (const store of ["opfs", "indexeddb"] as const) {
  test(`lock-free read concurrency across tabs & same-client Promise.all during bulk DML (${store})`, async ({
    page,
    context,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errorsA = await attachErrorCollectors(page);
    const a = await tab(page);
    const name = dbName("stress-conc", store);
    await call(a, "wipe", name);
    const openA = await call(a, "open", name, { store, broker: true });
    expect(openA, JSON.stringify(openA)).toMatchObject({ ok: true, hosting: true });

    expect(
      await call(
        a,
        "execute",
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, tag TEXT NOT NULL)",
      ),
    ).toMatchObject({ ok: true });
    expect(await call(a, "execute", "CREATE INDEX items_grp ON items (grp)")).toMatchObject({
      ok: true,
    });
    expect(
      await call(
        a,
        "execute",
        "INSERT INTO items SELECT g, g % 10, g, 'seed-' || g::text FROM generate_series(1, 200) AS s(g)",
      ),
    ).toMatchObject({ ok: true });

    const pageB = await context.newPage();
    const errorsB = await attachErrorCollectors(pageB);
    const b = await tab(pageB);
    const openB = await call(b, "open", name, { store, broker: true });
    expect(openB, JSON.stringify(openB)).toMatchObject({ ok: true, hosting: false });

    // Phase 1: Same-client concurrent Promise.all must not FIFO-serialize fast reads behind a slow
    // analytical query (verified on BOTH the hosting tab A and remote tab B).
    const measureSameClientPromiseAll = async (target: Page, label: string) => {
      const result = await target.evaluate(async (url) => {
        const run = (await import(url)) as {
          query(
            sql: string,
            params?: unknown[],
          ): Promise<{ ok: boolean; rows?: unknown[]; error?: string }>;
        };
        const timedRead = async (sql: string) => {
          const startedAt = performance.now();
          const outcome = await run.query(sql);
          const endedAt = performance.now();
          return {
            ok: outcome.ok,
            rows: outcome.rows,
            error: outcome.error,
            startedAt,
            endedAt,
            ms: Math.round(endedAt - startedAt),
          };
        };
        // Start a heavy read first, then launch 4 fast indexed reads on the same client while it
        // is actively running.
        const slowPromise = timedRead(
          "SELECT count(*) AS c FROM generate_series(1, 10000000) AS g(i) WHERE i % 7 = 3",
        );
        await new Promise((resolve) => setTimeout(resolve, 15));
        const fastPromises = [
          timedRead("SELECT val FROM items WHERE id = 1"),
          timedRead("SELECT val FROM items WHERE id = 100"),
          timedRead("SELECT count(*) AS c FROM items WHERE grp = 3"),
          timedRead("SELECT count(*) AS c FROM items"),
        ];
        const [slow, ...fast] = await Promise.all([slowPromise, ...fastPromises]);
        return { slow, fast };
      }, RUN);

      expect(result.slow.ok, `${label} slow query: ${JSON.stringify(result.slow)}`).toBe(true);
      for (const f of result.fast) {
        expect(f.ok, `${label} fast query: ${JSON.stringify(f)}`).toBe(true);
      }
      expect(result.fast[0]?.rows).toEqual([{ val: 1 }]);
      expect(result.fast[1]?.rows).toEqual([{ val: 100 }]);
      expect(result.fast[2]?.rows).toEqual([{ c: 20 }]);
      expect(result.fast[3]?.rows).toEqual([{ c: 200 }]);
      // Fast queries issued after the slow query started must complete BEFORE the slow query ends
      // (proving lock-free / cooperatively sliced execution rather than FIFO serialization).
      const finishedBeforeSlow = result.fast.filter((f) => f.endedAt < result.slow.endedAt);
      expect(
        finishedBeforeSlow.length,
        `${label} expected fast reads to finish before slow read (${JSON.stringify(result)})`,
      ).toBeGreaterThanOrEqual(3);
      return result;
    };

    const sameClientA = await measureSameClientPromiseAll(a, `tabA-${store}`);
    const sameClientB = await measureSameClientPromiseAll(b, `tabB-${store}`);

    // Phase 2: Concurrent Tab A + Tab B reads while Tab A executes bulk DML inserts & updates
    // with read-your-own-writes checks on every round.
    const rounds = 15;
    const batchSize = 100;
    let stopReaders = false;

    const readerLoop = async (target: Page, label: string) => {
      const counts: number[] = [];
      let maxMs = 0;
      while (!stopReaders) {
        const burst = await Promise.all([
          call(target, "query", "SELECT count(*) AS c FROM items"),
          call(target, "query", "SELECT val FROM items WHERE id = 1"),
          call(target, "query", "SELECT count(*) AS c FROM items WHERE grp = 5"),
        ]);
        for (const r of burst) {
          expect(r.ok, `${label} concurrent read failed: ${JSON.stringify(r)}`).toBe(true);
          if (r.ms > maxMs) maxMs = r.ms;
        }
        const count = Number((burst[0].rows?.[0] as { c?: unknown } | undefined)?.c ?? -1);
        expect(count).toBeGreaterThanOrEqual(200);
        // Sequential reads on one tab must never observe row counts moving backwards.
        if (counts.length > 0) {
          expect(count).toBeGreaterThanOrEqual(counts[counts.length - 1] ?? 0);
        }
        counts.push(count);
        await target.waitForTimeout(10);
      }
      return {
        reads: counts.length * 3,
        minCount: counts[0] ?? 0,
        maxCount: counts.at(-1) ?? 0,
        maxMs,
      };
    };

    const readerAPromise = readerLoop(a, `readerA-${store}`);
    const readerBPromise = readerLoop(b, `readerB-${store}`);

    for (let round = 1; round <= rounds; round++) {
      const from = 200 + (round - 1) * batchSize + 1;
      const to = 200 + round * batchSize;
      const ins = await call(
        a,
        "execute",
        `INSERT INTO items SELECT g, g % 10, g, 'r${String(round)}-' || g::text FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
      );
      expect(ins.ok, `round ${String(round)} insert: ${JSON.stringify(ins)}`).toBe(true);

      const upd = await call(a, "execute", "UPDATE items SET val = val + 1 WHERE id <= 200");
      expect(upd.ok, `round ${String(round)} update: ${JSON.stringify(upd)}`).toBe(true);

      // Read-your-own-writes immediately on Tab A after each committed bulk DML step.
      const [ryowCount, ryowVal] = await Promise.all([
        call(a, "query", "SELECT count(*) AS c, max(id) AS mx FROM items"),
        call(a, "query", "SELECT val FROM items WHERE id = 1"),
      ]);
      expect(ryowCount).toMatchObject({ ok: true, rows: [{ c: to, mx: to }] });
      expect(ryowVal).toMatchObject({ ok: true, rows: [{ val: 1 + round }] });
    }

    stopReaders = true;
    const [statsA, statsB] = await Promise.all([readerAPromise, readerBPromise]);

    const expectedTotal = 200 + rounds * batchSize;
    const [finalA, finalB] = await Promise.all([
      call(a, "query", "SELECT count(*) AS c, sum(val) AS s FROM items"),
      call(b, "query", "SELECT count(*) AS c, sum(val) AS s FROM items"),
    ]);
    expect(finalA.ok && finalB.ok).toBe(true);
    expect(finalA.rows).toEqual(finalB.rows);
    expect(Number((finalA.rows?.[0] as { c?: unknown } | undefined)?.c)).toBe(expectedTotal);
    expect(statsA.reads).toBeGreaterThanOrEqual(6);
    expect(statsB.reads).toBeGreaterThanOrEqual(6);
    expect(statsA.maxMs).toBeLessThan(10_000);
    expect(statsB.maxMs).toBeLessThan(10_000);

    const rejA = await readUnhandledRejections(a);
    const rejB = await readUnhandledRejections(b);
    expect(errorsA.pageErrors, "Tab A page errors").toEqual([]);
    expect(errorsB.pageErrors, "Tab B page errors").toEqual([]);
    expect(rejA, "Tab A unhandled rejections").toEqual([]);
    expect(rejB, "Tab B unhandled rejections").toEqual([]);

    record(`concurrency-${store}`, {
      sameClientA: { slowMs: sameClientA.slow.ms, fastMs: sameClientA.fast.map((f) => f.ms) },
      sameClientB: { slowMs: sameClientB.slow.ms, fastMs: sameClientB.fast.map((f) => f.ms) },
      statsA,
      statsB,
      finalRows: finalA.rows,
    });
  });

  test(`mid-flight owner worker crash/termination during concurrent multi-tab load (${store})`, async ({
    page,
    context,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errorsA = await attachErrorCollectors(page);
    const a = await tab(page, true);
    const name = dbName("stress-crash", store);
    await call(a, "wipe", name);
    const openA = await call(a, "open", name, { store, broker: true });
    expect(openA, JSON.stringify(openA)).toMatchObject({ ok: true, hosting: true });

    expect(
      await call(
        a,
        "execute",
        "CREATE TABLE ledger (id INT PRIMARY KEY, writer TEXT NOT NULL, seq INT NOT NULL)",
      ),
    ).toMatchObject({ ok: true });
    expect(
      await call(
        a,
        "execute",
        "INSERT INTO ledger SELECT g, 'seed', g FROM generate_series(1, 20) AS s(g)",
      ),
    ).toMatchObject({ ok: true });

    const pageB = await context.newPage();
    const errorsB = await attachErrorCollectors(pageB);
    const b = await tab(pageB, true);
    const openB = await call(b, "open", name, { store, broker: true });
    expect(openB, JSON.stringify(openB)).toMatchObject({ ok: true, hosting: false });

    const ackedBeforeCrash = new Set<number>(Array.from({ length: 20 }, (_, i) => i + 1));

    // Phase 1: Acknowledged concurrent writes from both Tab A and Tab B before crash.
    const preWritesA = Promise.all(
      Array.from({ length: 10 }, (_, k) => 101 + k).map(async (id) => {
        const res = await call(
          a,
          "execute",
          `INSERT INTO ledger VALUES (${String(id)}, 'a-pre', ${String(id)})`,
        );
        expect(res.ok, `pre-write A ${String(id)}: ${JSON.stringify(res)}`).toBe(true);
        ackedBeforeCrash.add(id);
      }),
    );
    const preWritesB = Promise.all(
      Array.from({ length: 10 }, (_, k) => 201 + k).map(async (id) => {
        const res = await call(
          b,
          "execute",
          `INSERT INTO ledger VALUES (${String(id)}, 'b-pre', ${String(id)})`,
        );
        expect(res.ok, `pre-write B ${String(id)}: ${JSON.stringify(res)}`).toBe(true);
        ackedBeforeCrash.add(id);
      }),
    );
    await Promise.all([preWritesA, preWritesB]);

    // Phase 2a: Issue active concurrent reads + writes on BOTH tabs and trigger an abrupt owner
    // worker crash WHILE ops are guaranteed to be in flight (`doneAtCrash < totalOps`).
    const inflightAcked = new Set<number>();
    const inflightOutcomes: Array<{
      phase: string;
      tab: string;
      kind: string;
      id?: number | undefined;
      ok: boolean;
      error?: string | undefined;
      effect?: string | undefined;
    }> = [];

    const runMidFlightBurst = async (
      phase: string,
      baseA: number,
      baseB: number,
      killMode: "error" | "silent",
    ) => {
      const beforeCount = inflightOutcomes.length;
      const writesPerTab = 24;
      const totalPhaseOps = writesPerTab * 4 + 2; // 24 writes + 24 reads per tab + 2 heavy reads

      const ops: Array<Promise<void>> = [];
      // Heavy cooperative reads keep work actively occupying the owner when the kill lands.
      for (const [tabLabel, target] of [
        ["A", a],
        ["B", b],
      ] as const) {
        ops.push(
          call(
            target,
            "query",
            "SELECT count(*) AS c FROM generate_series(1, 15000000) AS g(i) WHERE i % 7 = 3",
          ).then((res) => {
            inflightOutcomes.push({
              phase,
              tab: tabLabel,
              kind: "heavy-read",
              ok: res.ok,
              error: res.error,
              effect: res.effect,
            });
          }),
        );
      }
      for (let k = 0; k < writesPerTab; k++) {
        const idA = baseA + k;
        const idB = baseB + k;
        ops.push(
          call(
            a,
            "execute",
            `INSERT INTO ledger VALUES (${String(idA)}, '${phase}-a', ${String(idA)})`,
          ).then((res) => {
            if (res.ok) inflightAcked.add(idA);
            inflightOutcomes.push({
              phase,
              tab: "A",
              kind: "write",
              id: idA,
              ok: res.ok,
              error: res.error,
              effect: res.effect,
            });
          }),
        );
        ops.push(
          call(a, "query", "SELECT count(*) AS c FROM ledger").then((res) => {
            inflightOutcomes.push({
              phase,
              tab: "A",
              kind: "read",
              ok: res.ok,
              error: res.error,
              effect: res.effect,
            });
          }),
        );
        ops.push(
          call(
            b,
            "execute",
            `INSERT INTO ledger VALUES (${String(idB)}, '${phase}-b', ${String(idB)})`,
          ).then((res) => {
            if (res.ok) inflightAcked.add(idB);
            inflightOutcomes.push({
              phase,
              tab: "B",
              kind: "write",
              id: idB,
              ok: res.ok,
              error: res.error,
              effect: res.effect,
            });
          }),
        );
        ops.push(
          call(b, "query", "SELECT count(*) AS c FROM ledger").then((res) => {
            inflightOutcomes.push({
              phase,
              tab: "B",
              kind: "read",
              ok: res.ok,
              error: res.error,
              effect: res.effect,
            });
          }),
        );
      }

      // Wait briefly so requests reach the owner, then terminate whichever tab currently hosts the
      // live owner worker while work is genuinely in flight.
      await a.waitForTimeout(25);
      const doneAtCrash = inflightOutcomes.length - beforeCount;
      const crashed =
        (await crashHostedOwnerWorker(a, killMode)) || (await crashHostedOwnerWorker(b, killMode));
      expect(crashed, `${phase}: hosted owner worker found and terminated`).toBe(true);
      expect(
        doneAtCrash,
        `${phase}: crash must land while ops are in flight (${String(doneAtCrash)}/${String(totalPhaseOps)})`,
      ).toBeLessThan(totalPhaseOps);

      await Promise.all(ops);
      return { doneAtCrash, totalPhaseOps };
    };

    const abruptStats = await runMidFlightBurst("abrupt", 1001, 2001, "error");
    // Phase 2b: Silent `worker.terminate()` (no ErrorEvent) exercises silence-probe detection and
    // automatic host-lock release + re-election while concurrent ops are in flight.
    const silentStats = await runMidFlightBurst("silent", 5001, 6001, "silent");

    // Phase 3: Verify automatic re-election + continued reads and writes on BOTH tabs.
    const postIds: number[] = [];
    for (let k = 0; k < 5; k++) {
      const idA = 3001 + k;
      const idB = 4001 + k;
      const [resA, resB] = await Promise.all([
        call(a, "execute", `INSERT INTO ledger VALUES (${String(idA)}, 'a-post', ${String(idA)})`),
        call(b, "execute", `INSERT INTO ledger VALUES (${String(idB)}, 'b-post', ${String(idB)})`),
      ]);
      expect(resA.ok, `post-recovery write A ${String(idA)}: ${JSON.stringify(resA)}`).toBe(true);
      expect(resB.ok, `post-recovery write B ${String(idB)}: ${JSON.stringify(resB)}`).toBe(true);
      postIds.push(idA, idB);
    }

    const fetchAllIds = async (target: Page): Promise<number[]> => {
      return target.evaluate(async (url) => {
        const run = (await import(url)) as {
          query(
            sql: string,
          ): Promise<{ ok: boolean; rows?: Array<Record<string, unknown>>; error?: string }>;
        };
        // `multitab-run.ts` slices `rows` to 5, so aggregate ids as a CSV string in SQL.
        const out = await run.query(
          "SELECT string_agg(id::text, ',' ORDER BY id) AS ids, count(*) AS c FROM ledger",
        );
        if (!out.ok) throw new Error(`ledger verify failed: ${out.error ?? "unknown"}`);
        const row = out.rows?.[0] as { ids?: string; c?: number } | undefined;
        const ids = (row?.ids ?? "")
          .split(",")
          .filter((s) => s.length > 0)
          .map((s) => Number(s));
        if (ids.length !== (row?.c ?? -1)) {
          throw new Error(`count mismatch: ${String(ids.length)} vs ${String(row?.c)}`);
        }
        return ids;
      }, RUN);
    };

    const [idsA, idsB] = await Promise.all([fetchAllIds(a), fetchAllIds(b)]);
    expect(idsA, "Tab A and Tab B see identical durable ledger after recovery").toEqual(idsB);
    const durableSet = new Set(idsA);

    // Every write acknowledged before crash MUST be durable.
    for (const id of ackedBeforeCrash) {
      expect(durableSet.has(id), `pre-crash acked id ${String(id)} missing after crash`).toBe(true);
    }
    // Every in-flight write that was acknowledged MUST be durable.
    for (const id of inflightAcked) {
      expect(durableSet.has(id), `in-flight acked id ${String(id)} missing after crash`).toBe(true);
    }
    // Every post-recovery write MUST be durable.
    for (const id of postIds) {
      expect(durableSet.has(id), `post-recovery id ${String(id)} missing`).toBe(true);
    }

    const [statusA, statusB] = await Promise.all([call(a, "status"), call(b, "status")]);
    expect(
      statusA.hosted + statusB.hosted,
      `expected automatic re-election across abrupt + silent crashes (hostedA=${String(statusA.hosted)}, hostedB=${String(statusB.hosted)})`,
    ).toBeGreaterThanOrEqual(3);

    const rejA = await readUnhandledRejections(a);
    const rejB = await readUnhandledRejections(b);
    expect(errorsA.pageErrors, "Tab A page errors").toEqual([]);
    expect(errorsB.pageErrors, "Tab B page errors").toEqual([]);
    expect(rejA, "Tab A unhandled rejections").toEqual([]);
    expect(rejB, "Tab B unhandled rejections").toEqual([]);

    record(`crash-recovery-${store}`, {
      hostedA: statusA.hosted,
      hostedB: statusB.hosted,
      abruptStats,
      silentStats,
      totalDurable: idsA.length,
      ackedBeforeCrash: ackedBeforeCrash.size,
      inflightOk: inflightOutcomes.filter((o) => o.ok).length,
      inflightFailed: inflightOutcomes.filter((o) => !o.ok).length,
      inflightAcked: inflightAcked.size,
    });
  });
}
