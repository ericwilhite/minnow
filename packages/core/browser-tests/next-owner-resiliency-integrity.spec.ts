import { expect, type Page } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";

/**
 * Real-browser resiliency, corruption self-healing, `checkIntegrity()`, and `reindex()` stress
 * suite for MinnowDB 1.0 (`next/`) over real Web Workers and multiple tabs on BOTH OPFS and
 * IndexedDB:
 *
 * 1. Live `checkIntegrity()` & `memoryStats()` (default 128 MiB cap with omitted
 *    `memoryLimitBytes`) under concurrent multi-tab load, plus flushed `NUMERIC(20,2) > 2^53`
 *    `DELETE ... RETURNING` / `UPDATE` durability across close + reopen.
 * 2. Real OPFS & IndexedDB corruption self-healing (oversized torn root slot fallback +
 *    corrupted log-header reserved padding fallback) and both-corrupt `StoreCorruptionError`
 *    (`MINNOW_STORE_CORRUPT`) refusal without mutation.
 * 3. Oversized non-unique key invalidation (> 13,200 chars), online `reindex()` self-healing from
 *    Tab 2 while Tab 1 queries concurrently, reopen durability, and explicit PK `reindex()`
 *    refusal with SQLSTATE `2BP01`.
 * 4. 0.x legacy database refusal with typed `LegacyDataError` (`MINNOW_LEGACY_DATA`) surfaced
 *    across the wire without mutating legacy storage or creating a 1.0 store.
 */
type Run = typeof import("../browser/next-owner/resiliency-integrity-run.js");
const RUN = "/packages/core/browser/next-owner/resiliency-integrity-run.ts";
const DEFAULT_CAP_BYTES = 128 * 1024 * 1024;

interface UnhandledCollector {
  readonly pageErrors: string[];
}

async function attachErrorCollectors(page: Page): Promise<UnhandledCollector> {
  const pageErrors: string[] = [];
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
  return { pageErrors };
}

async function readUnhandledRejections(page: Page): Promise<string[]> {
  return page.evaluate(
    () => (window as unknown as { __minnowRejections?: string[] }).__minnowRejections ?? [],
  );
}

async function tab(page: Page): Promise<Page> {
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
  console.log(`RESILIENCY ${scenario} ${JSON.stringify(data)}`);
};

/**
 * Waits until background memtable flushes settle after writing > 8 MiB into a table so flushed
 * rows live in durable stored column groups (not just the in-memory memtable).
 */
async function waitForFlushIdle(page: Page, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const stats = await call(page, "memoryStats");
    if (
      stats.ok &&
      stats.stats?.frozenMemtableBytes === 0 &&
      stats.stats.memtableBytes < 6 * 1024 * 1024
    ) {
      return;
    }
    await page.waitForTimeout(100);
  }
  const finalStats = await call(page, "memoryStats");
  throw new Error(`Timed out waiting for memtable flush: ${JSON.stringify(finalStats)}`);
}

test.describe.configure({ timeout: 120_000 });

for (const store of ["opfs", "indexeddb"] as const) {
  test(`live checkIntegrity(), default 128 MiB memoryStats(), and flushed NUMERIC(20,2) > 2^53 DML under multi-tab load (${store})`, async ({
    page,
    context,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errorsA = await attachErrorCollectors(page);
    const a = await tab(page);
    const name = dbName("resil-live", store);
    await call(a, "wipe", name);

    try {
      // Boot with OMITTED `memoryLimitBytes` to verify `DEFAULT_MEMORY_LIMIT_BYTES` (128 MiB).
      const openA = await call(a, "open", name, { store, broker: true });
      expect(openA, JSON.stringify(openA)).toMatchObject({ ok: true, hosting: true });

      const initStatsA = await call(a, "memoryStats");
      expect(initStatsA.ok, JSON.stringify(initStatsA)).toBe(true);
      expect(initStatsA.stats?.capBytes).toBe(DEFAULT_CAP_BYTES);
      expect(initStatsA.stats?.usedBytes).toBeGreaterThanOrEqual(0);
      expect(initStatsA.stats?.usedBytes).toBeLessThanOrEqual(DEFAULT_CAP_BYTES);

      // Schema covering NUMERIC(20,2) > 2^53, nullable, composite+DESC, enum, and low-cardinality indexes.
      expect(
        await call(a, "execute", "CREATE TYPE tier_enum AS ENUM ('bronze', 'silver', 'gold')"),
      ).toMatchObject({ ok: true });
      expect(
        await call(
          a,
          "execute",
          `CREATE TABLE records (
            id INT PRIMARY KEY,
            amt NUMERIC(20,2),
            opt_val INT,
            grp INT NOT NULL,
            score INT NOT NULL,
            tier tier_enum NOT NULL,
            parity INT NOT NULL,
            pad TEXT NOT NULL
          )`,
        ),
      ).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "CREATE INDEX idx_records_amt ON records (amt)"),
      ).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "CREATE INDEX idx_records_opt ON records (opt_val)"),
      ).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "CREATE INDEX idx_records_comp ON records (grp ASC, score DESC)"),
      ).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "CREATE INDEX idx_records_tier ON records (tier)"),
      ).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "CREATE INDEX idx_records_parity ON records (parity)"),
      ).toMatchObject({ ok: true });

      const POS = "9999999999999999.99"; // > 2^53
      const NEG = "-9999999999999999.98"; // < -2^53
      const PAD = "p".repeat(4096);
      // 2,600 rows * 4 KiB pad ≈ 10.4 MiB > MEMTABLE_BYTES (8 MiB) -> flushes to durable column groups.
      const totalSeedRows = 2_600;
      const batchSize = 650;
      for (let start = 1; start <= totalSeedRows; start += batchSize) {
        const end = Math.min(totalSeedRows, start + batchSize - 1);
        const ins = await call(
          a,
          "execute",
          `INSERT INTO records
           SELECT g,
                  CASE
                    WHEN g % 50 = 0 THEN NULL
                    WHEN g % 2 = 0 THEN $1::numeric(20,2)
                    ELSE $2::numeric(20,2)
                  END,
                  CASE WHEN g % 4 = 0 THEN NULL ELSE g % 37 END,
                  g % 12,
                  (g * 17) % 1000,
                  CASE WHEN g % 3 = 0 THEN 'gold'::tier_enum WHEN g % 3 = 1 THEN 'silver'::tier_enum ELSE 'bronze'::tier_enum END,
                  g % 2,
                  $3
           FROM generate_series(${String(start)}, ${String(end)}) AS s(g)`,
          [POS, NEG, PAD],
        );
        expect(ins.ok, `seed batch ${String(start)}..${String(end)}: ${JSON.stringify(ins)}`).toBe(
          true,
        );
      }
      await waitForFlushIdle(a);

      // Open Tab B on the same database via the SharedWorker broker.
      const pageB = await context.newPage();
      const errorsB = await attachErrorCollectors(pageB);
      const b = await tab(pageB);
      const openB = await call(b, "open", name, { store, broker: true });
      expect(openB, JSON.stringify(openB)).toMatchObject({ ok: true, hosting: false });

      // Run checkIntegrity() + memoryStats() from Tab B WHILE Tab A fires concurrent Promise.all
      // reads and writes against the same tables and indexes.
      let tabAWrites = 0;
      let tabAReads = 0;
      let nextId = totalSeedRows + 1;

      const tabALoad = (async () => {
        for (let round = 0; round < 8; round++) {
          const id1 = nextId++;
          const id2 = nextId++;
          const outcomes = await Promise.all([
            call(a, "query", "SELECT count(*) AS c FROM records WHERE amt = $1", [POS]),
            call(a, "query", "SELECT count(*) AS c FROM records WHERE opt_val = 7"),
            call(a, "query", "SELECT id FROM records WHERE grp = 3 ORDER BY score DESC LIMIT 5"),
            call(a, "query", "SELECT count(*) AS c FROM records WHERE tier::text = 'gold'"),
            call(a, "query", "SELECT count(*) AS c FROM records WHERE parity = 1"),
            call(
              a,
              "execute",
              "INSERT INTO records VALUES ($1, $2::numeric(20,2), $3, 3, 999, 'gold'::tier_enum, 1, 'live')",
              [id1, POS, id1 % 19],
            ),
            call(
              a,
              "execute",
              "INSERT INTO records VALUES ($1, $2::numeric(20,2), NULL, 4, 888, 'silver'::tier_enum, 0, 'live')",
              [id2, NEG],
            ),
          ]);
          for (const out of outcomes) {
            expect(out.ok, `Tab A concurrent op failed: ${JSON.stringify(out)}`).toBe(true);
          }
          tabAReads += 5;
          tabAWrites += 2;
        }
      })();

      const integritySamples: Array<{ ms: number; checkedIndexes: number }> = [];
      const memSamples: Array<{ usedBytes: number; capBytes: number }> = [];
      for (let i = 0; i < 3; i++) {
        const [integrity, mem] = await Promise.all([
          call(b, "checkIntegrity"),
          call(b, "memoryStats"),
        ]);
        expect(
          integrity.ok,
          `Tab B checkIntegrity #${String(i)}: ${JSON.stringify(integrity)}`,
        ).toBe(true);
        expect(integrity.report).toMatchObject({
          ok: true,
          storageOk: true,
          storageError: null,
          corruptIndexes: [],
          invalidIndexes: [],
          issues: [],
        });
        expect(integrity.report?.checkedIndexes).toBe(6);
        integritySamples.push({
          ms: integrity.ms,
          checkedIndexes: integrity.report?.checkedIndexes ?? 0,
        });

        expect(mem.ok, `Tab B memoryStats #${String(i)}: ${JSON.stringify(mem)}`).toBe(true);
        expect(mem.stats?.capBytes).toBe(DEFAULT_CAP_BYTES);
        expect(mem.stats?.usedBytes).toBeGreaterThanOrEqual(0);
        expect(mem.stats?.usedBytes).toBeLessThanOrEqual(DEFAULT_CAP_BYTES);
        memSamples.push({
          usedBytes: mem.stats?.usedBytes ?? -1,
          capBytes: mem.stats?.capBytes ?? -1,
        });
      }
      await tabALoad;

      // Verify DELETE ... RETURNING and UPDATE ... RETURNING on flushed NUMERIC(20,2) > 2^53 rows.
      const del = await call(
        a,
        "execute",
        "DELETE FROM records WHERE id IN (1, 2, 50, 101, 102, 500) RETURNING id, amt",
      );
      expect(del.ok, JSON.stringify(del)).toBe(true);
      const delById = new Map((del.rows ?? []).map((r) => [Number(r.id), r.amt]));
      expect(delById.size).toBe(6);
      expect(delById.get(1)).toBe(NEG);
      expect(delById.get(2)).toBe(POS);
      expect(delById.get(50)).toBeNull();
      expect(delById.get(101)).toBe(NEG);
      expect(delById.get(102)).toBe(POS);
      expect(delById.get(500)).toBeNull();

      const UPDATED = "8888888888888888.88";
      const upd = await call(
        b,
        "execute",
        "UPDATE records SET amt = $1::numeric(20,2) WHERE id IN (3, 4, 103, 104) RETURNING id, amt",
        [UPDATED],
      );
      expect(upd.ok, JSON.stringify(upd)).toBe(true);
      expect(upd.rows).toHaveLength(4);
      for (const row of upd.rows ?? []) {
        expect(row.amt).toBe(UPDATED);
      }

      const expectedCount = totalSeedRows + tabAWrites - 6;

      // Full close of both tabs + fresh reopen -> verify exact decimal persistence and integrity.
      expect((await call(b, "close")).ok).toBe(true);
      expect((await call(a, "close")).ok).toBe(true);
      await pageB.close();

      const reopen = await call(a, "open", name, { store, broker: true });
      expect(reopen, JSON.stringify(reopen)).toMatchObject({ ok: true, hosting: true });

      const reopenedUpdated = await call(
        a,
        "query",
        "SELECT id, amt FROM records WHERE amt = $1::numeric(20,2) ORDER BY id",
        [UPDATED],
      );
      expect(reopenedUpdated).toMatchObject({
        ok: true,
        rows: [
          { id: 3, amt: UPDATED },
          { id: 4, amt: UPDATED },
          { id: 103, amt: UPDATED },
          { id: 104, amt: UPDATED },
        ],
      });
      const reopenedDeleted = await call(
        a,
        "query",
        "SELECT id FROM records WHERE id IN (1, 2, 50, 101, 102, 500)",
      );
      expect(reopenedDeleted).toMatchObject({ ok: true, rows: [] });
      const reopenedTotal = await call(a, "query", "SELECT count(*) AS c FROM records");
      expect(reopenedTotal).toMatchObject({ ok: true, rows: [{ c: expectedCount }] });

      const finalIntegrity = await call(a, "checkIntegrity");
      expect(finalIntegrity.ok, JSON.stringify(finalIntegrity)).toBe(true);
      expect(finalIntegrity.report).toMatchObject({
        ok: true,
        storageOk: true,
        corruptIndexes: [],
        invalidIndexes: [],
        issues: [],
        checkedIndexes: 6,
      });

      expect((await call(a, "close")).ok).toBe(true);

      const rejA = await readUnhandledRejections(a);
      expect(errorsA.pageErrors, "Tab A page errors").toEqual([]);
      expect(errorsB.pageErrors, "Tab B page errors").toEqual([]);
      expect(rejA, "Tab A unhandled rejections").toEqual([]);

      record(`live-integrity-${store}`, {
        tabAReads,
        tabAWrites,
        expectedCount,
        integritySamples,
        memSamples,
        finalIntegrityMs: finalIntegrity.ms,
      });
    } finally {
      await call(a, "close").catch(() => undefined);
      await call(a, "wipe", name).catch(() => undefined);
    }
  });

  test(`raw storage corruption self-healing (oversized root slot & log header padding) + both-corrupt StoreCorruptionError refusal (${store})`, async ({
    page,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errors = await attachErrorCollectors(page);
    const a = await tab(page);
    const name = dbName("resil-corrupt", store);
    await call(a, "wipe", name);

    try {
      // Session 1: Create table, insert > 8 MiB to publish a durable root slot, then close cleanly
      // (writing log header slot 0).
      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({
        ok: true,
        hosting: true,
      });
      expect(
        await call(
          a,
          "execute",
          "CREATE TABLE kv (id INT PRIMARY KEY, label TEXT NOT NULL, pad TEXT NOT NULL)",
        ),
      ).toMatchObject({ ok: true });
      expect(await call(a, "execute", "CREATE INDEX idx_kv_label ON kv (label)")).toMatchObject({
        ok: true,
      });
      const pad = "x".repeat(4096);
      for (let start = 1; start <= 2_400; start += 600) {
        const end = start + 599;
        const ins = await call(
          a,
          "execute",
          `INSERT INTO kv SELECT g, 'seed-' || g::text, $1 FROM generate_series(${String(start)}, ${String(end)}) AS s(g)`,
          [pad],
        );
        expect(ins.ok, JSON.stringify(ins)).toBe(true);
      }
      await waitForFlushIdle(a);
      expect((await call(a, "close")).ok).toBe(true);

      // Session 2: Reopen, commit one more row, and close cleanly so BOTH log header slots 0 and 1
      // are durably populated.
      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({ ok: true });
      expect(
        await call(a, "execute", "INSERT INTO kv VALUES (2401, 'session-2', 'ok')"),
      ).toMatchObject({ ok: true });
      expect((await call(a, "close")).ok).toBe(true);

      const preInspect = await call(a, "inspectStorage", name, store);
      expect(
        preInspect.roots[0].sequence !== null || preInspect.roots[1].sequence !== null,
        `expected at least one valid durable root slot: ${JSON.stringify(preInspect)}`,
      ).toBe(true);
      expect(
        preInspect.logHeaders[0].valid && preInspect.logHeaders[1].valid,
        `expected both log header slots valid: ${JSON.stringify(preInspect)}`,
      ).toBe(true);

      // --- Part A: Oversized torn root slot (> ROOT_SLOT_MAX_BYTES) falls back to intact sibling ---
      const rootMutation = await call(a, "corruptSingleRootSlotOversized", name, store);
      expect(rootMutation.corruptedBytes).toBeGreaterThan(1024 * 1024);

      const healRootOpen = await call(a, "open", name, { store, broker: true });
      expect(healRootOpen, JSON.stringify(healRootOpen)).toMatchObject({ ok: true, hosting: true });
      expect(await call(a, "query", "SELECT count(*) AS c FROM kv")).toMatchObject({
        ok: true,
        rows: [{ c: 2401 }],
      });
      expect(await call(a, "query", "SELECT label FROM kv WHERE id = 2401")).toMatchObject({
        ok: true,
        rows: [{ label: "session-2" }],
      });
      const afterRootHealIntegrity = await call(a, "checkIntegrity");
      expect(afterRootHealIntegrity.ok, JSON.stringify(afterRootHealIntegrity)).toBe(true);
      expect(afterRootHealIntegrity.report).toMatchObject({
        ok: true,
        storageOk: true,
        corruptIndexes: [],
        invalidIndexes: [],
        issues: [],
      });
      // New write after self-heal succeeds and survives a second reopen.
      expect(
        await call(a, "execute", "INSERT INTO kv VALUES (2402, 'after-root-heal', 'ok')"),
      ).toMatchObject({ ok: true });
      expect((await call(a, "close")).ok).toBe(true);

      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({ ok: true });
      expect(
        await call(a, "query", "SELECT id, label FROM kv WHERE id >= 2401 ORDER BY id"),
      ).toMatchObject({
        ok: true,
        rows: [
          { id: 2401, label: "session-2" },
          { id: 2402, label: "after-root-heal" },
        ],
      });
      expect((await call(a, "checkIntegrity")).report?.ok).toBe(true);
      expect((await call(a, "close")).ok).toBe(true);

      // --- Part B: Corrupted log-header reserved padding (bytes 52..512) falls back to sibling ---
      const headerMutation = await call(a, "corruptSingleLogHeaderPadding", name, store);
      const midInspect = await call(a, "inspectStorage", name, store);
      expect(midInspect.logHeaders[headerMutation.corruptedSlot]).toMatchObject({
        valid: false,
        corruptPadding: true,
      });
      expect(midInspect.logHeaders[headerMutation.keptSlot]).toMatchObject({
        valid: true,
        corruptPadding: false,
      });

      const healHeaderOpen = await call(a, "open", name, { store, broker: true });
      expect(healHeaderOpen, JSON.stringify(healHeaderOpen)).toMatchObject({
        ok: true,
        hosting: true,
      });
      expect(await call(a, "query", "SELECT count(*) AS c FROM kv")).toMatchObject({
        ok: true,
        rows: [{ c: 2402 }],
      });
      expect(
        await call(a, "execute", "INSERT INTO kv VALUES (2403, 'after-header-heal', 'ok')"),
      ).toMatchObject({ ok: true });
      const afterHeaderIntegrity = await call(a, "checkIntegrity");
      expect(afterHeaderIntegrity.report).toMatchObject({
        ok: true,
        storageOk: true,
        corruptIndexes: [],
        invalidIndexes: [],
      });
      expect((await call(a, "close")).ok).toBe(true);

      // Second reopen after header-padding heal remains completely healthy.
      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({ ok: true });
      expect(await call(a, "query", "SELECT count(*) AS c FROM kv")).toMatchObject({
        ok: true,
        rows: [{ c: 2403 }],
      });
      expect((await call(a, "checkIntegrity")).report?.ok).toBe(true);
      expect((await call(a, "close")).ok).toBe(true);

      // --- Part C: Both root slots corrupt -> typed StoreCorruptionError without mutation ---
      const beforeCorruptOpen = await call(a, "corruptBothRootSlots", name, store);
      const refused = await call(a, "open", name, { store, broker: true });
      expect(refused, JSON.stringify(refused)).toMatchObject({
        ok: false,
        error: "StoreCorruptionError",
        code: "MINNOW_STORE_CORRUPT",
        isStoreCorruptionError: true,
      });
      expect(refused.ms).toBeLessThan(10_000);

      // Verify zero storage mutation after refused open.
      const afterCorruptOpen = await call(a, "snapshotCorruptStorage", name, store);
      expect(afterCorruptOpen).toEqual(beforeCorruptOpen);

      const rejections = await readUnhandledRejections(a);
      expect(errors.pageErrors, "page errors").toEqual([]);
      expect(rejections, "unhandled rejections").toEqual([]);

      record(`corruption-selfheal-${store}`, {
        rootMutation,
        healRootOpenMs: healRootOpen.ms,
        headerMutation,
        healHeaderOpenMs: healHeaderOpen.ms,
        bothCorruptRefusalMs: refused.ms,
        bothCorruptCode: refused.code,
      });
    } finally {
      await call(a, "close").catch(() => undefined);
      await call(a, "wipe", name).catch(() => undefined);
    }
  });

  test(`oversized non-unique key invalidation + online multi-tab reindex() + 2BP01 PK refusal + reopen durability (${store})`, async ({
    page,
    context,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errorsA = await attachErrorCollectors(page);
    const a = await tab(page);
    const name = dbName("resil-reindex", store);
    await call(a, "wipe", name);

    try {
      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({
        ok: true,
        hosting: true,
      });
      expect(
        await call(
          a,
          "execute",
          "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL, grp INT NOT NULL)",
        ),
      ).toMatchObject({ ok: true });
      expect(await call(a, "execute", "CREATE INDEX idx_docs_body ON docs (body)")).toMatchObject({
        ok: true,
      });
      expect(
        await call(
          a,
          "execute",
          "INSERT INTO docs VALUES (1, 'alpha', 1), (2, 'beta', 2), (3, 'delta', 1)",
        ),
      ).toMatchObject({ ok: true });
      expect(
        await call(
          a,
          "execute",
          "INSERT INTO docs SELECT g, 'doc-' || g::text, g % 5 FROM generate_series(10, 120) AS s(g)",
        ),
      ).toMatchObject({ ok: true });

      const pageB = await context.newPage();
      const errorsB = await attachErrorCollectors(pageB);
      const b = await tab(pageB);
      expect(await call(b, "open", name, { store, broker: true })).toMatchObject({
        ok: true,
        hosting: false,
      });

      // Insert an oversized TEXT (> 13,200 chars, > 8 KiB MAX_KEY_BYTES) on non-unique secondary index.
      const oversizedText = "z".repeat(16_000);
      expect(
        await call(a, "execute", "INSERT INTO docs VALUES (999, $1, 9)", [oversizedText]),
      ).toMatchObject({ ok: true });

      const invalidCheck = await call(b, "checkIntegrity");
      expect(invalidCheck.ok, JSON.stringify(invalidCheck)).toBe(true);
      expect(invalidCheck.report).toMatchObject({
        ok: false,
        storageOk: true,
        corruptIndexes: [],
      });
      expect(invalidCheck.report?.invalidIndexes).toHaveLength(1);
      expect(invalidCheck.report?.invalidIndexes[0]).toMatchObject({
        table: "docs",
        index: "idx_docs_body",
      });

      // Reindexing while the oversized value still exists honestly reports it as stillInvalid.
      const stillBroken = await call(b, "reindex", "docs", "idx_docs_body");
      expect(stillBroken.ok, JSON.stringify(stillBroken)).toBe(true);
      expect(stillBroken.report?.rebuilt).toEqual([]);
      expect(stillBroken.report?.stillInvalid).toHaveLength(1);
      expect(stillBroken.report?.stillInvalid[0]).toMatchObject({
        table: "docs",
        index: "idx_docs_body",
      });

      // Fix the oversized row back to a valid length, then reindex from Tab B while Tab A
      // continuously queries the table concurrently.
      expect(
        await call(a, "execute", "UPDATE docs SET body = 'gamma' WHERE id = 999"),
      ).toMatchObject({ ok: true });

      const readerState = { stop: false };
      let tabAQueries = 0;
      let tabAPlanStaleRetries = 0;
      const readerLoop = (async () => {
        while (!readerState.stop) {
          const r = await call(
            a,
            "query",
            "SELECT id, body FROM docs WHERE id IN (1, 2, 999) ORDER BY id",
          );
          if (!r.ok && r.error === "PlanStaleError") {
            // Documented concurrent DDL contract: a statement planned just before reindex's
            // atomic catalog swap may observe PlanStaleError and succeed on immediate retry.
            tabAPlanStaleRetries++;
            continue;
          }
          expect(r.ok, `Tab A query during reindex failed: ${JSON.stringify(r)}`).toBe(true);
          expect(r.rows).toEqual([
            { id: 1, body: "alpha" },
            { id: 2, body: "beta" },
            { id: 999, body: "gamma" },
          ]);
          tabAQueries++;
        }
      })();

      // Let Tab A issue a few reads, then run online reindex() from Tab B.
      await a.waitForTimeout(30);
      const healed = await call(b, "reindex", "docs", "idx_docs_body");
      await a.waitForTimeout(30);
      readerState.stop = true;
      await readerLoop;

      expect(healed.ok, JSON.stringify(healed)).toBe(true);
      expect(healed.report?.rebuilt).toHaveLength(1);
      expect(healed.report?.rebuilt[0]).toMatchObject({
        table: "docs",
        index: "idx_docs_body",
      });
      expect(healed.report?.stillInvalid).toEqual([]);
      expect(tabAQueries).toBeGreaterThanOrEqual(2);

      // Integrity is now healthy on both tabs and indexed queries return exact results.
      const [afterA, afterB] = await Promise.all([
        call(a, "checkIntegrity"),
        call(b, "checkIntegrity"),
      ]);
      expect(afterA.report).toMatchObject({
        ok: true,
        storageOk: true,
        invalidIndexes: [],
        corruptIndexes: [],
        issues: [],
      });
      expect(afterB.report).toMatchObject({
        ok: true,
        storageOk: true,
        invalidIndexes: [],
        corruptIndexes: [],
        issues: [],
      });
      expect(await call(a, "query", "SELECT id FROM docs WHERE body = 'gamma'")).toMatchObject({
        ok: true,
        rows: [{ id: 999 }],
      });
      expect(await call(b, "query", "SELECT id FROM docs WHERE body = 'alpha'")).toMatchObject({
        ok: true,
        rows: [{ id: 1 }],
      });

      // Explicit reindex(table, primaryKeyIndexName) refuses cleanly with SQLSTATE 2BP01 across
      // the wire without breaking the owner or subsequent queries.
      const catalog = await call(b, "describeCatalog");
      expect(catalog.ok, JSON.stringify(catalog)).toBe(true);
      const docsTable = catalog.catalog?.tables.find((t) => t.name === "docs");
      const pkIndex = docsTable?.indexes.find((idx) => idx.role === "primary");
      expect(
        pkIndex?.name,
        `expected primary key index in ${JSON.stringify(docsTable)}`,
      ).toBeTruthy();

      const pkRefusal = await call(b, "reindex", "docs", pkIndex?.name);
      expect(pkRefusal, JSON.stringify(pkRefusal)).toMatchObject({
        ok: false,
        sqlState: "2BP01",
      });
      expect(await call(a, "query", "SELECT id FROM docs WHERE body = 'beta'")).toMatchObject({
        ok: true,
        rows: [{ id: 2 }],
      });
      expect((await call(b, "checkIntegrity")).report?.ok).toBe(true);

      // Full close of both tabs + reopen -> healed valid secondary index survives durability!
      expect((await call(b, "close")).ok).toBe(true);
      expect((await call(a, "close")).ok).toBe(true);
      await pageB.close();

      expect(await call(a, "open", name, { store, broker: true })).toMatchObject({
        ok: true,
        hosting: true,
      });
      const reopenCheck = await call(a, "checkIntegrity");
      expect(reopenCheck.ok, JSON.stringify(reopenCheck)).toBe(true);
      expect(reopenCheck.report).toMatchObject({
        ok: true,
        storageOk: true,
        invalidIndexes: [],
        corruptIndexes: [],
        issues: [],
      });
      expect(await call(a, "query", "SELECT id FROM docs WHERE body = 'gamma'")).toMatchObject({
        ok: true,
        rows: [{ id: 999 }],
      });
      expect(await call(a, "query", "SELECT id FROM docs WHERE body = 'doc-42'")).toMatchObject({
        ok: true,
        rows: [{ id: 42 }],
      });
      expect((await call(a, "close")).ok).toBe(true);

      const rejA = await readUnhandledRejections(a);
      expect(errorsA.pageErrors, "Tab A page errors").toEqual([]);
      expect(errorsB.pageErrors, "Tab B page errors").toEqual([]);
      expect(rejA, "Tab A unhandled rejections").toEqual([]);

      record(`reindex-healing-${store}`, {
        healedMs: healed.ms,
        tabAQueries,
        tabAPlanStaleRetries,
        pkIndexName: pkIndex?.name,
        pkRefusalSqlState: pkRefusal.sqlState,
      });
    } finally {
      await call(a, "close").catch(() => undefined);
      await call(a, "wipe", name).catch(() => undefined);
    }
  });

  test(`0.x legacy database refusal surfaces typed LegacyDataError without mutating storage (${store})`, async ({
    page,
  }) => {
    if (store === "opfs") {
      await page.goto("/packages/core/browser/next-owner/blank.html");
      await requireWorkerOpfs(page);
    }

    const errors = await attachErrorCollectors(page);
    const a = await tab(page);
    const name = dbName("resil-legacy", store);
    await call(a, "wipe", name);

    try {
      const seeded = await call(a, "seedLegacyStore", name, store);

      // Attempt to open the 1.0 native owner on the legacy name -> must refuse cleanly with
      // typed LegacyDataError (`MINNOW_LEGACY_DATA`) across the wire.
      const refused = await call(a, "open", name, { store, broker: true });
      expect(refused, JSON.stringify(refused)).toMatchObject({
        ok: false,
        error: "LegacyDataError",
        code: "MINNOW_LEGACY_DATA",
        store,
        isLegacyDataError: true,
      });
      expect(refused.ms).toBeLessThan(10_000);

      // Confirm legacy data is 100% unmutated and no 1.0 native store was created.
      const verified = await call(a, "verifyLegacyStoreUntouched", name, store);
      expect(verified).toMatchObject({
        legacyIntact: true,
        nativeStoreCreated: false,
        marker: seeded.marker,
        sentinel: seeded.sentinel,
      });

      const rejections = await readUnhandledRejections(a);
      expect(errors.pageErrors, "page errors").toEqual([]);
      expect(rejections, "unhandled rejections").toEqual([]);

      record(`legacy-refusal-${store}`, {
        refusedMs: refused.ms,
        code: refused.code,
        location: refused.location,
        verified,
      });
    } finally {
      await call(a, "close").catch(() => undefined);
      await call(a, "wipe", name).catch(() => undefined);
    }
  });
}
