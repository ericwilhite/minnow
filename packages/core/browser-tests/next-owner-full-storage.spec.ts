import { expect, type CDPSession, type Page } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";

/**
 * Full storage in a real browser, over the real owner worker (docs, storage, "When storage is
 * full"): Chromium's own refusals, forced by lowering the origin's quota over CDP.
 *
 * Law: while the origin is full, reads answer exactly the committed rows and every write fails
 * with `StoreQuotaError`; once there is room the same client writes again; no refused row appears,
 * then or after a reopen; an OPFS database opens and reads while the origin is still full.
 */
type Run = typeof import("../browser/next-owner/resiliency-integrity-run.js");
const RUN = "/packages/core/browser/next-owner/resiliency-integrity-run.ts";
const ROW_BYTES = 256 * 1024;
const INDEXEDDB_QUOTA = 16 * 1024 * 1024;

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

const insert = (page: Page, id: number) =>
  call(
    page,
    "execute",
    // Text no page compresses: each row takes its bytes of the quota.
    `INSERT INTO t SELECT ${String(id)}, string_agg(md5(${String(id)}::text || g::text), '')
       FROM generate_series(1, ${String(ROW_BYTES / 32)}) s(g)`,
  );

async function rows(page: Page): Promise<number[]> {
  const read = await call(
    page,
    "query",
    `SELECT id, length(pad) AS n FROM t WHERE length(pad) = ${String(ROW_BYTES)} ORDER BY id`,
  );
  expect(read, "a read").toMatchObject({ ok: true });
  return (read.rows ?? []).map((row) => Number(row.id));
}

for (const store of ["opfs", "indexeddb"] as const)
  test(`${store}: reads go on while the origin is full, and writes once it is not`, async ({
    page,
    browserName,
  }) => {
    test.skip(browserName !== "chromium", "The quota is lowered over Chromium's CDP");
    test.setTimeout(180_000);
    await page.goto("/packages/core/browser/next-owner/blank.html");
    if (store === "opfs") await requireWorkerOpfs(page);
    const cdp: CDPSession = await page.context().newCDPSession(page);
    const origin = new URL(page.url()).origin;
    const name = `full-${store}-${String(Date.now())}`;
    const options = { store, broker: false };
    const acked: number[] = [];
    /** Without a size the browser's own quota applies again. */
    const setQuota = (quotaSize?: number) =>
      cdp.send("Storage.overrideQuotaForOrigin", {
        origin,
        ...(quotaSize === undefined ? {} : { quotaSize }),
      });
    try {
      // Chromium grants an IndexedDB origin room ahead and checks a lower quota only once that
      // is used up or half a minute old: this one is lowered before the database exists.
      if (store === "indexeddb") await setQuota(INDEXEDDB_QUOTA);
      expect(await call(page, "open", name, options)).toMatchObject({ ok: true });
      expect(
        await call(page, "execute", "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)"),
      ).toMatchObject({ ok: true });
      for (let id = 1; id <= 8; id++) {
        expect(await insert(page, id)).toMatchObject({ ok: true });
        acked.push(id);
      }

      if (store === "opfs") {
        const { usage = 0 } = await page.evaluate(() => navigator.storage.estimate());
        await setQuota(usage);
      }
      let refused: Awaited<ReturnType<typeof insert>> | null = null;
      for (let id = 100; id < 400 && refused === null; id++) {
        const write = await insert(page, id);
        if (write.ok) acked.push(id);
        else refused = write;
      }
      expect(refused).toMatchObject({ error: "StoreQuotaError" });
      for (let k = 0; k < 10; k++) expect(await rows(page)).toEqual(acked);
      expect(await call(page, "checkIntegrity")).toMatchObject({ ok: true, report: { ok: true } });
      expect(await insert(page, 500)).toMatchObject({ ok: false, error: "StoreQuotaError" });
      expect(await rows(page)).toEqual(acked);

      if (store === "opfs") {
        await call(page, "close");
        expect(await call(page, "open", name, options)).toMatchObject({ ok: true });
        expect(await rows(page)).toEqual(acked);
      }

      await setQuota();
      await expect
        .poll(async () => (await insert(page, 600)).ok, { timeout: 60_000, intervals: [500] })
        .toBe(true);
      acked.push(600);
      expect(await rows(page)).toEqual(acked);
      await call(page, "close");
      expect(await call(page, "open", name, options)).toMatchObject({ ok: true });
      expect(await rows(page)).toEqual(acked);
      await call(page, "close");
    } finally {
      await setQuota();
    }
  });
