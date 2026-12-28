import { expect, type Page } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";

/**
 * IndexedDB that stops answering an open database in a real browser, over the real owner worker
 * (`silent-storage-worker.ts` keeps its events back, as WebKit does now and then).
 *
 * Law (docs, engine/errors, "Storage that stops answering"): what waits ends in bounded time with
 * `StorageUnresponsiveError`, whose effect is true; `close()` ends too; once storage answers again
 * the database works, for the same page and for a new open, and holds each acknowledged row once.
 * Storage that is only slow fails nothing, and does not end an owner that closes: nobody is told to
 * reload the page. A `close()` that succeeds lost no acknowledged commit.
 */
type Run = typeof import("../browser/next-owner/resiliency-integrity-run.js");
const RUN = "/packages/core/browser/next-owner/resiliency-integrity-run.ts";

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

const SILENT = "StorageUnresponsiveError";
const insert = (page: Page, id: number) =>
  call(page, "execute", `INSERT INTO t VALUES (${String(id)}, 'new')`);
/** The ids above the stored ones. */
async function written(page: Page): Promise<unknown[]> {
  const read = await call(page, "query", "SELECT id FROM t WHERE id > 100000 ORDER BY id");
  expect(read, "a read").toMatchObject({ ok: true });
  return (read.rows ?? []).map((row) => row.id);
}

/** An owner of 20,000 stored rows that has read none of them yet. */
async function openCold(
  page: Page,
  silentMs?: number,
  durability: "strict" | "relaxed" = "strict",
) {
  await page.goto("/packages/core/browser/next-owner/blank.html");
  const name = `silent-${String(Date.now())}`;
  const silence = { channel: `${name}-events`, ...(silentMs === undefined ? {} : { silentMs }) };
  const options = {
    store: "indexeddb",
    broker: false,
    silence,
    settings: { durability },
  } as const;
  const open = () => call(page, "open", name, options);
  expect(await open()).toMatchObject({ ok: true });
  for (const sql of [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)",
    "INSERT INTO t SELECT g, md5(g::text) || md5((g + 1)::text) FROM generate_series(1, 20000) s(g)",
  ])
    expect(await call(page, "execute", sql)).toMatchObject({ ok: true });
  expect(await call(page, "compact")).toMatchObject({ ok: true });
  expect(await call(page, "close")).toMatchObject({ ok: true });
  expect(await open()).toMatchObject({ ok: true });
  return { open, channel: silence.channel };
}

test("everything ends after 30 s, close() too, and the database opens again", async ({ page }) => {
  test.setTimeout(180_000);
  const { open, channel } = await openCold(page);
  await call(page, "setSilence", channel, "all");
  const [read, first, second] = await Promise.all([
    call(page, "query", "SELECT sum(length(pad)) AS n FROM t"),
    insert(page, 100_001),
    insert(page, 100_002),
  ]);
  expect(read).toMatchObject({ ok: false, error: SILENT, effect: "none" });
  expect(first).toMatchObject({ ok: false, error: SILENT });
  expect(second).toMatchObject({ ok: false, error: SILENT });
  for (const ended of [read, first, second]) {
    expect(ended.ms).toBeGreaterThan(25_000);
    expect(ended.ms).toBeLessThan(45_000);
  }
  const closed = await call(page, "close");
  expect(closed.ms).toBeLessThan(10_000);

  await call(page, "setSilence", channel, "none");
  expect(await open()).toMatchObject({ ok: true });
  const rows = await written(page);
  for (const [id, ended] of [
    [100_001, first],
    [100_002, second],
  ] as const)
    if (ended.effect === "none") expect(rows).not.toContain(id);
  expect(await insert(page, 100_003)).toMatchObject({ ok: true });
  expect(await call(page, "checkIntegrity")).toMatchObject({ ok: true, report: { ok: true } });
  expect(await written(page)).toEqual([...rows, 100_003]);
  expect(await call(page, "close")).toMatchObject({ ok: true });
});

test("a commit that is stored without an answer is unknown, and is there once", async ({
  page,
}) => {
  test.setTimeout(120_000);
  const { open, channel } = await openCold(page, 2_000);
  expect(await insert(page, 100_001)).toMatchObject({ ok: true });
  await call(page, "setSilence", channel, "commits");
  expect(await insert(page, 100_002)).toMatchObject({
    ok: false,
    error: SILENT,
    effect: "unknown",
  });
  await call(page, "setSilence", channel, "none");
  // The same page goes on: its client starts another owner by itself.
  // The first try can still meet the old one, with an unknown outcome: then the row may be there.
  await expect
    .poll(
      async () => {
        const { ok, error } = await insert(page, 100_003);
        return ok || error === "UniqueViolationError";
      },
      { timeout: 60_000, intervals: [250] },
    )
    .toBe(true);
  expect(await written(page)).toEqual([100_001, 100_002, 100_003]);
  expect(await call(page, "close")).toMatchObject({ ok: true });
  expect(await open()).toMatchObject({ ok: true });
  expect(await written(page)).toEqual([100_001, 100_002, 100_003]);
  expect(await call(page, "close")).toMatchObject({ ok: true });
});

test("close() ends when storage stops answering before it, and slow storage fails nothing", async ({
  page,
}) => {
  test.setTimeout(120_000);
  const { open, channel } = await openCold(page, 2_000);
  await call(page, "setSilence", channel, 600);
  for (let id = 100_001; id <= 100_005; id++)
    expect(await insert(page, id)).toMatchObject({ ok: true });
  await call(page, "setSilence", channel, "all");
  const closed = await call(page, "close");
  expect(closed.ms).toBeLessThan(15_000);
  await call(page, "setSilence", channel, "none");
  expect(await open()).toMatchObject({ ok: true });
  expect(await written(page)).toEqual([100_001, 100_002, 100_003, 100_004, 100_005]);
  expect(await call(page, "close")).toMatchObject({ ok: true });
});

test("close() with relaxed durability stores what it acknowledged, or says that it may be lost", async ({
  page,
}) => {
  test.setTimeout(120_000);
  const { open, channel } = await openCold(page, undefined, "relaxed");
  // The second row is written once the first is stored: later than a close that does not wait.
  await call(page, "setSilence", channel, 4_000);
  for (const id of [100_001, 100_002]) {
    expect(await insert(page, id)).toMatchObject({ ok: true });
    await page.waitForTimeout(100);
  }
  const slow = await call(page, "close");
  expect(slow).toMatchObject({ ok: true });
  expect(slow.ms).toBeGreaterThan(3_000);

  await call(page, "setSilence", channel, "none");
  expect(await open()).toMatchObject({ ok: true });
  expect(await written(page)).toEqual([100_001, 100_002]);
  await call(page, "setSilence", channel, "all");
  expect(await insert(page, 100_003)).toMatchObject({ ok: true });
  const silent = await call(page, "close");
  expect(silent).toMatchObject({ ok: false, error: SILENT, effect: "unknown" });
  expect(silent.ms).toBeGreaterThan(25_000);
  expect(silent.ms).toBeLessThan(45_000);

  await call(page, "setSilence", channel, "none");
  expect(await open()).toMatchObject({ ok: true });
  expect((await written(page)).slice(0, 2)).toEqual([100_001, 100_002]);
  expect(await call(page, "checkIntegrity")).toMatchObject({ ok: true, report: { ok: true } });
  expect(await call(page, "close")).toMatchObject({ ok: true });
});

// A close is one flush on OPFS, in which the worker cannot say a word, and several transactions on
// IndexedDB.
for (const [store, delay] of [
  ["opfs", 4_500],
  ["indexeddb", 400],
] as const)
  test(`${store}: an owner that closes on slow storage may finish`, async ({ page }) => {
    test.setTimeout(120_000);
    await page.goto("/packages/core/browser/next-owner/blank.html");
    if (store === "opfs") await requireWorkerOpfs(page);
    const said: string[] = [];
    page.on("console", (message) => {
      if (message.type() === "error") said.push(message.text());
    });
    const name = `slow-${String(Date.now())}`;
    const channel = `${name}-events`;
    const open = () => call(page, "open", name, { store, broker: false, silence: { channel } });
    expect(await open()).toMatchObject({ ok: true });
    for (const sql of [
      "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)",
      "INSERT INTO t SELECT g, repeat(md5(g::text), 8) FROM generate_series(100001, 102000) s(g)",
    ])
      expect(await call(page, "execute", sql)).toMatchObject({ ok: true });
    await call(page, "setSilence", channel, delay);
    const closed = await call(page, "close");
    expect(closed).toMatchObject({ ok: true });
    expect(closed.ms).toBeGreaterThan(3_500);
    expect(said).toEqual([]);
    await call(page, "setSilence", channel, "none");
    expect(await open()).toMatchObject({ ok: true });
    expect(await call(page, "query", "SELECT count(*)::int AS n FROM t")).toMatchObject({
      rows: [{ n: 2_000 }],
    });
    expect(await call(page, "checkIntegrity")).toMatchObject({ ok: true, report: { ok: true } });
    expect(await call(page, "close")).toMatchObject({ ok: true });
  });
