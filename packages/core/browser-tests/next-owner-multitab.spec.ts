import { expect, type Page } from "@playwright/test";
import { test } from "./fixtures.js";

/**
 * Several tabs over the engine's real owner (not the stand-ins), through the package's
 * entries: where a non-owner tab's reads and writes are refused, queued or stalled, and
 * what the owner tab's close, reload, freeze or hang costs the others. Each test logs what it
 * measured (`MULTITAB <scenario> <json>`) and pins the behaviour it expects, so a change that
 * adds a denial or a stall fails here. `MINNOW_MULTITAB_STORE=indexeddb` runs the IndexedDB
 * adapter (OPFS by default).
 */
type Run = typeof import("../browser/next-owner/multitab-run.js");
const RUN = "/packages/core/browser/next-owner/multitab-run.ts";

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

const record = (scenario: string, data: Record<string, unknown>) => {
  console.log(`MULTITAB ${scenario} ${JSON.stringify(data)}`);
};

const dbName = (label: string) =>
  `${label}-${String(Date.now())}-${String(Math.random()).slice(2, 7)}`;
const store = (process.env.MINNOW_MULTITAB_STORE ?? "opfs") as "opfs" | "indexeddb";

async function seeded(page: Page, name: string, broker: boolean | string) {
  const a = await tab(page);
  await call(a, "wipe", name);
  const opened = await call(a, "open", name, { store, broker });
  expect(opened, JSON.stringify(opened)).toMatchObject({ ok: true, hosting: true });
  expect(await call(a, "execute", "CREATE TABLE t (id INT PRIMARY KEY, n INT)")).toMatchObject({
    ok: true,
  });
  expect(await call(a, "execute", "INSERT INTO t VALUES (1, 0)")).toMatchObject({ ok: true });
  return a;
}

test.describe.configure({ timeout: 120_000 });

for (const setup of ["openBroker: null", "no SharedWorker in the browser"] as const)
  test(`F1 without a broker the tabs share one owner and outlive it (${setup})`, async ({
    page,
    context,
  }) => {
    // The documented `openBroker`, in a browser that has no SharedWorker.
    const broker = setup !== "openBroker: null";
    if (broker)
      await context.addInitScript(() => {
        delete (globalThis as { SharedWorker?: unknown }).SharedWorker;
      });
    const name = dbName("nobroker");
    const a = await seeded(page, name, broker);
    const b = await tab(await context.newPage());
    expect(await b.evaluate(() => typeof SharedWorker)).toBe(broker ? "undefined" : "function");
    const opened = await call(b, "open", name, { store, broker });
    expect(opened, JSON.stringify(opened)).toMatchObject({ ok: true, hosting: false });
    expect(opened.ms).toBeLessThan(2_000);
    // Results of many frames, copied over the channel.
    const filled = await call(
      b,
      "execute",
      "INSERT INTO t SELECT i, i * 2 FROM generate_series(2, 50000) AS s(i)",
    );
    expect(filled, JSON.stringify(filled)).toMatchObject({ ok: true });
    const wide = await call(b, "query", "SELECT id, n FROM t ORDER BY id DESC");
    expect(wide.rows?.[0]).toEqual({ id: 50_000, n: 100_000 });
    expect((await call(a, "query", "SELECT count(*)::int AS c FROM t")).rows).toEqual([
      { c: 50_000 },
    ]);
    // A write waits for the other tab's transaction, then for the next owner.
    await call(a, "holdTransaction", "tx", ["UPDATE t SET n = 5 WHERE id = 1"]);
    await call(b, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1");
    await b.waitForTimeout(300);
    expect(await call(b, "settled", "w")).toBe(false);
    await a.close();
    const write = await call(b, "settle", "w");
    expect(write, JSON.stringify(write)).toMatchObject({ ok: true });
    expect((await call(b, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 1 }]);
    // The next tab reaches the new owner.
    const c = await tab(await context.newPage());
    const joined = await call(c, "open", name, { store, broker });
    expect(joined, JSON.stringify(joined)).toMatchObject({ ok: true, hosting: false });
    expect((await call(c, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 1 }]);
    record("F1-no-broker", { setup, opened, filled, wide: wide.ms, write, joined });
  });

test("F2 with the broker a second tab reads and writes through the owner tab", async ({
  page,
  context,
}) => {
  const name = dbName("broker");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  const opened = await call(b, "open", name, { store, broker: true });
  const write = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const seenByA = await call(a, "query", "SELECT n FROM t WHERE id = 1");
  record("F2-broker-routing", { opened, write, read, seenByA });
  expect(opened).toMatchObject({ ok: true, hosting: false });
  expect(read.rows).toEqual([{ n: 1 }]);
  expect(seenByA.rows).toEqual([{ n: 1 }]);
});

test("F3 a write transaction in one tab: the other tab's reads run, its writes queue", async ({
  page,
  context,
}) => {
  const name = dbName("writer-slot");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  // A takes the writer slot and keeps it.
  expect(
    await call(a, "holdTransaction", "tx", ["UPDATE t SET n = 10 WHERE id = 1"]),
  ).toMatchObject({ ok: true });
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const readOnlyTx = await call(b, "holdTransaction", "ro", ["SELECT n FROM t"], {
    readOnly: true,
  });
  await call(b, "release", "ro");
  const roDone = await call(b, "settle", "ro");
  await call(b, "send", "w", "INSERT INTO t VALUES (2, 0)");
  await b.waitForTimeout(1_500);
  const writeDoneWhileHeld = await call(b, "settled", "w");
  await call(a, "release", "tx");
  const txOutcome = await call(a, "settle", "tx");
  const write = await call(b, "settle", "w");
  record("F3-writer-slot", { read, readOnlyTx, roDone, writeDoneWhileHeld, txOutcome, write });
  expect(read).toMatchObject({ ok: true, rows: [{ n: 0 }] });
  expect(read.ms).toBeLessThan(500);
  expect(roDone.ok).toBe(true);
  expect(writeDoneWhileHeld).toBe(false);
  expect(write.ok).toBe(true);
  expect(write.ms).toBeGreaterThan(1_400);
});

test("F4 owner tab closes: the other tab's next read and write wait for a new owner", async ({
  page,
  context,
}) => {
  const name = dbName("close");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(b, "query", "SELECT 1");
  await a.close();
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const write = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  record("F4-owner-closed", { read, write, status: await call(b, "status") });
  expect(read).toMatchObject({ ok: true, rows: [{ n: 0 }] });
  expect(write.ok).toBe(true);
});

test("F5 owner tab closes with the other tab's write in flight", async ({ page, context }) => {
  const name = dbName("close-inflight");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(a, "holdTransaction", "tx", ["UPDATE t SET n = 5 WHERE id = 1"]);
  await call(b, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1");
  await b.waitForTimeout(300);
  await a.close();
  const write = await call(b, "settle", "w");
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  record("F5-owner-closed-inflight", { write, read, status: await call(b, "status") });
  expect(write.ok).toBe(true);
  expect(read.rows).toEqual([{ n: 1 }]);
});

test("F6 owner tab reloads and opens again", async ({ page, context }) => {
  const name = dbName("reload");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await a.reload();
  const reopened = await call(a, "open", name, { store, broker: true });
  const readA = await call(a, "query", "SELECT n FROM t WHERE id = 1");
  const readB = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  record("F6-owner-reload", { reopened, readA, readB, statusB: await call(b, "status") });
  expect(readA.ok && readB.ok).toBe(true);
});

test("F7 a frozen owner tab stalls the other tab", async ({ page, context, browserName }) => {
  test.skip(browserName !== "chromium", "CDP lifecycle freeze is Chromium-only");
  const name = dbName("freeze");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  // Freeze without the freeze event: what a tab discarded or frozen abruptly looks like to others
  // (the worker keeps running; only the page stops). Then freeze with it.
  const cdp = await context.newCDPSession(a);
  await cdp.send("Page.enable");
  await cdp.send("Page.setWebLifecycleState", { state: "frozen" });
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const write = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  record("F7-owner-frozen", { read, write, status: await call(b, "status") });
  await cdp.send("Page.setWebLifecycleState", { state: "active" });
  expect(read.ok).toBe(true);
});

test("F9 a hung owner worker stalls the other tab; its read then fails with no effect", async ({
  page,
  context,
}) => {
  const name = dbName("hung");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(b, "query", "SELECT 1");
  await call(b, "hangOwner", 40_000);
  await b.waitForTimeout(100);
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const write = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  record("F9-owner-hung", { read, write, status: await call(b, "status") });
  void a;
  // No tab can take over while the remote hung owner holds the host and fence locks, so the read
  // waits through bounded silence probing (~10.5 s) plus one short dead-owner handshake probe
  // (~3 s), then fails promptly (~13.5 s, bounded inside 10-15 s instead of ~45.5 s) knowing it
  // changed nothing: query() cannot change the database.
  expect(read.ms).toBeGreaterThan(9_500);
  expect(read.ms).toBeLessThan(18_000);
  expect(read).toMatchObject({ ok: false, error: "OwnerUnreachableError", effect: "none" });
  expect(read.message).toMatch(/read outside any transaction and changed nothing/u);
  expect(write).toMatchObject({ ok: false, error: "OwnerUnreachableError", effect: "none" });
  expect(write.ms).toBeLessThan(1_000);
});

test("F10 a healthy owner running a long query keeps answering well inside 12 s", async ({
  page,
  context,
}) => {
  test.setTimeout(240_000);
  const name = dbName("busy");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await b.evaluate(async (url) => {
    const run = (await import(url)) as { recordPortMessages(): void };
    run.recordPortMessages();
  }, RUN);
  await call(b, "open", name, { store, broker: true });
  // The first shape must outlast item 3's 12 s bound; a faster engine gets a longer series.
  const long = (rows: number) =>
    `SELECT count(*) AS c FROM generate_series(1, ${String(rows)}) AS g(i) WHERE i % 7 = 3`;
  const shapes = [
    long(120_000_000),
    "SELECT sum(x) AS s FROM (SELECT i % 1000 AS k, sum(i) AS x FROM generate_series(1, 8000000) AS g(i) GROUP BY i % 1000) AS q",
    "SELECT max(i) AS m FROM (SELECT i FROM generate_series(1, 3000000) AS g(i) ORDER BY i % 9973, i DESC) AS q",
  ];
  const results: unknown[] = [];
  // Validates every measurement, the first of a resized shape included, before it is replaced.
  const measure = async (sql: string) => {
    await call(a, "startProbes", 200);
    const statement = await call(b, "silenceDuring", sql);
    // A probe still in flight counts: it is waited for up to the bound, never dropped.
    const probes = await call(a, "stopProbes", 3_000);
    results.push({ sql: sql.slice(0, 70), statement, probes: probes.length });
    expect(statement.ok, JSON.stringify(statement)).toBe(true);
    // The waiting client hears its owner (`alive`, frames) and another tab's reads are answered
    // throughout, far inside item 3's 12 s bound: a busy owner is never mistaken for a hung one.
    expect(statement.maxGapMs).toBeLessThan(3_000);
    const failed = probes.filter((probe) => !probe.ok);
    expect(failed, JSON.stringify(failed.slice(0, 3))).toEqual([]);
    const overlapping = probes.filter(
      (probe) =>
        probe.end !== null && probe.start < statement.endedAt && probe.end > statement.startedAt,
    );
    // At least one answered read per second of the statement (probes go every 200 ms).
    expect(overlapping.length).toBeGreaterThanOrEqual(
      Math.max(1, Math.floor(statement.ms / 1_000)),
    );
    for (const probe of probes) expect((probe.end ?? Infinity) - probe.start).toBeLessThan(3_000);
    return statement;
  };
  for (const [index, shape] of shapes.entries()) {
    let statement = await measure(shape);
    if (index === 0 && statement.ms <= 12_000)
      statement = await measure(
        long(Math.ceil((120_000_000 * 16_000) / Math.max(statement.ms, 1))),
      );
    if (index === 0) expect(statement.ms).toBeGreaterThan(12_000);
  }
  record("F10-busy-owner", { results });
});

test("F8 a closed owner's next open in the same page (OPFS_OWNER_OPEN_UNREACHABLE shape)", async ({
  page,
}) => {
  const name = dbName("reopen");
  const broker = process.env.MINNOW_MULTITAB_BROKER !== "0";
  const a = await seeded(page, name, broker);
  const results: unknown[] = [];
  for (let i = 0; i < 5; i++) {
    const closed = await call(a, "close");
    const opened = await call(a, "open", name, { store, broker });
    const read = await call(a, "query", "SELECT count(*) AS c FROM t");
    results.push({ closed, opened, read });
    expect(opened.ok, JSON.stringify(opened)).toBe(true);
  }
  record("F8-close-reopen", { broker, results });
});

test("F11 self-hosted hung owner worker is terminated by its hosting tab so all tabs recover", async ({
  page,
  context,
  browserName,
}) => {
  const name = dbName("self-hung");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(b, "query", "SELECT 1");
  // Hang Tab A's own hosted worker for 40 s.
  await call(a, "hangOwner", 40_000);
  await a.waitForTimeout(100);
  // Tab A has a request in flight against its own hung worker: on SILENT_PROBES_LIMIT (~10.5 s),
  // Tab A terminates the hung worker immediately, releasing hostLock + OPFS handles so a fresh
  // owner is elected inside the 40 s hang.
  const [readA, writeB] = await Promise.all([
    call(a, "query", "SELECT n FROM t WHERE id = 1"),
    call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1"),
  ]);
  const writeA = await call(a, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  const readB = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const [statusA, statusB] = await Promise.all([call(a, "status"), call(b, "status")]);
  record("F11-self-hosted-hung-recovery", { readA, writeB, writeA, readB, statusA, statusB });
  expect(readA.ok, JSON.stringify(readA)).toBe(true);
  expect(writeB.ok, JSON.stringify(writeB)).toBe(true);
  expect(writeA.ok, JSON.stringify(writeA)).toBe(true);
  expect(readB).toMatchObject({ ok: true, rows: [{ n: 2 }] });
  // WebKit may take more than 10 s to end the busy worker and free its locks.
  const boundMs = browserName === "webkit" ? 35_000 : 22_000;
  expect(readA.ms).toBeLessThan(boundMs);
  expect(writeB.ms).toBeLessThan(boundMs);
  expect(statusA.hosted + statusB.hosted).toBeGreaterThanOrEqual(2);
});

test("F12 3+ tab failover storm converges promptly without missed-wakeup stalls", async ({
  page,
  context,
  browserName,
}) => {
  const name = dbName("storm");
  const a = await seeded(page, name, true);
  const [b, c, d, late] = await Promise.all([
    context.newPage().then(tab),
    context.newPage().then(tab),
    context.newPage().then(tab),
    context.newPage().then(tab),
  ]);
  await Promise.all([b, c, d, late].map((page) => call(page, "recordPortMessages")));
  await Promise.all([
    call(b, "open", name, { store, broker: true }),
    call(c, "open", name, { store, broker: true }),
    call(d, "open", name, { store, broker: true }),
  ]);
  await Promise.all([
    call(b, "query", "SELECT 1"),
    call(c, "query", "SELECT 1"),
    call(d, "query", "SELECT 1"),
  ]);
  // Hold the writer slot on Tab A so Tabs B, C, D all have active writes queued in flight.
  expect(
    await call(a, "holdTransaction", "tx", ["UPDATE t SET n = 99 WHERE id = 1"]),
  ).toMatchObject({ ok: true });
  await Promise.all([
    call(b, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1"),
    call(c, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1"),
    call(d, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1"),
  ]);
  await b.waitForTimeout(200);
  await Promise.all([b, c, d].map((page) => call(page, "forgetPortMessages")));
  // Close Tab A: one survivor wins hostLock and starts an owner. The other two queue for the lock,
  // and a tab that opens meanwhile is told `unreachable`. All three must wake immediately on
  // `registered`: the late one would otherwise sleep up to 1.2 s before it asks again, and the
  // queued ones would wait for as long as the new owner lives.
  const closedAt = Date.now();
  await a.close();
  const survivors = [b, c, d];
  await expect
    .poll(
      async () => {
        const states = await Promise.all(survivors.map((page) => call(page, "status")));
        return states.reduce((sum, s) => sum + s.hosted, 0);
      },
      { intervals: [10] },
    )
    .toBe(1);
  const [opened, wB, wC, wD] = await Promise.all([
    call(late, "open", name, { store, broker: true }),
    call(b, "settle", "w"),
    call(c, "settle", "w"),
    call(d, "settle", "w"),
  ]);
  const [rB, rC, rD] = await Promise.all([
    call(b, "query", "SELECT n FROM t WHERE id = 1"),
    call(c, "query", "SELECT n FROM t WHERE id = 1"),
    call(d, "query", "SELECT n FROM t WHERE id = 1"),
  ]);
  const convergeMs = Date.now() - closedAt;
  const statuses = await Promise.all(survivors.map((page) => call(page, "status")));
  // Most of the time is the new owner's worker loading its script: here some 700 modules from the
  // development server, in an application one file. It says nothing about the failover, and it is
  // long enough to hide a tab that slept meanwhile, so each tab's own wake-up is measured too.
  const scriptMs = statuses.find((s) => s.hosted === 1)?.scriptMs ?? 0;
  const lateWake = await call(late, "wakeUp");
  const wakes = await Promise.all(survivors.map((page) => call(page, "wakeUp")));
  const waited = [lateWake, ...wakes.filter((_, i) => statuses[i]?.hosted === 0)];
  record("F12-failover-storm", {
    ...{ convergeMs, scriptMs, waited, opened, wB, wC, wD, rB, rC, rD, statuses },
  });
  expect(opened).toMatchObject({ ok: true, hosting: false });
  expect(wB.ok, JSON.stringify(wB)).toBe(true);
  expect(wC.ok, JSON.stringify(wC)).toBe(true);
  expect(wD.ok, JSON.stringify(wD)).toBe(true);
  expect(rB).toMatchObject({ ok: true, rows: [{ n: 3 }] });
  expect(rC).toMatchObject({ ok: true, rows: [{ n: 3 }] });
  expect(rD).toMatchObject({ ok: true, rows: [{ n: 3 }] });
  expect(statuses.reduce((sum, s) => sum + s.hosted, 0)).toBe(1);
  expect(waited).toHaveLength(3);
  // The wake-ups are the broker's messages. WebKit runs without a broker, so there the time to
  // converge is the only measure.
  if (browserName !== "webkit") {
    expect(lateWake.unreachable).toBe(true);
    for (const { wakeMs } of waited) {
      expect(wakeMs, "a tab connected without having been woken").not.toBeNull();
      expect(wakeMs).toBeLessThan(150);
    }
  }
  expect(convergeMs - scriptMs).toBeLessThan(3_000);
});

test("F13 400 live queries opened at once in each of two tabs survive the owner tab's close", async ({
  page,
  context,
}) => {
  const name = dbName("live-window");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  const sql = "SELECT n FROM t WHERE id = 1";
  // More than the 256-request window, in one task: the rest wait for a slot.
  await Promise.all([call(a, "openLive", 400, sql), call(b, "openLive", 400, sql)]);
  const states = (rows: string) =>
    Promise.all([call(a, "liveStates", rows, 20_000), call(b, "liveStates", rows, 20_000)]);
  const first = await states('[{"n":0}]');
  await call(b, "execute", "UPDATE t SET n = 1 WHERE id = 1");
  const followed = await states('[{"n":1}]');
  await a.close();
  const write = await call(b, "execute", "UPDATE t SET n = 2 WHERE id = 1");
  const survived = await call(b, "liveStates", '[{"n":2}]', 20_000);
  record("F13-live-window", { first, followed, write, survived });
  expect(first).toEqual([{ current: 400 }, { current: 400 }]);
  expect(followed).toEqual([{ current: 400 }, { current: 400 }]);
  expect(write.ok, JSON.stringify(write)).toBe(true);
  expect(survived).toEqual({ current: 400 });
});

test("F14 a tab closed mid CREATE UNIQUE INDEX leaves the index to the next tab, never half built", async ({
  page,
  context,
}) => {
  const name = dbName("index-takeover");
  const a = await seeded(page, name, true);
  await call(a, "execute", "INSERT INTO t SELECT g, g FROM generate_series(2, 200000) AS s(g)");
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  let built = true;
  // On a busy machine the build can be over before the tab is looked at: then it builds again.
  for (let attempt = 0; built && attempt < 5; attempt++) {
    if (attempt > 0) {
      await call(b, "settle", "index");
      await call(b, "execute", "DROP INDEX t_n");
    }
    await call(a, "send", "index", "CREATE UNIQUE INDEX t_n ON t (n)");
    await call(b, "send", "index", "CREATE UNIQUE INDEX IF NOT EXISTS t_n ON t (n)");
    await b.waitForTimeout(20);
    built = await call(a, "settled", "index");
  }
  const closedAt = Date.now();
  await a.close();
  const index = await call(b, "settle", "index");
  const ms = Date.now() - closedAt;
  const duplicate = await call(b, "execute", "INSERT INTO t VALUES (0, 5)");
  const found = await call(b, "query", "SELECT id FROM t WHERE n = 199999");
  const checked = await call(b, "compactAndCheck");
  record("F14-index-takeover", { built, ms, index, duplicate, found, checked });
  expect(built, "the tab closed while its index was being built").toBe(false);
  expect(index).toMatchObject({ ok: true });
  expect(ms).toBeLessThan(15_000);
  expect(duplicate).toMatchObject({ ok: false, sqlState: "23505" });
  expect(found.rows).toEqual([{ id: 199999 }]);
  expect(checked).toMatchObject({ ok: true, rows: [{ ok: true, issues: "[]" }] });
});

test("F15 eight tabs write at once, one changes the table and one closes while it waits", async ({
  page,
  context,
}) => {
  const name = dbName("burst");
  const a = await seeded(page, name, true);
  const others = await Promise.all(Array.from({ length: 7 }, () => context.newPage().then(tab)));
  await Promise.all(others.map((other) => call(other, "open", name, { store, broker: true })));
  // The writer's turn is held, so that every tab's writes wait in the owner's queue.
  await call(a, "holdTransaction", "tx", ["UPDATE t SET n = 1 WHERE id = 1"]);
  const writes = 5;
  await Promise.all(
    others.map(async (other, i) => {
      for (let w = 0; w < writes; w++) {
        if (i === 0 && w === 2)
          await call(other, "send", "alter", "ALTER TABLE t ADD COLUMN note TEXT");
        const id = 100 * (i + 1) + w;
        await call(other, "send", `w${String(w)}`, "INSERT INTO t (id, n) VALUES ($1, $2)", [
          id,
          i,
        ]);
      }
    }),
  );
  await others.pop()?.close();
  const releasedAt = Date.now();
  await call(a, "release", "tx");
  const outcomes = await Promise.all([
    call(a, "settle", "tx"),
    ...others.flatMap((other, i) => [
      ...(i === 0 ? [call(other, "settle", "alter")] : []),
      ...Array.from({ length: writes }, (_, w) => call(other, "settle", `w${String(w)}`)),
    ]),
  ]);
  const ms = Date.now() - releasedAt;
  const reads = await Promise.all(
    [a, ...others].map((each) =>
      call(each, "query", "SELECT count(*)::int AS c FROM t WHERE n < 6 AND note IS NULL"),
    ),
  );
  const abandoned = await call(a, "query", "SELECT count(*)::int AS c FROM t WHERE n = 6");
  record("F15-write-burst", { ms, outcomes: outcomes.length, reads, abandoned });
  expect(outcomes.filter((outcome) => !outcome.ok)).toEqual([]);
  expect(ms).toBeLessThan(10_000);
  for (const read of reads) expect(read.rows).toEqual([{ c: 1 + others.length * writes }]);
});

test("F16 a live query of another tab follows its table again after the owner hung and came back", async ({
  page,
  context,
}) => {
  const name = dbName("live-hung");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(b, "openLive", 1, "SELECT n FROM t WHERE id = 1");
  expect(await call(b, "liveStates", '[{"n":0}]', 20_000)).toEqual({ current: 1 });
  await call(b, "hangOwner", 16_000);
  await b.waitForTimeout(18_000);
  const write = await call(a, "execute", "UPDATE t SET n = 1 WHERE id = 1");
  const followed = await call(b, "liveStates", '[{"n":1}]', 20_000);
  record("F16-live-hung", { write, followed, status: await call(b, "status") });
  expect(write).toMatchObject({ ok: true });
  expect(followed).toEqual({ current: 1 });
});

test("F17 two builds with brokers of their own and a tab without SharedWorker share one owner", async ({
  page,
  context,
}) => {
  const name = dbName("builds");
  const a = await seeded(page, name, "one");
  const b = await tab(await context.newPage());
  const third = await context.newPage();
  await third.addInitScript(() => {
    delete (globalThis as { SharedWorker?: unknown }).SharedWorker;
  });
  const c = await tab(third);
  const openedB = await call(b, "open", name, { store, broker: "two" });
  const openedC = await call(c, "open", name, { store, broker: "three" });
  for (const opened of [openedB, openedC]) {
    expect(opened, JSON.stringify(opened)).toMatchObject({ ok: true, hosting: false });
    expect(opened.ms).toBeLessThan(3_000);
  }
  const same = await tab(await context.newPage());
  await call(same, "open", name, { store, broker: "one" });
  const latency = {
    sameBuildMicros: await call(same, "pointReads", 300),
    otherBuildMicros: await call(b, "pointReads", 300),
  };
  await same.close();
  // A killed tab's transaction ends, though its channel says nothing: the next write gets its turn.
  const d = await tab(await context.newPage());
  await call(d, "open", name, { store, broker: "four" });
  await call(d, "holdTransaction", "tx", ["UPDATE t SET n = 100 WHERE id = 1"]);
  await d.close({ runBeforeUnload: false });
  const freed = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  expect(freed, JSON.stringify(freed)).toMatchObject({ ok: true });
  expect(freed.ms).toBeLessThan(5_000);
  // The owner closes, and then its successor: whoever stays goes on.
  await call(c, "send", "w", "UPDATE t SET n = n + 1 WHERE id = 1");
  await a.close();
  const first = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  const inFlight = await call(c, "settle", "w");
  const hosted = (await call(b, "status")).hosted > 0 ? b : c;
  const last = hosted === b ? c : b;
  await hosted.close();
  const second = await call(last, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  for (const write of [first, inFlight, second]) {
    expect(write, JSON.stringify(write)).toMatchObject({ ok: true });
    expect(write.ms).toBeLessThan(8_000);
  }
  expect((await call(last, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 4 }]);
  record("F17-builds", { openedB, openedC, latency, freed, first, inFlight, second });
});

test("F18 a newer build takes the database over from open tabs, and an older one gets it back", async ({
  page,
  context,
}) => {
  const name = dbName("handover");
  const a = await seeded(page, name, "one");
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: "one" });
  await call(b, "openLive", 1, "SELECT n FROM t WHERE id = 1");
  await call(a, "holdTransaction", "tx", ["UPDATE t SET n = n + 100 WHERE id = 1"]);
  const c = await tab(await context.newPage());
  const opening = call(c, "open", name, { store, broker: "two", engine: 1_001_000 });
  await c.waitForTimeout(500);
  // Asked for while the older owner makes way.
  await call(b, "send", "w", "UPDATE t SET n = n + 10 WHERE id = 1");
  await b.waitForTimeout(200);
  expect(await call(b, "settled", "w")).toBe(false);
  await call(a, "release", "tx");
  const opened = await opening;
  expect(opened, JSON.stringify(opened)).toMatchObject({ ok: true, hosting: true });
  const during = await call(b, "settle", "w");
  const held = await call(a, "settle", "tx");
  const older = await call(a, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  for (const write of [during, held, older])
    expect(write, JSON.stringify(write)).toMatchObject({ ok: true });
  expect((await call(c, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 111 }]);
  expect(await call(b, "liveStates", JSON.stringify([{ n: 111 }]), 5_000)).toEqual({ current: 1 });
  // An older tab that comes now joins.
  const d = await tab(await context.newPage());
  expect(await call(d, "open", name, { store, broker: "one" })).toMatchObject({
    ok: true,
    hosting: false,
  });
  await c.close();
  const back = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  expect(back, JSON.stringify(back)).toMatchObject({ ok: true });
  expect(back.ms).toBeLessThan(8_000);
  expect((await call(a, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 112 }]);
  record("F18-handover", { opened, during, held, older, back });
});

test("F19 a page that cannot read a newer build's store reloads once, and then says so", async ({
  page,
}) => {
  const name = dbName("reload");
  const a = await seeded(page, name, true);
  await call(a, "close");
  expect(await call(a, "storeNewerFormat", name, store)).toBeGreaterThan(0);
  let loads = 0;
  a.on("load", () => loads++);
  // The reload ends this call.
  await call(a, "open", name, { store, broker: true }).catch(() => undefined);
  await expect.poll(() => loads, { timeout: 10_000 }).toBe(1);
  // It got the old page again, as a stale cache serves it.
  const again = await call(a, "open", name, { store, broker: true });
  expect(again, JSON.stringify(again)).toMatchObject({ ok: false, error: "SupersededError" });
  await a.waitForTimeout(1_000);
  expect((await call(a, "status")).status).toBe("superseded");
  expect(loads).toBe(1);
  record("F19-reload", { again });
});

test("F20 a version that the open tabs are too old for takes the database over at once", async ({
  page,
  context,
}) => {
  const name = dbName("too-old");
  const a = await seeded(page, name, "one");
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: "one" });
  const loads = new Map([a, b].map((older) => [older, 0]));
  for (const older of loads.keys())
    older.on("load", () => loads.set(older, (loads.get(older) ?? 0) + 1));
  const c = await tab(await context.newPage());
  const opened = await call(c, "open", name, {
    store,
    broker: "two",
    appVersion: 2,
  });
  expect(opened, JSON.stringify(opened)).toMatchObject({ ok: true, hosting: true });
  expect(opened.ms).toBeLessThan(8_000);
  // Its worker ran once without a database, and only then the older tabs left.
  expect((await call(c, "status")).hosted).toBe(2);
  expect((await call(c, "query", "SELECT n FROM t WHERE id = 1")).rows).toEqual([{ n: 0 }]);
  // Each older tab reloads, to get the new build.
  await expect.poll(() => [...loads.values()], { timeout: 10_000 }).toEqual([1, 1]);
  record("F20-too-old", { opened });
});
