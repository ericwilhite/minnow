import { expect, type Page } from "@playwright/test";
import { test } from "./fixtures.js";

/**
 * Several tabs over the 1.0 rebuild's real native owner (not the stand-ins), through the internal
 * cutover entries: where a non-owner tab's reads and writes are refused, queued or stalled, and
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

async function seeded(page: Page, name: string, broker: boolean) {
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

test("F1 without a broker a second tab is refused promptly, naming the missing broker", async ({
  page,
  context,
}) => {
  const name = dbName("nobroker");
  await seeded(page, name, false);
  const b = await tab(await context.newPage());
  const opened = await call(b, "open", name, { store, broker: false });
  record("F1-no-broker-second-tab", { opened, status: await call(b, "status").catch(String) });
  // B can never reach A's owner: it waits only as long as a stepping-down owner would take
  // (NO_BROKER_HOST_WAIT_MS, 6 s), not the 15 s discovery bound, and says why.
  expect(opened.ok).toBe(false);
  expect(opened.error).toBe("OwnerUnreachableError");
  expect(opened.message).toMatch(/no broker/u);
  expect(opened.ms).toBeGreaterThan(5_500);
  expect(opened.ms).toBeLessThan(9_000);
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

test("F9 a hung owner worker fails the other tab's calls within 12 s, then serves it again", async ({
  page,
  context,
}) => {
  test.setTimeout(180_000);
  const name = dbName("hung");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await call(b, "open", name, { store, broker: true });
  await call(b, "query", "SELECT 1");
  await call(b, "hangOwner", 40_000);
  const hungAt = Date.now();
  await b.waitForTimeout(100);
  const read = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  const write = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
  // Nobody takes over while the hung owner holds the host and fence locks. Once it thaws (40 s),
  // the other tab is served again: retry the write until it commits.
  const after: unknown[] = [];
  let committed: Awaited<ReturnType<typeof call<"execute">>> | null = null;
  while (committed === null && Date.now() - hungAt < 130_000) {
    const attempt = await call(b, "execute", "UPDATE t SET n = n + 1 WHERE id = 1");
    after.push({ at: Date.now() - hungAt, ok: attempt.ok, error: attempt.error });
    if (attempt.ok) committed = attempt;
    else await b.waitForTimeout(1_000);
  }
  const final = await call(b, "query", "SELECT n FROM t WHERE id = 1");
  record("F9-owner-hung", { read, write, after, final, status: await call(b, "status") });
  void a;
  // The read fails at the silence bound (12 s), knowing it changed nothing.
  expect(read.ms).toBeGreaterThan(11_000);
  expect(read.ms).toBeLessThan(15_000);
  expect(read).toMatchObject({ ok: false, error: "OwnerUnreachableError", effect: "none" });
  expect(read.message).toMatch(/read outside any transaction and changed nothing/u);
  // While the owner is known silent, a new call fails at once and never runs.
  expect(write).toMatchObject({ ok: false, effect: "none" });
  expect(write.ms).toBeLessThan(1_000);
  // After the thaw a write commits, exactly once in total.
  expect(committed?.ok).toBe(true);
  expect(final.rows).toEqual([{ n: 1 }]);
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

// ADV-D1-1 (adversarial review of #173): a backtracking LIKE must not silence a healthy owner.
// It fails until the LIKE kernel yields between rows; #173 merges after that fix.
test("F11 a healthy owner running a slow LIKE keeps answering well inside 12 s", async ({
  page,
  context,
}) => {
  test.setTimeout(240_000);
  const name = dbName("like");
  const a = await seeded(page, name, true);
  const b = await tab(await context.newPage());
  await b.evaluate(async (url) => {
    const run = (await import(url)) as { recordPortMessages(): void };
    run.recordPortMessages();
  }, RUN);
  await call(b, "open", name, { store, broker: true });
  expect(
    await call(a, "execute", "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)"),
  ).toMatchObject({ ok: true });
  // 20 KB rows against a 10 KB pattern that never matches: the backtracking LIKE costs about 1 s
  // a row before the fix, all in one batch.
  expect(
    await call(
      a,
      "execute",
      "INSERT INTO docs SELECT i, $1 || i::text FROM generate_series(1, 256) AS g(i)",
      ["a".repeat(20_000)],
    ),
  ).toMatchObject({ ok: true });
  const like = (rows: number) =>
    `SELECT count(*) AS c FROM docs WHERE id <= ${String(rows)} AND body LIKE '%${"a".repeat(10_000)}z'`;
  // Calibrate so the statement outlasts item 3's 12 s bound at the measured speed.
  const cal = await call(b, "query", like(8));
  const rows = Math.min(256, Math.max(16, Math.ceil((8 * 18_000) / Math.max(cal.ms, 1))));
  await call(a, "startProbes", 200);
  const statement = await call(b, "silenceDuring", like(rows));
  const probes = await call(a, "stopProbes", 3_000);
  record("F11-slow-like", { calMs: cal.ms, rows, statement, probes: probes.length });
  expect(statement.ok, JSON.stringify(statement)).toBe(true);
  expect(statement.rows).toEqual([{ c: 0 }]);
  expect(statement.maxGapMs).toBeLessThan(3_000);
  const failed = probes.filter((probe) => !probe.ok);
  expect(failed, JSON.stringify(failed.slice(0, 3))).toEqual([]);
  for (const probe of probes) expect((probe.end ?? Infinity) - probe.start).toBeLessThan(3_000);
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
