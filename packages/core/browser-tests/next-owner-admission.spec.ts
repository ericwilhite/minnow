import { expect, type Page } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";

type Client = import("../dist/next/owner/entries/client.js").MinnowDatabaseClient;
type NativeClientModule = typeof import("../dist/next/owner/entries/client.js");
type TestPage = typeof window & { minnow: Client; metadataAdmissions: number };
const CLIENT = "/packages/core/dist/next/owner/entries/client.js";

async function connect(page: Page, database: string): Promise<void> {
  await page.evaluate(
    async ({ module, database }) => {
      const { connectNativeWorkerClient } = (await import(module)) as NativeClientModule;
      const state = window as TestPage;
      state.metadataAdmissions = 0;
      const platform = { mobile: false };
      const client = connectNativeWorkerClient({
        database,
        locks: navigator.locks,
        platform,
        context: () => ({ kind: "page", visible: true, platform, superseded: false }),
        createOwnerWorker: () => {
          const worker = new Worker("/packages/core/browser/next-owner/admission-worker.ts", {
            type: "module",
          });
          worker.addEventListener("error", (error) => console.error(error.message));
          worker.addEventListener(
            "message",
            ({ data }: MessageEvent<{ t: string; error?: unknown }>) => {
              if (data.t === "minnow:failed") console.error(JSON.stringify(data.error));
              if (data.t === "statement-metadata-admission") state.metadataAdmissions++;
            },
          );
          return worker;
        },
        openBroker: () =>
          new SharedWorker("/packages/core/browser/next-owner/broker-worker.ts", {
            type: "module",
            name: "minnow-next-admission-broker",
          }).port,
        lifecycleTarget: null,
      });
      state.minnow = client;
      await client.ready();
    },
    { module: CLIENT, database },
  );
}

function sql(page: Page, statement: string, bytes?: number) {
  return page.evaluate(
    async ({ statement, bytes }) => {
      const client = (window as TestPage).minnow;
      try {
        const result = await client.execute(
          statement,
          bytes === undefined ? [] : ["x".repeat(bytes)],
        );
        return { rows: result.rows() };
      } catch (error) {
        if (error instanceof Error && "sqlState" in error) return { sqlState: error.sqlState };
        throw error;
      }
    },
    { statement, bytes },
  );
}

test("a wide write under metadata pressure releases the writer turn for a second tab", async ({
  page: a,
  context,
}) => {
  await a.goto("/packages/core/browser/next-owner/blank.html");
  await requireWorkerOpfs(a);
  await connect(a, "metadata-admission");
  const b = await context.newPage();
  await b.goto("/packages/core/browser/next-owner/blank.html");
  await connect(b, "metadata-admission");
  expect(await sql(a, "CREATE TABLE t (id int PRIMARY KEY, v text)")).toEqual({ rows: [] });
  expect(await sql(a, "CREATE TABLE progress (id int PRIMARY KEY)")).toEqual({ rows: [] });
  expect(await sql(a, "INSERT INTO t VALUES (1, 'x'), (2, 'x'), (3, 'x')")).toEqual({ rows: [] });
  expect(await sql(a, "UPDATE t SET v = $1", 1_500_000)).toEqual({ rows: [] });

  const admissions = () => a.evaluate(() => (window as TestPage).metadataAdmissions);
  const before = await admissions();
  let settled = false;
  const wide = sql(a, "UPDATE t SET v = $1", 4 << 20).finally(() => {
    settled = true;
  });
  const other = (async () => {
    // Admission can now fund the write without reaching metadata growth. If it does wait, send
    // the competing write while it still holds the turn, as in the original stall.
    await expect.poll(async () => settled || (await admissions()) > before).toBe(true);
    return test.step(
      "the second tab's write finishes without closing the owner",
      async () => {
        expect(await sql(b, "INSERT INTO progress VALUES (42)")).toEqual({ rows: [] });
      },
      { timeout: 10_000 },
    );
  })();
  const [outcome] = await Promise.all([wide, other]);
  const refused = "sqlState" in outcome;
  if (refused) {
    expect(outcome).toEqual({ sqlState: "53200" });
    expect(await admissions()).toBeGreaterThan(before);
  } else expect(outcome).toEqual({ rows: [] });
  expect(await sql(b, "SELECT id FROM t ORDER BY id")).toEqual({
    rows: [1, 2, 3].map((id) => ({ id })),
  });
  const size = refused ? 1_500_000 : 4 << 20;
  for (const id of [1, 2, 3]) {
    const matches = await b.evaluate(
      async ({ id, size }) => {
        const client = (window as TestPage).minnow;
        const result = await client.execute("SELECT v FROM t WHERE id = $1", [id]);
        return result.rows()[0]?.v === "x".repeat(size);
      },
      { id, size },
    );
    expect(matches, `row ${String(id)} reflects the outcome`).toBe(true);
  }
  expect(await sql(b, "SELECT id FROM progress")).toEqual({ rows: [{ id: 42 }] });
});
