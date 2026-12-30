import { expect, type Page } from "@playwright/test";
import { test } from "./fixtures.js";

/**
 * Nothing the owner does holds its event loop: while it loads, updates, indexes and compacts
 * 200,000 rows, another tab's point reads keep being answered. Each step runs alone, and the
 * slowest read beside it is judged.
 */
type Run = typeof import("../browser/next-owner/multitab-run.js");
const RUN = "/packages/core/browser/next-owner/multitab-run.ts";
/** The longest a point read may wait. A shared CI runner stops whole processes for longer. */
const BOUND_MS = process.env.CI ? 750 : 250;
const ROWS = 200_000;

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

for (const store of ["opfs", "indexeddb"] as const)
  test(`${store}: point reads are answered in time beside every kind of heavy work`, async ({
    page,
    context,
  }) => {
    test.setTimeout(240_000);
    const name = `responsive-${store}-${String(Date.now())}`;
    const [owner, reader] = [page, await context.newPage()];
    for (const tab of [owner, reader]) {
      await tab.goto("/packages/core/browser/next-owner/blank.html");
      expect(await call(tab, "open", name, { store, broker: true })).toMatchObject({
        ok: true,
        hosting: tab === owner,
      });
    }
    for (const sql of [
      "CREATE TABLE small (id INT PRIMARY KEY, v TEXT)",
      "INSERT INTO small SELECT g, 'v' || g FROM generate_series(1, 1000) AS s(g)",
      "CREATE TABLE big (id INT PRIMARY KEY, k INT NOT NULL, label TEXT NOT NULL, amount FLOAT8)",
    ])
      expect(await call(owner, "execute", sql)).toMatchObject({ ok: true });
    await call(owner, "openLive", 1, "SELECT k % 7 AS r, count(*)::int AS n FROM big GROUP BY 1");

    const rows = `generate_series(1, ${String(ROWS)}) AS s(g)`;
    const steps: ReadonlyArray<readonly [string, string | null]> = [
      [
        "load",
        `INSERT INTO big SELECT g, (g::bigint * 7919 % ${String(ROWS)})::int, 'label ' || g, g * 0.5 FROM ${rows}`,
      ],
      ["scattered update", "UPDATE big SET amount = amount + 1 WHERE k % 3 = 0"],
      ["index", "CREATE INDEX big_k ON big (k)"],
      ["unique text index", "CREATE UNIQUE INDEX big_label ON big (label)"],
      ["full-text search", "SELECT count(*) FROM big WHERE MATCH(label) AGAINST 'label'"],
      ["delete", "DELETE FROM big WHERE k % 2 = 0"],
      ["compact", null],
    ];
    const slowest: Record<string, number> = {};
    const took: Record<string, string> = {};
    for (const [step, sql] of steps) {
      await call(reader, "startProbes", 1, "SELECT v FROM small WHERE id = 500", [{ v: "v500" }]);
      const ran = await (sql === null
        ? call(owner, "compactAndCheck")
        : call(owner, "execute", sql));
      const probes = await call(reader, "stopProbes", 10_000);
      expect(ran, step).toMatchObject({ ok: true });
      expect(
        probes.filter((probe) => !probe.ok),
        step,
      ).toEqual([]);
      expect(probes.length, `reads beside ${step}`).toBeGreaterThan(5);
      took[step] = `${String(ran.ms)} ms, ${String(probes.length)} reads`;
      slowest[step] = Math.max(...probes.map((probe) => (probe.end ?? Infinity) - probe.start));
    }
    console.log(`RESPONSIVE ${store} ${JSON.stringify({ slowest, took })}`);
    for (const [step, ms] of Object.entries(slowest)) expect(ms, step).toBeLessThan(BOUND_MS);
  });
