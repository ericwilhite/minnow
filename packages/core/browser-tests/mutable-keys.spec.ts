import type { BrowserContext, Page } from "@playwright/test";
import type { AppTab } from "../browser/mutable-keys-run.js";
import { requireWorkerOpfs, test } from "./fixtures.js";

/**
 * An order made offline gets its real key while two tabs show it (docs, offline sync and rekeying):
 * over real storage, workers and tabs, with reloads and with an owner that dies in a rekey.
 */
const { expect } = test;
type Store = "indexeddb" | "opfs";
type AppWindow = Window & { app: AppTab };

async function openTab(context: BrowserContext, store: Store, name: string): Promise<Page> {
  const page = await context.newPage();
  await loadTab(page, store, name);
  return page;
}
async function loadTab(page: Page, store: Store, name: string): Promise<void> {
  await page.goto("/packages/core/browser/mutable-keys/");
  await page.locator("#ready").filter({ hasText: "Mutable-key tab ready" }).waitFor();
  if (store === "opfs") await requireWorkerOpfs(page);
  await page.evaluate(([kind, db]) => (window as AppWindow).app.open(kind, db), [
    store,
    name,
  ] as const);
}
const run = (page: Page, sql: string, params: readonly number[] = []): Promise<number> =>
  page.evaluate(([text, values]) => (window as AppWindow).app.run(text, values), [
    sql,
    params,
  ] as const);
const rows = (page: Page, sql: string, params: readonly number[] = []): Promise<unknown[][]> =>
  page.evaluate(([text, values]) => (window as AppWindow).app.rows(text, values), [
    sql,
    params,
  ] as const);
const told = (page: Page) => page.evaluate(() => (window as AppWindow).app.told);
const notices = async (page: Page) =>
  (await told(page)).flatMap((one) => ("notice" in one ? one.notice : []));

for (const store of ["indexeddb", "opfs"] as const) {
  test(`an offline order keeps its old key in two tabs over ${store}`, async ({ context }) => {
    const name = `mutable-keys-${store}`;
    const first = await openTab(context, store, name);
    const second = await openTab(context, store, name);
    await first.evaluate(() => (window as AppWindow).app.create());
    await run(first, "INSERT INTO orders VALUES (-1, 'offline'), (7, 'old')");
    await run(first, "INSERT INTO order_items VALUES (1, -1), (2, 7)");
    await second.evaluate(() => (window as AppWindow).app.watch(-1));

    // The sync names the order; the other tab follows, and hears of it before it shows it.
    await run(first, "UPDATE orders SET order_id = 900001 WHERE order_id = -1");
    const change = { table: "orders", from: -1, to: 900001 };
    await expect.poll(async () => (await told(second)).length).toBeGreaterThanOrEqual(3);
    const seen = await told(second);
    expect(seen[0]).toEqual({ notice: [change] });
    expect(seen.filter((one) => "view" in one)).toEqual(
      expect.arrayContaining([
        // The order is the last row now, so the other one has another place too.
        { view: "list", keys: [7, 900001], keyChanges: [change], changes: ["rekey", "move"] },
        { view: "detail", keys: [900001], keyChanges: [change], changes: ["rekey"] },
      ]),
    );

    // The tab that still holds the old key writes with it.
    await run(second, "INSERT INTO order_items VALUES (3, -1)");
    expect(await run(second, "UPDATE orders SET status = 'paid' WHERE order_id = $1", [-1])).toBe(
      1,
    );
    const all = async (page: Page): Promise<void> => {
      expect(await rows(page, "SELECT order_id, status FROM orders ORDER BY 1")).toEqual([
        [7, "old"],
        [900001, "paid"],
      ]);
      expect(
        await rows(
          page,
          "SELECT item_id, order_id FROM order_items WHERE order_id = $1 ORDER BY 1",
          [-1],
        ),
      ).toEqual([
        [1, 900001],
        [3, 900001],
      ]);
      expect(
        await page.evaluate(() => (window as AppWindow).app.db.resolveKeys("orders", [-1, 7])),
      ).toEqual([900001, 7]);
    };
    await all(first);

    // Both tabs reload: the old key is in the database, not in a page.
    await loadTab(first, store, name);
    await loadTab(second, store, name);
    await all(second);
    await all(first);
    expect(
      await second.evaluate(() => (window as AppWindow).app.db.checkIntegrity()),
    ).toMatchObject({ ok: true, brokenKeyForwards: [] });
  });

  test(`a rekey is whole and told once when its owner dies over ${store}`, async ({ context }) => {
    const name = `mutable-keys-kill-${store}`;
    const first = await openTab(context, store, name);
    const second = await openTab(context, store, name);
    await first.evaluate(() => (window as AppWindow).app.create());
    await run(first, "INSERT INTO orders VALUES (0, 'watched')");
    await second.evaluate(() => (window as AppWindow).app.watch(0));
    const ROUNDS = 10;
    for (let k = 1; k <= ROUNDS; k++) {
      await run(first, `INSERT INTO orders VALUES (${String(-k)}, 'offline')`);
      await run(first, `INSERT INTO order_items VALUES (${String(k)}, ${String(-k)})`);
      const by = k % 2 === 0 ? first : second;
      const rekey = run(
        by,
        `UPDATE orders SET order_id = ${String(1000 + k)} WHERE order_id = ${String(-k)}`,
      );
      for (const page of [first, second])
        void page.evaluate(
          (ms) => {
            setTimeout(() => {
              (window as AppWindow).app.kill();
            }, ms);
          },
          (k * 7) % 40,
        );
      // Sent again to the next owner, or answered as unknown: then the rows tell.
      const done = await rekey.then(
        (affected) => affected,
        () => null,
      );
      // A computed column follows no old key, so it counts the stored ones.
      const [row] = await rows(
        by,
        `SELECT (SELECT count(*) FROM orders WHERE order_id + 0 = ${String(1000 + k)}),
          (SELECT count(*) FROM order_items WHERE order_id + 0 = ${String(1000 + k)}),
          (SELECT count(*) FROM orders WHERE order_id + 0 = ${String(-k)})`,
      );
      expect(row, `round ${String(k)}: ${String(done)}`).toEqual(
        done === null ? expect.any(Array) : [1, 1, 0],
      );
      expect(["1,1,0", "0,0,1"]).toContain(String(row));
      if (String(row) === "0,0,1")
        await run(
          by,
          `UPDATE orders SET order_id = ${String(1000 + k)} WHERE order_id = ${String(-k)}`,
        );
    }
    const expected = Array.from({ length: ROUNDS }, (_, k) => ({
      table: "orders",
      from: -(k + 1),
      to: 1001 + k,
    }));
    await expect.poll(() => notices(second), { timeout: 30_000 }).toEqual(expected);
    expect(
      await first.evaluate(
        (keys) => (window as AppWindow).app.db.resolveKeys("orders", keys),
        expected.map(({ from }) => from),
      ),
    ).toEqual(expected.map(({ to }) => to));
    expect(await second.evaluate(() => (window as AppWindow).app.errors)).toEqual([]);
  });

  test(`writes by the old key race the rekey and none is lost over ${store}`, async ({
    context,
  }) => {
    const name = `mutable-keys-race-${store}`;
    const first = await openTab(context, store, name);
    const second = await openTab(context, store, name);
    await first.evaluate(() => (window as AppWindow).app.create());
    const ORDERS = 40;
    await run(
      first,
      `INSERT INTO orders SELECT -i, 'offline' FROM generate_series(1, ${String(ORDERS)}) AS i`,
    );
    await Promise.all([
      first.evaluate(async (count) => {
        const { app } = window as AppWindow;
        for (let k = 1; k <= count; k++)
          await app.run("UPDATE orders SET order_id = $1 WHERE order_id = $2", [1000 + k, -k]);
      }, ORDERS),
      second.evaluate(async (count) => {
        const { app } = window as AppWindow;
        for (let k = 1; k <= count; k++) {
          await app.run("INSERT INTO order_items VALUES ($1, $2)", [k, -k]);
          await app.run("UPDATE orders SET status = 'paid' WHERE order_id = $1", [-k]);
        }
      }, ORDERS),
    ]);
    expect(
      await rows(
        first,
        `SELECT count(*) FROM orders JOIN order_items USING (order_id)
          WHERE status = 'paid' AND order_id = 1000 + item_id`,
      ),
    ).toEqual([[ORDERS]]);
  });
}
