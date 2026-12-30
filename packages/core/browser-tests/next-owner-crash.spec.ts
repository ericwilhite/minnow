import { chromium, expect, type BrowserContext, type Page } from "@playwright/test";
import { test } from "./fixtures.js";

/**
 * The whole browser process is killed while a tab commits. Law: docs/engine/transactions "Durability":
 * under strict durability, the default, a commit resolves once it is flushed, so committed rows
 * survive browser crashes; and a transaction is there whole or not at all.
 */
type Run = typeof import("../browser/next-owner/multitab-run.js");
const RUN = "/packages/core/browser/next-owner/multitab-run.ts";

const call = <K extends "open" | "execute" | "query" | "compactAndCheck">(
  page: Page,
  name: K,
  ...args: Parameters<Run[K]>
): Promise<Awaited<ReturnType<Run[K]>>> =>
  page.evaluate(
    async ({ url, name, args }) => {
      const run = (await import(url)) as Record<string, (...values: unknown[]) => unknown>;
      return run[name]?.(...args);
    },
    { url: RUN, name, args: [...args] as unknown[] },
  ) as Promise<Awaited<ReturnType<Run[K]>>>;

for (const store of ["opfs", "indexeddb"] as const)
  test(`${store}: acknowledged commits survive the browser process being killed`, async ({
    browserName,
  }, info) => {
    test.skip(browserName !== "chromium", "The browser's process id comes from CDP");
    test.setTimeout(120_000);
    const launch = () =>
      chromium.launchPersistentContext(info.outputPath("killed-profile"), {
        baseURL: info.project.use.baseURL ?? "",
      });
    const opened = async (context: BrowserContext): Promise<Page> => {
      const page = await context.newPage();
      await page.goto("/packages/core/browser/next-owner/blank.html");
      expect(await call(page, "open", "killed", { store, broker: true })).toMatchObject({
        ok: true,
        hosting: true,
      });
      return page;
    };
    let context = await launch();
    try {
      let page = await opened(context);
      for (const sql of [
        "CREATE TABLE sale (id INT PRIMARY KEY)",
        "CREATE TABLE line (id INT PRIMARY KEY, sale INT REFERENCES sale (id))",
        "CREATE TABLE stock (qty INT)",
        "INSERT INTO stock VALUES (0)",
      ])
        expect(await call(page, "execute", sql)).toMatchObject({ ok: true });
      const acknowledged = () =>
        page.evaluate(
          async (url) => ((await import(url)) as Run).acknowledgedSales(),
          RUN as string,
        );
      await page.evaluate(async (url) => ((await import(url)) as Run).startSales(), RUN as string);
      await expect.poll(acknowledged, { timeout: 30_000 }).toBeGreaterThanOrEqual(20);
      const sold = await acknowledged();

      const browser = context.browser();
      if (browser === null) throw new Error("No browser behind the persistent context");
      const cdp = await browser.newBrowserCDPSession();
      const { processInfo } = await cdp.send("SystemInfo.getProcessInfo");
      const owned = processInfo.find((process) => process.type === "browser");
      if (owned === undefined || owned.id <= 0 || owned.id === process.pid)
        throw new Error("No browser process of this test's own");
      process.kill(owned.id, "SIGKILL");
      await expect.poll(() => browser.isConnected()).toBe(false);
      await context.close().catch(() => undefined);

      context = await launch();
      page = await opened(context);
      const totals = await call(
        page,
        "query",
        `SELECT (SELECT count(*)::int FROM sale) AS sales, (SELECT max(id) FROM sale) AS last,
          (SELECT count(*)::int FROM line WHERE id = sale) AS lines, qty FROM stock`,
      );
      const { sales } = (totals.rows?.[0] ?? {}) as { sales: number };
      expect(sales, "every acknowledged sale is there").toBeGreaterThanOrEqual(sold);
      expect(totals.rows).toEqual([{ sales, last: sales, lines: sales, qty: -sales }]);
      expect(await call(page, "execute", "INSERT INTO sale VALUES (0)")).toMatchObject({
        ok: true,
      });
      expect(await call(page, "compactAndCheck")).toMatchObject({
        ok: true,
        rows: [{ ok: true, issues: "[]" }],
      });
    } finally {
      await context.close().catch(() => undefined);
    }
  });
