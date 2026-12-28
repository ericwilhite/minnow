/**
 * Tabs that must find their way back after an upgrade went wrong, in real browsers over real
 * storage: a stale cache beside a newer tab that cannot host, a superseded tab whose database went
 * straight to another old tab, a newer tab that
 * closes as it takes over, a broker that says nothing, a server that is away while the host
 * tab closes, and a superseded page that the browser keeps without running it. Builds and tabs as
 * in upgrade-tabs.spec.ts.
 *
 * Authority: /docs/engine/workers, "A tab that is too old", "Keep the worker files of older
 * builds" and "Without a shared broker". A page reloads by itself about once a minute at most, comes
 * back without its user when the database can be used again, and never holds up the others.
 */
import { expect, type Page } from "@playwright/test";
import { test } from "./fixtures.js";
import { withApp, type App, type TabWindow } from "./upgrade-tabs-app.js";
import { bundle, LATER_ENGINE, OTHER_PROTOCOL, type Build } from "./upgrade-tabs-site.js";

let current: Build;
let redeployed: Build;
let newer: Build;
let incompatible: Build;
/** The same MinnowDB in versions 1 and 3 of the app; the third does not work beside the first. */
let app1: Build;
let app3: Build;

test.beforeAll(async () => {
  [current, redeployed, newer, incompatible, app1, app3] = await Promise.all([
    bundle("current"),
    bundle("redeployed"),
    bundle("newer", [LATER_ENGINE]),
    bundle("incompatible", [LATER_ENGINE, OTHER_PROTOCOL]),
    bundle("app-1", [], { appVersion: 1 }),
    bundle("app-3", [], { appVersion: 3, minAppVersion: 2 }),
  ]);
});

/** The longest time from `since` on in which `tab` got no answer. */
function longestPause(app: App, tab: string, since: number): number {
  const times = app.site.of(tab, "answer").map(({ t }) => t);
  return Math.max(...times.map((t, i) => (t > since ? t - Math.max(times[i - 1] ?? 0, since) : 0)));
}

/** `old` superseded by an incompatible `new`, after a reload that got the old build again. */
async function supersedeStale(app: App, tabs: readonly string[], newer: string): Promise<void> {
  for (const tab of tabs) app.site.stale.set(tab, current);
  app.site.deploy(incompatible);
  await app.open(newer, { work: "write" });
  await app.answers(newer, incompatible);
  for (const tab of tabs) {
    await expect.poll(() => app.reloads(tab)).toBe(1);
    await app.refused(tab, "protocol");
  }
}

for (const store of ["opfs", "indexeddb"] as const) {
  for (const fault of ["is gone", "fails as it starts"] as const)
    test(`${store}: an old page from a cache beside a newer tab whose worker ${fault} makes no reload loop`, async ({
      context,
    }) => {
      test.setTimeout(90_000);
      await withApp(context, store, app1, async (app) => {
        await app.open("old", { work: "write" });
        await app.answers("old", app1);
        app.site.stale.set("old", app1);
        app.site.deploy(app3);
        if (fault === "is gone") app.site.missing.add(app3.worker);
        else app.site.replaced.set(app3.worker, 'throw new Error("this worker cannot start");');
        const page = await app.open("new", { work: "write" });
        await page.waitForTimeout(40_000);
        expect(app.reloads("old"), "reloads of the old tab in 40 s").toBeLessThanOrEqual(4);
        expect(app.reloads("new"), "reloads of the newer tab in 40 s").toBeLessThanOrEqual(4);
      });
    });

  test(`${store}: superseded tabs come back when another old tab takes the database at once`, async ({
    context,
  }) => {
    test.setTimeout(150_000);
    await withApp(context, store, current, async (app) => {
      const first = ["old-1", "old-2"];
      for (const tab of first) {
        await app.open(tab, { background: tab === "old-2" });
        await app.answers(tab, current);
      }
      await supersedeStale(app, first, "new");
      // Each makes its second reload in a row when the minute after the first is over.
      for (const tab of first)
        await expect.poll(() => app.reloads(tab), { timeout: 75_000 }).toBe(2);
      for (const tab of first) await app.refused(tab, "protocol");
      app.site.deploy(current);
      const closed = Date.now();
      await app.close("new");
      await app.open("old-3");
      await app.answers("old-3", current);
      await app.answersAfter(first, closed, 20_000);
      const back = Date.now();
      await app.answersAfter([...first, "old-3"], back + 3_000);
      expect(Math.max(...first.map((tab) => app.reloads(tab)))).toBeLessThanOrEqual(3);
    });
  });

  for (const whose of ["the second tab's build", "both builds"] as const)
    test(`${store}: tabs work with a broker of ${whose} that never answers`, async ({
      context,
      browserName,
    }) => {
      test.skip(browserName === "webkit", "Minnow uses no SharedWorker in WebKit");
      await withApp(context, store, current, async (app) => {
        const silent = "onconnect = (event) => event.ports[0].start();";
        app.site.replaced.set(redeployed.broker, silent);
        if (whose === "both builds") app.site.replaced.set(current.broker, silent);
        await app.open("owner", { work: "write" });
        await app.answers("owner", current, 20_000);
        app.site.deploy(redeployed);
        await app.open("other", { work: "write" });
        await app.answers("other", redeployed, 20_000);
        await app.answersAfter(["owner", "other"], Date.now() + 1_000);
        expect([app.reloads("owner"), app.reloads("other")]).toEqual([0, 0]);
        await app.audit("other", [current, redeployed]);
      });
    });

  test(`${store}: a newer tab that closes as it takes over holds up the older ones for a moment only`, async ({
    context,
  }) => {
    test.setTimeout(60_000);
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      app.site.deploy(newer);
      for (const afterMs of [100, 250, 400, 700]) {
        const tab = `new-${String(afterMs)}`;
        const page = await app.open(tab, { work: "write" });
        await expect.poll(() => app.site.of(tab, "load").length, { intervals: [10] }).toBe(1);
        await page.waitForTimeout(afterMs);
        const closed = Date.now();
        await app.close(tab);
        await app.answersAfter(["old"], closed + 2_500);
        const pause = longestPause(app, "old", closed);
        test.info().annotations.push({
          type: "pause after the newer tab closed",
          description: `${String(afterMs)} ms after its start: ${String(Math.round(pause))} ms`,
        });
        expect.soft(pause, `closed ${String(afterMs)} ms after its start`).toBeLessThan(2_500);
      }
      expect(app.reloads("old")).toBe(0);
      await app.audit("old", [current, newer]);
    });
  });

  for (const awayMs of [2_500, 10_000])
    test(`${store}: the host tab closes while the server is away for ${String(awayMs)} ms`, async ({
      context,
    }) => {
      test.setTimeout(60_000);
      await withApp(context, store, current, async (app) => {
        await app.open("host", { work: "write" });
        await app.answers("host", current);
        const page = await app.open("other", { work: "write" });
        await app.answers("other", current);
        app.site.away = true;
        await app.close("host");
        await page.waitForTimeout(awayMs);
        const alive = () => (window as TabWindow).minnowTab !== undefined;
        expect(await page.evaluate(alive).catch(() => false), "the page is still there").toBe(true);
        app.site.away = false;
        const online = Date.now();
        await app.answersAfter(["other"], online, 15_000);
        expect(app.reloads("other")).toBeLessThanOrEqual(1);
        await app.audit("other", [current]);
      });
    });

  // A page in the back/forward cache, or one that the browser froze, runs no code. The debugger
  // stops this one: Playwright's browsers keep no page in that cache, and Chromium's own command
  // to freeze a page leaves its timers running.
  for (const state of ["superseded", "connected"] as const)
    test(`${store}: a ${state} tab that the browser has stopped does not hold up the others`, async ({
      context,
      browserName,
    }) => {
      test.skip(browserName !== "chromium", "Only Chromium lets a test stop a page");
      await withApp(context, store, current, async (app) => {
        const next = state === "superseded" ? incompatible : current;
        let page: Page;
        if (state === "superseded") {
          page = await app.open("old", { work: "write" });
          await app.answers("old", current);
          await supersedeStale(app, ["old"], "new");
        } else {
          await app.open("new", { work: "write" });
          await app.answers("new", current);
          page = await app.open("old", { work: "write" });
          await app.answers("old", current);
        }
        const session = await context.newCDPSession(page);
        await session.send("Debugger.enable");
        await session.send("Debugger.pause");
        const stopped = Date.now();
        await app.close("new");
        await app.open("next", { work: "write" });
        await app.answers("next", next);
        await app.answersAfter(["next"], stopped + 2_000);
        expect(
          app.site.of("old", "error").filter(({ t }) => t > stopped + 500),
          "the old tab ran no code",
        ).toEqual([]);
        await session.send("Debugger.resume");
        await session.send("Debugger.disable");
        await app.answersAfter(["next"], Date.now() + 1_000);
        await app.audit("next", [current, incompatible]);
      });
    });
}
