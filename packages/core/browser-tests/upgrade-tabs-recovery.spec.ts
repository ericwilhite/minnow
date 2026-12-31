/**
 * Tabs that must find their way back after an upgrade went wrong, in real browsers over real
 * storage: a stale cache beside a newer tab that cannot host, a superseded tab whose database went
 * straight to another old tab, a newer tab that closes as it takes over, a broker that says nothing,
 * a server that is away while the host tab closes, a page that stops or that the browser keeps
 * without running it, and a worker that ends. Builds and tabs as in upgrade-tabs.spec.ts.
 *
 * Authority: /docs/engine/workers, "A tab that is too old", "Keep the worker files of older
 * builds" and "Without a shared broker". A page reloads by itself about once a minute at most, comes
 * back without its user when the database can be used again, and never holds up the others.
 */
import { expect, type BrowserContext, type Page } from "@playwright/test";
import { test } from "./fixtures.js";
import { withApp, type App, type TabWindow } from "./upgrade-tabs-app.js";
import { bundle, LATER_ENGINE, OTHER_PROTOCOL, type Build } from "./upgrade-tabs-site.js";

// Each test uses its own isolated browser context and ephemeral site port; running them in
// parallel across Playwright workers overlaps the real-time backoff/recovery waits cleanly.
test.describe.configure({ mode: "parallel" });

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

/** The tabs wait without work of their own: no spinning, neither in one task nor in many. */
async function expectIdle(app: App, tabs: readonly string[]): Promise<void> {
  const busy = await Promise.all(tabs.map((tab) => app.busy(tab, 10_000)));
  for (const [i, { late, share }] of busy.entries()) {
    expect.soft(late, `longest block of ${tabs[i] ?? ""}, in ms`).toBeLessThan(500);
    expect.soft(share, `share of the time ${tabs[i] ?? ""} runs`).toBeLessThan(0.25);
  }
}

async function freeze(context: BrowserContext, page: Page): Promise<() => Promise<void>> {
  const session = await context.newCDPSession(page);
  await session.send("Debugger.enable");
  await page.evaluate(() => document.dispatchEvent(new Event("freeze")));
  await session.send("Debugger.pause");
  return async () => {
    await session.send("Debugger.resume");
    await session.send("Debugger.disable");
    await page.evaluate(() => document.dispatchEvent(new Event("resume")));
  };
}

/** A page with an open dialog runs no code, and no event says so. */
async function openDialog(page: Page): Promise<() => Promise<void>> {
  const opened = page.waitForEvent("dialog");
  await page.evaluate(() => {
    setTimeout(() => {
      alert("Still there?");
    });
  });
  const dialog = await opened;
  return () => dialog.accept();
}

/**
 * Lets the page lose the locks that it holds, as WebKit does with a page in the back/forward
 * cache: they are free for others, and the page is not told.
 */
function canLoseLocks(): void {
  const { locks } = navigator;
  const request = locks.request.bind(locks) as (
    name: string,
    options: LockOptions,
    held: LockGrantedCallback<unknown>,
  ) => Promise<unknown>;
  const holds = new Set<() => void>();
  Object.defineProperty(locks, "request", {
    value: (
      name: string,
      ...rest: [LockGrantedCallback<unknown>] | [LockOptions, LockGrantedCallback<unknown>]
    ) => {
      const [options, held] = rest.length === 1 ? [{}, rest[0]] : rest;
      let lost = false;
      return request(name, options, (lock) => {
        const lose = new Promise<void>((resolve) => {
          holds.add(() => {
            lost = true;
            resolve();
          });
        });
        return Promise.race([held(lock), lose]);
      }).then((value) => (lost ? new Promise(() => undefined) : value));
    },
  });
  addEventListener("test:lose-locks", () => {
    for (const lose of holds) lose();
    holds.clear();
  });
}

/** Lets a test end the page's workers, and stop the page as it is granted the host lock. */
function canBreak(): void {
  const broken = { workers: [] as Worker[], endNext: false, stopAsHost: false };
  Object.assign(window, { broken });
  window.Worker = class extends Worker {
    constructor(url: string | URL, options?: WorkerOptions) {
      super(url, options);
      broken.workers.push(this);
      if (!broken.endNext) return;
      broken.endNext = false;
      // Its second word: from then on it holds a lock that tells of its end. A worker that ends
      // before is like one whose file is still on its way, and the page waits up to 25 s for it.
      this.addEventListener("message", ({ data }) => {
        if ((data as { phase?: string }).phase === "acquiring storage") this.terminate();
      });
    }
  };
  const { locks } = navigator;
  const request = locks.request.bind(locks) as (...args: unknown[]) => Promise<unknown>;
  Object.defineProperty(locks, "request", {
    value: (name: string, ...rest: unknown[]) => {
      const held = rest.pop() as LockGrantedCallback<unknown>;
      return request(name, ...rest, (lock: Lock | null) => {
        if (broken.stopAsHost && lock !== null && name === "minnow:app:host") {
          broken.stopAsHost = false;
          alert("Still there?");
        }
        return held(lock);
      });
    },
  });
}
type BreakableWindow = TabWindow & {
  readonly broken: { readonly workers: Worker[]; endNext: boolean; stopAsHost: boolean };
};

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
      test.setTimeout(200_000);
      // Once for longer than two minutes: it then reloads once a minute at most.
      const seconds = store === "opfs" && fault === "is gone" ? 140 : 40;
      await withApp(context, store, app1, async (app) => {
        await app.open("old", { work: "write" });
        await app.answers("old", app1);
        app.site.stale.set("old", app1);
        app.site.deploy(app3);
        if (fault === "is gone") app.site.missing.add(app3.worker);
        else app.site.replaced.set(app3.worker, 'throw new Error("this worker cannot start");');
        const page = await app.open("new", { work: "write" });
        // Between the third reload, after 6 s or more, and the fourth, after 36 s or more.
        await page.waitForTimeout(15_000);
        await expectIdle(app, ["old", "new"]);
        await page.waitForTimeout(seconds * 1_000 - 25_000);
        for (const tab of ["old", "new"]) {
          const pauses = app.reloadPauses(tab);
          test.info().annotations.push({
            type: "pauses between reloads",
            description: `${tab}: ${pauses.map((ms) => `${String(ms)} ms`).join(", ")}`,
          });
          expect(app.reloads(tab), `reloads of ${tab} in ${String(seconds)} s`).toBeLessThanOrEqual(
            seconds > 60 ? 6 : 4,
          );
          pauses.forEach((ms, k) => {
            const least = [1_000, 5_000, 30_000][k] ?? 60_000;
            expect(ms, `pause ${String(k + 1)} of ${tab}`).toBeGreaterThan(least - 500);
          });
        }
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
      await expectIdle(app, [...first, "new"]);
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
        await expectIdle(app, ["owner", "other"]);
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
        if (awayMs >= 10_000) await expectIdle(app, ["other"]);
        else await page.waitForTimeout(awayMs);
        const alive = () => (window as TabWindow).minnowTab !== undefined;
        expect(await page.evaluate(alive).catch(() => false), "the page is still there").toBe(true);
        app.site.away = false;
        const online = Date.now();
        await app.answersAfter(["other"], online, 15_000);
        expect(app.reloads("other")).toBeLessThanOrEqual(1);
        await app.audit("other", [current]);
      });
    });

  test(`${store}: a page whose policy forbids it to ask its own address still reloads`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      // The page may send its reports to this test, and nothing else.
      app.site.policy = `connect-src ${app.site.origin}/report`;
      const page = await app.open("old", { work: "write" });
      await app.answers("old", current);
      const asked = () =>
        fetch(location.href).then(String, (error: unknown) => (error as Error).name);
      expect(await page.evaluate(asked), "the policy is in force").toBe("TypeError");
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      await app.answers("old", incompatible);
      expect(app.reloads("old")).toBe(1);
      expect(app.unsettled("old")).toEqual([]);
      await app.audit("new", [current, incompatible]);
    });
  });

  for (const role of ["host", "connected"] as const)
    test(`${store}: a ${role} tab with an open dialog does not hold up the others`, async ({
      context,
      browserName,
    }) => {
      test.skip(
        role === "host" && browserName === "webkit",
        "WebKit stops the worker of a page with a dialog too (engine/workers.mdx); 0.20.1 as well",
      );
      await withApp(context, store, current, async (app) => {
        const open = async (tab: string) => {
          const page = await app.open(tab, { work: "write" });
          await app.answers(tab, current);
          return page;
        };
        if (role === "connected") await open("first");
        const page = await open("stopped");
        await open("other");
        const accept = await openDialog(page);
        if (role === "connected") await app.close("first");
        const closed = Date.now();
        await app.open("next", { work: "write" });
        await app.answers("next", current);
        await app.answersAfter(["other"], closed + 1_000);
        await accept();
        await app.answersAfter(["stopped", "other", "next"], Date.now() + 1_000);
        await app.audit("next", [current]);
      });
    });

  test(`${store}: a tab stopped as it gets the host lock does not hold up the others`, async ({
    context,
  }) => {
    await context.addInitScript(canBreak);
    await withApp(context, store, current, async (app) => {
      await app.open("first", { work: "write" });
      await app.answers("first", current);
      const page = await app.open("stopped", { work: "write" });
      await app.answers("stopped", current);
      const opened = page.waitForEvent("dialog");
      await page.evaluate(() => {
        (window as unknown as BreakableWindow).broken.stopAsHost = true;
      });
      await app.close("first");
      const dialog = await opened;
      const stopped = Date.now();
      await app.open("next", { work: "write" });
      await app.answers("next", current);
      const answered = (app.site.of("next", "answer")[0]?.t ?? 0) - stopped;
      test.info().annotations.push({
        type: "next tab answered",
        description: `${String(Math.round(answered))} ms`,
      });
      await dialog.accept();
      await app.answersAfter(["stopped", "next"], Date.now() + 1_000);
      await app.audit("next", [current]);
    });
  });

  test(`${store}: a tab stopped as it gets the host lock holds up neither of two waiting tabs, nor itself later`, async ({
    context,
  }) => {
    test.setTimeout(90_000);
    await context.addInitScript(canBreak);
    await withApp(context, store, current, async (app) => {
      await app.open("first", { work: "write" });
      await app.answers("first", current);
      const pages = new Map<string, Page>();
      const stopAsHost = (page: Page, stop: boolean) =>
        page.evaluate((value) => {
          (window as unknown as BreakableWindow).broken.stopAsHost = value;
        }, stop);
      for (const tab of ["a", "b", "c"]) {
        const page = await app.open(tab, { work: "write" });
        await app.answers(tab, current);
        pages.set(tab, page);
      }
      for (const page of pages.values()) await stopAsHost(page, true);
      // Whichever gets the lock stops; the lock of a stopped tab stays with it for 5 s.
      const opened = context.waitForEvent("dialog");
      await app.close("first");
      const dialog = await opened;
      const stopped = Date.now();
      const others = [...pages].filter(([, page]) => page !== dialog.page());
      for (const [, page] of others) await stopAsHost(page, false);
      const back = [...pages.keys()].filter((tab) => !others.some(([name]) => name === tab));
      const waiting = others.map(([tab]) => tab);
      await app.answersAfter(waiting, stopped + 500, 40_000);
      const pauses = waiting.map((tab) => longestPause(app, tab, stopped));
      await dialog.accept();
      const wentOn = Date.now();
      await app.answersAfter(back, wentOn, 40_000);
      const own =
        (app.site.of(back[0] ?? "", "answer").find(({ t }) => t > wentOn)?.t ?? 0) - wentOn;
      test.info().annotations.push({
        type: "pauses of the waiting tabs, and of the stopped tab once it goes on",
        description: [...pauses, own].map((ms) => `${String(Math.round(ms))} ms`).join(", "),
      });
      expect(Math.max(...pauses), "longest pause of a waiting tab").toBeLessThan(9_000);
      expect(own, "first answer of the stopped tab").toBeLessThan(3_000);
      await app.audit(waiting[0] ?? "", [current]);
    });
  });

  for (const when of ["runs", "starts"] as const)
    test(`${store}: a page whose worker ends as it ${when} has the next one at once`, async ({
      context,
    }) => {
      await context.addInitScript(canBreak);
      await withApp(context, store, current, async (app) => {
        const page = await app.open("only", { work: "write" });
        await app.answers("only", current);
        const ended = Date.now();
        await page.evaluate((next) => {
          const { broken } = window as unknown as BreakableWindow;
          broken.endNext = next;
          for (const worker of broken.workers) worker.terminate();
        }, when === "starts");
        await app.answersAfter(["only"], ended + 3_000, 5_000);
        const pause = longestPause(app, "only", ended);
        test.info().annotations.push({
          type: "pause after the worker ended",
          description: `${String(Math.round(pause))} ms`,
        });
        expect(pause).toBeLessThan(3_000);
        await app.audit("only", [current]);
      });
    });

  test(`${store}: an idle page whose worker ended uses the next owner, and can close`, async ({
    context,
  }) => {
    await context.addInitScript(canBreak);
    await withApp(context, store, current, async (app) => {
      const page = await app.open("idle", { work: "write" });
      await app.answers("idle", current);
      await page.evaluate(() => (window as TabWindow).minnowTab?.stop());
      // Longer than the locks of a page without a request are kept.
      await page.waitForTimeout(2_500);
      await page.evaluate(() => {
        for (const worker of (window as unknown as BreakableWindow).broken.workers)
          worker.terminate();
      });
      await app.open("next", { work: "write" });
      await app.answers("next", current);
      const closed = await page.evaluate(() => {
        const tab = (window as TabWindow).minnowTab;
        return Promise.race([
          tab?.ids().then(() => tab.close().then(() => "closed")),
          new Promise((resolve) => setTimeout(resolve, 10_000, "still closing after 10 s")),
        ]);
      });
      expect(closed).toBe("closed");
      await app.answersAfter(["next"], Date.now() + 1_000);
      await app.audit("next", [current]);
    });
  });

  // No browser under Playwright keeps a page in the back/forward cache, so the events are the
  // test's own, and so is what WebKit does to the page's locks meanwhile. The page writes nothing
  // from then on, as it runs no code there; what it asked for as it left stays unanswered.
  for (const role of ["host", "connected"] as const)
    for (const leaves of ["with a live query", "with a call in its pagehide handler"] as const)
      test(`${store}: a ${role} tab that left ${leaves} works at once when it is back from the back/forward cache without its locks`, async ({
        context,
      }) => {
        await withApp(context, store, current, async (app) => {
          await context.addInitScript(canLoseLocks);
          if (role === "connected") {
            await app.open("other", { work: "write" });
            await app.answers("other", current);
          }
          const page = await app.open("back", { work: "write" });
          await app.answers("back", current);
          await page.evaluate(async (live) => {
            const tab = (window as TabWindow).minnowTab;
            tab?.stop();
            if (live) await tab?.openLive();
          }, leaves === "with a live query");
          await page.evaluate((calls) => {
            dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true }));
            if (calls) void (window as TabWindow).minnowTab?.ids().catch(() => undefined);
            dispatchEvent(new Event("test:lose-locks"));
          }, leaves === "with a call in its pagehide handler");
          if (role === "host") {
            await app.open("other", { work: "write" });
            await app.answers("other", current);
          } else await page.waitForTimeout(500);
          const pause = await page.evaluate(async () => {
            dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
            const returned = performance.now();
            const tab = (window as TabWindow).minnowTab;
            // A call of a session that was lost may fail; the next one has a new session.
            await tab?.ids().catch(() => tab.ids());
            return performance.now() - returned;
          });
          test.info().annotations.push({
            type: "first answer after the return",
            description: `${String(Math.round(pause))} ms`,
          });
          expect(pause, "first answer after the return").toBeLessThan(3_000);
          await app.audit("other", [current]);
        });
      });

  // A page that the browser froze, or that is in the back/forward cache, was told so and then runs
  // no code. The debugger stops this one: Playwright's browsers keep no page in that cache, and
  // Chromium's own command to freeze a page leaves its timers running.
  for (const state of ["superseded", "connected"] as const)
    test(`${store}: a ${state} tab that the browser froze does not hold up the others`, async ({
      context,
      browserName,
    }) => {
      test.skip(browserName !== "chromium", "Only Chromium lets a test stop a page");
      await withApp(context, store, current, async (app) => {
        const next = state === "superseded" ? incompatible : current;
        if (state === "connected") {
          await app.open("new", { work: "write" });
          await app.answers("new", current);
        }
        const page = await app.open("old", { work: "write" });
        await app.answers("old", current);
        if (state === "superseded") await supersedeStale(app, ["old"], "new");
        const resume = await freeze(context, page);
        const stopped = Date.now();
        await page.context().pages()[0]?.waitForTimeout(500);
        await app.close("new");
        await app.open("next", { work: "write" });
        await app.answers("next", next);
        await app.answersAfter(["next"], stopped + 2_000);
        expect(
          app.site.of("old", "error").filter(({ t }) => t > stopped + 500),
          "the old tab ran no code",
        ).toEqual([]);
        await resume();
        await app.answersAfter(["next"], Date.now() + 1_000);
        await app.audit("next", [current, incompatible]);
      });
    });
}
