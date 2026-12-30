/**
 * Tabs whose worker file is slow, missing, or started by a page that then stops, in real browsers
 * over real storage. Builds and tabs as in upgrade-tabs.spec.ts.
 *
 * Authority: /docs/engine/workers. A page works once its worker file is there, however long that
 * takes, and does not start it over and over. A newer tab whose worker file does not load changes
 * nothing for the older tabs: it says so, and works once the file is there.
 */
import { expect } from "@playwright/test";
import { test } from "./fixtures.js";
import { withApp, type App, type TabWindow } from "./upgrade-tabs-app.js";
import {
  bundle,
  LATER_ENGINE,
  OTHER_PROTOCOL,
  type Build,
  type Slow,
} from "./upgrade-tabs-site.js";

let current: Build;
let otherProtocol: Build;
let app1: Build;
let app3: Build;

test.beforeAll(async () => {
  [current, otherProtocol, app1, app3] = await Promise.all([
    bundle("current"),
    bundle("other-protocol", [LATER_ENGINE, OTHER_PROTOCOL]),
    bundle("app-1", [], { appVersion: 1 }),
    bundle("app-3", [], { appVersion: 3, minAppVersion: 2 }),
  ]);
});

const firstAnswer = (app: App, tab: string, since: number, build?: string): number =>
  Math.round((app.site.of(tab, "answer", build).find(({ t }) => t > since)?.t ?? NaN) - since);

/** The longest time from `since` on in which `tab` got no answer, until now. */
function longestPause(app: App, tab: string, since: number): number {
  const times = [since, ...app.site.of(tab, "answer").map(({ t }) => t), Date.now()];
  return Math.round(
    Math.max(...times.map((t, i) => (t > since ? t - Math.max(times[i - 1] ?? 0, since) : 0))),
  );
}

/** What the app of `tab` was told since `since`, each thing once. */
const told = (app: App, tab: string, since: number): string[] => [
  ...new Set(
    [...app.site.of(tab, "superseded"), ...app.site.of(tab, "error")]
      .filter(({ t }) => t > since)
      .map(({ kind, name, reason, message }) =>
        kind === "superseded"
          ? "onSuperseded"
          : `${String(name)} (${String(reason)}): ${String(message)}`,
      ),
  ),
];

const note = (type: string, value: unknown): void => {
  test.info().annotations.push({ type, description: JSON.stringify(value) });
};

/** When each request for the slow file arrived and ended, in seconds since `since`. */
const downloads = (app: App, since: number): string[] =>
  app.site.downloads.map(({ by, from, to = Date.now(), whole }) => {
    const [asked, over] = [from, to].map((t) => ((t - since) / 1_000).toFixed(1));
    return `${by === "worker" ? "worker" : "page"} ${String(asked)}-${String(over)}${whole === true ? "" : " cut off"}`;
  });

/** Any file twice: one that the browser may cache, and one that it may not. */
const FILES: ReadonlyArray<readonly [file: string, slow: Slow, starts: number, within: number]> = [
  ["needs 25 s", { ms: 25_000 }, 1, 30],
  ["needs 40 s", { ms: 40_000 }, 1, 45],
  ["needs 120 s", { ms: 120_000 }, 1, 125],
  ["arrives in four bursts, 10 s apart", { ms: 40_000, how: "in bursts" }, 1, 45],
  ["stops halfway once", { ms: 10_000, how: "stallsOnce" }, 2, 200],
];
// The guide, "Slow networks": a worker whose file still arrives is waited for, however long that
// takes; without data for 15 s, or none at all for 2 minutes, it is started again. Without the
// page's own request there are tries of 15, 30, 60 and 120 s. The store plays no part before the
// worker runs, so each file is tried over one of them.
for (const [store, count, cache, [file, slow, starts, within]] of [
  ...FILES.map((file) => ["opfs", 1, "may be cached", file] as const),
  ...FILES.map((file) => ["indexeddb", 2, "may not be cached", file] as const),
  ["opfs", 2, "may not be fetched by the page", ["needs 25 s", { ms: 25_000 }, 2, 45]],
] as const)
  test(`${store}: ${String(count)} new tab(s) work though the worker file ${file}, and ${cache}`, async ({
    context,
    browserName,
  }) => {
    test.setTimeout(300_000);
    // Firefox sends the second worker's request 6 s late, as the first download still runs: its
    // 30 s end just before the file is there, and the third try works.
    const late = browserName === "firefox" && cache === "may not be fetched by the page";
    await withApp(context, store, current, async (app) => {
      app.site.slow.set(current.worker, slow);
      if (cache === "may be cached") app.site.cacheable.add(current.worker);
      // The page may send its reports to this test, and nothing else.
      if (cache === "may not be fetched by the page")
        app.site.policy = `connect-src ${app.site.origin}/report`;
      const opened = Date.now();
      const tabs = ["a", "b"].slice(0, count);
      for (const tab of tabs) {
        const page = await app.open(tab, { work: "write" });
        if (count > 1) await page.waitForTimeout(2_000);
      }
      const end = opened + 260_000;
      const answered = () => tabs.every((tab) => app.site.of(tab, "answer").length > 0);
      while (!answered() && Date.now() < end) await new Promise((next) => setTimeout(next, 200));
      const first = tabs.map((tab) => firstAnswer(app, tab, opened));
      note("first answers, ms", first);
      note("starts of the worker", app.starts(current));
      note("requests for its file, s", downloads(app, opened));
      for (const tab of tabs) note(`told to ${tab}`, told(app, tab, opened));
      expect(answered(), "every tab works in the end").toBe(true);
      expect.soft(app.starts(current), "starts of the worker").toBe(late ? 3 : starts);
      expect
        .soft(Math.max(...first), "first answer of the last tab")
        .toBeLessThan((late ? 90 : within) * 1_000);
      for (const tab of tabs) expect.soft(told(app, tab, opened), `told to ${tab}`).toEqual([]);
      await app.audit("a", [current]);
    });
  });

// Just less than the 15 s of the first try, so the second tab waits for as long as a tab can.
for (const store of ["opfs", "indexeddb"] as const)
  test(`${store}: a tab waits without an error for another one whose worker file needs 14.5 s`, async ({
    context,
  }) => {
    test.setTimeout(60_000);
    await withApp(context, store, current, async (app) => {
      app.site.slow.set(current.worker, { ms: 14_500 });
      const opened = Date.now();
      for (const tab of ["a", "b"]) await app.open(tab, { work: "write" });
      for (const tab of ["a", "b"]) await app.answers(tab, current, 40_000);
      note(
        "first answers, ms",
        ["a", "b"].map((tab) => firstAnswer(app, tab, opened)),
      );
      note("starts of the worker", app.starts(current));
      for (const tab of ["a", "b"])
        expect.soft(told(app, tab, opened), `told to ${tab}`).toEqual([]);
      await app.audit("a", [current]);
    });
  });

// The page is away for longer than a call waits for an owner: that must not count against the calls
// after the return. The events are the test's own, and the page asks for nothing while it is away.
for (const older of [false, true])
  test(`opfs: a page that comes back${older ? " beside an older tab" : ""} while its worker file is slow waits for it without an error`, async ({
    context,
  }) => {
    test.setTimeout(180_000);
    await withApp(context, "opfs", current, async (app) => {
      if (older) {
        await app.open("old", { work: "write", whenSuperseded: "prompt" });
        await app.answers("old", current);
      }
      app.site.deploy(otherProtocol);
      app.site.slow.set(otherProtocol.worker, { ms: 20_000 });
      const page = await app.open("new");
      await page.waitForTimeout(5_000);
      await page.evaluate(() => {
        (window as TabWindow).minnowTab?.stop();
        dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true }));
      });
      await page.waitForTimeout(12_000);
      const { ms, errors } = await page.evaluate(async () => {
        dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
        const returned = performance.now();
        const errors: string[] = [];
        while (performance.now() - returned < 90_000)
          try {
            await (window as TabWindow).minnowTab?.ready();
            break;
          } catch (error) {
            const at = ((performance.now() - returned) / 1_000).toFixed(1);
            errors.push(`${at} s ${(error as Error).name}: ${(error as Error).message}`);
            await new Promise((next) => setTimeout(next, 250));
          }
        return { ms: Math.round(performance.now() - returned), errors };
      });
      note("ready after the return, ms", ms);
      note("failed calls", [errors.length, errors[0], errors.at(-1)]);
      note("starts of the worker", app.starts(otherProtocol));
      expect(errors, "failed calls after the return").toEqual([]);
      expect(ms, "ready after the return").toBeLessThan(60_000);
    });
  });

for (const store of ["opfs", "indexeddb"] as const) {
  for (const [what, builds] of [
    ["speaks another protocol", () => [current, otherProtocol]],
    ["refuses the app version of the older tab", () => [app1, app3]],
  ] as const)
    for (const fault of ["is missing", "cannot start"] as const)
      test(`${store}: an older tab in use ("prompt") goes on beside a build that ${what} and whose worker file ${fault}`, async ({
        context,
      }) => {
        test.setTimeout(120_000);
        const [older, next] = builds() as [Build, Build];
        await withApp(context, store, older, async (app) => {
          await app.open("old", { work: "write", whenSuperseded: "prompt" });
          await app.answers("old", older);
          app.site.deploy(next);
          if (fault === "is missing") app.site.missing.add(next.worker);
          else app.site.replaced.set(next.worker, 'throw new Error("this worker cannot start");');
          const opened = Date.now();
          const page = await app.open("new", { work: "write" });
          await page.waitForTimeout(25_000);
          note("longest pause of the older tab, ms", longestPause(app, "old", opened));
          note("told to the older tab", told(app, "old", opened));
          note("told to the new tab", told(app, "new", opened));
          note("starts of its worker", app.starts(next));
          expect
            .soft(longestPause(app, "old", opened), "pause of the older tab")
            .toBeLessThan(5_000);
          expect.soft(told(app, "old", opened), "told to the older tab").toEqual([]);
          expect
            .soft(app.site.of("new", "error").at(-1), "the new tab says why it does not work")
            .toMatchObject({ name: "SupersededError", reason: "workerUnavailable" });
          expect(app.starts(next), "starts of its worker").toBeLessThan(10);
          await app.answersAfter(["old"], Date.now());

          app.site.missing.delete(next.worker);
          app.site.replaced.delete(next.worker);
          const back = Date.now();
          // Its worker ran and failed: the new tab waits until the older one is closed.
          if (fault === "cannot start") await app.close("old");
          await app.answers("new", next, 65_000);
          if (fault === "is missing") {
            // It goes on writing, and each write is refused: only those sent until now count.
            const sent = new Set(app.unsettled("old"));
            await expect
              .poll(() => app.unsettled("old").filter((id) => sent.has(id)), {
                message: "the older tab heard of each of its writes",
              })
              .toEqual([]);
          }
          note("the file is good: first answer of the new tab, ms", firstAnswer(app, "new", back));
          note("the file is good: told to the older tab", told(app, "old", back));
          expect(app.reloads("old"), "only the user reloads a tab that is in use").toBe(0);
          await app.audit("new", [older, next]);
        });
      });

  // No browser under Playwright keeps a page in the back/forward cache, so the events are the test's
  // own, and the page asks for nothing until it is back, as it runs no code there.
  for (const [left, back] of [
    ["pagehide", "pageshow"],
    ["freeze", "resume"],
  ] as const)
    test(`${store}: ${left} ends the look at a slow worker file beside an older tab, and ${back} starts it again`, async ({
      context,
      browserName,
    }) => {
      test.setTimeout(120_000);
      await context.addInitScript(() => {
        const running = new Set<Worker>();
        Object.assign(window, { running });
        window.Worker = class extends Worker {
          constructor(url: string | URL, options?: WorkerOptions) {
            super(url, options);
            running.add(this);
          }
          override terminate() {
            running.delete(this);
            super.terminate();
          }
        };
      });
      await withApp(context, store, current, async (app) => {
        await app.open("old", { work: "write", whenSuperseded: "prompt" });
        await app.answers("old", current);
        app.site.deploy(otherProtocol);
        app.site.slow.set(otherProtocol.worker, { ms: 40_000 });
        const opened = Date.now();
        const page = await app.open("new");
        const running = () =>
          page.evaluate(() => (window as unknown as { running: Set<Worker> }).running.size);
        const dispatch = (type: string) =>
          page.evaluate((name) => {
            (window as TabWindow).minnowTab?.stop();
            if (name.startsWith("page"))
              dispatchEvent(new PageTransitionEvent(name, { persisted: true }));
            else document.dispatchEvent(new Event(name));
          }, type);
        // The page requests the file too after 15 s.
        await page.waitForTimeout(18_000);
        expect([await running(), app.starts(otherProtocol)]).toEqual([1, 1]);

        await dispatch(left);
        await page.waitForTimeout(3_000);
        note("workers that still run in the page that was left", await running());
        note("requests for its file, s", downloads(app, opened));
        expect.soft(await running(), "workers of the page that was left").toBe(0);
        // Firefox and WebKit finish the download of a worker that was ended.
        const open = app.site.downloads.filter(
          ({ by, to }) => to === undefined && (by !== "worker" || browserName === "chromium"),
        );
        expect.soft(open.length, "requests of the page that was left").toBe(0);
        await page.waitForTimeout(3_000);
        expect(app.starts(otherProtocol), "a page that was left starts nothing").toBe(1);
        note("longest pause of the older tab, ms", longestPause(app, "old", opened));
        expect(longestPause(app, "old", opened), "pause of the older tab").toBeLessThan(1_000);
        expect(told(app, "old", opened), "told to the older tab").toEqual([]);

        app.site.slow.delete(otherProtocol.worker);
        const returned = Date.now();
        await dispatch(back);
        await page.evaluate(() => (window as TabWindow).minnowTab?.ids());
        const ms = Date.now() - returned;
        note("first answer after the return, ms", ms);
        // Firefox holds a request back while an older one for the same file still runs.
        expect(ms, "first answer after the return").toBeLessThan(
          browserName === "firefox" ? 45_000 : 5_000,
        );
        await app.refused("old", "protocol");
        await app.audit("new", [current]);
      });
    });

  test(`${store}: a first tab that stops as its worker starts does not hold up the next ones`, async ({
    context,
  }) => {
    test.setTimeout(120_000);
    await context.addInitScript(() => {
      if (new URL(location.href).searchParams.get("tab") !== "stopped") return;
      window.Worker = class extends Worker {
        constructor(url: string | URL, options?: WorkerOptions) {
          super(url, options);
          setTimeout(() => {
            alert("Still there?");
          });
        }
      };
    });
    await withApp(context, store, current, async (app) => {
      const dialog = context.waitForEvent("dialog");
      await app.open("stopped", { work: "write" });
      const shown = await dialog;
      const stopped = Date.now();
      const tabs = ["a", "b"];
      for (const tab of tabs) await app.open(tab, { work: "write" });
      const answered = () => tabs.every((tab) => app.site.of(tab, "answer").length > 0);
      while (!answered() && Date.now() < stopped + 60_000)
        await new Promise((next) => setTimeout(next, 200));
      note(
        "first answers of the next tabs, ms",
        tabs.map((tab) => firstAnswer(app, tab, stopped)),
      );
      note(
        "told to them",
        tabs.flatMap((tab) => told(app, tab, stopped)),
      );
      await shown.accept();
      const wentOn = Date.now();
      await app.answers("stopped", current, 30_000);
      note(
        "first answer of the stopped tab once it goes on, ms",
        firstAnswer(app, "stopped", wentOn),
      );
      for (const tab of tabs)
        expect(firstAnswer(app, tab, stopped), `first answer of ${tab}`).toBeLessThan(12_000);
      expect(firstAnswer(app, "stopped", wentOn)).toBeLessThan(3_000);
      await app.audit("a", [current]);
    });
  });

  test(`${store}: close() of an idle tab whose worker ended is quick`, async ({ context }) => {
    await context.addInitScript(() => {
      const workers: Worker[] = [];
      Object.assign(window, { workers });
      window.Worker = class extends Worker {
        constructor(url: string | URL, options?: WorkerOptions) {
          super(url, options);
          workers.push(this);
        }
      };
    });
    await withApp(context, store, current, async (app) => {
      const page = await app.open("idle", { work: "write" });
      await app.answers("idle", current);
      await page.evaluate(() => (window as TabWindow).minnowTab?.stop());
      await page.waitForTimeout(2_500);
      const ms = await page.evaluate(async () => {
        for (const worker of (window as unknown as { workers: Worker[] }).workers)
          worker.terminate();
        await new Promise((next) => setTimeout(next, 500));
        const started = performance.now();
        await (window as TabWindow).minnowTab?.close();
        return performance.now() - started;
      });
      note("close(), ms", Math.round(ms));
      expect(ms).toBeLessThan(1_000);
      await app.open("next", { work: "write" });
      await app.answers("next", current);
      await app.audit("next", [current]);
    });
  });

  // A hidden page: the browser runs its timers once a second, and later once a minute. No page is
  // hidden under Playwright, so the test slows the timers of the first tab itself.
  for (const [often, seconds] of [
    ["once a second", 1],
    ["once a minute", 60],
  ] as const)
    test(`${store}: a tab whose timers run ${often} starts a slow worker while another tab waits`, async ({
      context,
    }) => {
      test.setTimeout(240_000);
      await context.addInitScript((step) => {
        if (new URL(location.href).searchParams.get("tab") !== "hidden") return;
        const later = window.setTimeout.bind(window);
        const again = window.setInterval.bind(window);
        const slow = (run: () => void, ms = 0) =>
          later(run, Math.ceil((performance.now() + ms) / step) * step - performance.now());
        const slowAgain = (run: () => void, ms = 0) =>
          again(run, Math.max(1, Math.ceil(ms / step)) * step);
        Object.assign(window, { setTimeout: slow, setInterval: slowAgain });
      }, seconds * 1_000);
      await withApp(context, store, current, async (app) => {
        app.site.slow.set(current.worker, { ms: 25_000 });
        const opened = Date.now();
        const page = await app.open("hidden", { background: true, work: "write" });
        await page.waitForTimeout(2_000);
        await app.open("seen", { work: "write" });
        const tabs = ["hidden", "seen"];
        const answered = () => tabs.every((tab) => app.site.of(tab, "answer").length > 0);
        while (!answered() && Date.now() < opened + 180_000)
          await new Promise((next) => setTimeout(next, 200));
        note(
          "first answers, ms",
          tabs.map((tab) => firstAnswer(app, tab, opened)),
        );
        note("starts of the worker", app.starts(current));
        note("requests for its file, s", downloads(app, opened));
        for (const tab of tabs) note(`told to ${tab}`, told(app, tab, opened));
        expect(answered(), "both tabs work in the end").toBe(true);
        for (const tab of tabs) expect.soft(told(app, tab, opened), `told to ${tab}`).toEqual([]);
        // The waiting tab may take the start over once from a tab that gives no sign.
        expect(app.starts(current), "starts of the worker").toBeLessThanOrEqual(2);
        await app.audit("seen", [current]);
      });
    });
}
