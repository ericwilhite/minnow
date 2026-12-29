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
import { bundle, LATER_ENGINE, OTHER_PROTOCOL, type Build } from "./upgrade-tabs-site.js";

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

const startsOf = (app: App, { worker }: Build): number =>
  app.site.starts.filter((url) => url === worker).length;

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

// The store plays no part before the worker runs, so each time is tried over one of them.
for (const [store, seconds] of [
  ["opfs", 25],
  ["indexeddb", 40],
] as const)
  for (const count of [1, 2])
    test(`${store}: ${String(count)} new tab(s) work though the worker file needs ${String(seconds)} s`, async ({
      context,
    }) => {
      test.setTimeout(240_000);
      await withApp(context, store, current, async (app) => {
        app.site.slow.set(current.worker, seconds * 1_000);
        const opened = Date.now();
        const tabs = ["a", "b"].slice(0, count);
        for (const tab of tabs) {
          const page = await app.open(tab, { work: "write" });
          if (count > 1) await page.waitForTimeout(2_000);
        }
        const end = opened + 180_000;
        const answered = () => tabs.every((tab) => app.site.of(tab, "answer").length > 0);
        while (!answered() && Date.now() < end) await new Promise((next) => setTimeout(next, 200));
        note(
          "first answers, ms",
          tabs.map((tab) => firstAnswer(app, tab, opened)),
        );
        note("starts of the worker", startsOf(app, current));
        note(
          "requests for its file, s",
          app.site.downloads.map(({ from, to = Date.now(), whole }) => {
            const [asked, over] = [from, to].map((t) => ((t - opened) / 1_000).toFixed(1));
            return `${String(asked)}-${String(over)}${whole === true ? "" : " cut off"}`;
          }),
        );
        for (const tab of tabs) note(`told to ${tab}`, told(app, tab, opened));
        expect(answered(), "every tab works in the end").toBe(true);
        // The guide: tries of 15, 30, 60 and 120 s.
        expect(startsOf(app, current), "starts of the worker").toBeLessThanOrEqual(4);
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
      app.site.slow.set(current.worker, 14_500);
      const opened = Date.now();
      for (const tab of ["a", "b"]) await app.open(tab, { work: "write" });
      for (const tab of ["a", "b"]) await app.answers(tab, current, 40_000);
      note(
        "first answers, ms",
        ["a", "b"].map((tab) => firstAnswer(app, tab, opened)),
      );
      note("starts of the worker", startsOf(app, current));
      for (const tab of ["a", "b"])
        expect.soft(told(app, tab, opened), `told to ${tab}`).toEqual([]);
      await app.audit("a", [current]);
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
          note("starts of its worker", startsOf(app, next));
          expect
            .soft(longestPause(app, "old", opened), "pause of the older tab")
            .toBeLessThan(5_000);
          expect.soft(told(app, "old", opened), "told to the older tab").toEqual([]);
          expect
            .soft(app.site.of("new", "error").at(-1), "the new tab says why it does not work")
            .toMatchObject({ name: "SupersededError", reason: "workerUnavailable" });
          expect(startsOf(app, next), "starts of its worker").toBeLessThan(10);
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
        const slow = (run: () => void, ms = 0) =>
          later(run, Math.ceil((performance.now() + ms) / step) * step - performance.now());
        Object.assign(window, { setTimeout: slow });
      }, seconds * 1_000);
      await withApp(context, store, current, async (app) => {
        app.site.slow.set(current.worker, 25_000);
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
        note("starts of the worker", startsOf(app, current));
        note(
          "requests for its file, s",
          app.site.downloads.map(({ from, to = Date.now(), whole }) => {
            const [asked, over] = [from, to].map((t) => ((t - opened) / 1_000).toFixed(1));
            return `${String(asked)}-${String(over)}${whole === true ? "" : " cut off"}`;
          }),
        );
        for (const tab of tabs) note(`told to ${tab}`, told(app, tab, opened));
        expect(answered(), "both tabs work in the end").toBe(true);
        for (const tab of tabs) expect.soft(told(app, tab, opened), `told to ${tab}`).toEqual([]);
        expect(startsOf(app, current), "starts of the worker").toBeLessThanOrEqual(4);
        await app.audit("seen", [current]);
      });
    });
}
