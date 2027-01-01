/**
 * Tabs whose worker file downloads slowly, in bursts, or stalls halfway, in real browsers over
 * real storage. Missing/broken worker files, pagehide/freeze, stopped first tabs, and throttled
 * timers live in upgrade-tabs-worker-file-recovery.spec.ts. Builds and tabs as in
 * upgrade-tabs.spec.ts.
 *
 * Authority: /docs/engine/workers. A page works once its worker file is there, however long that
 * takes, and does not start it over and over.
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

// Each test creates its own isolated browser context and ephemeral site port; running them in
// parallel across Playwright workers overlaps the 25-120 s slow-network sleeps cleanly.
test.describe.configure({ mode: "parallel" });

let current: Build;
let otherProtocol: Build;

test.beforeAll(async () => {
  [current, otherProtocol] = await Promise.all([
    bundle("current"),
    bundle("other-protocol", [LATER_ENGINE, OTHER_PROTOCOL]),
  ]);
});

const firstAnswer = (app: App, tab: string, since: number, build?: string): number =>
  Math.round((app.site.of(tab, "answer", build).find(({ t }) => t > since)?.t ?? NaN) - since);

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
