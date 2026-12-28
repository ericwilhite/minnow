/**
 * A deploy that goes wrong for some tabs, in real browsers over real storage: worker files that are
 * gone or come from a cache, a broker with a newer message format, a reload while offline, and a tab
 * that got the old build again. Builds and tabs as in upgrade-tabs.spec.ts.
 *
 * Authority: /docs/engine/workers, "A tab that is too old". A page that cannot go on reloads by
 * itself at most once a minute or says why; it never tries for ever, and never holds up the others.
 */
import { expect } from "@playwright/test";
import { test } from "./fixtures.js";
import { withApp, type App, type TabWindow } from "./upgrade-tabs-app.js";
import { bundle, LATER_ENGINE, OTHER_PROTOCOL, type Build } from "./upgrade-tabs-site.js";

/** Worker starts one page may try while its file does not work: a second between tries, or more. */
const MOST_STARTS = 10;
/** An older tab's writes may pause this long while a newer one tries to take over. */
const LONGEST_STALL_MS = 3_000;
/** A page tries a worker file that is gone for 15 s (engine/workers.mdx), and then reloads. */
const FILE_GONE_MS = 22_000;
/** Longer than a tab that does nothing with the host lock keeps it (5 s). */
const SLOW_FILE_MS = 8_000;

let current: Build;
let newer: Build;
let incompatible: Build;
let redeployed: Build;
/** Its worker file has the same URL as that of `current`. */
let sameWorkerUrl: Build;
/** Its broker file has the same URL as that of `current`, and speaks only a newer message format. */
let laterBroker: Build;

test.beforeAll(async () => {
  current = await bundle("current");
  [newer, incompatible, redeployed, sameWorkerUrl, laterBroker] = await Promise.all([
    bundle("newer", [LATER_ENGINE]),
    bundle("incompatible", [LATER_ENGINE, OTHER_PROTOCOL]),
    bundle("redeployed"),
    bundle("same-worker-url", [LATER_ENGINE, OTHER_PROTOCOL], {}, { worker: current.worker }),
    bundle(
      "later-broker",
      [
        LATER_ENGINE,
        {
          module: String.raw`owner/election\.js$`,
          replace: [
            [/\bBROKER_PROTOCOL\s*=\s*\d+/u, "BROKER_PROTOCOL = 1000"],
            [/\bMIN_BROKER_PROTOCOL\s*=\s*\d+/u, "MIN_BROKER_PROTOCOL = 1000"],
          ],
        },
      ],
      {},
      { broker: current.broker },
    ),
  ]);
});

const startsOf = (app: App, { worker }: Build): number =>
  app.site.starts.filter((url) => url === worker).length;

/** The longest time between two acknowledged writes of `tab` from `since` on. */
function longestStall(app: App, tab: string, since: number): number {
  const times = [since, ...app.site.of(tab, "ack").map(({ t }) => t), Date.now()];
  return Math.max(
    ...times.map((time, index) => (time > since ? time - (times[index - 1] ?? since) : 0)),
  );
}

for (const store of ["opfs", "indexeddb"] as const) {
  for (const whenSuperseded of ["reload", "prompt"] as const)
    test(`${store}: a tab that must host again but whose worker file is gone does not try for ever (${whenSuperseded})`, async ({
      context,
    }) => {
      await withApp(context, store, current, async (app) => {
        const page = await app.open("old", { work: "write", whenSuperseded });
        await app.answers("old", current);
        app.site.deploy(newer);
        app.site.missing.add(current.worker);
        await app.open("new", { work: "write" });
        await app.answers("new", newer);
        await app.answersAfter(["old"], Date.now());
        const before = startsOf(app, current);
        const closed = Date.now();
        await app.close("new");
        await page.waitForTimeout(5_000);
        expect
          .soft(startsOf(app, current) - before, "tries to start the missing worker")
          .toBeLessThan(MOST_STARTS);
        if (whenSuperseded === "reload") {
          await app.answers("old", newer, FILE_GONE_MS);
          expect(app.reloads("old")).toBe(1);
        } else {
          await expect
            .poll(() => app.site.of("old", "error").at(-1), { timeout: FILE_GONE_MS })
            .toMatchObject({ name: "SupersededError", reason: "workerUnavailable" });
          expect(app.reloads("old")).toBe(0);
          expect(app.unsettled("old"), "every write has an outcome").toEqual([]);
        }
        test.info().annotations.push({
          type: "time without a worker file",
          description: `${String(Date.now() - closed)} ms`,
        });
        if (whenSuperseded === "reload") await app.audit("old", [current, newer]);
      });
    });

  test(`${store}: three tabs opened together wait for one slow worker file, and start one worker`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      app.site.slow.set(current.worker, SLOW_FILE_MS);
      const opened = Date.now();
      const tabs = ["a", "b", "c"];
      await Promise.all(tabs.map((tab) => app.open(tab, { work: "write" })));
      for (const tab of tabs) await app.answers(tab, current, SLOW_FILE_MS + 20_000);
      const times = tabs.map((tab) => (app.site.of(tab, "answer")[0]?.t ?? 0) - opened);
      test.info().annotations.push({
        type: "first answers of the tabs",
        description: times.map((ms) => `${String(Math.round(ms))} ms`).join(", "),
      });
      expect(startsOf(app, current), "starts of the worker").toBe(1);
      expect(Math.max(...times)).toBeLessThan(SLOW_FILE_MS + 3_000);
      await app.audit("a", [current]);
    });
  });

  test(`${store}: a tab whose worker file is gone leaves the database to an older tab that can host`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      app.site.deploy(redeployed);
      await app.open("other", { work: "write" });
      await app.answers("other", redeployed);
      app.site.deploy(newer);
      app.site.missing.add(current.worker);
      await app.open("new", { work: "write" });
      await app.answers("new", newer);
      const before = startsOf(app, current);
      const closed = Date.now();
      await app.close("new");
      await app.answersAfter(["old", "other"], closed + 1_000);
      expect(startsOf(app, current) - before, "tries to start the missing worker").toBeLessThan(
        MOST_STARTS,
      );
      expect(app.hosts().at(-1)).toBe(redeployed.id);
      expect([app.reloads("old"), app.reloads("other")]).toEqual([0, 0]);
      await app.audit("old", [current, redeployed, newer]);
    });
  });

  test(`${store}: a newer tab whose worker file is missing uses the old owner and does not hold it up`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      app.site.deploy(newer);
      app.site.missing.add(newer.worker);
      const opened = Date.now();
      const page = await app.open("new", { work: "write" });
      await page.waitForTimeout(8_000);
      expect(
        longestStall(app, "old", opened),
        "longest pause of the old tab's writes",
      ).toBeLessThan(LONGEST_STALL_MS);
      expect(startsOf(app, newer), "tries to start the missing worker").toBeLessThan(MOST_STARTS);
      await app.answers("new", newer);
      expect(app.reloads("old")).toBe(0);
      await app.audit("old", [current, newer]);
    });
  });

  test(`${store}: a new page that gets the old worker file from a cache ends in a clear error`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      app.site.deploy(sameWorkerUrl);
      app.site.cached.add(current.worker);
      const page = await app.open("new", { work: "write" });
      await page.waitForTimeout(8_000);
      expect(app.reloads("new")).toBeLessThanOrEqual(1);
      expect
        .soft(startsOf(app, current), "starts of the wrong worker")
        .toBeLessThan(MOST_STARTS * (1 + app.reloads("new")));
      await expect
        .poll(() => app.site.of("new", "error").at(-1)?.name, { timeout: 12_000 })
        .toMatch(/^(SupersededError|OwnerUnreachableError)$/u);
      app.site.cached.clear();
      await page.reload();
      await app.answers("new", sameWorkerUrl);
    });
  });

  test(`${store}: a page that meets a broker with a newer message format gets on, with one reload at most`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      app.site.deploy(laterBroker);
      await app.open("new", { work: "write" });
      await app.answers("new", laterBroker);
      app.site.staleOnce.set("old", current);
      const opened = Date.now();
      await app.open("old", { work: "write" });
      await expect.poll(() => app.site.of("old", "load", current.id).length).toBe(1);
      await app.answersAfter(["old"], opened);
      expect(app.reloads("old")).toBeLessThanOrEqual(1);
      await app.answersAfter(["new"], Date.now());
      expect(app.reloads("new")).toBe(0);
      await app.audit("new", [current, laterBroker]);
    });
  });

  test(`${store}: a page that must reload while offline stays until it is online`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const page = await app.open("old", { work: "write" });
      await app.answers("old", current);
      // Only this tab is offline: the newer one must still load to take over.
      await page.evaluate(() => {
        Object.defineProperty(navigator, "onLine", { configurable: true, get: () => false });
        dispatchEvent(new Event("offline"));
      });
      const ownPage = `${app.site.origin}/?*`;
      await page.route(ownPage, (route) => route.abort("internetdisconnected"));
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      await expect.poll(() => app.site.of("old", "superseded").length).toBe(1);
      await page.waitForTimeout(3_000);
      const alive = () => (window as TabWindow).minnowTab !== undefined;
      expect(await page.evaluate(alive).catch(() => false), "the page is still there").toBe(true);
      await page.unroute(ownPage);
      await page.evaluate(() => {
        Object.defineProperty(navigator, "onLine", { configurable: true, get: () => true });
        dispatchEvent(new Event("online"));
      });
      await app.answers("old", incompatible);
      expect(app.reloads("old")).toBe(1);
      await app.audit("new", [current, incompatible]);
    });
  });

  test(`${store}: a tab that got the old build again reloads once more when no newer tab is left`, async ({
    context,
  }) => {
    test.setTimeout(60_000);
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      app.site.stale.set("old", current);
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      await expect.poll(() => app.reloads("old")).toBe(1);
      await app.refused("old", "protocol");
      const closed = Date.now();
      await app.close("new");
      await app.answersAfter(["old"], closed);
      const back = app.site.of("old", "answer").find(({ t }) => t > closed)?.t ?? Infinity;
      expect(back - closed, "time without the database after the close").toBeLessThan(5_000);
      // A looping page reloads every few hundred milliseconds.
      await app.answersAfter(["old"], back + 3_000);
      expect(app.reloads("old")).toBe(2);
      // Each newer tab that comes and goes within the minute costs it one more reload at most.
      const again = await app.open("again", { work: "write" });
      await app.answers("again", incompatible);
      await app.refused("old", "protocol");
      await again.waitForTimeout(3_000);
      expect(app.reloads("old"), "reloads while the newer tab is open").toBe(2);
      const closedAgain = Date.now();
      await app.close("again");
      await app.answersAfter(["old"], closedAgain + 3_000);
      expect(app.reloads("old")).toBe(3);
      await app.audit("old", [current, incompatible]);
    });
  });

  test(`${store}: a form in prompt mode keeps its text, and no write ends without an outcome`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const page = await app.open("old", { work: "write", whenSuperseded: "prompt" });
      await app.answers("old", current);
      await page.evaluate(() => {
        document.body.append(document.createElement("textarea"));
      });
      const form = page.locator("textarea");
      await form.fill("typed before");
      app.site.stale.set("old", current);
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      await app.refused("old", "protocol");
      await form.press("End");
      await form.pressSequentially(" and after");
      await app.close("new");
      // Longer than a page in "reload" mode takes to come back once the newer tab has closed.
      await page.waitForTimeout(5_000);
      expect(app.reloads("old"), "the page never reloads by itself").toBe(0);
      expect(await form.inputValue()).toBe("typed before and after");
      expect(app.site.of("old", "superseded")).toMatchObject([{ reloading: false }]);
      await page.evaluate(() => (window as TabWindow).minnowTab?.stop());
      await expect
        .poll(() => app.unsettled("old"), {
          message: "every write was stored or failed with an error",
        })
        .toEqual([]);
      expect(app.uncertain("old"), "each failed write says that it was not stored").toEqual([]);
      const reloaded = Date.now();
      await page.reload();
      await app.answersAfter(["old"], reloaded);
      await app.audit("old", [current, incompatible]);
    });
  });
}
