/**
 * Several tabs of one app across a deploy, in real browsers over real storage, with builds that
 * differ in code and file URLs: this repository's build, the same build under other URLs, and
 * later releases of it (its built modules with a version number raised).
 *
 * Authority: /docs/engine/workers, "A tab that is too old". An older tab goes on, or finishes what
 * it accepted and reloads once, or only reports in "prompt" mode; no acknowledged row is lost or
 * stored twice.
 */
import { expect, type Page } from "@playwright/test";
import { DURABLE_READER_VERSION } from "../dist/next/durable-format.js";
import { test } from "./fixtures.js";
import { withApp, type TabWindow } from "./upgrade-tabs-app.js";
import {
  bundle,
  LATER_ENGINE,
  OTHER_PROTOCOL,
  type Build,
  type Later,
} from "./upgrade-tabs-site.js";

const NOW = DURABLE_READER_VERSION;
const LATER = NOW + 1;
const is = (name: string) => new RegExp(String.raw`\b${name}\s*=\s*${String(NOW)}\b`, "u");
/** A later release with the next stored format, which still opens this one; nothing converts. */
const LATER_FORMAT: readonly Later[] = [
  {
    module: String.raw`next/durable-format\.js$`,
    replace: [
      [is("DURABLE_READER_VERSION"), `DURABLE_READER_VERSION=${String(LATER)}`],
      [is("DURABLE_WRITER_VERSION"), `DURABLE_WRITER_VERSION=${String(LATER)}`],
      [
        /\brequireNativeReaderProfile\(DURABLE_READER_VERSION/gu,
        `requireNativeReaderProfile(${String(NOW)}`,
      ],
      [
        /\brequireNativeWriterProfile\(DURABLE_WRITER_VERSION/gu,
        `requireNativeWriterProfile(${String(NOW)}`,
      ],
      [/values:\s*\[DURABLE_READER_VERSION\]/gu, `values:[${String(NOW)},DURABLE_READER_VERSION]`],
      [/values:\s*\[DURABLE_WRITER_VERSION\]/gu, `values:[${String(NOW)},DURABLE_WRITER_VERSION]`],
    ],
  },
  {
    module: String.raw`storage/owner-identity\.js$`,
    replace: [
      [
        /\bOLDEST_SUPPORTED_READER_VERSION\s*=\s*\w+/u,
        `OLDEST_SUPPORTED_READER_VERSION=${String(NOW)}`,
      ],
      [
        /\bOLDEST_SUPPORTED_WRITER_VERSION\s*=\s*\w+/u,
        `OLDEST_SUPPORTED_WRITER_VERSION=${String(NOW)}`,
      ],
    ],
  },
  {
    module: String.raw`storage/upgrade\.js$`,
    replace: [
      [
        /\basync function upgradeNativeStoreOnOpen\(/u,
        `async function upgradeNativeStoreOnOpen(input){const report={from:${String(NOW)},to:${String(LATER)},steps:[]};openReports.set(input.session,report);return report}async function unusedUpgrade(`,
      ],
    ],
  },
];
let current: Build;
let redeployed: Build;
let newer: Build;
let incompatible: Build;
let laterFormat: Build;
/** The same MinnowDB in versions 1, 2 and 3 of the app; the third works beside 2 and not beside 1. */
let app1: Build;
let app2: Build;
let app3: Build;

test.beforeAll(async () => {
  [current, redeployed, newer, incompatible, laterFormat, app1, app2, app3] = await Promise.all([
    bundle("current"),
    bundle("redeployed"),
    bundle("newer", [LATER_ENGINE]),
    bundle("incompatible", [LATER_ENGINE, OTHER_PROTOCOL]),
    bundle("later-format", [LATER_ENGINE, ...LATER_FORMAT]),
    bundle("app-1", [], { appVersion: 1 }),
    bundle("app-2", [], { appVersion: 2 }),
    bundle("app-3", [], { appVersion: 3, minAppVersion: 2 }),
  ]);
});

for (const store of ["opfs", "indexeddb"] as const) {
  test(`${store}: a redeploy with other file URLs shares the database without a reload`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      app.site.deploy(redeployed);
      app.site.removed.add(current);
      await app.open("new", { work: "write" });
      await app.answers("new", redeployed);
      expect(app.reloads("old")).toBe(0);
      await app.audit("new", [current, redeployed]);
    });
  });

  test(`${store}: a newer engine hosts while its tab is open, and the older tabs go on`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", current);
      await app.open("other", { work: "transaction", transactionMs: 100 });
      await app.answers("other", current);
      app.site.deploy(newer);
      await app.open("new", { work: "write" });
      expect(await app.answers("new", newer)).toBeLessThan(5_000);
      expect(app.hosts()).toEqual([current.id, newer.id]);
      await app.answersAfter(["old", "other"], Date.now());
      const closed = Date.now();
      await app.close("new");
      await app.answersAfter(["old", "other"], closed + 500);
      expect(app.hosts()).toEqual([current.id, newer.id, current.id]);
      expect([app.reloads("old"), app.reloads("other")]).toEqual([0, 0]);
      expect(app.site.of("old", "superseded")).toEqual([]);
      await app.audit("old", [current, newer]);
    });
  });

  // WebKit without its commit 900818e2cd (August 2026) ends the page processes of the other tabs
  // here if they use a SharedWorker: the closed tab's process ran it, and the open request keeps
  // WebKit counting the worker's ports as that process's when it starts the worker elsewhere.
  test(`${store}: closing the first of three tabs with a request open restarts no other tab`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("first", { work: "write", lastRequest: true });
      await app.answers("first", current);
      const others = ["second", "third"];
      for (const tab of others) {
        await app.open(tab, { work: "write" });
        await app.answers(tab, current);
      }
      const closed = Date.now();
      await app.close("first");
      await expect.poll(() => app.site.unanswered).toBe(1);
      // A page that is started again loads within half a second and then answers as before, so
      // the check waits for later answers and compares the pages that gave them.
      await app.answersAfter(others, closed + 2_000);
      const pages = others.map(
        (tab) => new Set(app.site.of(tab, "answer").map(({ load }) => load)),
      );
      expect(
        pages.map(({ size }) => size),
        "pages that answered in the second and third tab",
      ).toEqual([1, 1]);
      await app.audit("third", [current]);
    });
  });

  test(`${store}: an incompatible later release takes over; three old tabs reload once each`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const tabs = ["owner", "transactions", "writer"];
      await app.open("owner", { work: "write" });
      await app.answers("owner", current);
      await app.open("transactions", { work: "transaction", transactionMs: 1_000 });
      await app.open("writer", { work: "write" });
      for (const tab of tabs) await app.answers(tab, current);
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      for (const tab of tabs) {
        await app.answers(tab, incompatible);
        expect(app.unsettled(tab), `${tab} heard of each of its writes before it reloaded`).toEqual(
          [],
        );
        expect(app.site.of(tab, "superseded")).toMatchObject([{ reloading: true }]);
      }
      await app.answersAfter([...tabs, "new"], Date.now() + 1_000);
      expect(tabs.map((tab) => app.reloads(tab))).toEqual([1, 1, 1]);
      await app.audit("new", [current, incompatible]);
    });
  });

  test(`${store}: a stale cache that keeps serving a too old 1.x build makes no reload loop`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const tabs = ["owner", "other"];
      for (const tab of tabs) {
        await app.open(tab, { work: "write" });
        await app.answers(tab, current);
        app.site.stale.set(tab, current);
      }
      app.site.deploy(incompatible);
      const page = await app.open("new", { work: "write" });
      for (const tab of tabs)
        await expect.poll(() => app.reloads(tab), { timeout: 10_000 }).toBeGreaterThan(0);
      // Long enough for several rounds: a looping page reloads every few hundred milliseconds.
      await page.waitForTimeout(3_000);
      expect(
        tabs.map((tab) => app.reloads(tab)),
        "reloads of each old tab",
      ).toEqual([1, 1]);
      await app.answers("new", incompatible);
      for (const tab of tabs) {
        await app.refused(tab, "protocol");
        expect(app.site.of(tab, "superseded")).toMatchObject([
          { reloading: true },
          { reloading: false },
        ]);
      }
      await app.audit("new", [current, incompatible]);
    });
  });

  test(`${store}: old tabs share a newer stored format until they must host it, then reload once`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const tabs = ["owner", "other"];
      for (const tab of tabs) {
        await app.open(tab, { work: "write" });
        await app.answers(tab, current);
      }
      app.site.deploy(laterFormat);
      await app.open("new", { work: "write" });
      await app.answers("new", laterFormat);
      await app.answersAfter(tabs, Date.now());
      expect(tabs.map((tab) => app.reloads(tab))).toEqual([0, 0]);
      app.site.stale.set("other", current);
      await app.close("new");
      await app.answers("owner", laterFormat);
      // The stale tab may start the old build again and find the newer one hosting: both are fine.
      // If it is refused, it reloads at once, and again after 1 s (engine/workers.mdx).
      await app.answersAfter(["owner"], Date.now() + 2_000);
      expect(app.reloads("owner")).toBe(1);
      expect(app.reloads("other")).toBeLessThanOrEqual(2);
      expect(app.unsettled("owner")).toEqual([]);
      await app.audit("owner", [current, laterFormat]);
    });
  });

  test(`${store}: a form open in prompt mode is told of a later release and never reloads`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("old", { whenSuperseded: "prompt" });
      await app.answers("old", current);
      app.site.deploy(incompatible);
      await app.open("new", { work: "write" });
      await app.answers("new", incompatible);
      await expect
        .poll(() => app.site.of("old", "superseded"))
        .toMatchObject([{ reloading: false }]);
      await app.refused("old", "protocol");
      expect(app.reloads("old")).toBe(0);
    });
  });

  for (const owner of ["below", "allowed"] as const)
    test(`${store}: a tab below minAppVersion reloads once, one at it goes on; the ${owner} one hosts`, async ({
      context,
    }) => {
      await withApp(context, store, app1, async (app) => {
        const builds = { below: app1, allowed: app2 };
        const tabs =
          owner === "below" ? (["below", "allowed"] as const) : (["allowed", "below"] as const);
        for (const tab of tabs) {
          app.site.deploy(builds[tab]);
          await app.open(tab, { work: "write" });
          await app.answers(tab, builds[tab]);
        }
        app.site.deploy(app1);
        // Its transaction is open most of the time, so also when the new version comes.
        await app.open("transaction", { work: "transaction", transactionMs: 1_000 });
        await app.answers("transaction", app1);
        app.site.deploy(app3);
        await app.open("new", { work: "write" });
        await app.answers("new", app3);
        for (const tab of ["below", "transaction"]) {
          await app.answers(tab, app3);
          expect(app.unsettled(tab), `${tab} heard of each of its writes`).toEqual([]);
          expect(app.uncertain(tab), `${tab} knows what was not written`).toEqual([]);
          expect(app.site.of(tab, "superseded")).toMatchObject([{ reloading: true }]);
        }
        await app.answersAfter(["below", "allowed", "transaction", "new"], Date.now() + 1_000);
        expect(["below", "allowed", "transaction"].map((tab) => app.reloads(tab))).toEqual([
          1, 0, 1,
        ]);
        expect(app.site.of("allowed", "superseded")).toEqual([]);
        await app.audit("allowed", [app1, app2, app3]);
      });
    });

  test(`${store}: a tab below minAppVersion ends in SupersededError in prompt mode or from a stale cache`, async ({
    context,
  }) => {
    await withApp(context, store, app1, async (app) => {
      await app.open("prompt", { work: "write", whenSuperseded: "prompt" });
      await app.open("stale", { work: "write" });
      for (const tab of ["prompt", "stale"]) await app.answers(tab, app1);
      app.site.stale.set("stale", app1);
      app.site.deploy(app3);
      const page = await app.open("new", { work: "write" });
      await app.answers("new", app3);
      await page.waitForTimeout(3_000);
      expect(["prompt", "stale"].map((tab) => app.reloads(tab))).toEqual([0, 1]);
      for (const tab of ["prompt", "stale"]) await app.refused(tab, "appVersion");
      expect(app.site.of("prompt", "superseded")).toMatchObject([{ reloading: false }]);
      expect(app.site.of("stale", "superseded")).toMatchObject([
        { reloading: true },
        { reloading: false },
      ]);
      await app.audit("new", [app1, app3]);
    });
  });

  // `useSyncExternalStore` calls `subscribe`: if that throws, React removes the page's whole tree,
  // and with it the form that prompt mode is for.
  test(`${store}: a live query opened in a superseded tab shows the error and does not throw`, async ({
    context,
  }) => {
    await withApp(context, store, app1, async (app) => {
      const page = await app.open("old", { whenSuperseded: "prompt" });
      await app.answers("old", app1);
      const openLive = () => page.evaluate(() => (window as TabWindow).minnowTab?.openLive());
      expect(await openLive()).toBe("ready");
      app.site.deploy(app3);
      await app.open("new");
      await app.refused("old", "appVersion");
      expect(await openLive()).toBe("shows SupersededError");
    });
  });

  test(`${store}: a live query opened after an import replaced the database shows it and does not throw`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      const pages = [await app.open("importer"), await app.open("beside")];
      await app.answers("importer", current);
      await app.answers("beside", current);
      const openLive = (page: Page) =>
        page.evaluate(() => (window as TabWindow).minnowTab?.openLive());
      for (const page of pages) expect(await openLive(page)).toBe("ready");
      await pages[0]?.evaluate(() => (window as TabWindow).minnowTab?.replace());
      await expect
        .poll(() => app.site.of("beside", "error").at(-1)?.name)
        .toBe("DatabaseReplacedError");
      for (const page of pages) expect(await openLive(page)).toBe("shows DatabaseReplacedError");
    });
  });
}

// The page of an older tab can do nothing with `DatabaseReplacedError`: a new client of the same old
// version is refused as well. Only a reload helps, and `SupersededError` says so.
const BUSY_MS = 5_000;
for (const [store, how] of [
  ["memory", "that starts empty"],
  ["opfs", "that a snapshot replaced"],
  ["indexeddb", "that a snapshot replaced"],
] as const)
  for (const [reason, next] of [
    ["appVersion", () => app3],
    ["protocol", () => incompatible],
  ] as const)
    test(`${store}: older tabs are superseded (${reason}) by an owner of a database ${how}`, async ({
      context,
    }) => {
      await withApp(context, store, app1, async (app) => {
        await app.open("host");
        await app.answers("host", app1);
        const late = [
          await app.open("reload"),
          await app.open("prompt", { whenSuperseded: "prompt" }),
        ];
        for (const tab of ["reload", "prompt"]) await app.answers(tab, app1);
        const busySince = Date.now();
        // Two tabs that are busy until the database is another one: they meet its owner only then.
        for (const page of store === "memory" ? [] : late)
          await page.evaluate((ms) => {
            setTimeout(() => {
              for (const end = Date.now() + ms; Date.now() < end;);
            }, 0);
          }, BUSY_MS);
        app.site.deploy(next());
        const page = await app.open("new");
        await app.answers("new", next());
        if (store !== "memory") {
          await page.evaluate(() => (window as TabWindow).minnowTab?.replace(true));
          const took = Date.now() - busySince;
          test.info().annotations.push({ type: "replaced after, ms", description: String(took) });
          expect(took, "the busy tabs were still busy").toBeLessThan(BUSY_MS);
        }
        await app.answers("reload", next(), 15_000);
        await app.refused("prompt", reason);
        // Only as the old version: a tab that reloaded in time hears of the import as any other does.
        for (const tab of ["host", "reload", "prompt"]) {
          const told = app.site
            .of(tab, "error", app1.id)
            .map((error) => `${String(error.name)} (${String(error.reason)})`);
          test.info().annotations.push({
            type: `told to ${tab}`,
            description: JSON.stringify([...new Set(told)]),
          });
          expect(told.filter((name) => name.startsWith("DatabaseReplacedError"))).toEqual([]);
          expect(app.reloads(tab)).toBe(tab === "prompt" ? 0 : 1);
        }
      });
    });
