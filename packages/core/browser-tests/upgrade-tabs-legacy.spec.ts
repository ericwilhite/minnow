/**
 * Tabs of an app still on 0.20.1, the published package, beside the first tab on 1.0, in real
 * browsers over real storage.
 *
 * Authority: the changelog's 0.19.0 section and /docs/reference/versioning. An old tab lets go when
 * asked and reloads once, or only reports in "prompt" mode; 1.0 never changes 0.x data unless the
 * app deletes it; no acknowledged row is lost or stored twice.
 */
import { expect } from "@playwright/test";
import { test } from "./fixtures.js";
import { withApp } from "./upgrade-tabs-app.js";
import { bundle, bundleOld, type Build } from "./upgrade-tabs-site.js";

let old: Build;
let current: Build;

test.beforeAll(async () => {
  [old, current] = await Promise.all([bundleOld("0.20.1"), bundle("current")]);
});

for (const store of ["opfs", "indexeddb"] as const) {
  test(`${store}: an old 0.20.1 tab that writes lets go when asked, and reloads once`, async ({
    context,
  }) => {
    await withApp(context, store, old, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", old);
      app.site.deploy(current);
      await app.open("new", { work: "write", legacy: "ask" });
      // The old build itself waits up to 3 s for a quiet moment.
      expect(await app.answers("new", current)).toBeLessThan(5_000);
      await app.answers("old", current);
      expect(app.reloads("old")).toBe(1);
      expect(app.site.of("old", "superseded")).toMatchObject([{ reloading: true }]);
      await app.audit("new", [current]);
    });
  });

  test(`${store}: a 0.20.1 tab in prompt mode is told and never reloads`, async ({ context }) => {
    await withApp(context, store, old, async (app) => {
      await app.open("old", { whenSuperseded: "prompt" });
      await app.answers("old", old);
      app.site.deploy(current);
      await app.open("new", { work: "write", legacy: "ask" });
      await app.answers("new", current);
      await expect
        .poll(() => app.site.of("old", "superseded"))
        .toMatchObject([{ reloading: false }]);
      expect(app.reloads("old")).toBe(0);
    });
  });

  test(`${store}: "refuse" ends at once and leaves the open 0.20.1 tab and its rows alone`, async ({
    context,
  }) => {
    await withApp(context, store, old, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", old);
      app.site.deploy(current);
      await app.open("new", { legacy: "refuse" });
      await expect
        .poll(() => app.site.of("new", "error").map(({ name }) => name))
        .toContain("LegacyDatabaseInUseError");
      const refused = app.site.of("new", "error")[0];
      expect((refused?.t ?? 0) - (app.site.of("new", "load")[0]?.t ?? 0)).toBeLessThan(2_000);
      expect(app.site.of("old", "superseded")).toEqual([]);
      expect(app.reloads("old")).toBe(0);
      await app.audit("old", [old]);
    });
  });

  test(`${store}: 1.0 refuses 0.x data and leaves it and its open tab alone`, async ({
    context,
  }) => {
    await withApp(context, store, old, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", old);
      app.site.deploy(current);
      await app.open("new", { legacy: "keep" });
      await expect
        .poll(() => app.site.of("new", "error").at(-1)?.name, { timeout: 10_000 })
        .toBe("LegacyDataError");
      await app.answersAfter(["old"], Date.now());
      expect(app.reloads("old")).toBe(0);
      expect(app.site.of("old", "superseded")).toEqual([]);
      await app.audit("old", [old]);
    });
  });

  test(`${store}: a 0.x store and its open tab beside a 1.0 database do not stop 1.0`, async ({
    context,
  }) => {
    await withApp(context, store, current, async (app) => {
      await app.open("first", { work: "write" });
      await app.answers("first", current);
      app.site.deploy(old);
      await app.open("old", { work: "write" });
      await app.answers("old", old);
      await app.close("first");
      app.site.deploy(current);
      await app.open("new", { work: "write", legacy: "keep" });
      await app.answers("new", current);
      await app.answersAfter(["old"], Date.now());
      expect(app.reloads("old")).toBe(0);
      await app.audit("new", [current]);
    });
  });

  test(`${store}: a stale cache that keeps serving 0.20.1 makes no reload loop`, async ({
    context,
  }) => {
    await withApp(context, store, old, async (app) => {
      await app.open("old", { work: "write" });
      await app.answers("old", old);
      app.site.stale.set("old", old);
      app.site.deploy(current);
      await app.open("new", { work: "write", legacy: "ask" });
      await app.answers("new", current);
      const opened = app.site.of("new", "open")[0]?.t ?? 0;
      // Long enough for several rounds: a looping page reloads every few hundred milliseconds.
      await app.context.pages()[0]?.waitForTimeout(3_000);
      expect(app.reloads("old")).toBeLessThanOrEqual(1);
      const late = app.site.of("old", "ack").filter(({ t }) => t > opened);
      expect(late, "no row goes to a 0.x store that nobody reads").toEqual([]);
      await app.close("new");
      await app.open("again", { work: "write", legacy: "ask" });
      await app.answers("again", current);
      await app.audit("again", [current]);
    });
  });
}
