import { expect, firefox, webkit } from "@playwright/test";
import { requireWorkerOpfs, test } from "./fixtures.js";

test("an aborted native store-choice transaction cannot authorize opening a database", async ({
  page,
}) => {
  await page.goto("/packages/core/browser/");
  const result = await page.evaluate(async () => {
    const url = "/packages/core/browser/auto-choice.ts";
    return (
      (await import(url)) as typeof import("../browser/auto-choice.js")
    ).abortChoiceAfterRequestSuccess();
  });
  expect(result).toEqual({
    requestSucceeded: true,
    transactionAborted: true,
    opened: false,
    errorName: "AbortError",
  });
});

test("auto store prefers OPFS where OPFS is available", async ({ page }) => {
  await page.goto("/packages/core/browser/");
  await requireWorkerOpfs(page);
  const result = await page.evaluate(async () => {
    const url = "/packages/core/browser/auto-choice.ts";
    return (
      (await import(url)) as typeof import("../browser/auto-choice.js")
    ).openAutoStoreThroughWorker();
  });
  expect(result).toEqual({
    storeKind: "opfs",
    rows: [{ id: 1, label: "ok" }],
  });
});

test("auto store falls back to IndexedDB in Firefox private windows and ephemeral WebKit sessions", async ({
  browserName,
}, info) => {
  test.skip(browserName === "chromium", "Chromium incognito keeps OPFS");
  const browser =
    browserName === "firefox"
      ? await firefox.launch({ firefoxUserPrefs: { "browser.privatebrowsing.autostart": true } })
      : await webkit.launch();
  try {
    const context = await browser.newContext({ baseURL: info.project.use.baseURL ?? "" });
    const page = await context.newPage();
    await page.goto("/packages/core/browser/");
    const result = await page.evaluate(async () => {
      const url = "/packages/core/browser/auto-choice.ts";
      return (
        (await import(url)) as typeof import("../browser/auto-choice.js")
      ).openAutoStoreThroughWorker();
    });
    expect(result).toEqual({
      storeKind: "indexeddb",
      rows: [{ id: 1, label: "ok" }],
    });
  } finally {
    await browser.close();
  }
});
