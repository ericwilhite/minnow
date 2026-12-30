import { requireWorkerOpfs, test } from "./fixtures.js";

for (const store of ["indexeddb", "opfs"] as const) {
  test(`maintains exact live snapshots through a real ${store} worker`, async ({ page }) => {
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto("/packages/core/browser/live/");
    await page.locator("#ready").filter({ hasText: "Live-query tests ready" }).waitFor();
    if (store === "opfs") await requireWorkerOpfs(page);
    const result = await page.evaluate(async (storeKind) => {
      const target = window as typeof window & {
        runLiveCorrectness(
          kind: "indexeddb" | "opfs",
        ): Promise<{ checked: number; deliveries: number }>;
      };
      return target.runLiveCorrectness(storeKind);
    }, store);
    test.expect(result.checked).toBe(5);
    test.expect(result.deliveries).toBeGreaterThanOrEqual(5);
    test.expect(errors).toEqual([]);
  });
}
