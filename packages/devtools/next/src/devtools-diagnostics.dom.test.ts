// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../../../core/dist/next/owner/database.js";
import { MemoryBackend } from "../../../core/dist/next/storage/memory-store.js";
import { SimLocks } from "../../../core/dist/next/storage/sim-disk.js";
import { createDevtools } from "../../dist/index.js";

vi.setConfig({ testTimeout: 30_000 });

afterEach(() => {
  document.body.replaceChildren();
});

function buttonByText(root: ShadowRoot, label: string): HTMLButtonElement {
  const found = Array.from(root.querySelectorAll("button")).find(
    (button) => button.textContent === label,
  );
  if (found === undefined) throw new Error(`missing button: ${label}`);
  return found;
}

describe("1.0 MinnowDatabase integration with @minnowdb/devtools", () => {
  it("attaches directly to a real 1.0 MinnowDatabase and drives catalog, query, explain, live, and diagnostics", async () => {
    const locks = new SimLocks();
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend({ locks }),
      memoryLimitBytes: 64 << 20,
    });
    const host = document.createElement("div");
    const root = host.attachShadow({ mode: "open" });
    document.body.append(host);
    let handle: ReturnType<typeof createDevtools> | undefined;
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)");
      await db.execute("CREATE INDEX idx_items_label ON items (label)");
      await db.execute("INSERT INTO items (id, label) VALUES (1, 'alpha'), (2, 'beta')");

      // Compile-time + runtime proof: real 1.0 MinnowDatabase satisfies DevtoolsAttachable as-is!
      handle = createDevtools(root, db, {
        mode: "inline",
        initialQuery: "SELECT id, label FROM items ORDER BY id",
        storageKey: `native-int-${crypto.randomUUID()}`,
      });

      // 1. Catalog loads via describeCatalog()
      await vi.waitFor(() => {
        expect(root.querySelector(".tnode-name")?.textContent).toBe("items");
      });

      // 2. Query tab runs 1.0 SQL and renders rows
      buttonByText(root, "Run").click();
      await vi.waitFor(() => {
        expect(root.querySelector(".console-main > .statusbar")?.textContent).toContain("2 rows");
      });
      expect(root.querySelector(".grid")?.getAttribute("aria-rowcount")).toBe("3");

      // 3. Plan tab renders 1.0 ExplainDescription
      root.querySelector<HTMLButtonElement>("#mdt-subtab-plan")?.click();
      await vi.waitFor(() => {
        expect(root.querySelector<HTMLElement>(".plan-meta")?.hidden).toBe(false);
      });
      expect(root.querySelector(".plan-meta")?.textContent).toContain("SELECT");
      expect(root.querySelector(".plan")?.textContent).toContain("logical operators");
      expect(root.querySelector(".plan")?.textContent).toContain("scan #");

      // 4. Live query toggle subscribes through 1.0 liveQuery()
      root.querySelector<HTMLButtonElement>("#mdt-subtab-rows")?.click();
      const liveBtn = buttonByText(root, "Live");
      expect(liveBtn.hidden).toBe(false);
      liveBtn.click();
      await db.execute("INSERT INTO items (id, label) VALUES (3, 'gamma')");
      await vi.waitFor(() => {
        expect(root.querySelector(".grid")?.getAttribute("aria-rowcount")).toBe("4");
      });

      // 5. Storage & Diagnostics tab surfaces live memoryStats() and storageStats()
      const checkSpy = vi.spyOn(db, "checkIntegrity");
      root.querySelector<HTMLButtonElement>("#mdt-tab-storage")?.click();
      await vi.waitFor(() => {
        expect(root.querySelector('[role="progressbar"]')).not.toBeNull();
      });
      const storageText = root.querySelector(".storage")?.textContent ?? "";
      expect(storageText).toContain("64 MB");
      expect(storageText).toContain("applied / durable LSN");
      expect(storageText).toContain("backpressure");
      // Never auto-runs checkIntegrity!
      expect(checkSpy).not.toHaveBeenCalled();

      // 6. Explicit Check Integrity button runs checkIntegrity({ verifyIndexes: true })
      buttonByText(root, "Check Integrity").click();
      await vi.waitFor(() => {
        expect(root.querySelector(".storage")?.textContent).toContain("PASS · Healthy");
      });
      expect(checkSpy).toHaveBeenCalledTimes(1);
      expect(checkSpy).toHaveBeenCalledWith(expect.objectContaining({ verifyIndexes: true }));

      // 7. Reindex button asks confirmation, then runs real db.reindex()
      buttonByText(root, "Reindex all").click();
      await vi.waitFor(() => {
        expect(root.querySelector<HTMLElement>(".scrim")?.hidden).toBe(false);
      });
      buttonByText(root, "Rebuild indexes").click();
      await vi.waitFor(() => {
        expect(root.querySelector(".storage")?.textContent).toContain("Reindex result");
      });
      expect(root.querySelector(".storage")?.textContent).toContain("1 rebuilt");
      expect(root.querySelector(".storage")?.textContent).toContain("items.idx_items_label");

      handle.destroy();
      handle = undefined;
    } finally {
      handle?.destroy();
      await db.close();
      expect(await locks.query()).toEqual([]);
    }
  });
});
