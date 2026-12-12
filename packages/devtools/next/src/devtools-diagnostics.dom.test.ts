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

  it("downloads and restores a real 1.0 exportSnapshot() archive through the panel controls", async () => {
    const srcLocks = new SimLocks();
    const dstLocks = new SimLocks();
    const dstBackend = new MemoryBackend({ locks: dstLocks });
    const src = await MinnowDatabase.open({
      backend: new MemoryBackend({ locks: srcLocks }),
      memoryLimitBytes: 64 << 20,
    });
    const dst = await MinnowDatabase.open({
      backend: dstBackend,
      memoryLimitBytes: 64 << 20,
    });
    let reopened: MinnowDatabase | undefined;
    const host1 = document.createElement("div");
    const root1 = host1.attachShadow({ mode: "open" });
    document.body.append(host1);
    let h1: ReturnType<typeof createDevtools> | undefined;
    let h2: ReturnType<typeof createDevtools> | undefined;
    let capturedBlob: Blob | null = null;
    const createUrlSpy = vi
      .spyOn(URL, "createObjectURL")
      .mockImplementation((blob: Blob | MediaSource) => {
        capturedBlob = blob instanceof Blob ? blob : null;
        return "blob:test-snapshot";
      });
    const revokeUrlSpy = vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => undefined);
    try {
      await src.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT NOT NULL)");
      await src.execute("INSERT INTO notes (id, body) VALUES (1, 'hello'), (2, 'world')");

      // 1. Download via panel button must read real 1.0 snapshot summary without error.
      h1 = createDevtools(root1, src, {
        mode: "inline",
        storageKey: `native-snap-src-${crypto.randomUUID()}`,
      });
      await vi.waitFor(() => {
        expect(root1.querySelector('button[aria-label="Download the database"]')).not.toBeNull();
      });
      root1.querySelector<HTMLButtonElement>('button[aria-label="Download the database"]')?.click();
      await vi.waitFor(() => {
        expect(capturedBlob).not.toBeNull();
      });
      const status1 = root1.querySelector(".snap-status")?.textContent ?? "";
      expect(status1).not.toMatch(/Invalid|Truncated|failed/i);
      const bytes = new Uint8Array(await (capturedBlob as unknown as Blob).arrayBuffer());
      expect(bytes.byteLength).toBeGreaterThan(200);
      h1.destroy();
      h1 = undefined;
      host1.remove();

      // 2. Restore that exact archive into an empty 1.0 database through the panel file picker.
      const host2 = document.createElement("div");
      const root2 = host2.attachShadow({ mode: "open" });
      document.body.append(host2);
      h2 = createDevtools(root2, dst, {
        mode: "inline",
        storageKey: `native-snap-dst-${crypto.randomUUID()}`,
      });
      await vi.waitFor(() => {
        expect(root2.querySelector<HTMLInputElement>("input.snap-file")).not.toBeNull();
      });
      const picker = root2.querySelector<HTMLInputElement>("input.snap-file");
      if (picker === null) throw new Error("Missing snapshot file picker");
      const file = new File([bytes], "real-1.0.minnow");
      Object.defineProperty(picker, "files", { configurable: true, value: [file] });
      picker.dispatchEvent(new Event("change"));

      await vi.waitFor(() => {
        expect(root2.querySelector<HTMLElement>(".scrim")?.hidden).toBe(false);
      });
      const confirmText = root2.querySelector(".scrim")?.textContent ?? "";
      expect(confirmText).toContain("Restore this database from a snapshot");
      expect(confirmText).toContain("1"); // tableCount = 1
      expect(confirmText).toContain("2"); // rowCount = 2
      buttonByText(root2, "Restore database").click();

      await vi.waitFor(() => {
        expect(root2.querySelector(".snap-status")?.textContent).toMatch(/^restored\b/i);
      });
      h2.destroy();
      h2 = undefined;
      host2.remove();
      await dst.close();

      // Reopen on the same backend and confirm the restored rows are intact.
      reopened = await MinnowDatabase.open({
        backend: dstBackend,
        memoryLimitBytes: 64 << 20,
      });
      const res = await reopened.query("SELECT id, body FROM notes ORDER BY id");
      expect(res.rows()).toEqual([
        { id: 1, body: "hello" },
        { id: 2, body: "world" },
      ]);
    } finally {
      createUrlSpy.mockRestore();
      revokeUrlSpy.mockRestore();
      h1?.destroy();
      h2?.destroy();
      await reopened?.close();
      await src.close();
      await dst.close();
      expect(await srcLocks.query()).toEqual([]);
      expect(await dstLocks.query()).toEqual([]);
    }
  });

  it("preserves exact TIMESTAMP/TIMESTAMPTZ microseconds and treats unchanged BIGINT cells as no-ops", async () => {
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
      await db.execute(
        "CREATE TABLE events (id INT PRIMARY KEY, big BIGINT NOT NULL, ts TIMESTAMP NOT NULL, tz TIMESTAMPTZ NOT NULL)",
      );
      await db.execute("INSERT INTO events (id, big, ts, tz) VALUES ($1, $2, $3, $4)", [
        1,
        9007199254740993n,
        "2026-03-03T00:00:00.123456",
        "2026-03-03T00:00:00.123456Z",
      ]);

      handle = createDevtools(root, db, {
        mode: "inline",
        storageKey: `native-ts-${crypto.randomUUID()}`,
      });
      await vi.waitFor(() => {
        expect(root.querySelector(".tnode-name")?.textContent).toBe("events");
      });

      // Click table to open Explorer
      root.querySelector<HTMLElement>(".tnode")?.click();
      await vi.waitFor(() => {
        expect(root.querySelector(".explorer-main .grid")?.textContent).toContain(
          "2026-03-03T00:00:00.123456",
        );
      });

      const cells = Array.from(root.querySelectorAll<HTMLElement>(".explorer-main .cell"));
      const bigCell = cells.find((c) => c.textContent === "9007199254740993");
      const tsCell = cells.find((c) => c.textContent === "2026-03-03T00:00:00.123456");
      const tzCell = cells.find((c) => c.textContent === "2026-03-03T00:00:00.123456Z");
      expect(bigCell).toBeDefined();
      expect(tsCell).toBeDefined();
      expect(tzCell).toBeDefined();

      // Committing unchanged BIGINT cell must NOT trigger a confirmation dialog or write.
      bigCell?.dispatchEvent(new MouseEvent("dblclick", { bubbles: true }));
      const bigInput = root.querySelector<HTMLInputElement>(".explorer-main .cell-input");
      expect(bigInput?.value).toBe("9007199254740993");
      bigInput?.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
      expect(root.querySelector<HTMLElement>(".scrim")?.hidden).toBe(true);

      // Committing unchanged TIMESTAMP cell must NOT shift or trigger a confirmation dialog.
      tsCell?.dispatchEvent(new MouseEvent("dblclick", { bubbles: true }));
      const tsInput = root.querySelector<HTMLInputElement>(".explorer-main .cell-input");
      expect(tsInput?.value).toBe("2026-03-03T00:00:00.123456");
      tsInput?.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
      expect(root.querySelector<HTMLElement>(".scrim")?.hidden).toBe(true);

      // Editing TIMESTAMP to a new microsecond value writes the exact string with zero TZ shift.
      tsCell?.dispatchEvent(new MouseEvent("dblclick", { bubbles: true }));
      const tsInput2 = root.querySelector<HTMLInputElement>(".explorer-main .cell-input");
      if (!tsInput2) throw new Error("Missing timestamp editor");
      tsInput2.value = "2026-03-03T00:00:00.654321";
      tsInput2.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
      await vi.waitFor(() => {
        expect(root.querySelector<HTMLElement>(".scrim")?.hidden).toBe(false);
      });
      buttonByText(root, "Update row").click();
      await vi.waitFor(async () => {
        const res = await db.query("SELECT ts, tz FROM events WHERE id = 1");
        expect(res.rows()).toEqual([
          { ts: "2026-03-03T00:00:00.654321", tz: "2026-03-03T00:00:00.123456Z" },
        ]);
      });

      handle.destroy();
      handle = undefined;
    } finally {
      handle?.destroy();
      await db.close();
      expect(await locks.query()).toEqual([]);
    }
  });
});
