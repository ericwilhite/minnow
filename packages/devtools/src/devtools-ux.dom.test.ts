// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";
import { createDevtools } from "./devtools.js";
import { messageOf } from "./errors.js";
import type {
  DevtoolsCatalogDescription,
  DevtoolsExplainDescription,
  DevtoolsIntegrityReport,
  DevtoolsMemoryStats,
  DevtoolsNativeResult,
  DevtoolsReindexReport,
  DevtoolsStorageStats,
  NativeDevtoolsAttachable,
} from "./target.js";

function makeNativeResult(
  command: string,
  columns: ReadonlyArray<{ name: string; sqlType: string; nullable?: boolean }>,
  rows: Array<Record<string, unknown>>,
  affectedRows: number | null = null,
): DevtoolsNativeResult {
  return {
    command,
    columns: columns.map((column) => ({
      name: column.name,
      sqlType: column.sqlType,
      nullable: column.nullable ?? false,
    })),
    rowCount: rows.length,
    affectedRows,
    rows: () => rows,
  };
}

function makeNativeStub(): {
  target: NativeDevtoolsAttachable;
  explain: ReturnType<typeof vi.fn>;
  checkIntegrity: ReturnType<typeof vi.fn>;
  reindex: ReturnType<typeof vi.fn>;
} {
  const catalog: DevtoolsCatalogDescription = {
    version: 1,
    catalogVersion: 3,
    tables: [
      {
        id: 1,
        name: "orders",
        schemaVersion: 1,
        managed: false,
        primaryKey: 1,
        columns: [
          {
            id: 1,
            name: "id",
            sqlType: "integer",
            typeId: null,
            autoIncrement: false,
            nullable: false,
            defaultSql: null,
            generatedSql: null,
            identity: null,
            enumValues: null,
          },
          {
            id: 2,
            name: "total",
            sqlType: "numeric(10,2)",
            typeId: null,
            autoIncrement: false,
            nullable: false,
            defaultSql: null,
            generatedSql: null,
            identity: null,
            enumValues: null,
          },
        ],
        indexes: [
          {
            id: 1,
            name: "orders_pkey",
            columnIds: [1],
            directions: ["asc"],
            unique: true,
            kind: "ordered",
            role: "primary",
            state: "ready",
          },
          {
            id: 2,
            name: "idx_orders_total",
            columnIds: [2],
            directions: ["desc"],
            unique: false,
            kind: "ordered",
            role: "secondary",
            state: "invalid",
          },
        ],
        checks: [],
        foreignKeys: [],
      },
    ],
    views: [],
    triggers: [],
  };

  const explanation: DevtoolsExplainDescription = {
    version: 1,
    catalogVersion: 3,
    command: "SELECT",
    kind: "query",
    text: "Scan(orders)\n  -> Project(id, total)",
    parameters: ["$1: integer"],
    columns: [
      { name: "id", sqlType: "integer", nullable: false },
      { name: "total", sqlType: "numeric(10,2)", nullable: false },
    ],
  };

  const memory: DevtoolsMemoryStats = {
    usedBytes: 10 * 1024 * 1024,
    capBytes: 64 * 1024 * 1024,
    peakBytes: 16 * 1024 * 1024,
    reserveBytes: 1024 * 1024,
    permanentBytes: 512 * 1024,
    loanedBytes: 0,
    waitingRequests: 0,
    waitingBytes: 0,
    retainedBytes: 256 * 1024,
    cacheResidentBytes: 4 * 1024 * 1024,
    memtableBytes: 2 * 1024 * 1024,
    frozenMemtableBytes: 0,
    borrowedChunkBytes: 0,
    queues: { loans: 0, reads: 0, holders: 0, session: 0, admissions: 0, turnstile: 0 },
  };

  const storage: DevtoolsStorageStats = {
    appliedLsn: 10,
    durableLsn: 10,
    logBytes: 2048,
    memtableBytes: 2 * 1024 * 1024,
    frozenMemtables: 0,
    frozenMemtableBytes: 0,
    borrowedChunkBytes: 0,
    repointedReaders: 0,
    repointPins: 0,
    levelZeroRuns: 1,
    garbageBytes: 0,
    pins: 0,
    oldestPin: null,
    backpressure: false,
  };

  const integrity: DevtoolsIntegrityReport = {
    ok: true,
    storageOk: true,
    storageError: null,
    invalidIndexes: [],
    corruptIndexes: [],
    issues: [],
    checkedTables: 1,
    checkedIndexes: 2,
  };

  const reindexReport: DevtoolsReindexReport = {
    rebuilt: [{ table: "orders", index: "idx_orders_total", tableId: 1, indexId: 3 }],
    stillInvalid: [],
    changedTableIds: [1],
  };

  const explain = vi.fn(async () => explanation);
  const checkIntegrity = vi.fn(async () => integrity);
  const reindex = vi.fn(async () => reindexReport);

  const target: NativeDevtoolsAttachable = {
    describeCatalog: async () => catalog,
    query: async (sql) => {
      if (/COUNT\(\*\)/i.test(sql)) {
        return makeNativeResult(
          "SELECT",
          [{ name: "row_count", sqlType: "bigint" }],
          [{ row_count: 1 }],
        );
      }
      return makeNativeResult(
        "SELECT",
        [
          { name: "id", sqlType: "integer" },
          { name: "total", sqlType: "numeric(10,2)" },
        ],
        [{ id: 1, total: "42.50" }],
      );
    },
    execute: async () => makeNativeResult("INSERT", [], [], 1),
    explain,
    memoryStats: async () => memory,
    storageStats: async () => storage,
    checkIntegrity,
    reindex,
    ready: async () => undefined,
  };

  return { target, explain, checkIntegrity, reindex };
}

afterEach(() => {
  document.body.replaceChildren();
  vi.restoreAllMocks();
});

describe("1.0 typed errors", () => {
  it("surfaces sqlState and code on 1.0 errors while leaving plain errors unchanged", () => {
    expect(messageOf(new Error("syntax error"))).toBe("syntax error");
    const err = Object.assign(new Error("cannot reindex primary key"), {
      code: "MINNOW_DEPENDENT_INDEX",
      sqlState: "2BP01",
    });
    expect(messageOf(err)).toBe("[2BP01 · MINNOW_DEPENDENT_INDEX] cannot reindex primary key");
    const codeOnly = Object.assign(new Error("closed"), { code: "MINNOW_CLIENT_CLOSED" });
    expect(messageOf(codeOnly)).toBe("[MINNOW_CLIENT_CLOSED] closed");
  });
});

describe("1.0 explain viewer, ARIA roles, Escape handling, and destroy teardown", () => {
  it("renders 1.0 ExplainDescription metadata and plan text with proper tabpanel ARIA", async () => {
    const { target, explain } = makeNativeStub();
    const host = document.createElement("div");
    const root = host.attachShadow({ mode: "open" });
    document.body.append(host);
    const handle = createDevtools(root, target, {
      mode: "inline",
      initialQuery: "SELECT id, total FROM orders",
      storageKey: `ux-${crypto.randomUUID()}`,
    });

    // Main tablist and sub-tablist ARIA
    const mainTablist = root.querySelector('[role="tablist"][aria-label="Devtools views"]');
    expect(mainTablist).not.toBeNull();
    const resultTablist = root.querySelector('[role="tablist"][aria-label="Query results"]');
    expect(resultTablist).not.toBeNull();
    const rowsPanel = root.querySelector('#mdt-result-rows[role="tabpanel"]');
    expect(rowsPanel).not.toBeNull();

    const planTab = root.querySelector<HTMLButtonElement>("#mdt-subtab-plan");
    planTab?.click();
    const planMeta = root.querySelector<HTMLElement>(".plan-meta");
    await vi.waitFor(() => {
      expect(explain).toHaveBeenCalledWith("SELECT id, total FROM orders");
      expect(planMeta?.hidden).toBe(false);
    });
    expect(planMeta?.textContent).toContain("SELECT · query");
    expect(planMeta?.textContent).toContain("id: integer");
    expect(planMeta?.textContent).toContain("params: $1: integer");
    expect(root.querySelector(".plan")?.textContent).toContain("Scan(orders)");

    handle.destroy();
  });

  it("closes Row Details and Filter Editor on Escape without closing a floating panel", async () => {
    const { target } = makeNativeStub();
    const host = document.createElement("div");
    const root = host.attachShadow({ mode: "open" });
    document.body.append(host);
    const handle = createDevtools(root, target, {
      mode: "launcher",
      defaultOpen: true,
      storageKey: `esc-${crypto.randomUUID()}`,
    });

    // Switch to Data tab
    const dataTab = root.querySelector<HTMLButtonElement>("#mdt-tab-data");
    dataTab?.click();
    await vi.waitFor(() => {
      expect(root.querySelector(".tnode-name")?.textContent).toBe("orders");
    });

    // Open Row Details drawer, press Escape inside it -> drawer closes, panel stays open!
    const detailBtn = root.querySelector<HTMLButtonElement>(".detail-toggle");
    detailBtn?.click();
    const detailDrawer = root.querySelector<HTMLElement>('.detail[role="complementary"]');
    expect(detailDrawer?.hidden).toBe(false);
    detailDrawer?.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }),
    );
    expect(detailDrawer?.hidden).toBe(true);
    expect(handle.isOpen).toBe(true);

    // Open Filter editor, press Escape on column <select> -> filter editor closes, panel stays open!
    const addFilterBtn = [...root.querySelectorAll("button")].find(
      (button) => button.textContent === "+ filter",
    );
    addFilterBtn?.click();
    const filterEditor = root.querySelector<HTMLElement>(".filter-editor");
    expect(filterEditor?.hidden).toBe(false);
    const colSelect = filterEditor?.querySelector("select");
    colSelect?.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }),
    );
    expect(filterEditor?.hidden).toBe(true);
    expect(handle.isOpen).toBe(true);

    handle.destroy();
  });

  it("removes window listeners and disconnects every ResizeObserver on destroy()", () => {
    const observed: number[] = [];
    let activeObservers = 0;
    const origResizeObserver = globalThis.ResizeObserver;
    class TrackingResizeObserver {
      observe(): void {
        activeObservers += 1;
        observed.push(activeObservers);
      }
      unobserve(): void {
        /* noop */
      }
      disconnect(): void {
        activeObservers = Math.max(0, activeObservers - 1);
      }
    }
    globalThis.ResizeObserver = TrackingResizeObserver;

    const addSpy = vi.spyOn(window, "addEventListener");
    const removeSpy = vi.spyOn(window, "removeEventListener");

    try {
      const { target } = makeNativeStub();
      const host = document.createElement("div");
      const root = host.attachShadow({ mode: "open" });
      document.body.append(host);
      const handle = createDevtools(root, target, {
        mode: "launcher",
        defaultOpen: true,
        storageKey: `leak-${crypto.randomUUID()}`,
      });

      expect(activeObservers).toBeGreaterThan(0);
      handle.destroy();
      // Every ResizeObserver created by console grid and explorer grid is disconnected.
      expect(activeObservers).toBe(0);
      // Window listeners added for hotkey and resize are removed.
      const addedTypes = addSpy.mock.calls.map(([type]) => type);
      const removedTypes = removeSpy.mock.calls.map(([type]) => type);
      expect(addedTypes).toContain("keydown");
      expect(addedTypes).toContain("resize");
      expect(removedTypes).toContain("keydown");
      expect(removedTypes).toContain("resize");
      // Second destroy is a safe no-op.
      handle.destroy();
    } finally {
      globalThis.ResizeObserver = origResizeObserver;
    }
  });
});
