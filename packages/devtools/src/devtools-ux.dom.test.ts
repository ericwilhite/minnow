// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";
// The panel loads these on first use. Loaded here, so the waits below time the panel and not the
// module transform, which alone passed their second on a busy CI runner.
import "@minnowdb/core/snapshots";
import "./statements.js";
import { createDevtools } from "./devtools.js";
import { messageOf } from "./errors.js";
import { createSnapshotActions } from "./panel/snapshot.js";
import { sortRows } from "./results/sort.js";
import type { ConfirmLayer, ConfirmRequest } from "./confirm.js";
import type {
  DevtoolsCatalogDescription,
  DevtoolsExplainDescription,
  DevtoolsIntegrityReport,
  DevtoolsMemoryStats,
  DevtoolsResult,
  DevtoolsReindexReport,
  DevtoolsStorageStats,
  DevtoolsClient,
} from "./target.js";

function makeNativeResult(
  command: string,
  columns: ReadonlyArray<{ name: string; sqlType: string; nullable?: boolean }>,
  rows: Array<Record<string, unknown>>,
  affectedRows: number | null = null,
): DevtoolsResult {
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
  target: DevtoolsClient;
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

  const target: DevtoolsClient = {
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

  it("refuses corrupt snapshots before confirmation and does not abort an in-flight restore on destroy", async () => {
    const asked: ConfirmRequest[] = [];
    const confirm: ConfirmLayer = {
      node: document.createElement("div"),
      ask: async (request) => {
        asked.push(request);
        return true;
      },
      dismiss: () => undefined,
    };
    let importSignal: AbortSignal | undefined;
    let resolveImport: (() => void) | undefined;
    const importSnapshot = vi.fn(
      (_bytes: Uint8Array, options?: { readonly signal?: AbortSignal }) => {
        importSignal = options?.signal;
        return new Promise<void>((resolve) => {
          resolveImport = resolve;
        });
      },
    );
    const snapshotTarget = {
      listTables: async () => [],
      query: async () => ({ columns: [], columnDomains: [], rows: [] }),
      explain: async () => "",
      execute: async () => ({
        kind: "rows" as const,
        result: { columns: [], columnDomains: [], rows: [] },
      }),
      exportSnapshot: async () => new Uint8Array(),
      importSnapshot,
    };
    const actions = createSnapshotActions({
      target: snapshotTarget,
      confirm,
      write: true,
      onRestored: () => undefined,
    });
    const host = document.createElement("div");
    host.append(...actions.nodes);
    document.body.append(host);

    // 1. Corrupt bytes must fail before confirmation (no fabricated summary).
    const picker = host.querySelector<HTMLInputElement>("input.snap-file");
    if (picker === null) throw new Error("Missing file picker");
    const corrupt = new File([Uint8Array.of(0x4d, 0x4e, 0x53, 0x4e, 0, 0, 0, 0)], "bad.minnow");
    Object.defineProperty(picker, "files", { configurable: true, value: [corrupt] });
    picker.dispatchEvent(new Event("change"));
    await vi.waitFor(() => {
      expect(host.querySelector(".snap-status")?.textContent).toMatch(/Truncated|Invalid/i);
    });
    expect(asked).toHaveLength(0);
    expect(importSnapshot).not.toHaveBeenCalled();

    // 2. Valid 1.0 portable snapshot (matching core's snapshot1 framing: catalogBegin=1, catalogPart=2, footer=255)
    // shows real footer facts and survives destroy() mid-import.
    const crcTable = Uint32Array.from({ length: 256 }, (_, n) => {
      let v = n;
      for (let b = 0; b < 8; b += 1) v = (v >>> 1) ^ ((v & 1) === 0 ? 0 : 0xedb88320);
      return v >>> 0;
    });
    const crc32 = (bytes: Uint8Array): number => {
      let v = 0xffffffff;
      for (const byte of bytes) v = (v >>> 8) ^ (crcTable[(v ^ byte) & 255] ?? 0);
      return (v ^ 0xffffffff) >>> 0;
    };
    const catPartFrameSize = 48; // 40 header + 4 payload + 4 crc
    const archive = new Uint8Array(64 + 48 + catPartFrameSize + 128);
    const hv = new DataView(archive.buffer, 0, 64);
    hv.setUint32(0, 0x4e534e4d, true);
    hv.setUint16(4, 1, true);
    hv.setUint32(8, 64, true);
    hv.setUint32(12, 1, true);
    archive.fill(0xab, 16, 32);
    hv.setUint32(32, 77, true);
    hv.setUint32(60, crc32(archive.subarray(0, 60)), true);

    // Frame 0: catalogBegin (kind=1, ordinal=0, objectId=1, partIndex=0, payload=0)
    const fv1 = new DataView(archive.buffer, 64, 48);
    fv1.setUint32(0, 0x46534e4d, true);
    archive[68] = 1;
    fv1.setUint32(16, 1, true);
    fv1.setUint32(36, crc32(archive.subarray(64, 100)), true);
    fv1.setUint32(40, crc32(archive.subarray(64, 104)), true);

    // Frame 1: catalogPart (kind=2, ordinal=1, objectId=1, partIndex=1, payload=4)
    const fv2 = new DataView(archive.buffer, 112, catPartFrameSize);
    fv2.setUint32(0, 0x46534e4d, true);
    archive[116] = 2;
    fv2.setUint32(8, 1, true); // ordinal = 1
    fv2.setUint32(16, 1, true); // objectId = 1
    fv2.setUint32(24, 1, true); // partIndex = 1
    fv2.setUint32(28, 4, true); // payloadBytes = 4
    fv2.setUint32(36, crc32(archive.subarray(112, 148)), true);
    fv2.setUint32(40, 0x01020304, true);
    fv2.setUint32(44, crc32(archive.subarray(112, 156)), true);

    // Frame 3: footer (kind=255, ordinal=3, objectId=2, partIndex=0, payload=80)
    const footerAt = 64 + 48 + catPartFrameSize;
    const fEnd = new DataView(archive.buffer, footerAt, 128);
    fEnd.setUint32(0, 0x46534e4d, true);
    archive[footerAt + 4] = 255;
    fEnd.setUint32(8, 3, true); // ordinal === frames (3)
    fEnd.setUint32(16, 2, true); // objectId === objects + 1 (2)
    fEnd.setUint32(28, 80, true);
    fEnd.setUint32(36, crc32(archive.subarray(footerAt, footerAt + 36)), true);
    archive.fill(0xab, footerAt + 40, footerAt + 56);
    fEnd.setUint32(40 + 16, 77, true);
    fEnd.setUint32(40 + 32, 3, true); // frames = 3
    fEnd.setUint32(40 + 40, 1, true); // objects = 1
    fEnd.setUint32(40 + 48, 3, true); // tableCount = 3
    fEnd.setUint32(40 + 56, 42, true); // rowCount = 42
    fEnd.setUint32(120, crc32(archive.subarray(footerAt, footerAt + 120)), true);

    const validFile = new File([archive], "snap.minnow");
    Object.defineProperty(picker, "files", { configurable: true, value: [validFile] });
    picker.dispatchEvent(new Event("change"));
    await vi.waitFor(() => {
      expect(importSnapshot).toHaveBeenCalledTimes(1);
    });
    expect(asked[0]?.facts).toEqual(
      expect.arrayContaining([
        ["tables", "3"],
        ["rows", "42"],
        ["LSN", "77"],
      ]),
    );
    // Unmounting while restore is in flight must not abort the write.
    actions.destroy();
    expect(importSignal).toBeUndefined();
    resolveImport?.();
  });

  it("sorts NaN values consistently after finite numbers", () => {
    const rows = [
      { n: Number.NaN },
      { n: 2 },
      { n: Number.NEGATIVE_INFINITY },
      { n: 1 },
      { n: Number.NaN },
    ];
    const asc = sortRows(rows, { column: "n", direction: "asc" }).map((r) => r.n);
    expect(asc.slice(0, 3)).toEqual([Number.NEGATIVE_INFINITY, 1, 2]);
    expect(Number.isNaN(asc[3])).toBe(true);
    expect(Number.isNaN(asc[4])).toBe(true);
    const desc = sortRows(rows, { column: "n", direction: "desc" }).map((r) => r.n);
    expect(Number.isNaN(desc[0])).toBe(true);
    expect(Number.isNaN(desc[1])).toBe(true);
    expect(desc.slice(2)).toEqual([2, 1, Number.NEGATIVE_INFINITY]);
  });

  it("P3-16 & double-mount: sets isOpen=false on destroy() and cleans up prior mount on same root", () => {
    const { target } = makeNativeStub();
    const host = document.createElement("div");
    document.body.append(host);
    const root = host.attachShadow({ mode: "open" });

    const first = createDevtools(root, target, { mode: "inline" });
    expect(first.isOpen).toBe(true);
    first.destroy();
    expect(first.isOpen).toBe(false);

    // Mounting twice on the same shadow root cleans up the first panel rather than stacking two.
    const a = createDevtools(root, target, { mode: "inline" });
    expect(a.isOpen).toBe(true);
    const b = createDevtools(root, target, { mode: "inline" });
    expect(a.isOpen).toBe(false);
    expect(b.isOpen).toBe(true);
    expect(root.querySelectorAll(".panel")).toHaveLength(1);
    b.destroy();
    expect(b.isOpen).toBe(false);
    host.remove();
  });

  it("keeps restore status successful when onRestored() throws synchronously", async () => {
    const crcTable = Uint32Array.from({ length: 256 }, (_, n) => {
      let v = n;
      for (let b = 0; b < 8; b += 1) v = (v >>> 1) ^ ((v & 1) === 0 ? 0 : 0xedb88320);
      return v >>> 0;
    });
    const crc32 = (bytes: Uint8Array): number => {
      let v = 0xffffffff;
      for (const byte of bytes) v = (v >>> 8) ^ (crcTable[(v ^ byte) & 255] ?? 0);
      return (v ^ 0xffffffff) >>> 0;
    };
    const catPartFrameSize = 48;
    const archive = new Uint8Array(64 + 48 + catPartFrameSize + 128);
    const hv = new DataView(archive.buffer, 0, 64);
    hv.setUint32(0, 0x4e534e4d, true);
    hv.setUint16(4, 1, true);
    hv.setUint32(8, 64, true);
    hv.setUint32(12, 1, true);
    archive.fill(0xab, 16, 32);
    hv.setUint32(32, 77, true);
    hv.setUint32(60, crc32(archive.subarray(0, 60)), true);
    const fv1 = new DataView(archive.buffer, 64, 48);
    fv1.setUint32(0, 0x46534e4d, true);
    archive[68] = 1;
    fv1.setUint32(16, 1, true);
    fv1.setUint32(36, crc32(archive.subarray(64, 100)), true);
    fv1.setUint32(40, crc32(archive.subarray(64, 104)), true);
    const fv2 = new DataView(archive.buffer, 112, catPartFrameSize);
    fv2.setUint32(0, 0x46534e4d, true);
    archive[116] = 2;
    fv2.setUint32(8, 1, true);
    fv2.setUint32(16, 1, true);
    fv2.setUint32(24, 1, true);
    fv2.setUint32(28, 4, true);
    fv2.setUint32(36, crc32(archive.subarray(112, 148)), true);
    fv2.setUint32(40, 0x01020304, true);
    fv2.setUint32(44, crc32(archive.subarray(112, 156)), true);
    const footerAt = 64 + 48 + catPartFrameSize;
    const fEnd = new DataView(archive.buffer, footerAt, 128);
    fEnd.setUint32(0, 0x46534e4d, true);
    archive[footerAt + 4] = 255;
    fEnd.setUint32(8, 3, true);
    fEnd.setUint32(16, 2, true);
    fEnd.setUint32(28, 80, true);
    fEnd.setUint32(36, crc32(archive.subarray(footerAt, footerAt + 36)), true);
    archive.fill(0xab, footerAt + 40, footerAt + 56);
    fEnd.setUint32(40 + 16, 77, true);
    fEnd.setUint32(40 + 32, 3, true);
    fEnd.setUint32(40 + 40, 1, true);
    fEnd.setUint32(40 + 48, 1, true);
    fEnd.setUint32(40 + 56, 5, true);
    fEnd.setUint32(120, crc32(archive.subarray(footerAt, footerAt + 120)), true);

    const { target } = makeNativeStub();
    const importSnapshot = vi.fn(async () => undefined);
    const snapshotTarget: DevtoolsClient = {
      ...target,
      exportSnapshot: async () => archive,
      importSnapshot,
    };
    const onRestored = vi.fn(() => {
      throw new Error("host reopen failed synchronously");
    });

    const host = document.createElement("div");
    document.body.append(host);
    const root = host.attachShadow({ mode: "open" });
    const handle = createDevtools(root, snapshotTarget, {
      mode: "inline",
      onRestored,
      storageKey: `ux-restore-${crypto.randomUUID()}`,
    });

    try {
      const picker = root.querySelector<HTMLInputElement>("input.snap-file");
      if (picker === null) throw new Error("Missing file picker");
      const file = new File([archive], "snap.minnow");
      Object.defineProperty(picker, "files", { configurable: true, value: [file] });
      picker.dispatchEvent(new Event("change"));

      // Confirm the restore dialog.
      await vi.waitFor(() => {
        const buttons = [...root.querySelectorAll<HTMLButtonElement>("button")];
        const confirmBtn = buttons.find((btn) => btn.textContent === "Restore database");
        expect(confirmBtn).toBeDefined();
        confirmBtn?.click();
      });

      await vi.waitFor(() => {
        expect(importSnapshot).toHaveBeenCalledTimes(1);
        expect(onRestored).toHaveBeenCalledTimes(1);
      });
      await new Promise((resolve) => setTimeout(resolve, 10));

      const status = root.querySelector<HTMLElement>(".snap-status");
      expect(status?.textContent).toMatch(/^restored /);
      expect(status?.className).toContain("ok");
      expect(status?.className).not.toContain("warn");
    } finally {
      handle.destroy();
      host.remove();
    }
  });
});
