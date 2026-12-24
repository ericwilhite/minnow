// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConfirmLayer, ConfirmRequest } from "../confirm.js";
import { el } from "../dom.js";
import type {
  DevtoolsIntegrityReport,
  DevtoolsMemoryStats,
  DevtoolsReindexReport,
  DevtoolsStorageStats,
} from "../target.js";
import {
  createStorageView,
  describeStat,
  isStorageTarget,
  type StorageTarget,
} from "./storage-view.js";

function sampleMemory(overrides: Partial<DevtoolsMemoryStats> = {}): DevtoolsMemoryStats {
  return {
    usedBytes: 24 * 1024 * 1024,
    capBytes: 64 * 1024 * 1024,
    peakBytes: 32 * 1024 * 1024,
    reserveBytes: 4 * 1024 * 1024,
    permanentBytes: 2 * 1024 * 1024,
    loanedBytes: 1024 * 1024,
    waitingRequests: 0,
    waitingBytes: 0,
    retainedBytes: 512 * 1024,
    cacheResidentBytes: 8 * 1024 * 1024,
    memtableBytes: 6 * 1024 * 1024,
    frozenMemtableBytes: 2 * 1024 * 1024,
    borrowedChunkBytes: 64 * 1024,
    queues: {
      loans: 0,
      reads: 2,
      holders: 1,
      session: 0,
      admissions: 0,
      turnstile: 0,
    },
    ...overrides,
  };
}

function sampleStorage(overrides: Partial<DevtoolsStorageStats> = {}): DevtoolsStorageStats {
  return {
    appliedLsn: 105,
    durableLsn: 102,
    logBytes: 4096,
    memtableBytes: 6 * 1024 * 1024,
    frozenMemtables: 1,
    frozenMemtableBytes: 2 * 1024 * 1024,
    borrowedChunkBytes: 0,
    repointedReaders: 2,
    repointPins: 3,
    levelZeroRuns: 4,
    garbageBytes: 128 * 1024,
    pins: 2,
    oldestPin: { label: "query:orders", ageMs: 2450 },
    backpressure: true,
    retainedBytes: 512 * 1024,
    cacheResidentBytes: 8 * 1024 * 1024,
    ...overrides,
  };
}

function makeTarget(overrides: Partial<StorageTarget> = {}): StorageTarget {
  return {
    listTables: async () => [],
    query: async () => ({ columns: [], columnDomains: [], rows: [] }),
    explain: async () => "",
    execute: async () => ({ kind: "rows", result: { columns: [], columnDomains: [], rows: [] } }),
    ...overrides,
  };
}

function makeConfirm(answer: boolean): { confirm: ConfirmLayer; asked: ConfirmRequest[] } {
  const asked: ConfirmRequest[] = [];
  return {
    asked,
    confirm: {
      node: el("div"),
      ask: async (request) => {
        asked.push(request);
        return answer;
      },
      dismiss: () => undefined,
    },
  };
}

function buttonByText(root: HTMLElement, text: string): HTMLButtonElement {
  const found = [...root.querySelectorAll("button")].find((button) => button.textContent === text);
  if (found === undefined) throw new Error(`missing button: ${text}`);
  return found;
}

afterEach(() => {
  document.body.replaceChildren();
});

describe("isStorageTarget", () => {
  it("recognizes targets exposing any 0.x or 1.0 diagnostic method", () => {
    expect(isStorageTarget(makeTarget())).toBe(false);
    expect(isStorageTarget(makeTarget({ memoryStats: async () => sampleMemory() }))).toBe(true);
    expect(isStorageTarget(makeTarget({ storageStats: async () => sampleStorage() }))).toBe(true);
    expect(
      isStorageTarget(
        makeTarget({
          checkIntegrityNative: async () => ({
            ok: true,
            storageOk: true,
            storageError: null,
            invalidIndexes: [],
            corruptIndexes: [],
            issues: [],
            checkedTables: 0,
            checkedIndexes: 0,
          }),
        }),
      ),
    ).toBe(true);
    expect(
      isStorageTarget(
        makeTarget({
          reindex: async () => ({ rebuilt: [], stillInvalid: [], changedTableIds: [] }),
        }),
      ),
    ).toBe(true);
  });
});

describe("Storage & Diagnostics view", () => {
  it("renders memoryStats progress bar, breakdown, queue depths, and 1.0 storageStats", async () => {
    const checkIntegrity = vi.fn(async () => ({
      ok: true,
      storageOk: true,
      storageError: null,
      invalidIndexes: [],
      corruptIndexes: [],
      issues: [],
      checkedTables: 1,
      checkedIndexes: 1,
    }));
    const target = makeTarget({
      memoryStats: async () => sampleMemory({ waitingRequests: 3, waitingBytes: 2048 }),
      storageStats: async () => sampleStorage(),
      checkIntegrityNative: checkIntegrity,
    });
    const view = createStorageView(target);
    document.body.append(view.node);

    await view.refresh();

    // Never auto-runs checkIntegrity on tab open / refresh!
    expect(checkIntegrity).not.toHaveBeenCalled();

    const meter = view.node.querySelector<HTMLElement>('[role="progressbar"]');
    expect(meter).not.toBeNull();
    expect(meter?.getAttribute("aria-valuenow")).toBe(String(24 * 1024 * 1024));
    expect(meter?.getAttribute("aria-valuemax")).toBe(String(64 * 1024 * 1024));
    expect(meter?.querySelector<HTMLElement>(".diag-meter-fill")?.style.width).toBe("37.5%");
    expect(meter?.querySelector<HTMLElement>(".diag-meter-peak")?.style.left).toBe("50.0%");

    const text = view.node.textContent;
    expect(text).toContain("38% · 24 MB / 64 MB");
    expect(text).toContain("3 waiting · 2.0 KB");
    expect(text).toContain("reads");
    expect(text).toContain("105 / 102 (3 pending)");
    expect(text).toContain("query:orders (2.5s)");
    expect(text).toContain("active");
    expect(text).toContain("128 KB");
    expect(view.node.querySelectorAll(".diag-queue.active")).toHaveLength(2);
    view.destroy();
  });

  it("runs checkIntegrity on explicit click with verifyIndexes toggle and surfaces issues", async () => {
    const report: DevtoolsIntegrityReport = {
      ok: false,
      storageOk: true,
      storageError: null,
      checkedTables: 3,
      checkedIndexes: 5,
      invalidIndexes: [{ table: "orders", index: "idx_orders_note", tableId: 1, indexId: 7 }],
      corruptIndexes: [
        {
          table: "orders",
          index: "idx_orders_date",
          tableId: 1,
          indexId: 8,
          missingEntries: 2,
          orphanEntries: null,
        },
      ],
      issues: ["index orders.idx_orders_note is invalid", "index orders.idx_orders_date mismatch"],
    };
    const checkIntegrity = vi.fn(async () => report);
    const target = makeTarget({
      checkIntegrityNative: checkIntegrity,
    });
    const view = createStorageView(target);
    document.body.append(view.node);

    const checkbox = view.node.querySelector<HTMLInputElement>('input[type="checkbox"]');
    expect(checkbox?.checked).toBe(true);
    if (checkbox !== null) checkbox.checked = false;

    buttonByText(view.node, "Check Integrity").click();
    await vi.waitFor(() => {
      expect(checkIntegrity).toHaveBeenCalledTimes(1);
    });
    expect(checkIntegrity).toHaveBeenCalledWith(expect.objectContaining({ verifyIndexes: false }));

    const text = view.node.textContent;
    expect(text).toContain("FAIL · Issues found");
    expect(text).toContain("orders.idx_orders_note");
    expect(text).toContain("orders.idx_orders_date");
    expect(text).toContain("missing: 2 · orphan: aborted");
    expect(text).toContain("index orders.idx_orders_note is invalid");
    view.destroy();
  });

  it.each([
    { storageChecked: false, pill: "PASS · Storage not audited", row: "not run: storage is full" },
    { storageChecked: true, pill: "PASS · Healthy", row: "storage auditok" },
    // A database of an earlier build does not say.
    { storageChecked: undefined, pill: "PASS · Healthy", row: "storage auditok" },
  ])("shows whether the storage audit ran: $storageChecked", async (row) => {
    const { storageChecked } = row;
    const report: DevtoolsIntegrityReport = {
      ok: true,
      storageOk: true,
      ...(storageChecked === undefined ? {} : { storageChecked }),
      storageError: null,
      checkedTables: 1,
      checkedIndexes: 0,
      invalidIndexes: [],
      corruptIndexes: [],
      issues: [],
    };
    const view = createStorageView(
      makeTarget({ checkIntegrityNative: () => Promise.resolve(report) }),
    );
    document.body.append(view.node);
    buttonByText(view.node, "Check Integrity").click();
    await vi.waitFor(() => {
      expect(view.node.textContent).toContain(row.pill);
    });
    expect(view.node.textContent).toContain(row.row);
    view.destroy();
  });

  it("gates reindex by write permission and requires confirmation before rebuilding", async () => {
    const reindexResult: DevtoolsReindexReport = {
      rebuilt: [{ table: "orders", index: "idx_orders_note", tableId: 1, indexId: 9 }],
      stillInvalid: [],
      changedTableIds: [1],
    };
    const reindex = vi.fn(async () => reindexResult);
    const checkIntegrity = vi.fn(async (): Promise<DevtoolsIntegrityReport> => ({
      ok: false,
      storageOk: true,
      storageError: null,
      checkedTables: 1,
      checkedIndexes: 1,
      invalidIndexes: [{ table: "orders", index: "idx_orders_note", tableId: 1, indexId: 7 }],
      corruptIndexes: [],
      issues: ["invalid index"],
    }));

    // 1. Read-only mode disables reindex actions and never calls target.reindex()
    const readOnlyView = createStorageView(
      makeTarget({
        checkIntegrityNative: checkIntegrity,
        reindex,
      }),
      { write: false },
    );
    document.body.append(readOnlyView.node);
    const disabledAll = buttonByText(readOnlyView.node, "Reindex all");
    expect(disabledAll.disabled).toBe(true);
    disabledAll.click();
    expect(reindex).not.toHaveBeenCalled();

    buttonByText(readOnlyView.node, "Check Integrity").click();
    await vi.waitFor(() => {
      expect(readOnlyView.node.textContent).toContain("orders.idx_orders_note");
    });
    const perIndexReadOnly = buttonByText(readOnlyView.node, "Reindex");
    expect(perIndexReadOnly.disabled).toBe(true);
    readOnlyView.destroy();
    document.body.replaceChildren();

    // 2. Write enabled + declined confirmation -> does not call reindex
    const declined = makeConfirm(false);
    const declinedView = createStorageView(makeTarget({ reindex }), {
      confirm: declined.confirm,
      write: true,
    });
    document.body.append(declinedView.node);
    buttonByText(declinedView.node, "Reindex all").click();
    await vi.waitFor(() => {
      expect(declined.asked).toHaveLength(1);
      expect(declinedView.node.querySelector(".statusbar")?.textContent).toBe("reindex cancelled");
    });
    expect(reindex).not.toHaveBeenCalled();
    declinedView.destroy();
    document.body.replaceChildren();

    // 3. Write enabled + confirmed per-index rebuild -> calls reindex(table, index) + onCatalogChange
    const confirmed = makeConfirm(true);
    const onCatalogChange = vi.fn(async () => undefined);
    const writeView = createStorageView(
      makeTarget({
        checkIntegrityNative: checkIntegrity,
        reindex,
      }),
      { confirm: confirmed.confirm, write: true, onCatalogChange },
    );
    document.body.append(writeView.node);
    buttonByText(writeView.node, "Check Integrity").click();
    await vi.waitFor(() => {
      expect(writeView.node.textContent).toContain("orders.idx_orders_note");
    });
    buttonByText(writeView.node, "Reindex").click();
    await vi.waitFor(() => {
      expect(reindex).toHaveBeenCalledWith("orders", "idx_orders_note");
    });
    expect(confirmed.asked[0]?.title).toBe("Reindex orders.idx_orders_note");
    expect(writeView.node.textContent).toContain("1 rebuilt");
    expect(onCatalogChange).toHaveBeenCalledTimes(1);
    writeView.destroy();
  });

  it("prevents Check Integrity from cancelling an in-flight reindex and prevents double confirmation prompts", async () => {
    let resolveConfirm: ((ok: boolean) => void) | undefined;
    let askCount = 0;
    const confirm: ConfirmLayer = {
      node: el("div"),
      ask: () => {
        askCount += 1;
        return new Promise<boolean>((resolve) => {
          resolveConfirm = resolve;
        });
      },
      dismiss: () => undefined,
    };
    let resolveReindex: ((report: DevtoolsReindexReport) => void) | undefined;
    const reindex = vi.fn(
      () =>
        new Promise<DevtoolsReindexReport>((resolve) => {
          resolveReindex = resolve;
        }),
    );
    const checkIntegrity = vi.fn(async (): Promise<DevtoolsIntegrityReport> => ({
      ok: true,
      storageOk: true,
      storageError: null,
      invalidIndexes: [],
      corruptIndexes: [],
      issues: [],
      checkedTables: 1,
      checkedIndexes: 1,
    }));
    const onCatalogChange = vi.fn(async () => undefined);
    const view = createStorageView(makeTarget({ checkIntegrityNative: checkIntegrity, reindex }), {
      confirm,
      write: true,
      onCatalogChange,
    });
    document.body.append(view.node);

    const reindexBtn = buttonByText(view.node, "Reindex all");
    const checkBtn = buttonByText(view.node, "Check Integrity");

    // Double-click while confirmation dialog is open -> only one dialog, Check Integrity disabled.
    reindexBtn.click();
    reindexBtn.click();
    expect(askCount).toBe(1);
    expect(reindexBtn.disabled).toBe(true);
    expect(checkBtn.disabled).toBe(true);

    // Approve confirmation; while reindex runs, Check Integrity stays disabled and cannot abort it.
    resolveConfirm?.(true);
    await vi.waitFor(() => {
      expect(reindex).toHaveBeenCalledTimes(1);
    });
    expect(checkBtn.disabled).toBe(true);
    checkBtn.click();
    expect(checkIntegrity).not.toHaveBeenCalled();

    // Finish reindex -> result renders, onCatalogChange runs, buttons re-enable.
    resolveReindex?.({
      rebuilt: [{ table: "orders", index: "idx_orders_note", tableId: 1, indexId: 3 }],
      stillInvalid: [],
      changedTableIds: [1],
    });
    await vi.waitFor(() => {
      expect(view.node.textContent).toContain("1 rebuilt");
      expect(onCatalogChange).toHaveBeenCalledTimes(1);
      expect(checkBtn.disabled).toBe(false);
      expect(reindexBtn.disabled).toBe(false);
    });
    view.destroy();
  });

  it("formats camelCase Ms keys as durations without misformatting words ending in ms, and guards capBytes=0 ARIA", async () => {
    expect(describeStat("items", 42)).toBe("42");
    expect(describeStat("streams", 7)).toBe("7");
    expect(describeStat("ageMs", 42)).toBe("42ms");

    const view = createStorageView(
      makeTarget({
        memoryStats: async () => ({ ...sampleMemory(), capBytes: 0, usedBytes: 0 }),
      }),
    );
    await view.refresh();
    const meter = view.node.querySelector('[role="progressbar"]');
    expect(meter?.getAttribute("aria-valuemax")).toBe("1");
    expect(meter?.getAttribute("aria-valuenow")).toBe("0");
    view.destroy();
  });

  it("aborts in-flight diagnostic calls on destroy without mutating detached DOM", async () => {
    let seenSignal: AbortSignal | undefined;
    let resolveStats: ((value: DevtoolsMemoryStats) => void) | undefined;
    const view = createStorageView(
      makeTarget({
        memoryStats: (options) => {
          seenSignal = options?.signal;
          return new Promise<DevtoolsMemoryStats>((resolve) => {
            resolveStats = resolve;
          });
        },
      }),
    );
    const pending = view.refresh();
    expect(seenSignal?.aborted).toBe(false);
    view.destroy();
    expect(seenSignal?.aborted).toBe(true);
    resolveStats?.(sampleMemory());
    await pending;
    expect(view.node.querySelector('[role="progressbar"]')).toBeNull();
  });
});
