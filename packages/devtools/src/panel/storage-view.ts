import type { ConfirmLayer } from "../confirm.js";
import { button, el } from "../dom.js";
import { messageOf } from "../errors.js";
import { formatBytes, formatCount, formatDuration } from "../format.js";
import type {
  DevtoolsCheckIntegrityOptions,
  DevtoolsIntegrityReport,
  DevtoolsMemoryStats,
  DevtoolsReindexReport,
  DevtoolsStorageStats,
  DevtoolsTarget,
} from "../target.js";

/**
 * The diagnostics reports and repair operations a database can expose. Both 0.x (`storageStats`,
 * `maintenanceStatus`) and 1.0 (`memoryStats`, `storageStats`, `checkIntegrity`, `reindex`)
 * targets qualify; a target with none of these gets no Storage tab at all.
 */
export interface StorageTarget extends DevtoolsTarget {
  memoryStats?(options?: { readonly signal?: AbortSignal }): Promise<DevtoolsMemoryStats>;
  storageStats?(options?: { readonly signal?: AbortSignal }): Promise<object>;
  maintenanceStatus?(): Promise<object> | object;
  checkIntegrity?(options?: never): Promise<object>;
  reindex?(
    tableName?: string,
    indexName?: string,
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsReindexReport>;
}

export function isStorageTarget(target: DevtoolsTarget): target is StorageTarget {
  const candidate = target as {
    memoryStats?: unknown;
    storageStats?: unknown;
    maintenanceStatus?: unknown;
    checkIntegrity?: unknown;
    reindex?: unknown;
  };
  return (
    typeof candidate.memoryStats === "function" ||
    typeof candidate.storageStats === "function" ||
    typeof candidate.maintenanceStatus === "function" ||
    typeof candidate.checkIntegrity === "function" ||
    typeof candidate.reindex === "function"
  );
}

export interface StorageViewOptions {
  confirm?: ConfirmLayer;
  /** Whether write operations like `reindex()` are permitted. Defaults to true. */
  write?: boolean;
  /** Called after `reindex()` rebuilds indexes so the schema rail refreshes index states. */
  onCatalogChange?(): Promise<void>;
}

export interface StorageView {
  node: HTMLElement;
  /** Reads memory, storage, and maintenance metrics. Never auto-runs `checkIntegrity()`. */
  refresh(): Promise<void>;
  /** Cancels in-flight diagnostic requests and prevents late DOM updates. */
  destroy(): void;
}

/** `logicalBytes` → "logical bytes"; the report's own names, read as words. */
function labelOf(key: string): string {
  return key.replace(/([a-z])([A-Z])/g, "$1 $2").toLowerCase();
}

/** A value as it reads: bytes by size, durations by scale, counts with separators, flags as yes or no. */
export function describeStat(key: string, value: unknown): string {
  if (value === null || value === undefined) return "n/a";
  if (typeof value === "boolean") return value ? "yes" : "no";
  if (typeof value === "number") {
    if (/bytes$/i.test(key)) return formatBytes(value);
    if (/ms$/i.test(key)) return formatDuration(value);
    return formatCount(value);
  }
  if (typeof value === "string") return value;
  return JSON.stringify(value);
}

/**
 * Flattens one level of nesting — `maintenance.degraded` — so a report reads as one list. The
 * reports are rendered by their own keys rather than a fixed list, so a field the engine adds
 * shows up here without a change.
 */
export function flattenStats(
  report: Record<string, unknown>,
  prefix = "",
): Array<[string, string]> {
  return Object.entries(report).flatMap(([key, value]): Array<[string, string]> => {
    const name = `${prefix}${labelOf(key)}`;
    if (typeof value === "object" && value !== null && !Array.isArray(value)) {
      return flattenStats(value as Record<string, unknown>, `${name} · `);
    }
    return [[name, describeStat(key, value)]];
  });
}

function isNativeIntegrityReport(value: unknown): value is DevtoolsIntegrityReport {
  if (typeof value !== "object" || value === null) return false;
  const record = value as Record<string, unknown>;
  return (
    typeof record.ok === "boolean" &&
    typeof record.storageOk === "boolean" &&
    typeof record.checkedTables === "number" &&
    typeof record.checkedIndexes === "number" &&
    Array.isArray(record.invalidIndexes) &&
    Array.isArray(record.corruptIndexes) &&
    Array.isArray(record.issues)
  );
}

function normalizeIntegrityReport(raw: unknown): DevtoolsIntegrityReport {
  if (isNativeIntegrityReport(raw)) return raw;
  const record = (typeof raw === "object" && raw !== null ? raw : {}) as Record<string, unknown>;
  const rawIssues = Array.isArray(record.issues) ? record.issues : [];
  const issues = rawIssues.map((item) => {
    if (typeof item === "string") return item;
    if (typeof item === "object" && item !== null) {
      const msg = (item as { message?: unknown }).message;
      const code = (item as { code?: unknown }).code;
      if (typeof msg === "string") {
        return typeof code === "string" ? `[${code}] ${msg}` : msg;
      }
    }
    return JSON.stringify(item);
  });
  const ok = typeof record.ok === "boolean" ? record.ok : issues.length === 0;
  return {
    ok,
    storageOk: ok,
    storageError: ok ? null : (issues[0] ?? "integrity issues detected"),
    invalidIndexes: [],
    corruptIndexes: [],
    issues,
    checkedTables: typeof record.checkedTables === "number" ? record.checkedTables : 0,
    checkedIndexes: typeof record.checkedIndexes === "number" ? record.checkedIndexes : 0,
  };
}
function isWritePathStats(value: unknown): value is DevtoolsStorageStats {
  if (typeof value !== "object" || value === null) return false;
  const record = value as Record<string, unknown>;
  return (
    typeof record.appliedLsn === "number" &&
    typeof record.durableLsn === "number" &&
    typeof record.logBytes === "number" &&
    typeof record.backpressure === "boolean"
  );
}

const knownWritePathKeys = new Set([
  "appliedLsn",
  "durableLsn",
  "logBytes",
  "memtableBytes",
  "frozenMemtables",
  "frozenMemtableBytes",
  "borrowedChunkBytes",
  "repointedReaders",
  "repointPins",
  "levelZeroRuns",
  "garbageBytes",
  "pins",
  "oldestPin",
  "backpressure",
  "retainedBytes",
  "cacheResidentBytes",
]);

function usageTone(ratio: number): "ok" | "warn" | "danger" {
  if (ratio >= 0.9) return "danger";
  if (ratio >= 0.75) return "warn";
  return "ok";
}

function clampPercent(value: number, total: number): number {
  if (!Number.isFinite(value) || !Number.isFinite(total) || total <= 0) return 0;
  return Math.max(0, Math.min(100, (value / total) * 100));
}

function plateRow(key: string, value: string | HTMLElement): HTMLElement {
  return el("div", { class: "plate-row" }, [
    el("span", { class: "plate-key wide", text: key }),
    typeof value === "string"
      ? el("span", { class: "plate-value", text: value })
      : el("span", { class: "plate-value" }, [value]),
  ]);
}

function renderMemorySection(stats: DevtoolsMemoryStats): HTMLElement {
  const usedPct = clampPercent(stats.usedBytes, stats.capBytes);
  const peakPct = clampPercent(stats.peakBytes, stats.capBytes);
  const tone = usageTone(stats.capBytes > 0 ? stats.usedBytes / stats.capBytes : 0);

  const fill = el("div", { class: `diag-meter-fill ${tone}` });
  fill.style.width = `${usedPct.toFixed(1)}%`;

  const meterChildren: HTMLElement[] = [fill];
  if (stats.capBytes > 0 && stats.peakBytes > 0) {
    const peak = el("div", {
      class: "diag-meter-peak",
      title: `Peak memory: ${formatBytes(stats.peakBytes)}`,
    });
    peak.style.left = `${peakPct.toFixed(1)}%`;
    meterChildren.push(peak);
  }

  const meter = el(
    "div",
    {
      class: "diag-meter",
      attrs: {
        role: "progressbar",
        "aria-label": "Memory usage",
        "aria-valuemin": "0",
        "aria-valuemax": String(stats.capBytes),
        "aria-valuenow": String(stats.usedBytes),
        "aria-valuetext": `${formatBytes(stats.usedBytes)} of ${formatBytes(stats.capBytes)} (${String(Math.round(usedPct))}%)`,
      },
    },
    meterChildren,
  );

  const waitingBadge =
    stats.waitingRequests > 0
      ? el("span", {
          class: "diag-pill warn",
          text: `${formatCount(stats.waitingRequests)} waiting · ${formatBytes(stats.waitingBytes)}`,
        })
      : el("span", { text: "0 waiting (0 B)" });

  const rows: HTMLElement[] = [
    plateRow("used / cap", `${formatBytes(stats.usedBytes)} / ${formatBytes(stats.capBytes)}`),
    plateRow("peak", formatBytes(stats.peakBytes)),
    plateRow("memtable", formatBytes(stats.memtableBytes)),
    plateRow("frozen memtable", formatBytes(stats.frozenMemtableBytes)),
    plateRow("cache resident", formatBytes(stats.cacheResidentBytes)),
    plateRow("retained metadata", formatBytes(stats.retainedBytes)),
    plateRow("loaned", formatBytes(stats.loanedBytes)),
    plateRow(
      "reserve / permanent",
      `${formatBytes(stats.reserveBytes)} / ${formatBytes(stats.permanentBytes)}`,
    ),
    plateRow("borrowed chunks", formatBytes(stats.borrowedChunkBytes)),
    plateRow("waiting", waitingBadge),
  ];

  const queueEntries = Object.entries(stats.queues);
  const queueGrid = el(
    "div",
    { class: "diag-queues", attrs: { "aria-label": "Memory queue depths" } },
    queueEntries.map(([name, depth]) =>
      el("span", { class: `diag-queue${depth > 0 ? " active" : ""}` }, [
        el("span", { class: "diag-queue-name", text: name }),
        el("span", { class: "diag-queue-val", text: formatCount(depth) }),
      ]),
    ),
  );

  return el("section", { class: "storage-section", attrs: { "aria-label": "Memory" } }, [
    el("div", { class: "diag-section-head" }, [
      el("span", { class: "index-group", text: "Memory" }),
      el("span", {
        class: `diag-pill ${tone}`,
        text: `${String(Math.round(usedPct))}% · ${formatBytes(stats.usedBytes)} / ${formatBytes(stats.capBytes)}`,
      }),
    ]),
    el("div", { class: "plate diag-memory-plate" }, [
      el("div", { class: "diag-meter-wrap" }, [meter]),
      ...rows,
      el("div", { class: "plate-row diag-queue-row" }, [
        el("span", { class: "plate-key wide", text: "queue depths" }),
        el("span", { class: "plate-value" }, [queueGrid]),
      ]),
    ]),
  ]);
}

function renderWritePathSection(stats: DevtoolsStorageStats): HTMLElement {
  const lag = Math.max(0, stats.appliedLsn - stats.durableLsn);
  const lsnText =
    lag > 0
      ? `${formatCount(stats.appliedLsn)} / ${formatCount(stats.durableLsn)} (${formatCount(lag)} pending)`
      : `${formatCount(stats.appliedLsn)} / ${formatCount(stats.durableLsn)}`;
  const oldestPinText =
    stats.oldestPin === null
      ? "none"
      : `${stats.oldestPin.label} (${formatDuration(stats.oldestPin.ageMs)})`;

  const rows: HTMLElement[] = [
    plateRow(
      "backpressure",
      el("span", {
        class: `diag-pill ${stats.backpressure ? "warn" : "ok"}`,
        text: stats.backpressure ? "active" : "normal",
      }),
    ),
    plateRow("applied / durable LSN", lsnText),
    plateRow("log bytes", formatBytes(stats.logBytes)),
    plateRow("memtable", formatBytes(stats.memtableBytes)),
    plateRow(
      "frozen memtables",
      `${formatCount(stats.frozenMemtables)} (${formatBytes(stats.frozenMemtableBytes)})`,
    ),
    plateRow("level-0 runs", formatCount(stats.levelZeroRuns)),
    plateRow("garbage", formatBytes(stats.garbageBytes)),
    plateRow("pins", formatCount(stats.pins)),
    plateRow("oldest pin", oldestPinText),
    plateRow("borrowed chunks", formatBytes(stats.borrowedChunkBytes)),
    plateRow(
      "repointed readers / pins",
      `${formatCount(stats.repointedReaders)} / ${formatCount(stats.repointPins)}`,
    ),
  ];

  if (typeof stats.retainedBytes === "number") {
    rows.push(plateRow("retained metadata", formatBytes(stats.retainedBytes)));
  }
  if (typeof stats.cacheResidentBytes === "number") {
    rows.push(plateRow("cache resident", formatBytes(stats.cacheResidentBytes)));
  }

  const extras = Object.entries(stats as unknown as Record<string, unknown>).filter(
    ([key]) => !knownWritePathKeys.has(key),
  );
  if (extras.length > 0) {
    for (const [key, value] of flattenStats(Object.fromEntries(extras))) {
      rows.push(plateRow(key, value));
    }
  }

  return el("section", { class: "storage-section", attrs: { "aria-label": "Storage" } }, [
    el("div", { class: "diag-section-head" }, [
      el("span", { class: "index-group", text: "Storage" }),
      ...(stats.backpressure
        ? [el("span", { class: "diag-pill warn", text: "backpressure" })]
        : []),
    ]),
    el("div", { class: "plate" }, rows),
  ]);
}

function renderFlatSection(title: string, rows: Array<[string, string]>): HTMLElement {
  return el("section", { class: "storage-section", attrs: { "aria-label": title } }, [
    el("div", { class: "index-group", text: title }),
    el(
      "div",
      { class: "plate" },
      rows.map(([key, value]) => plateRow(key, value)),
    ),
  ]);
}

/**
 * Memory, storage, maintenance, integrity verification, and index repair diagnostics.
 * Stats are read when the tab is viewed or refreshed; integrity checks and reindex actions
 * run strictly on explicit user action.
 */
export function createStorageView(
  target: StorageTarget,
  options: StorageViewOptions = {},
): StorageView {
  const canWrite = options.write !== false;
  const hasDiagnostics =
    target.memoryStats !== undefined ||
    target.checkIntegrity !== undefined ||
    target.reindex !== undefined;

  const refresh = button("btn mini", "Refresh");
  const status = el("div", {
    class: "statusbar",
    attrs: { role: "status", "aria-live": "polite" },
  });
  const metricsSlot = el("div", { class: "diag-metrics" });
  const toolsSlot = el("div", { class: "diag-tools" });
  const body = el("div", { class: "storage-body" }, [metricsSlot, toolsSlot]);
  const node = el("div", { class: "storage" }, [
    el("div", { class: "toolbar" }, [
      el("span", {
        class: "crumb-meta",
        text: hasDiagnostics ? "storage & diagnostics" : "storage and maintenance",
      }),
      el("span", { class: "spacer" }),
      refresh,
    ]),
    body,
    status,
  ]);

  let destroyed = false;
  const isDestroyed = (): boolean => destroyed;
  let loading = false;
  let metricsController: AbortController | undefined;
  let actionController: AbortController | undefined;
  let integrityBusy = false;
  let reindexBusy = false;

  // --- Integrity & Reindex interactive section (1.0) ---
  const integrityResultSlot = el("div", {
    class: "diag-result",
    attrs: { "aria-live": "polite" },
  });
  const reindexResultSlot = el("div", {
    class: "diag-result",
    attrs: { "aria-live": "polite" },
  });
  let checkButton: HTMLButtonElement | undefined;
  let verifyCheckbox: HTMLInputElement | undefined;
  let reindexAllButton: HTMLButtonElement | undefined;

  async function askConfirmation(tableName?: string, indexName?: string): Promise<boolean> {
    if (options.confirm === undefined) return true;
    const scope =
      tableName !== undefined && indexName !== undefined
        ? `${tableName}.${indexName}`
        : tableName !== undefined
          ? `all standalone secondary indexes on ${tableName}`
          : "all standalone secondary indexes";
    return options.confirm.ask({
      title:
        tableName !== undefined && indexName !== undefined
          ? `Reindex ${tableName}.${indexName}`
          : "Reindex secondary indexes",
      facts: [
        ["scope", scope],
        [
          "call",
          tableName !== undefined && indexName !== undefined
            ? `reindex('${tableName}', '${indexName}')`
            : tableName !== undefined
              ? `reindex('${tableName}')`
              : "reindex()",
        ],
      ],
      warning:
        "Acquires an exclusive DDL write transaction to drop and backfill standalone secondary indexes from live rows.",
      confirmLabel: "Rebuild indexes",
    });
  }

  function renderReindexResult(report: DevtoolsReindexReport): void {
    const ok = report.stillInvalid.length === 0;
    const rebuiltText =
      report.rebuilt.length === 0
        ? "none"
        : report.rebuilt.map((item) => `${item.table}.${item.index}`).join(", ");
    const stillInvalidText =
      report.stillInvalid.length === 0
        ? "none"
        : report.stillInvalid.map((item) => `${item.table}.${item.index}`).join(", ");
    reindexResultSlot.replaceChildren(
      el("div", { class: "diag-card" }, [
        el("div", { class: "diag-card-head" }, [
          el("span", { class: "diag-card-title", text: "Reindex result" }),
          el("span", {
            class: `diag-pill ${ok ? "ok" : "warn"}`,
            text: ok
              ? `${formatCount(report.rebuilt.length)} rebuilt`
              : `${formatCount(report.stillInvalid.length)} still invalid`,
          }),
        ]),
        el("div", { class: "plate" }, [
          plateRow("rebuilt", rebuiltText),
          plateRow(
            "still invalid",
            report.stillInvalid.length > 0
              ? el("span", { class: "diag-text-danger", text: stillInvalidText })
              : stillInvalidText,
          ),
          plateRow("changed tables", formatCount(report.changedTableIds.length)),
        ]),
      ]),
    );
  }

  async function runReindex(tableName?: string, indexName?: string): Promise<void> {
    if (isDestroyed() || reindexBusy || target.reindex === undefined || !canWrite) return;
    const confirmed = await askConfirmation(tableName, indexName);
    if (isDestroyed() || !confirmed) {
      if (!isDestroyed()) status.textContent = "reindex cancelled";
      return;
    }
    reindexBusy = true;
    if (reindexAllButton !== undefined) reindexAllButton.disabled = true;
    actionController?.abort();
    const controller = new AbortController();
    actionController = controller;
    status.textContent = "reindexing…";
    const started = performance.now();
    try {
      const report = await target.reindex(tableName, indexName, { signal: controller.signal });
      if (isDestroyed() || controller.signal.aborted) return;
      renderReindexResult(report);
      status.textContent = `reindexed ${formatCount(report.rebuilt.length)} ${report.rebuilt.length === 1 ? "index" : "indexes"} · ${String(Math.round(performance.now() - started))}ms`;
      if (report.rebuilt.length > 0 || report.changedTableIds.length > 0) {
        await options.onCatalogChange?.();
      }
    } catch (error) {
      if (isDestroyed() || controller.signal.aborted) return;
      const msg = messageOf(error);
      reindexResultSlot.replaceChildren(
        el("div", {
          class: "diag-error",
          attrs: { role: "alert" },
          text: `Reindex failed: ${msg}`,
        }),
      );
      status.textContent = "reindex failed";
    } finally {
      if (actionController === controller) actionController = undefined;
      reindexBusy = false;
      if (reindexAllButton !== undefined) reindexAllButton.disabled = !canWrite;
    }
  }

  function renderIntegrityReport(report: DevtoolsIntegrityReport): void {
    const summaryRows: HTMLElement[] = [
      plateRow(
        "storage audit",
        report.storageOk
          ? el("span", { class: "diag-pill ok", text: "ok" })
          : el("span", {
              class: "diag-pill danger",
              text: report.storageError ?? "failed",
            }),
      ),
      plateRow("checked tables", formatCount(report.checkedTables)),
      plateRow("checked indexes", formatCount(report.checkedIndexes)),
      plateRow(
        "invalid indexes",
        report.invalidIndexes.length > 0
          ? el("span", {
              class: "diag-pill warn",
              text: formatCount(report.invalidIndexes.length),
            })
          : "0",
      ),
      plateRow(
        "corrupt indexes",
        report.corruptIndexes.length > 0
          ? el("span", {
              class: "diag-pill danger",
              text: formatCount(report.corruptIndexes.length),
            })
          : "0",
      ),
    ];

    const children: HTMLElement[] = [
      el("div", { class: "diag-card-head" }, [
        el("span", { class: "diag-card-title", text: "Integrity report" }),
        el("span", {
          class: `diag-pill ${report.ok ? "ok" : "danger"}`,
          text: report.ok ? "PASS · Healthy" : "FAIL · Issues found",
        }),
      ]),
      el("div", { class: "plate" }, summaryRows),
    ];

    if (report.invalidIndexes.length > 0) {
      children.push(
        el("div", { class: "diag-subhead", text: "Invalid indexes" }),
        el(
          "div",
          { class: "plate" },
          report.invalidIndexes.map((item) => {
            const label = `${item.table}.${item.index}`;
            const controls: HTMLElement[] = [el("span", { class: "plate-value", text: label })];
            if (target.reindex !== undefined) {
              const rebuild = button("btn mini", "Reindex", {
                title: canWrite
                  ? `Rebuild ${label}`
                  : "Writes are turned off (permissions.write is false)",
              });
              rebuild.disabled = !canWrite;
              rebuild.addEventListener("click", () => {
                void runReindex(item.table, item.index);
              });
              controls.push(rebuild);
            }
            return el("div", { class: "plate-row diag-index-row" }, controls);
          }),
        ),
      );
    }

    if (report.corruptIndexes.length > 0) {
      children.push(
        el("div", { class: "diag-subhead", text: "Corrupt indexes" }),
        el(
          "div",
          { class: "plate" },
          report.corruptIndexes.map((item) => {
            const missing =
              item.missingEntries === null ? "aborted" : formatCount(item.missingEntries);
            const orphan =
              item.orphanEntries === null ? "aborted" : formatCount(item.orphanEntries);
            return plateRow(
              `${item.table}.${item.index}`,
              `missing: ${missing} · orphan: ${orphan}`,
            );
          }),
        ),
      );
    }

    if (report.issues.length > 0) {
      children.push(
        el("div", { class: "diag-subhead", text: `Issues (${formatCount(report.issues.length)})` }),
        el(
          "ul",
          { class: "diag-issues", attrs: { role: "list" } },
          report.issues.map((issue) => el("li", { text: issue })),
        ),
      );
    }

    integrityResultSlot.replaceChildren(el("div", { class: "diag-card" }, children));
  }

  async function runCheckIntegrity(): Promise<void> {
    if (isDestroyed() || integrityBusy || target.checkIntegrity === undefined) return;
    integrityBusy = true;
    if (checkButton !== undefined) checkButton.disabled = true;
    actionController?.abort();
    const controller = new AbortController();
    actionController = controller;
    status.textContent = "checking integrity…";
    const started = performance.now();
    try {
      const verifyIndexes = verifyCheckbox?.checked ?? true;
      const checkTarget = target as {
        checkIntegrity(options?: DevtoolsCheckIntegrityOptions): Promise<unknown>;
      };
      const rawReport = await checkTarget.checkIntegrity({
        verifyIndexes,
        signal: controller.signal,
      });
      if (isDestroyed() || controller.signal.aborted) return;
      const report = normalizeIntegrityReport(rawReport);
      renderIntegrityReport(report);
      status.textContent = `${report.ok ? "integrity ok" : "integrity failed"} · ${String(Math.round(performance.now() - started))}ms`;
    } catch (error) {
      if (isDestroyed() || controller.signal.aborted) return;
      const msg = messageOf(error);
      integrityResultSlot.replaceChildren(
        el("div", {
          class: "diag-error",
          attrs: { role: "alert" },
          text: `Integrity check failed: ${msg}`,
        }),
      );
      status.textContent = "integrity check failed";
    } finally {
      if (actionController === controller) actionController = undefined;
      integrityBusy = false;
      if (checkButton !== undefined) checkButton.disabled = false;
    }
  }

  if (target.checkIntegrity !== undefined || target.reindex !== undefined) {
    const controls: HTMLElement[] = [];
    if (target.checkIntegrity !== undefined) {
      checkButton = button("btn mini primary", "Check Integrity", {
        title: "Run an on-demand storage and index integrity audit",
      });
      checkButton.addEventListener("click", () => {
        void runCheckIntegrity();
      });
      verifyCheckbox = el("input", {
        class: "diag-checkbox",
        type: "checkbox",
        attrs: { "aria-label": "Verify indexes" },
      });
      verifyCheckbox.checked = true;
      const verifyLabel = el("label", { class: "diag-toggle" }, [
        verifyCheckbox,
        el("span", { text: "Verify indexes" }),
      ]);
      controls.push(checkButton, verifyLabel);
    }
    if (target.reindex !== undefined) {
      reindexAllButton = button("btn mini", "Reindex all", {
        title: canWrite
          ? "Rebuild all standalone secondary indexes"
          : "Writes are turned off (permissions.write is false)",
      });
      reindexAllButton.disabled = !canWrite;
      if (!canWrite) reindexAllButton.setAttribute("aria-disabled", "true");
      reindexAllButton.addEventListener("click", () => {
        void runReindex();
      });
      controls.push(reindexAllButton);
      if (!canWrite) {
        controls.push(el("span", { class: "diag-readonly-note", text: "read-only" }));
      }
    }
    toolsSlot.append(
      el("section", { class: "storage-section", attrs: { "aria-label": "Integrity & repair" } }, [
        el("div", { class: "index-group", text: "Integrity & repair" }),
        el("div", { class: "diag-actions" }, controls),
        integrityResultSlot,
        reindexResultSlot,
      ]),
    );
  }

  async function load(): Promise<void> {
    if (isDestroyed() || loading) return;
    if (
      target.memoryStats === undefined &&
      target.storageStats === undefined &&
      target.maintenanceStatus === undefined
    ) {
      status.textContent = "ready";
      return;
    }
    loading = true;
    refresh.disabled = true;
    metricsController?.abort();
    const controller = new AbortController();
    metricsController = controller;
    status.textContent = "reading…";
    const started = performance.now();
    const sections: HTMLElement[] = [];
    try {
      const [memory, storage, maintenance] = await Promise.all([
        target.memoryStats?.({ signal: controller.signal }),
        target.storageStats?.({ signal: controller.signal }),
        target.maintenanceStatus?.(),
      ]);
      if (isDestroyed() || controller.signal.aborted) return;
      if (memory !== undefined) {
        sections.push(renderMemorySection(memory));
      }
      if (storage !== undefined) {
        sections.push(
          isWritePathStats(storage)
            ? renderWritePathSection(storage)
            : renderFlatSection("Storage", flattenStats(storage as Record<string, unknown>)),
        );
      }
      if (maintenance !== undefined) {
        sections.push(
          renderFlatSection("Maintenance", flattenStats(maintenance as Record<string, unknown>)),
        );
      }
      metricsSlot.replaceChildren(...sections);
      status.textContent = `read at ${new Date().toLocaleTimeString()} · ${String(Math.round(performance.now() - started))}ms`;
    } catch (error) {
      if (isDestroyed() || controller.signal.aborted) return;
      metricsSlot.replaceChildren(
        el("div", { class: "grid-message", attrs: { role: "alert" }, text: messageOf(error) }),
      );
      status.textContent = "failed";
    } finally {
      if (metricsController === controller) metricsController = undefined;
      loading = false;
      refresh.disabled = false;
    }
  }

  refresh.addEventListener("click", () => {
    void load();
  });
  status.textContent = "not read yet";

  return {
    node,
    refresh: load,
    destroy: () => {
      if (destroyed) return;
      destroyed = true;
      metricsController?.abort();
      metricsController = undefined;
      actionController?.abort();
      actionController = undefined;
    },
  };
}
