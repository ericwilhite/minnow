import type {
  LegacySnapshotSummary,
  SnapshotExportProgress,
  SnapshotLoadProgress,
} from "../types.js";
import type { ConfirmLayer, ConfirmRequest } from "../confirm.js";
import { messageOf } from "../errors.js";
import { dateIsoString, dateMilliseconds } from "../date-value.js";
import { el, iconButton, icons } from "../dom.js";
import { downloadBlob } from "../download.js";
import { formatBytes } from "../format.js";
import type { SnapshotTarget } from "../target.js";

/**
 * Downloading the database and loading one back, as two title-bar controls.
 *
 * A snapshot is one committed version copied out as a single file, so this is the panel's way to
 * take a copy of what you are looking at — to keep it, to hand it to someone, or to put it back
 * into a fresh database later. The file can be hundreds of megabytes, so nothing here waits in
 * silence: the export reports its phases, the load reports its bytes, and both land in a small
 * status chip beside the badges.
 */

/** Snapshot files carry their own magic number; the extension is only for the file picker. */
const SNAPSHOT_EXTENSION = ".minnow";

/** A fraction of a known total. A 1.0 snapshot streams, so its total stays 0 until it is done. */
function transferred(done: number, total: number): string {
  if (total <= 0) return formatBytes(done);
  return `${String(Math.min(100, Math.round((done / total) * 100)))}%`;
}

/**
 * `minnow-v42-2026-08-17.minnow`. The version says which copy of the database this is — two
 * downloads on one day are otherwise indistinguishable — and the date is what a downloads folder
 * sorts by. The date is the snapshot's own UTC day, so the name matches what is inside the file
 * rather than the time zone of whoever clicked.
 */
export function snapshotFileName(
  summary: Pick<DevtoolsSnapshotSummary, "version">,
  at: Date,
): string {
  const day = dateIsoString(Number.isFinite(dateMilliseconds(at)) ? at : new Date(0)).slice(0, 10);
  return `minnow-v${String(summary.version)}-${day}${SNAPSHOT_EXTENSION}`;
}

/** What the status chip says while a download runs. */
export function describeExport(progress: SnapshotExportProgress): string {
  if (progress.phase === "reading") return "reading the database…";
  if (progress.phase === "transfer") {
    return `copying ${transferred(progress.transferredBytes, progress.totalBytes)}`;
  }
  return `read ${formatBytes(progress.totalBytes)}`;
}

/** And while a restore runs. */
export function describeLoad(progress: SnapshotLoadProgress): string {
  if (progress.phase === "blocks") {
    return `writing ${transferred(progress.writtenBytes, progress.totalBytes)}`;
  }
  if (progress.phase === "catalog") return "writing the catalog…";
  return `wrote ${formatBytes(progress.totalBytes)}`;
}

/** Unified summary for either a 0.x snapshot (`createdAt`) or a 1.0 portable snapshot (`sourceLsn`). */
export type DevtoolsSnapshotSummary =
  | LegacySnapshotSummary
  | {
      readonly format: "portable-1.0";
      readonly version: number;
      readonly tableCount: number;
      readonly rowCount: number;
      readonly sourceLsn: number;
      readonly byteLength: number;
    };

/**
 * The confirmation copy. Everything shown here comes from the file's own header, which is read
 * without decoding a single block, so a person is told exactly what they picked before any of it
 * is loaded.
 */
export function confirmRestore(fileName: string, summary: DevtoolsSnapshotSummary): ConfirmRequest {
  const facts: Array<[string, string]> =
    "format" in summary
      ? [
          ["file", fileName],
          ["size", formatBytes(summary.byteLength)],
          ["version", String(summary.version)],
          ["tables", String(summary.tableCount)],
          ["rows", String(summary.rowCount)],
          ["LSN", String(summary.sourceLsn)],
          ["call", "importSnapshot(bytes)"],
        ]
      : [
          ["file", fileName],
          ["size", formatBytes(summary.byteLength)],
          ["version", String(summary.version)],
          ["tables", String(summary.tableCount)],
          ["taken", summary.createdAt],
          ["call", "importSnapshot(bytes)"],
        ];
  return {
    title: "Restore this database from a snapshot",
    facts,
    confirmLabel: "Restore database",
    warning:
      "Restoring replaces the current database with this snapshot. Any open clients on the previous database must reopen or reload before running more queries.",
  };
}

/**
 * The header reader rides in with the snapshot stream codec, which nothing else in the panel
 * needs; it is fetched the first time a snapshot moves rather than at mount. The panel keeps no
 * parser of its own: core's `readSnapshotSummary` is the one maintained reader, so a file from a
 * newer Minnow fails as `SnapshotVersionError` and only real damage fails as
 * `SnapshotFormatError`. Never fabricates a summary: an unreadable file is refused before the
 * confirmation dialog appears.
 */
export async function summaryOf(bytes: Uint8Array): Promise<DevtoolsSnapshotSummary> {
  const { readSnapshotSummary } = await import("@minnowdb/core/snapshots");
  const summary = readSnapshotSummary(bytes);
  return {
    format: "portable-1.0",
    version: summary.version,
    tableCount: summary.tableCount,
    rowCount: summary.rowCount,
    sourceLsn: summary.sourceLsn,
    byteLength: bytes.byteLength,
  };
}

function numberField(error: object, key: string): number | undefined {
  const value = (error as Record<string, unknown>)[key];
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

/**
 * What the status chip says when a snapshot fails. Matched by `code`, not `instanceof`: the
 * worker client rebuilds errors from the wire, and the core reader is loaded lazily. A file from
 * a newer Minnow is not damage and is never described as such; the file and the database are
 * both unchanged, and a newer build reads it.
 */
export function describeSnapshotError(error: unknown): string {
  if (error !== null && typeof error === "object") {
    const code = (error as { readonly code?: unknown }).code;
    if (code === "MINNOW_SNAPSHOT_VERSION") {
      const version = numberField(error, "version");
      const codecSet = numberField(error, "codecSet");
      const which =
        version === undefined
          ? ""
          : ` (snapshot version ${String(version)}${codecSet === undefined ? "" : `, codec set ${String(codecSet)}`})`;
      return `[MINNOW_SNAPSHOT_VERSION] Written by a newer Minnow${which}. This build cannot read it. The file and the database are unchanged; load it with a newer Minnow.`;
    }
    if (code === "MINNOW_SNAPSHOT_FORMAT") {
      return `Damaged or not a Minnow snapshot: ${messageOf(error)}`;
    }
  }
  return messageOf(error);
}

export interface SnapshotActionsDeps {
  target: SnapshotTarget;
  confirm: ConfirmLayer;
  /** Restoring writes a whole database, so it follows `permissions.write` like every other write. */
  write: boolean;
  /** A restore replaces the catalog the panel is showing, so the panel has to read it again. */
  onRestored(): void;
}

export interface SnapshotActions {
  /** Title-bar nodes, in the order they should appear. */
  nodes: HTMLElement[];
  /** Clears pending status timers and cancels any in-flight snapshot transfer. */
  destroy(): void;
}

export function createSnapshotActions(deps: SnapshotActionsDeps): SnapshotActions {
  const status = el("span", {
    class: "badge snap-status",
    attrs: { role: "status", "aria-live": "polite" },
  });
  status.hidden = true;
  const download = iconButton("winbtn", "Download the database", icons.download);
  const restore = iconButton("winbtn", "Restore from a snapshot file", icons.upload);
  const picker = el("input", {
    class: "snap-file",
    type: "file",
    attrs: { accept: SNAPSHOT_EXTENSION, tabindex: "-1", "aria-hidden": "true" },
  });
  picker.hidden = true;

  /** One at a time: both actions move the whole database, and neither is quick. */
  let busy = false;
  let destroyed = false;
  const isDestroyed = (): boolean => destroyed;
  let exportController: AbortController | undefined;
  let fade: ReturnType<typeof setTimeout> | undefined;

  /** A finished save or restore says so for a few seconds; progress and failures stay up. */
  function setStatus(text: string, kind = ""): void {
    if (isDestroyed()) return;
    clearTimeout(fade);
    if (kind === " ok") {
      fade = setTimeout(() => {
        status.hidden = true;
      }, 6000);
    }
    status.className = `badge snap-status${kind}`;
    status.textContent = text;
    // The chip is narrow, so the full text — an error message especially — lives in the tooltip.
    status.title = text;
    status.hidden = false;
  }

  function setBusy(next: boolean): void {
    busy = next;
    download.disabled = next;
    restore.disabled = next;
  }

  async function downloadSnapshot(): Promise<void> {
    if (busy || isDestroyed()) return;
    setBusy(true);
    const aborter = new AbortController();
    exportController = aborter;
    try {
      const bytes = await deps.target.exportSnapshot({
        signal: aborter.signal,
        onProgress: (progress) => {
          setStatus(describeExport(progress));
        },
      });
      if (isDestroyed()) return;
      // Header only, and it is already in memory: the file names itself after the version it holds.
      const summary = await summaryOf(bytes);
      if (isDestroyed()) return;
      // TypeScript allows for a Uint8Array over shared memory, which Blob will not take; a
      // snapshot the engine encoded never is, so the cast narrows rather than lies.
      const part = bytes as Uint8Array<ArrayBuffer>;
      downloadBlob(
        new Blob([part], { type: "application/octet-stream" }),
        snapshotFileName(summary, new Date()),
      );
      setStatus(`saved ${formatBytes(bytes.byteLength)}`, " ok");
    } catch (error) {
      if (!isDestroyed()) setStatus(describeSnapshotError(error), " warn");
    } finally {
      if (exportController === aborter) exportController = undefined;
      setBusy(false);
    }
  }

  async function restoreFrom(chosen: File): Promise<void> {
    if (busy || isDestroyed()) return;
    setBusy(true);
    try {
      setStatus(`reading ${chosen.name}`);
      const bytes = new Uint8Array(await chosen.arrayBuffer());
      if (isDestroyed()) return;
      const summary = await summaryOf(bytes);
      if (isDestroyed()) return;
      setStatus("waiting for confirmation");
      if (!(await deps.confirm.ask(confirmRestore(chosen.name, summary)))) {
        setStatus("cancelled");
        return;
      }
      if (isDestroyed()) return;
      // Once confirmed and sent, do not cancel an in-flight restore if the panel unmounts.
      await deps.target.importSnapshot(bytes, {
        onProgress: (progress) => {
          setStatus(describeLoad(progress));
        },
      });
      if (isDestroyed()) return;
      setStatus(`restored ${formatBytes(bytes.byteLength)}`, " ok");
      deps.onRestored();
    } catch (error) {
      if (!isDestroyed()) setStatus(describeSnapshotError(error), " warn");
    } finally {
      setBusy(false);
    }
  }

  download.addEventListener("click", () => {
    void downloadSnapshot();
  });
  restore.addEventListener("click", () => {
    picker.click();
  });
  picker.addEventListener("change", () => {
    const chosen = picker.files?.[0];
    // Cleared first, so picking the same file twice still counts as a change.
    picker.value = "";
    if (chosen !== undefined) void restoreFrom(chosen);
  });

  // Restoring is a write, and a read-only panel offers no control that would be refused.
  return {
    nodes: deps.write ? [status, download, restore, picker] : [status, download],
    destroy: () => {
      if (destroyed) return;
      destroyed = true;
      clearTimeout(fade);
      fade = undefined;
      exportController?.abort();
      exportController = undefined;
    },
  };
}
