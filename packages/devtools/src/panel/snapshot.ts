import type {
  SnapshotExportProgress,
  SnapshotLoadProgress,
  SnapshotSummary,
} from "@minnowdb/core/storage/snapshots";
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

function percent(done: number, total: number): string {
  if (total <= 0) return "0%";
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
    return `copying ${percent(progress.transferredBytes, progress.totalBytes)}`;
  }
  return `read ${formatBytes(progress.totalBytes)}`;
}

/** And while a restore runs. */
export function describeLoad(progress: SnapshotLoadProgress): string {
  if (progress.phase === "blocks") {
    return `writing ${percent(progress.writtenBytes, progress.totalBytes)}`;
  }
  if (progress.phase === "catalog") return "writing the catalog…";
  return `wrote ${formatBytes(progress.totalBytes)}`;
}

/** Unified summary for either a 0.x snapshot (`createdAt`) or a 1.0 portable snapshot (`sourceLsn`). */
export type DevtoolsSnapshotSummary =
  | SnapshotSummary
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
      "The database has to be empty. One that already holds data refuses the load rather than merging two histories.",
  };
}

const PORTABLE_SNAPSHOT_MAGIC = 0x4e534e4d; // "MNSN"
const PORTABLE_FRAME_MAGIC = 0x46534e4d; // "MNSF"
const PORTABLE_HEADER_BYTES = 64;
const PORTABLE_CATALOG_BEGIN_FRAME_BYTES = 48;
const PORTABLE_FOOTER_FRAME_BYTES = 128;

const CRC_TABLE = Uint32Array.from({ length: 256 }, (_, n) => {
  let value = n;
  for (let bit = 0; bit < 8; bit += 1) {
    value = (value >>> 1) ^ ((value & 1) === 0 ? 0 : 0xedb88320);
  }
  return value >>> 0;
});

function crc32(bytes: Uint8Array): number {
  let value = 0xffffffff;
  for (const byte of bytes) {
    value = (value >>> 8) ^ (CRC_TABLE[(value ^ byte) & 255] ?? 0);
  }
  return (value ^ 0xffffffff) >>> 0;
}

function readU53(view: DataView, offset: number): number {
  const value = view.getUint32(offset, true) + view.getUint32(offset + 4, true) * 2 ** 32;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error("Invalid 1.0 snapshot integer");
  }
  return value;
}

/**
 * Inspects a 1.0 portable snapshot's header, opening catalog frame, and footer without importing.
 * Validates magic, version, CRCs, and footer identity so corrupt or truncated archives are refused
 * before the confirmation dialog appears.
 */
function readPortableSnapshotSummary(bytes: Uint8Array): DevtoolsSnapshotSummary {
  if (
    bytes.byteLength <
    PORTABLE_HEADER_BYTES + PORTABLE_CATALOG_BEGIN_FRAME_BYTES + PORTABLE_FOOTER_FRAME_BYTES
  ) {
    throw new Error("Truncated 1.0 snapshot archive");
  }
  const headerView = new DataView(bytes.buffer, bytes.byteOffset, PORTABLE_HEADER_BYTES);
  const version = headerView.getUint16(4, true);
  if (
    headerView.getUint32(0, true) !== PORTABLE_SNAPSHOT_MAGIC ||
    version !== 1 ||
    headerView.getUint32(8, true) !== PORTABLE_HEADER_BYTES ||
    headerView.getUint32(12, true) !== 1 ||
    headerView.getUint32(60, true) !== crc32(bytes.subarray(0, 60))
  ) {
    throw new Error("Invalid 1.0 snapshot header");
  }
  const headerId = bytes.subarray(16, 32);
  const sourceLsn = readU53(headerView, 32);

  // Verify the opening catalog-begin frame header and CRC.
  const firstFrame = bytes.subarray(
    PORTABLE_HEADER_BYTES,
    PORTABLE_HEADER_BYTES + PORTABLE_CATALOG_BEGIN_FRAME_BYTES,
  );
  const firstView = new DataView(firstFrame.buffer, firstFrame.byteOffset, firstFrame.byteLength);
  if (
    firstView.getUint32(0, true) !== PORTABLE_FRAME_MAGIC ||
    firstFrame[4] !== 1 ||
    firstView.getUint32(28, true) !== 0 ||
    firstView.getUint32(36, true) !== crc32(firstFrame.subarray(0, 36)) ||
    firstView.getUint32(40, true) !== crc32(firstFrame.subarray(0, 40))
  ) {
    throw new Error("Invalid 1.0 snapshot catalog framing");
  }

  // Verify the trailing footer frame header, CRC, padding, and identity match.
  const footerOffset = bytes.byteLength - PORTABLE_FOOTER_FRAME_BYTES;
  const footerFrame = bytes.subarray(footerOffset);
  const footerFrameView = new DataView(
    footerFrame.buffer,
    footerFrame.byteOffset,
    footerFrame.byteLength,
  );
  if (
    footerFrameView.getUint32(0, true) !== PORTABLE_FRAME_MAGIC ||
    footerFrame[4] !== 9 ||
    footerFrameView.getUint32(28, true) !== 80 ||
    footerFrameView.getUint32(36, true) !== crc32(footerFrame.subarray(0, 36)) ||
    footerFrameView.getUint32(120, true) !== crc32(footerFrame.subarray(0, 120)) ||
    footerFrameView.getUint32(124, true) !== 0
  ) {
    throw new Error("Invalid or truncated 1.0 snapshot footer");
  }
  const footerPayload = footerFrame.subarray(40, 120);
  const footerView = new DataView(
    footerPayload.buffer,
    footerPayload.byteOffset,
    footerPayload.byteLength,
  );
  for (let i = 0; i < 16; i += 1) {
    if (footerPayload[i] !== headerId[i]) {
      throw new Error("1.0 snapshot footer identity mismatch");
    }
  }
  if (readU53(footerView, 16) !== sourceLsn) {
    throw new Error("1.0 snapshot footer LSN mismatch");
  }
  return {
    format: "portable-1.0",
    version,
    tableCount: readU53(footerView, 48),
    rowCount: readU53(footerView, 56),
    sourceLsn,
    byteLength: bytes.byteLength,
  };
}

/**
 * The header reader rides in with the snapshot stream codec, which nothing else in the panel
 * needs; it is fetched the first time a snapshot moves rather than at mount. Never fabricates a
 * summary when reading fails: corrupt or unrecognized files are refused before confirmation.
 */
async function summaryOf(bytes: Uint8Array): Promise<DevtoolsSnapshotSummary> {
  if (
    bytes.byteLength >= 4 &&
    new DataView(bytes.buffer, bytes.byteOffset, 4).getUint32(0, true) === PORTABLE_SNAPSHOT_MAGIC
  ) {
    return readPortableSnapshotSummary(bytes);
  }
  const { readSnapshotSummary } = await import("@minnowdb/core/storage/snapshots");
  return readSnapshotSummary(bytes);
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
      if (!isDestroyed()) setStatus(messageOf(error), " warn");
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
      if (!isDestroyed()) setStatus(messageOf(error), " warn");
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
