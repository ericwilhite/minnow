/** Client-side portable snapshot transport.
 * One acknowledged chunk at a time; owner handles belong to one connection generation.
 */
import { ownedSignal, ownedOrNone } from "../signals.js";
import { storageUnresponsive } from "../storage-errors.js";
import { readSnapshotSummary, type SnapshotSummary } from "../format/snapshot.js";
import type { WireValue } from "./protocol.js";

export { readSnapshotSummary };
export type { SnapshotSummary };

/** Where an export stands: `reading` before the first chunk, `transfer` per chunk, then `done`. */
export interface SnapshotExportProgress {
  readonly phase: "reading" | "transfer" | "done";
  readonly transferredBytes: number;
  /** Zero while streaming; the exact length once the export is `done`. */
  readonly totalBytes: number;
}

/** Where an import stands: `blocks` per chunk written, `catalog` once published, then `done`. */
export interface SnapshotImportProgress {
  readonly phase: "blocks" | "catalog" | "done";
  readonly writtenBytes: number;
  /** Zero while streaming; the exact length once the catalog is published. */
  readonly totalBytes: number;
}

export interface SnapshotExportOptions {
  /** Called as the export moves through its phases. */
  readonly onProgress?: (progress: SnapshotExportProgress) => void;
  /** Cancels transfer and releases the owner's export pin. */
  readonly signal?: AbortSignal;
}

export interface SnapshotImportOptions {
  /** Called as chunks land, for a progress bar over a multi-megabyte file. */
  readonly onProgress?: (progress: SnapshotImportProgress) => void;
  /** Cancels transfer and atomically removes this caller's staged import. */
  readonly signal?: AbortSignal;
}
export const SNAPSHOT_TRANSFER_BYTES = 1 << 20;
export type SnapshotOp =
  | "snapshotExportOpen"
  | "snapshotExportRead"
  | "snapshotExportClose"
  | "snapshotImportOpen"
  | "snapshotImportWrite"
  | "snapshotImportFinish"
  | "snapshotImportAbort";
export type SnapshotRpc = (
  op: SnapshotOp,
  args: readonly WireValue[],
  signal?: AbortSignal,
) => Promise<unknown>;

export interface SnapshotApi {
  exportSnapshot(options?: SnapshotExportOptions): Promise<Uint8Array>;
  exportSnapshotStream(options?: SnapshotExportOptions): AsyncGenerator<Uint8Array, void, void>;
  /** Replaces the target. A failed or cancelled unpublished import preserves the old target. */
  importSnapshot(bytes: Uint8Array, options?: SnapshotImportOptions): Promise<void>;
  importSnapshotStream(
    source: AsyncIterable<Uint8Array>,
    options?: SnapshotImportOptions,
  ): Promise<void>;
}

const invalid = () => new TypeError("Invalid owner snapshot reply");
function handle(value: unknown): string {
  if (typeof value !== "string" || value.length === 0) throw invalid();
  return value;
}

/** Opens an async iterator over `source`, falling back to `getReader()` for Safari/WebKit `ReadableStream`. */
function openSnapshotSource(source: AsyncIterable<Uint8Array>): {
  readonly iterator: AsyncIterator<Uint8Array>;
  close(): void;
} {
  const candidate: unknown = source;
  if (typeof candidate === "object" && candidate !== null) {
    const asyncIter = (candidate as { readonly [Symbol.asyncIterator]?: unknown })[
      Symbol.asyncIterator
    ];
    if (typeof asyncIter === "function") {
      const iterator = (asyncIter as () => AsyncIterator<Uint8Array>).call(candidate);
      return {
        iterator,
        close: () => {
          try {
            void Promise.resolve(iterator.return?.()).catch(() => undefined);
          } catch {
            /* cleanup cannot replace the source error */
          }
        },
      };
    }
    const getReader = (candidate as { readonly getReader?: unknown }).getReader;
    if (typeof getReader === "function") {
      const reader = (getReader as () => ReadableStreamDefaultReader<Uint8Array>).call(candidate);
      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        try {
          reader.releaseLock();
        } catch {
          /* reader already released */
        }
      };
      return {
        iterator: {
          async next() {
            const chunk = await reader.read();
            if (chunk.done) {
              release();
              return { done: true as const, value: undefined };
            }
            return { done: false as const, value: chunk.value };
          },
          return() {
            void reader
              .cancel()
              .catch(() => undefined)
              .finally(release);
            return Promise.resolve({ done: true as const, value: undefined });
          },
        },
        close: () => {
          void reader
            .cancel()
            .catch(() => undefined)
            .finally(release);
        },
      };
    }
  }
  throw new TypeError("Snapshot source must be an AsyncIterable<Uint8Array>");
}

/** Races a stalled producer; iterator cleanup is requested but never awaited unboundedly. */
async function nextChunk(iterator: AsyncIterator<Uint8Array>, signal?: AbortSignal) {
  signal?.throwIfAborted();
  let abort: (() => void) | undefined;
  try {
    return await Promise.race([
      iterator.next(),
      new Promise<never>((_, reject) => {
        if (signal === undefined) return;
        // AbortSignal reasons may be arbitrary caller values, as with throwIfAborted().
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors
        abort = () => reject(signal.reason);
        ownedSignal(signal).addEventListener("abort", abort, { once: true });
        if (signal.aborted) abort();
      }),
    ]);
  } finally {
    if (abort !== undefined) ownedOrNone(signal)?.removeEventListener("abort", abort);
  }
}

export class SnapshotClient implements SnapshotApi {
  constructor(
    readonly call: SnapshotRpc,
    readonly keepAlive: () => () => void = () => () => undefined,
  ) {}

  async exportSnapshot(options: SnapshotExportOptions = {}): Promise<Uint8Array> {
    const parts: Uint8Array[] = [];
    let length = 0;
    for await (const part of this.exportSnapshotStream(options)) {
      length += part.length;
      if (!Number.isSafeInteger(length) || length > 0xffffffff)
        throw new RangeError("Snapshot exceeds byte-array capacity; use exportSnapshotStream()");
      parts.push(part);
    }
    const bytes = new Uint8Array(length);
    let offset = 0;
    for (const part of parts) {
      bytes.set(part, offset);
      offset += part.length;
    }
    return bytes;
  }

  async *exportSnapshotStream(
    options: SnapshotExportOptions = {},
  ): AsyncGenerator<Uint8Array, void, void> {
    const { signal, onProgress } = options;
    signal?.throwIfAborted();
    onProgress?.({ phase: "reading", transferredBytes: 0, totalBytes: 0 });
    const id = handle(await this.call("snapshotExportOpen", [], signal));
    const relinquish = this.keepAlive();
    let released = false;
    const release = () => {
      if (!released) {
        released = true;
        relinquish();
      }
    };
    let transferredBytes = 0;
    let closing: Promise<unknown> | undefined;
    const close = () => (closing ??= this.call("snapshotExportClose", [id]).catch(() => undefined));
    // Cancellation must release the owner's pin even while the consumer holds a yielded chunk.
    const abort = () => {
      void close().finally(release);
    };
    ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
    try {
      signal?.throwIfAborted();
      for (;;) {
        const value = await this.call("snapshotExportRead", [id], signal);
        if (value === null) {
          break;
        }
        if (
          !(value instanceof Uint8Array) ||
          value.length === 0 ||
          value.byteOffset !== 0 ||
          value.byteLength !== value.buffer.byteLength ||
          value.buffer.byteLength > SNAPSHOT_TRANSFER_BYTES
        )
          throw invalid();
        transferredBytes += value.length;
        if (!Number.isSafeInteger(transferredBytes)) throw invalid();
        onProgress?.({ phase: "transfer", transferredBytes, totalBytes: 0 });
        yield value;
      }
    } finally {
      ownedOrNone(signal)?.removeEventListener("abort", abort);
      try {
        await close();
      } finally {
        release();
      }
    }
    onProgress?.({ phase: "done", transferredBytes, totalBytes: transferredBytes });
  }

  importSnapshot(bytes: Uint8Array, options: SnapshotImportOptions = {}): Promise<void> {
    if (!(bytes instanceof Uint8Array) || bytes.length === 0)
      return Promise.reject(new TypeError("Snapshot bytes must be a nonempty Uint8Array"));
    return this.importSnapshotStream(
      (async function* () {
        yield bytes;
      })(),
      options,
    );
  }

  async importSnapshotStream(
    source: AsyncIterable<Uint8Array>,
    options: SnapshotImportOptions = {},
  ): Promise<void> {
    const { signal, onProgress } = options;
    signal?.throwIfAborted();
    const id = handle(await this.call("snapshotImportOpen", [], signal));
    const release = this.keepAlive();
    let openedSource: ReturnType<typeof openSnapshotSource> | undefined;
    let writtenBytes = 0,
      complete = false;
    let aborting: Promise<unknown> | undefined;
    const cleanup = () =>
      (aborting ??= this.call("snapshotImportAbort", [id]).catch(() => undefined));
    const abort = () => {
      void cleanup();
    };
    ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
    try {
      openedSource = openSnapshotSource(source);
      onProgress?.({ phase: "blocks", writtenBytes, totalBytes: 0 });
      for (;;) {
        const next = await nextChunk(openedSource.iterator, signal);
        if (next.done) break;
        const bytes = next.value;
        if (!(bytes instanceof Uint8Array))
          throw new TypeError("Snapshot chunks must be Uint8Array");
        for (let offset = 0; offset < bytes.length; offset += SNAPSHOT_TRANSFER_BYTES) {
          signal?.throwIfAborted();
          // A subview would structured-clone its entire backing store. Bound each message.
          const chunk = bytes.slice(offset, offset + SNAPSHOT_TRANSFER_BYTES);
          await this.call("snapshotImportWrite", [id, chunk], signal);
          writtenBytes += chunk.length;
          if (!Number.isSafeInteger(writtenBytes)) throw new RangeError("Snapshot length overflow");
          onProgress?.({ phase: "blocks", writtenBytes, totalBytes: 0 });
        }
      }
      onProgress?.({ phase: "catalog", writtenBytes, totalBytes: writtenBytes });
      await this.call("snapshotImportFinish", [id], signal);
      complete = true;
      onProgress?.({ phase: "done", writtenBytes, totalBytes: writtenBytes });
    } catch (error) {
      // The owner ended the import and itself: an abort would only wait for the next owner, which
      // may find storage still silent.
      if (storageUnresponsive(error) !== null) aborting ??= Promise.resolve();
      throw error;
    } finally {
      ownedOrNone(signal)?.removeEventListener("abort", abort);
      try {
        if (!complete) {
          openedSource?.close();
          await cleanup();
        }
      } finally {
        release();
      }
    }
  }
}
