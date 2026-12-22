/** Ordinary cursor binding. Credit is returned on handout; held Result buffers never recycle. */
import { SessionLostError } from "../errors.js";
import { ownedOrNone } from "../signals.js";
import type { Cursor, CursorOptions, Param, ResultColumn, Row } from "./api.js";
import { resultColumn } from "./api.js";
import { assertSqlArgs, type ProtocolClient } from "./client.js";
type RawCursor = ReturnType<ProtocolClient["cursor"]>;
import { cancelledReason } from "./client-call.js";
import { CancelledError } from "./errors.js";
import { decodeResult } from "./result.js";
import { localClone } from "./local-clone.js";
import type { StatementSummary } from "./protocol.js";
const chunkSummary: StatementSummary = {
  command: "SELECT",
  rowCount: null,
  counts: null,
  lsn: null,
  replayed: false,
  closedEarly: false,
  transaction: "idle",
  catalogVersion: -1,
};

interface CursorGcToken {
  closed: boolean;
  closeRaw: (() => void) | null;
  cleanup: (() => void) | null;
}

const cursorGc =
  typeof FinalizationRegistry === "function"
    ? new FinalizationRegistry<CursorGcToken>((token) => {
        if (token.closed) return;
        token.closed = true;
        token.closeRaw?.();
        token.cleanup?.();
      })
    : null;

export function clientCursor<TRow = Row>(
  client: ProtocolClient,
  sql: string,
  params: readonly Param[],
  session: number,
  options: CursorOptions,
  retired: () => void,
  prepared: number | null = null,
  check: () => void = () => undefined,
): Cursor<TRow> {
  assertSqlArgs(sql, params);
  options.signal?.throwIfAborted();
  for (const [label, value] of [
    ["frameRows", options.frameRows],
    ["prefetchBytes", options.prefetchBytes],
  ] as const)
    if (value !== undefined && (!Number.isSafeInteger(value) || value <= 0))
      throw new RangeError(`${label} must be a positive safe integer`);
  // Cloning can run the caller's code, which may abort: checked again, nothing sent then.
  const input = localClone(params);
  options.signal?.throwIfAborted();
  let ended = false,
    cleaned = false,
    pulling = false,
    closing: Promise<void> | null = null;
  let raw: RawCursor | null = null;
  let columnsPromise: Promise<readonly ResultColumn[]> | null = null;
  let abort = (): void => undefined;
  const gcToken: CursorGcToken = {
    closed: false,
    closeRaw: null,
    cleanup: null,
  };
  const cleanup = () => {
    if (cleaned) return;
    cleaned = true;
    gcToken.closed = true;
    gcToken.closeRaw = null;
    gcToken.cleanup = null;
    cursorGc?.unregister(gcToken);
    ownedOrNone(options.signal)?.removeEventListener("abort", abort);
    retired();
  };
  gcToken.cleanup = cleanup;
  const end = () => {
    ended = true;
    cleanup();
  };
  const ensureOpen = (): RawCursor => {
    if (raw !== null) return raw;
    const opened = client.cursor(sql, input, {
      session,
      queryOnly: true,
      onClose: cleanup,
      ...(prepared === null ? {} : { prepared }),
      ...(options.frameRows === undefined ? {} : { frameRows: options.frameRows }),
      ...(options.prefetchBytes === undefined ? {} : { windowBytes: options.prefetchBytes }),
    });
    raw = opened;
    gcToken.closeRaw = () => opened.close();
    abort = () => client.cancel(opened.seq);
    ownedOrNone(options.signal)?.addEventListener("abort", abort, { once: true });
    if (options.signal?.aborted) abort();
    // Clean up tracking and abort listeners even if an un-iterated cursor fails or aborts,
    // without marking `ended = true` so a later `next()` still surfaces the failure.
    void opened.done.catch(cleanup);
    return opened;
  };
  // In-transaction cursors (`session > 0` or an active/pipelined manual `BEGIN` on session 0)
  // open eagerly so session ordering (`holdsSession`) is established immediately; standalone
  // cursors outside any transaction open lazily on first `next()` or `.columns` access so
  // un-iterated cursors never pin server memory or snapshots.
  if (session !== 0 || client.hasActiveOrPendingDefaultTransaction) ensureOpen();
  const getColumns = (): Promise<readonly ResultColumn[]> => {
    if (columnsPromise !== null) return columnsPromise;
    // Not opened yet: a closed client, transaction or signal refuses this as it refuses next().
    if (raw === null) {
      try {
        check();
        options.signal?.throwIfAborted();
      } catch (error) {
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- the caller's own abort reason, which may not be an Error
        const refused = Promise.reject<readonly ResultColumn[]>(error);
        refused.catch(() => undefined);
        return refused;
      }
    }
    if (raw === null && ended) {
      const empty: Promise<readonly ResultColumn[]> = Promise.resolve([]);
      columnsPromise = empty;
      return empty;
    }
    const opened = raw ?? ensureOpen();
    const promise = opened.columns
      .then((meta) => meta.map(resultColumn))
      .catch((error: unknown) => {
        throw cancelledReason(error, options.signal);
      });
    promise.catch(() => undefined);
    columnsPromise = promise;
    return promise;
  };
  const close = () =>
    (closing ??= (async () => {
      if (raw === null) {
        end();
        return;
      }
      const opened = raw;
      opened.close();
      try {
        await opened.done;
      } catch {
        /* The iterator carries terminal failure; cleanup cannot mask it. */
      } finally {
        end();
      }
    })());
  const cursor: Cursor<TRow> = {
    get columns() {
      return getColumns();
    },
    close,
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      check();
      if (ended) return { done: true, value: undefined };
      // A misuse error must not retire the valid read already waiting for a frame.
      if (pulling) throw new TypeError("Only one cursor next() may be pending");
      pulling = true;
      let closedByAbort = false;
      try {
        if (options.signal?.aborted) {
          closedByAbort = true;
          await close();
          throw cancelledReason(new CancelledError(), options.signal);
        }
        const opened = ensureOpen();
        const frame = await opened.frames.next();
        check();
        if (options.signal?.aborted) {
          closedByAbort = true;
          await close();
          throw cancelledReason(new CancelledError(), options.signal);
        }
        if (frame.done) {
          await opened.done;
          end();
          return { done: true, value: undefined };
        }
        return {
          done: false,
          value: decodeResult<TRow>({
            columns: await opened.columns,
            frames: [frame.value],
            summary: chunkSummary,
            dictionaries: opened.snapshotDictionaries(),
          }),
        };
      } catch (error) {
        if (!closedByAbort) {
          raw?.close();
          end();
        }
        if (error instanceof SessionLostError && client.replacedError !== null)
          throw client.replacedError;
        throw closedByAbort ? error : cancelledReason(error, options.signal);
      } finally {
        pulling = false;
      }
    },
    async return() {
      await close();
      return { done: true, value: undefined };
    },
    async throw(error: unknown) {
      await close();
      throw error;
    },
  };
  cursorGc?.register(cursor, gcToken, gcToken);
  return cursor;
}
