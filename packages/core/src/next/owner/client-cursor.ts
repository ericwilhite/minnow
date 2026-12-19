/** Ordinary cursor binding. Credit is returned on handout; held Result buffers never recycle. */
import { SessionLostError } from "../errors.js";
import { ownedOrNone } from "../signals.js";
import type { Cursor, CursorOptions, Param, Row } from "./api.js";
import { resultColumn } from "./api.js";
import type { ProtocolClient } from "./client.js";
import { cancelledReason } from "./client-call.js";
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
  let abort = (): void => undefined;
  const cleanup = () => {
    if (cleaned) return;
    cleaned = true;
    ownedOrNone(options.signal)?.removeEventListener("abort", abort);
    retired();
  };
  const raw = client.cursor(sql, input, {
    session,
    queryOnly: true,
    onClose: cleanup,
    ...(prepared === null ? {} : { prepared }),
    ...(options.frameRows === undefined ? {} : { frameRows: options.frameRows }),
    ...(options.prefetchBytes === undefined ? {} : { windowBytes: options.prefetchBytes }),
  });
  abort = () => client.cancel(raw.seq);
  const end = () => {
    ended = true;
    cleanup();
  };
  ownedOrNone(options.signal)?.addEventListener("abort", abort, { once: true });
  if (options.signal?.aborted) abort();
  // Clean up tracking and abort listeners even if an un-iterated cursor fails or aborts,
  // without marking `ended = true` so a later `next()` still surfaces the failure.
  void raw.done.catch(cleanup);
  const columns = raw.columns
    .then((meta) => meta.map(resultColumn))
    .catch((error: unknown) => {
      throw cancelledReason(error, options.signal);
    });
  columns.catch(() => undefined);
  const close = () =>
    (closing ??= (async () => {
      raw.close();
      try {
        await raw.done;
      } catch {
        /* The iterator carries terminal failure; cleanup cannot mask it. */
      } finally {
        end();
      }
    })());
  return {
    columns,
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
      try {
        const frame = await raw.frames.next();
        check();
        if (frame.done) {
          await raw.done;
          end();
          return { done: true, value: undefined };
        }
        return {
          done: false,
          value: decodeResult<TRow>({
            columns: await raw.columns,
            frames: [frame.value],
            summary: chunkSummary,
            dictionaries: raw.snapshotDictionaries(),
          }),
        };
      } catch (error) {
        end();
        if (error instanceof SessionLostError && client.replacedError !== null)
          throw client.replacedError;
        throw cancelledReason(error, options.signal);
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
}
