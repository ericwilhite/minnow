/** External store for a reactive SQL live query (`useSyncExternalStore`-compatible and async-iterable). */
import { ioLink, ownedController } from "../signals.js";
import type { Param, Result, Row } from "./api.js";
import {
  assertSqlArgs,
  ProtocolClient,
  type ClientLiveOptions,
  type ClientLiveHandle,
  type ClientResult,
} from "./client.js";
import { decodeLiveColumn } from "./live-column.js";
import { scalarValue } from "./result-values.js";
import type { KeyChange, LiveKey } from "../live/rows.js";
import { decodeResult, resultCell } from "./result.js";
import { captureLiveParams } from "./live-params.js";
import { sameLiveResult } from "../live/equal.js";
import { liveMetadataBytes, liveResultBytes, type LiveResultBytes } from "./live-bytes.js";
import { LiveState, type LiveSnapshot } from "../live/state.js";
import {
  LiveRows,
  SharedText,
  applyOwnedLiveRows,
  sameLiveValue,
  liveValueBytes,
  measureLiveRows,
  cloneLiveValue,
  type LiveKeyOf,
  type OwnedLiveRows,
  type RowsSnapshot,
} from "../live/rows.js";
import { MemoryAdmissionError, deterministicAdmissionError } from "../memory-values.js";
import { prepareLiveError } from "../live/errors.js";
import { LIVE_ERROR_SCRATCH_BYTES } from "../live/constants.js";
import {
  ClientClosedError,
  DatabaseReplacedError,
  fromWireError,
  defaultErrorRegistry,
} from "./errors.js";
/** What one live query keeps before it has a result: itself, its state and its subscription. */
const STORE_BYTES = 6144;
const CLOSED_SNAPSHOT = Object.freeze({ status: "loading" as const, rows: Object.freeze([]) });
// Shared pre-built abort reason so aborting from inside `LiveStore.#stop()` / `#loading()` never
// captures a V8 stack frame whose receiver strongly retains the `LiveStore` via `#gcToken.abort`.
const LIVE_ABORT_REASON =
  typeof DOMException === "function"
    ? new DOMException("Live store stopped", "AbortError")
    : new Error("Live store stopped");
const accounts = new WeakMap<ProtocolClient, { used: number }>();

interface LiveStoreGcToken {
  closed: boolean;
  readonly client: ProtocolClient;
  readonly account: { used: number };
  used: number;
  abort: AbortController | null;
}

const liveStoreGc =
  typeof FinalizationRegistry === "function"
    ? new FinalizationRegistry<LiveStoreGcToken>((token) => {
        if (token.closed) return;
        token.closed = true;
        token.abort?.abort(LIVE_ABORT_REASON);
        token.abort = null;
        if (token.used > 0) {
          token.account.used = Math.max(0, token.account.used - token.used);
          token.used = 0;
          if (token.account.used === 0 && accounts.get(token.client) === token.account) {
            accounts.delete(token.client);
          }
        }
      })
    : null;

function liveStoreClosedError(): ClientClosedError {
  const error = new ClientClosedError();
  error.message = "Live store is closed";
  return error;
}

/** A store's snapshot, its `Result` and their frozen lists. */
const STORE_RESULT_BYTES = 2048;
/** A row's places in the list of rows and in the decode's. */
const ROW_PLACE_BYTES = 16;

/** What a keyed snapshot says about rows that all stayed as they were. */
function sameRows<R>(rows: readonly R[], version: number, reset: boolean): RowsSnapshot<R> {
  return Object.freeze({
    rows,
    version,
    reset,
    changes: Object.freeze([]),
    keyChanges: Object.freeze([]),
    patch: Object.freeze(
      reset
        ? { type: "reset" as const, rows }
        : {
            type: "patch" as const,
            retained: Int32Array.from(rows, (_, index) => index),
            changedRows: Object.freeze([]),
          },
    ),
  });
}
/** A binary value with a buffer of its own, not a view into the frame it came in. */
function ownBinary(value: unknown): unknown {
  if (value instanceof Uint8Array) return value.slice();
  return Array.isArray(value) ? value.map(ownBinary) : value;
}

export interface LiveStoreOptions<R extends object> {
  readonly key?: LiveKeyOf<R>;
  readonly table?: string;
  readonly maxRows?: number;
  readonly memoryBytes?: number;
  /** Transforms observe cancellation and return data properties containing SQL values, Dates,
   * non-shared binary values, arrays or plain records. Adapter-private allocations are caller-owned. */
  readonly decode?: (
    result: Result<R>,
    signal: AbortSignal,
  ) => readonly R[] | Promise<readonly R[]>;
}
export type LiveStoreSnapshot<R extends object> = LiveSnapshot<R> &
  Partial<Pick<RowsSnapshot<R>, "changes" | "patch" | "keyChanges">> & {
    readonly result?: Result;
  };
export interface LiveDriver {
  liveQuery<R extends object>(
    sql: string,
    params?: readonly Param[],
    options?: LiveStoreOptions<R>,
  ): LiveStore<R>;
}
export type KeyedLiveStore<R extends object, K extends LiveKeyOf<R>> = Omit<
  LiveStore<R>,
  "getSnapshot"
> & {
  readonly $inferKey: R[K];
  readonly getSnapshot: () =>
    | Exclude<LiveSnapshot<R>, { readonly status: "ready" }>
    | (Extract<LiveSnapshot<R>, { readonly status: "ready" }> &
        RowsSnapshot<R> & { readonly result?: Result });
};

export class LiveStore<R extends object = Row> {
  declare readonly $inferRow: R;
  static clientUsedBytes(client: ProtocolClient): number {
    return accounts.get(client)?.used ?? 0;
  }
  #used = 0;
  readonly #budget = {
    allocate: (bytes: number) => this.#allocate(bytes),
    free: (bytes: number) => this.#free(bytes),
  };
  readonly #cap: number;
  /** What all live queries of this client may keep, less the scratch their errors share. */
  readonly #limit: number;
  readonly #account: { used: number };
  readonly #gcToken: LiveStoreGcToken;
  readonly #state: LiveState<R>;
  #keyed: LiveRows<R> | null;
  #details: RowsSnapshot<R> | null = null;
  #result: Result | null = null;
  /** The encoded form of `#result`, to compare the next one with. */
  #input: ClientResult | null = null;
  #cell: LiveSnapshot<R> | null = null;
  #snapshot: LiveStoreSnapshot<R> | null = null;
  #handle: ClientLiveHandle | null = null;
  #listeners = 0;
  #token = 0;
  #abort: AbortController | null = ownedController();
  #closed = false;
  #replacement: DatabaseReplacedError | null = null;
  #starting = false;
  /** While `refresh()` asks for the query to run again (`onLoading` comes in the same turn). */
  #refreshing = false;
  #working = false;
  #resuming = false;
  #closing: Promise<void> | null = null;
  #idle: ReturnType<typeof setTimeout> | null = null;
  #stopScheduled = false;
  #work: Promise<void> = Promise.resolve();
  #retained = 0;
  readonly #text = new SharedText();
  #source = 0;
  #diagnostic = 0;
  #sql: string;
  #options: LiveStoreOptions<R>;
  #params: readonly Param[];
  #wait: { promise: Promise<void>; resolve(): void } | null = null;
  readonly #iterators = new Set<() => void>();
  constructor(
    readonly client: ProtocolClient,
    sql: string,
    params: readonly Param[] = [],
    options: LiveStoreOptions<R> = {},
  ) {
    assertSqlArgs(sql, params);
    const { key, table, maxRows, memoryBytes, decode } = options;
    this.#options = {
      ...(key === undefined ? {} : { key }),
      ...(table === undefined ? {} : { table }),
      ...(maxRows === undefined ? {} : { maxRows }),
      ...(memoryBytes === undefined ? {} : { memoryBytes }),
      ...(decode === undefined ? {} : { decode }),
    };
    this.#sql = sql;
    this.#params = [];
    // Errors are prepared one at a time, so one scratch serves every live query of the client.
    this.#limit = Math.max(0, client.liveMemoryBytes - LIVE_ERROR_SCRATCH_BYTES);
    if (memoryBytes !== undefined && (!Number.isSafeInteger(memoryBytes) || memoryBytes < 1024))
      throw new RangeError("Live store memory must be an integer of at least 1024 bytes");
    this.#cap = Math.min(memoryBytes ?? this.#limit, this.#limit);
    if (maxRows !== undefined && (!Number.isSafeInteger(maxRows) || maxRows < 1))
      throw new RangeError("A live window needs a positive integer limit");
    this.#account = accounts.get(client) ?? { used: 0 };
    accounts.set(client, this.#account);
    this.#gcToken = {
      closed: false,
      client,
      account: this.#account,
      used: 0,
      abort: this.#abort,
    };
    this.#state = LiveState.create<R>(this.#budget);
    try {
      this.#source =
        STORE_BYTES +
        2 * liveValueBytes([sql, typeof key === "symbol" ? key.description : key, table]);
      if (!this.#allocate(this.#source)) {
        const refusedBytes = this.#source;
        this.#source = 0;
        throw this.#refusal("live source", refusedBytes);
      }
      this.#params = captureLiveParams(params, (bytes) => {
        // The store's copy, its subscription's, and the one a message carries.
        const overlap = 3 * bytes;
        if (!this.#allocate(overlap)) throw this.#refusal("live source", overlap);
        this.#source += overlap;
      });
      this.#keyed =
        key === undefined
          ? null
          : new LiveRows(this.#budget, key, {
              ...(table === undefined ? {} : { table }),
              ...(maxRows === undefined ? {} : { maxRows }),
            });
    } catch (error) {
      this.#gcToken.closed = true;
      this.#free(this.#source);
      this.#state.close();
      throw error;
    }
    liveStoreGc?.register(this, this.#gcToken, this.#gcToken);
  }
  get usedBytes(): number {
    return this.#used;
  }
  #isClosed(): boolean {
    return this.#closed;
  }
  /** Call at user-code boundaries: callbacks and cloning may reenter close/refresh. */
  #current(token = this.#token, signal?: AbortSignal): boolean {
    return !this.#closed && this.#replacement === null && token === this.#token && !signal?.aborted;
  }
  /** The refusal of `bytes` more. Permanent when this live query could not have them alone. */
  #refusal(label: string, bytes: number): MemoryAdmissionError {
    if (this.#used + bytes > this.#cap)
      return deterministicAdmissionError(
        label,
        this.#used + bytes,
        this.#cap,
        this.#cap < this.#limit
          ? "needs more than this live query's memoryBytes: select fewer rows or columns, or raise it"
          : "needs more than the page keeps for live queries: select fewer rows or columns, or raise memoryLimitBytes",
      );
    return new MemoryAdmissionError(
      label,
      bytes,
      Math.max(0, this.#limit - this.#account.used),
      "needs memory other live queries keep: close those you no longer show, or select fewer rows or columns",
    );
  }
  #allocate(bytes: number): boolean {
    if (this.#closed || !Number.isSafeInteger(bytes) || bytes < 0) return false;
    if (bytes > this.#cap - this.#used || bytes > this.#limit - this.#account.used) return false;
    this.#used += bytes;
    this.#gcToken.used = this.#used;
    this.#account.used += bytes;
    return true;
  }
  #free(bytes: number): void {
    this.#used -= bytes;
    this.#gcToken.used = this.#used;
    this.#account.used -= bytes;
    if (this.#account.used === 0 && accounts.get(this.client) === this.#account)
      accounts.delete(this.client);
  }
  readonly getSnapshot = (): LiveStoreSnapshot<R> => {
    if (this.#closed) return CLOSED_SNAPSHOT;
    const cell = this.#state.getSnapshot();
    if (this.#cell !== cell) {
      this.#cell = cell;
      if (cell.status === "ready") {
        if (this.#details !== null && this.#result !== null) {
          this.#snapshot = Object.freeze({
            ...cell,
            changes: this.#details.changes,
            patch: this.#details.patch,
            keyChanges: this.#details.keyChanges,
            result: this.#result,
          });
        } else if (this.#details !== null) {
          this.#snapshot = Object.freeze({
            ...cell,
            changes: this.#details.changes,
            patch: this.#details.patch,
            keyChanges: this.#details.keyChanges,
          });
        } else if (this.#result !== null) {
          this.#snapshot = Object.freeze({ ...cell, result: this.#result });
        } else {
          this.#snapshot = cell;
        }
      } else {
        this.#snapshot = cell;
      }
    }
    return this.#snapshot ?? cell;
  };
  readonly subscribe = (listener: () => void): (() => void) => {
    if (this.#closed) throw liveStoreClosedError();
    const stop = this.#state.subscribe(() => {
      if (!this.#closed) listener();
    });
    if (this.#idle !== null) clearTimeout(this.#idle);
    this.#idle = null;
    this.#stopScheduled = false;
    this.#listeners++;
    try {
      this.#start();
    } catch (error) {
      stop();
      this.#listeners--;
      throw error;
    }
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      stop();
      if (--this.#listeners === 0) this.#scheduleStop();
    };
  };
  #scheduleStop(): void {
    // Defer teardown by one microtask so synchronous unsubscribe+resubscribe cycles (such as
    // React 18/19 StrictMode double-mount or fast list re-keying) reuse the active server
    // subscription without cancelling and re-executing the query.
    if (this.#stopScheduled || this.#closed) return;
    this.#stopScheduled = true;
    queueMicrotask(() => {
      if (!this.#stopScheduled) return;
      this.#stopScheduled = false;
      if (!this.#closed && this.#listeners === 0 && this.#wait === null) this.#stop();
    });
  }
  #stop(): void {
    this.#stopScheduled = false;
    if (this.#idle !== null) clearTimeout(this.#idle);
    this.#idle = null;
    this.#token++;
    const controller = this.#abort;
    this.#abort = null;
    this.#gcToken.abort = null;
    controller?.abort(LIVE_ABORT_REASON);
    this.#handle?.close();
    this.#handle = null;
    this.#wait?.resolve();
    this.#wait = null;
  }
  #loading(): void {
    if (this.#closed || this.#replacement !== null) return;
    this.#token++;
    const previous = this.#abort;
    this.#abort = ownedController();
    this.#gcToken.abort = this.#abort;
    previous?.abort(LIVE_ABORT_REASON);
    // A query that is shown and only runs again keeps its rows and stays ready.
    if (!this.#refreshing || this.#state.getSnapshot().status !== "ready") this.#state.loading();
  }
  #settle(): void {
    this.#wait?.resolve();
    this.#wait = null;
    if (!this.#closed && this.#listeners === 0 && this.#idle === null) {
      this.#idle = setTimeout(() => {
        this.#idle = null;
        if (this.#listeners === 0) this.#stop();
      }, 30_000);
    }
  }
  #reset(): void {
    if (this.#closed || this.#replacement !== null) return;
    // This fixed diagnostic fits the prepaid control/error scratch. Detach retained ownership
    // before aborting user code, which may synchronously reenter close or refresh.
    const error = new DatabaseReplacedError();
    this.#replacement = error;
    const keyed = this.#keyed,
      retained = this.#retained,
      diagnostic = this.#diagnostic;
    this.#keyed = null;
    this.#retained = 0;
    this.#diagnostic = 0;
    this.#details = null;
    this.#result = null;
    this.#input = null;
    this.#cell = null;
    this.#snapshot = null;
    this.#stop();
    keyed?.close();
    this.#free(retained + diagnostic);
    this.#state.reset(error);
  }
  #error(error: unknown): void {
    if (this.#closed) return;
    if (this.#replacement !== null) {
      this.#state.error(this.#replacement);
      this.#settle();
      return;
    }
    const token = this.#token;
    let charged = 0;
    const wire = prepareLiveError(error, (bytes) => {
      if (!this.#allocate(bytes)) return false;
      charged += bytes;
      return true;
    });
    const owned = fromWireError(wire, defaultErrorRegistry);
    this.#free(this.#diagnostic);
    this.#diagnostic = charged;
    this.#state.error(owned);
    if (this.#current(token)) this.#settle();
  }
  #start(): void {
    if (this.#handle !== null || this.#starting || this.#closed) return;
    if (this.#replacement !== null) {
      this.#state.error(this.#replacement);
      this.#settle();
      return;
    }
    // An unsubscribe/re-subscribe cannot launch a second decoder while the retired one drains.
    if (this.#working) {
      if (!this.#resuming) {
        this.#resuming = true;
        void this.#work.then(() => {
          this.#resuming = false;
          if (!this.#closed && (this.#listeners > 0 || this.#wait !== null)) {
            try {
              this.#start();
            } catch (error) {
              this.#error(error);
            }
          }
        });
      }
      return;
    }
    this.#starting = true;
    const token = this.#token;
    if (this.#abort === null) {
      this.#abort = ownedController();
      this.#gcToken.abort = this.#abort;
    }
    try {
      const handle = this.client.subscribeLive(this.#sql, this.#params, {
        onLoading: () => this.#loading(),
        onReset: () => this.#reset(),
        onError: (error) => this.#error(error),
        onResult: (result, _version, _generation, delivery) => {
          const controller = this.#abort;
          if (this.#closed || controller === null) return;
          const token = this.#token,
            signal = controller.signal;
          this.#working = true;
          const work = this.#accept(result, token, signal, delivery).finally(() => {
            this.#working = false;
          });
          this.#work = work.catch(() => undefined);
          return work;
        },
      });
      if (!this.#current(token + 1)) handle.close();
      else this.#handle = handle;
    } finally {
      this.#starting = false;
    }
  }
  async #accept(
    input: ClientResult,
    token: number,
    signal: AbortSignal,
    delivery: Parameters<ClientLiveOptions["onResult"]>[3],
  ): Promise<void> {
    if (!this.#current(token, signal)) return;
    if (
      this.#input !== null &&
      delivery.keyChanges.every((effect) => effect.table !== this.#options.table) &&
      sameLiveResult(this.#input, input)
    ) {
      this.#unchanged(input.summary.lsn ?? 0, delivery.reset);
      if (this.#current(token)) this.#settle();
      return;
    }
    const decode = this.#options.decode;
    // The frames are kept for the snapshot's `result`, the rows apart from them.
    const count = liveResultBytes(input.columns, input.frames);
    const kept =
      STORE_RESULT_BYTES +
      liveMetadataBytes(input.columns) +
      delivery.keyChanges.reduce((sum, effect) => sum + 2 * effect.bytes, 0) +
      count.frames;
    // A transform gets a copy of the frames of its own, and rows of it.
    let bytes =
      kept + (decode === undefined ? 0 : count.frames + 2 * (count.rows + count.text) + count.work);
    if (!this.#allocate(bytes)) throw this.#refusal("live client decode", bytes);
    let retained = false;
    try {
      const result = decodeResult<R>(input);
      let rows: readonly R[];
      let owned: OwnedLiveRows<R> | undefined;
      let rowBytes = 0;
      const grow = (more: number, label: string): void => {
        if (!this.#allocate(more)) throw this.#refusal(label, more);
        bytes += more;
      };
      if (decode === undefined) {
        owned = this.#ownedRows(input, count);
        rowBytes = count.rows + count.text + ROW_PLACE_BYTES * result.rowCount;
        grow(count.work + rowBytes, "live client decode");
        rows = decodeResult<R>(input).rows();
      } else {
        // Plugins may mutate their rows and binary views. The admitted copy is separate
        // from the canonical Result and rebuilds its own dictionaries from complete frames.
        const adapted = decodeResult<R>({
          ...structuredClone({ columns: input.columns, frames: input.frames }),
          summary: input.summary,
        });
        // Give the application decoder its own AbortSignal target rather than the store's owned
        // signal so nested queries never attach engine listeners to the decoder's target.
        const io = ioLink(signal);
        try {
          rows = await decode(adapted, io.signal);
        } finally {
          io.release();
        }
        if (!this.#current(token, signal)) return;
        if (this.#keyed === null) {
          rowBytes = measureLiveRows(rows) + ROW_PLACE_BYTES * rows.length;
          grow(rowBytes, "live transformed rows");
        }
      }
      if (!this.#current(token, signal)) return;
      if (this.#options.maxRows !== undefined && rows.length > this.#options.maxRows)
        throw new RangeError("Live query exceeded its window limit");
      const version = input.summary.lsn ?? 0;
      let reset = delivery.reset;
      const changes: KeyChange[] = [];
      for (const effect of delivery.keyChanges) {
        if (effect.table !== this.#options.table) continue;
        if (effect.columns.length !== 1) {
          reset = true;
          continue;
        }
        const column = effect.columns[0];
        if (column === undefined) throw new TypeError("Missing native rekey metadata");
        const decodeKey = (values: readonly Uint8Array[]): LiveKey => {
          const bytes = values[0];
          if (bytes === undefined) throw new TypeError("Missing native rekey column");
          const value = scalarValue(
            { ...column, sqlType: "", nullable: false, render: null },
            decodeLiveColumn(bytes, column.type).data,
            0,
          );
          if (value === null || typeof value === "object")
            throw new TypeError("Unsupported native rekey scalar");
          return value;
        };
        changes.push({
          table: effect.table,
          kind: effect.kind,
          fromRowId: effect.fromRowId,
          toRowId: effect.toRowId,
          from: decodeKey(effect.from),
          to: decodeKey(effect.to),
        });
      }
      const install = (held: number) => {
        this.#free(this.#diagnostic);
        this.#diagnostic = 0;
        this.#free(this.#retained + bytes - held);
        this.#retained = held;
        // Canonical labels/values remain raw even when the adapter changes R.
        this.#result = result as unknown as Result;
        this.#input = input;
        this.#cell = null;
        this.#snapshot = null;
      };
      if (this.#keyed !== null) {
        let previous = this.#keyed.getSnapshot();
        const columns =
          decode === undefined ? result.columns.map((column) => column.name) : undefined;
        // `LiveRows` counts the rows from here on.
        this.#free(rowBytes);
        bytes -= rowBytes;
        const reconciled = applyOwnedLiveRows(this.#keyed, rows, version, {
          reset,
          keyChanges: changes,
          ...(owned === undefined ? {} : { owned }),
          ...(columns === undefined ? {} : { columns }),
        });
        const unchanged = reconciled === previous;
        previous = null;
        if (unchanged) {
          // LiveRows reuses its snapshot on equal rows. A new canonical publication must
          // describe an identity transition, rather than re-emitting that old snapshot's diff.
          this.#details = sameRows(reconciled.rows, version, false);
        } else this.#details = reconciled;
        if (!this.#current(token, signal)) return;
        install(kept);
        retained = true;
        this.#state.ready(this.#details.rows, version, this.#details.reset, true);
      } else {
        const previousSnap = this.#state.getSnapshot();
        const previous = previousSnap.rows;
        const len = rows.length;
        const ownedArr = new Array<R>(len);
        let same = 0;
        for (let i = 0; i < len; i++) {
          const row = rows[i];
          if (row === undefined) throw new TypeError("Sparse live result");
          const old = previous[i];
          if (old !== undefined && sameLiveValue(old, row)) {
            ownedArr[i] = old;
            same++;
          } else ownedArr[i] = owned === undefined ? cloneLiveValue(row) : owned.own(row, i);
        }
        const allSame = same === len && len === previous.length;
        if (!this.#current(token, signal)) return;
        const versionChanged = previousSnap.status === "ready" && previousSnap.version !== version;
        if (allSame && !delivery.reset && previousSnap.status === "ready" && !versionChanged) {
          // Keep the committed snapshot, rows, and result strictly identical when neither projected
          // rows nor the committed version changed, so `getSnapshot()` never mutates silently
          // without notifying listeners.
          if (this.#current(token)) this.#settle();
          return;
        }
        const next = allSame && !delivery.reset ? previous : Object.freeze(ownedArr);
        this.#text.install(owned, same === 0);
        install(kept + rowBytes + Math.max(0, this.#text.bytes - count.text));
        retained = true;
        this.#state.ready(next, version, delivery.reset, versionChanged);
      }
      if (this.#current(token)) this.#settle();
    } finally {
      if (!retained) this.#free(bytes);
    }
  }
  /**
   * A result with the values of the last one. A ready snapshot stays as it is, its version too, and
   * nobody is notified. After loading or an error the same rows are published again.
   */
  #unchanged(version: number, reset: boolean): void {
    const { status, rows } = this.#state.getSnapshot();
    if (status === "ready") return;
    if (this.#keyed !== null) this.#details = sameRows(rows, version, reset);
    this.#cell = null;
    this.#snapshot = null;
    this.#state.ready(rows, version, reset, true);
  }
  /**
   * The rows of a delivery that only this store decodes: kept as they are, apart from what they
   * would share with the canonical result (binary values) or with each other (text storage).
   */
  #ownedRows(input: ClientResult, count: LiveResultBytes): OwnedLiveRows<R> {
    const binary: string[] = [],
      text: Array<{ name: string; at: number }> = [];
    input.columns.forEach(({ name, type }, at) => {
      if (type.kind === "bytes" || type.kind === "array") binary.push(name);
      else if (type.kind === "text" || type.kind === "json" || type.kind === "enum")
        text.push({ name, at });
    });
    // The first rows all come from one decode, whose text storage they fill. Later ones, those of a
    // reset too, may stay beside rows of an earlier decode.
    const copies = this.#state.getSnapshot().rows.length > 0;
    let copied = 0;
    let cells: Result | null = null;
    return {
      rowBytes: count.rows,
      textBytes: count.text,
      own(row, index) {
        const fields = row as Record<string, unknown>;
        for (const name of binary) fields[name] = ownBinary(fields[name]);
        if (!copies) return row;
        for (const { name, at } of text) {
          const value = fields[name];
          if (typeof value !== "string") continue;
          copied += 2 * value.length;
          // A cell decoded alone has storage of its own; a shorter text always has.
          if (value.length >= 13)
            fields[name] = resultCell((cells ??= decodeResult(input)), index, at);
        }
        return row;
      },
      copiedTextBytes: () => copied,
    };
  }
  readonly refresh = (): Promise<void> => {
    if (this.#closed) return Promise.reject(liveStoreClosedError());
    if (this.#wait !== null) return this.#wait.promise;
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    this.#wait = { promise, resolve };
    try {
      if (this.#handle === null) this.#start();
      else if (this.#state.getSnapshot().status !== "loading") {
        this.#refreshing = true;
        try {
          this.#handle.refresh();
        } finally {
          this.#refreshing = false;
        }
      }
    } catch (error) {
      this.#error(error);
    }
    return promise;
  };
  [Symbol.asyncIterator](): AsyncIterator<LiveStoreSnapshot<R>, undefined> {
    if (this.#closed) throw liveStoreClosedError();
    if (!this.#allocate(1024)) throw this.#refusal("live iterator", 1024);
    let stopped = false,
      dirty = true,
      gap = false,
      baseline = false;
    const read = (): LiveStoreSnapshot<R> => {
      const snapshot = this.getSnapshot();
      const reset = !baseline || gap;
      baseline = snapshot.status === "ready";
      gap = false;
      if (snapshot.status !== "ready" || !reset || snapshot.reset) return snapshot;
      // Patches/notices belong to the preceding published ready snapshot. A new or
      // coalesced iterator has no such baseline; publish the full rows without stale notices.
      return Object.freeze({
        ...snapshot,
        reset: true,
        ...(snapshot.patch === undefined
          ? {}
          : {
              changes: Object.freeze([]),
              keyChanges: Object.freeze([]),
              patch: Object.freeze({ type: "reset" as const, rows: snapshot.rows }),
            }),
      });
    };
    const done = { done: true as const, value: undefined };
    let pending: {
      resolve(value: IteratorResult<LiveStoreSnapshot<R>, undefined>): void;
    } | null = null;
    let unsubscribe: () => void;
    try {
      unsubscribe = this.subscribe(() => {
        gap ||= dirty;
        dirty = true;
        if (pending !== null) {
          const waiter = pending;
          pending = null;
          dirty = false;
          waiter.resolve({ done: false, value: read() });
        }
      });
    } catch (error) {
      this.#free(1024);
      throw error;
    }
    const finish = () => {
      if (stopped) return;
      stopped = true;
      unsubscribe();
      this.#iterators.delete(finish);
      this.#free(1024);
      pending?.resolve(done);
      pending = null;
    };
    this.#iterators.add(finish);
    // `subscribe()` above can reentrantly close this store (e.g. a listener closing on mount).
    if (this.#isClosed()) finish();
    return {
      next: () => {
        if (stopped || this.#closed) return Promise.resolve(done);
        if (pending !== null)
          return Promise.reject(new TypeError("Only one live iterator next() may be pending"));
        if (dirty) {
          dirty = false;
          return Promise.resolve({ done: false, value: read() });
        }
        return new Promise((resolve) => {
          pending = { resolve };
        });
      },
      return: () => {
        finish();
        return Promise.resolve(done);
      },
      throw: (error?: unknown) => {
        finish();
        // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- AsyncIterator.throw forwards the caller's reason unchanged.
        return Promise.reject(error);
      },
    };
  }
  close(): Promise<void> {
    if (this.#closing !== null) return this.#closing;
    // Install the shared fence before cancellation can reenter through client activity.
    this.#closing = this.#work.then(() => {
      this.#keyed?.close();
      this.#keyed = null;
      this.#abort = null;
      this.#gcToken.abort = null;
      this.#free(this.#retained);
      this.#free(this.#source);
      this.#source = 0;
      this.#free(this.#diagnostic);
      this.#diagnostic = 0;
      this.#gcToken.closed = true;
      liveStoreGc?.unregister(this.#gcToken);
      this.#sql = "";
      this.#params = [];
      this.#options = {};
      this.#replacement = null;
      this.#retained = 0;
      this.#details = null;
      this.#result = null;
      this.#input = null;
      this.#state.close();
      this.#cell = null;
      this.#snapshot = null;
    });
    this.#closed = true;
    this.#details = null;
    this.#result = null;
    this.#input = null;
    this.#cell = null;
    this.#snapshot = null;
    this.#stop();
    for (const finish of this.#iterators) finish();
    return this.#closing;
  }
}
