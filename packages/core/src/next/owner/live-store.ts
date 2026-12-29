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
import { decodeResult } from "./result.js";
import { captureLiveParams } from "./live-params.js";
import { sameLiveResult } from "../live/equal.js";
import { keyChangeBytes, liveMetadataBytes } from "./live-bytes.js";
import { DeliveredRows } from "./live-source.js";
import { LiveAccount } from "./live-account.js";
import { LiveState, type LiveSnapshot } from "../live/state.js";
import {
  LiveRows,
  HeldValues,
  applyLiveRowSource,
  clonedLiveRows,
  liveIndexBytes,
  liveValueBytes,
  type Charge,
  type LiveBudget,
  type LiveKeyOf,
  type LiveRowSource,
  type RowsSnapshot,
} from "../live/rows.js";
import { MemoryAdmissionError, deterministicAdmissionError } from "../memory-values.js";
import { prepareLiveError } from "../live/errors.js";
import {
  LIVE_ERROR_ROOM_BYTES,
  LIVE_ERROR_SCRATCH_BYTES,
  LIVE_REFUSAL_GRACE_MS,
} from "../live/constants.js";
import { ClientClosedError, DatabaseReplacedError, errorClasses, fromWireError } from "./errors.js";
/** What one live query keeps before it has a result: itself, its state and its subscription. */
const STORE_BYTES = 6144;
const isByteCount = (bytes: number): boolean => Number.isSafeInteger(bytes) && bytes >= 0;
const CLOSED_SNAPSHOT = Object.freeze({ status: "loading" as const, rows: Object.freeze([]) });
// Shared pre-built abort reason so aborting from inside `LiveStore.#stop()` / `#loading()` never
// captures a V8 stack frame whose receiver strongly retains the `LiveStore` via `#gcToken.abort`.
const LIVE_ABORT_REASON =
  typeof DOMException === "function"
    ? new DOMException("Live store stopped", "AbortError")
    : new Error("Live store stopped");

interface LiveStoreGcToken {
  closed: boolean;
  readonly account: LiveAccount;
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
        const { used } = token;
        token.used = 0;
        token.account.updates(token, null);
        if (used > 0) token.account.free(used);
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
/** The same while it is decoded. */
const ROW_WORK_BYTES = 24;
/**
 * How an update is installed. It keeps the unchanged rows of the last result, and with them may keep
 * storage that they share with others: not if later updates then have no room (`leaves room`). In
 * that case all rows are made anew, and the last result goes completely (`anew`). That takes more
 * for a moment, so a small change may still fit only the first way (`any`).
 */
type Way = "leaves room" | "anew" | "any";
/** A first result this many times smaller than the largest update need not leave the room for it. */
const SMALL = 8;
/** What a larger one leaves free beside that room, as a share of it: for small ones that come later. */
const SMALL_ROOM = 0.25;
/** What updates leave free beside that room. */
const GROWTH = SMALL_ROOM / 2;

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
    return LiveAccount.usedBytes(client);
  }
  #used = 0;
  readonly #budget: LiveBudget = {
    allocate: (bytes) => this.#allocate(bytes),
    free: (bytes) => this.#free(bytes),
    refusal: (label, bytes) => this.#refusal(label, bytes),
  };
  readonly #cap: number;
  /** What all live queries of this client may keep, less the scratch their errors share. */
  readonly #limit: number;
  readonly #account: LiveAccount;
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
  readonly #values = new HeldValues();
  /** What this live query keeps while no delivery is being installed. */
  #settled = 0;
  /** What it would have had to keep at the last refusal. */
  #refused = 0;
  /** Its deliveries at work. */
  #delivering = 0;
  /** What had to stay free beside that. */
  #beside: (() => number) | null = null;
  /** Its first result had no room on the page: it subscribes again once there is some. */
  #unheld = false;
  /** Says after a while that a result has no room; `told` once it did. */
  #late: ReturnType<typeof setTimeout> | "told" | null = null;
  /** The last refusal of this live query's own. */
  #refusedBy: MemoryAdmissionError | null = null;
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
    this.#account = LiveAccount.of(client);
    this.#gcToken = {
      closed: false,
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
  /**
   * The refusal of `bytes` more, when `reserve` has to stay free beside them. Permanent when this
   * live query could not have them alone; otherwise a delivery waits until others free memory.
   */
  #refusal(
    label: string,
    bytes: number,
    reserve: (() => number) | null = null,
  ): MemoryAdmissionError {
    if (!isByteCount(bytes))
      return (this.#refusedBy = deterministicAdmissionError(
        label,
        bytes,
        this.#cap,
        "has a size that is not a whole number of bytes, so it cannot be kept: please report this",
      ));
    this.#refused = this.#used + bytes;
    this.#beside = reserve;
    // The figures of the whole delivery, not those of its last step alone.
    const needed = this.#refused - this.#settled;
    return (this.#refusedBy =
      this.#refused > this.#cap
        ? deterministicAdmissionError(
            label,
            this.#refused,
            this.#cap,
            this.#cap < this.#limit
              ? "needs more than this live query's memoryBytes: select fewer rows or columns, or raise it"
              : "needs more than the page keeps for live queries: select fewer rows or columns, or raise memoryLimitBytes",
          )
        : new MemoryAdmissionError(
            label,
            needed,
            Math.max(
              0,
              this.#limit - this.#account.used + this.#used - this.#settled - (reserve?.() ?? 0),
            ),
            "needs memory other live queries keep, or need for their next result: close those you no longer show, or select fewer rows or columns",
          ));
  }
  #allocate(bytes: number, always = false): boolean {
    // A refusal would say that room is missing, and wait for it.
    if (!isByteCount(bytes)) throw new RangeError("A live query keeps a whole number of bytes");
    if (this.#closed) return false;
    if (!always && (bytes > this.#cap - this.#used || bytes > this.#limit - this.#account.used))
      return false;
    this.#used += bytes;
    this.#gcToken.used = this.#used;
    this.#account.used += bytes;
    return true;
  }
  #free(bytes: number): void {
    this.#used -= bytes;
    this.#gcToken.used = this.#used;
    this.#account.free(bytes);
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
    this.#unheld = false;
    this.#onTime();
    this.#account.wake();
    this.#wait?.resolve();
    this.#wait = null;
  }
  /** Its first result is there, or it is not wanted any more. */
  #onTime(): void {
    if (this.#late !== null && this.#late !== "told") clearTimeout(this.#late);
    this.#late = null;
  }
  #loading(): void {
    if (this.#closed || this.#replacement !== null) return;
    this.#token++;
    const previous = this.#abort;
    this.#abort = ownedController();
    this.#gcToken.abort = this.#abort;
    previous?.abort(LIVE_ABORT_REASON);
    if (this.#unheld) return;
    this.#onTime();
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
    this.#account.updates(this.#gcToken, null);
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
    if (this.#late !== "told") this.#onTime();
    const token = this.#token;
    let charged = 0;
    const wire = prepareLiveError(error, (bytes) => {
      // A small one is always kept, and counted, even with no room left: that is when there is
      // something to say.
      if (!this.#allocate(bytes, bytes <= LIVE_ERROR_ROOM_BYTES)) return false;
      charged += bytes;
      return true;
    });
    const owned = fromWireError(wire, errorClasses(error, wire));
    this.#free(this.#diagnostic);
    this.#diagnostic = charged;
    this.#state.error(owned);
    if (this.#current(token)) this.#settle();
  }
  /** `again`: there may be room now for the first result that was given back. */
  #start(again = false): void {
    if (this.#handle !== null || this.#starting || this.#closed || (this.#unheld && !again)) return;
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
          const work = this.#deliver(result, token, signal, delivery).finally(() => {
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
  /**
   * Installs a delivery, once other live queries leave the room for it. The acknowledgement of an
   * update waits as long, so the owner sends no newer one meanwhile. Rows already shown stay, and
   * after a while the error says that they are out of date. A first result is given back when nothing
   * at work here will make room: the owner would keep its memory from the queries that are shown.
   */
  async #deliver(
    input: ClientResult,
    token: number,
    signal: AbortSignal,
    delivery: Parameters<ClientLiveOptions["onResult"]>[3],
  ): Promise<void> {
    this.#starts();
    let way = "leaves room" as Way;
    try {
      for (;;) {
        this.#settled = this.#used;
        try {
          await this.#accept(input, token, signal, delivery, way);
          if (this.#current(token)) this.#onTime();
          return;
        } catch (error) {
          // Not a refusal from inside the application's decoder: room on the page ends none.
          if (error === null || error !== this.#refusedBy) throw error;
          if (!this.#current(token, signal)) return;
          way =
            this.#input === null || way === "any" ? "leaves room" : way === "anew" ? "any" : "anew";
          if (way !== "leaves room") continue;
          if (this.#refusedBy.overCap) throw error;
          this.#late ??= setTimeout(() => {
            this.#late = "told";
            this.#error(error);
          }, LIVE_REFUSAL_GRACE_MS);
          const beside = this.#beside,
            most = this.#refused - this.#settled,
            bytes = () => most + (beside?.() ?? 0),
            kind = this.#input === null ? "first" : "update";
          this.#ends();
          const room = await this.#account.room(bytes, this.#limit, kind, signal);
          this.#starts();
          if (room) continue;
          this.#giveBack(bytes, signal);
          return;
        }
      }
    } finally {
      this.#ends();
    }
  }
  #starts(): void {
    this.#delivering++;
    this.#account.started();
  }
  #ends(): void {
    this.#delivering--;
    this.#account.ended();
  }
  /** What stays free beside a first result of `whole` bytes, so that all shown can be updated. */
  #reserve(whole: number): number {
    const { headroom, working, used } = this.#account,
      update = Math.max(headroom, whole),
      // Others that show nothing, and are not about to, keep what they have: it never gets free.
      others = headroom === 0 && working === this.#delivering ? used - this.#used : 0,
      free = this.#limit - this.#used - others - whole;
    if (whole * SMALL <= update) return Math.min(whole, free);
    const reserve = Math.ceil(update * (1 + SMALL_ROOM));
    // One too large to leave room for its own next result loads all the same.
    return reserve <= free ? reserve : headroom;
  }
  /** Ends the subscription of a first result that has no room, until there are `bytes` for it. */
  #giveBack(bytes: () => number, signal: AbortSignal): void {
    this.#unheld = true;
    this.#handle?.close();
    this.#handle = null;
    void this.#account.room(bytes, this.#limit, "unheld", signal).then(() => {
      if (signal.aborted || this.#closed) return;
      try {
        this.#start(true);
      } catch (error) {
        this.#error(error);
      } finally {
        this.#unheld = false;
      }
    });
  }
  async #accept(
    input: ClientResult,
    token: number,
    signal: AbortSignal,
    delivery: Parameters<ClientLiveOptions["onResult"]>[3],
    way: Way,
  ): Promise<void> {
    if (!this.#current(token, signal)) return;
    if (
      this.#input !== null &&
      !(delivery.moved === true && this.#options.table !== undefined) &&
      !delivery.keyChanges.some(
        (effect) => effect.keyChanged && effect.table === this.#options.table,
      ) &&
      sameLiveResult(this.#input, input)
    ) {
      this.#unchanged(input.summary.lsn ?? 0, delivery.reset);
      if (this.#current(token)) this.#settle();
      return;
    }
    const decode = this.#options.decode;
    const result = decodeResult<R>(input);
    const keyChanges = keyChangeBytes(delivery.keyChanges, this.#options.table);
    // The frames are kept for the snapshot's `result`, the rows apart from them.
    const count = delivery.size;
    for (const bytes of Object.values(count) as number[])
      if (!isByteCount(bytes)) throw this.#refusal("live query result", bytes);
    const kept =
      STORE_RESULT_BYTES + liveMetadataBytes(input.columns) + keyChanges.kept + count.frames;
    // A transform gets a copy of the frames of its own, and rows of it.
    let bytes =
      kept +
      keyChanges.work +
      (decode === undefined
        ? 0
        : count.frames +
          2 * (count.values + count.text + result.rowCount * count.row) +
          count.work);
    // All that a first result takes, and any other one that is decoded anew.
    const whole =
      bytes +
      (decode === undefined
        ? count.values + count.text + count.work + result.rowCount * (count.row + ROW_WORK_BYTES)
        : 0) +
      (this.#keyed === null ? 0 : liveIndexBytes(result.rowCount));
    // Updates come one after the other: the room for the largest is enough for each.
    const update = Math.max(this.#account.headroom, whole);
    if (this.#input === null) {
      const reserve = () => this.#reserve(whole);
      if (whole + reserve() > this.#limit - this.#account.used)
        throw this.#refusal("live client decode", whole, reserve);
    }
    /** Refuses `more` that would stay in the room of later updates, which may grow a little too. */
    const staying = (more: number) => {
      if (
        way === "leaves room" &&
        this.#input !== null &&
        this.#used + more > this.#settled &&
        more > this.#limit - this.#account.used - update * (1 + GROWTH)
      )
        throw this.#refusal("live client decode", whole);
    };
    if (!this.#allocate(bytes)) throw this.#refusal("live client decode", bytes);
    let retained = false;
    try {
      const last =
        this.#input === null || way === "anew"
          ? null
          : { input: this.#input, rows: this.#state.getSnapshot().rows };
      let open: (charge: Charge) => LiveRowSource<R>;
      if (decode === undefined) {
        open = (charge) =>
          new DeliveredRows<R>(input, count, last, this.#options.key ?? null, charge);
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
        let rows: readonly R[];
        try {
          rows = await decode(adapted, io.signal);
        } finally {
          io.release();
        }
        open = (charge) => clonedLiveRows(rows, this.#options.key ?? null, charge);
      }
      if (!this.#current(token, signal)) return;
      const version = input.summary.lsn ?? 0;
      let reset = delivery.reset || (way === "anew" && this.#keyed !== null);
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
        this.#account.updates(this.#gcToken, whole);
        // Canonical labels/values remain raw even when the adapter changes R.
        this.#result = result as unknown as Result;
        this.#input = input;
        this.#cell = null;
        this.#snapshot = null;
      };
      if (this.#keyed !== null) {
        let previous = this.#keyed.getSnapshot();
        const reconciled = applyLiveRowSource(this.#keyed, open, version, {
          reset,
          keyChanges: changes,
          staying: (more) => staying(more + kept - this.#retained - bytes),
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
        const source = open((more) => {
          if (!this.#allocate(more)) throw this.#refusal("live client decode", more);
          bytes += more;
        });
        const len = source.length;
        if (this.#options.maxRows !== undefined && len > this.#options.maxRows)
          throw new RangeError("Live query exceeded its window limit");
        const next = new Array<R>(len);
        let same = 0;
        for (let i = 0; i < len; i++) {
          const old = previous[i];
          const row = source.row(i, old, i);
          next[i] = row;
          if (row === old) same++;
        }
        const delivered = source.finish();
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
        const places = kept + len * (source.rowBytes + ROW_PLACE_BYTES);
        staying(
          places +
            this.#values.bytes +
            delivered.sharedText +
            delivered.values -
            this.#retained -
            bytes,
        );
        this.#values.install(delivered, next, [], (row) => source.measure(row));
        install(places + this.#values.bytes);
        retained = true;
        this.#state.ready(
          allSame && !delivery.reset ? previous : Object.freeze(next),
          version,
          delivery.reset,
          versionChanged,
        );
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
  readonly refresh = (): Promise<void> => {
    if (this.#closed) return Promise.reject(liveStoreClosedError());
    if (this.#wait !== null) return this.#wait.promise;
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    this.#wait = { promise, resolve };
    try {
      if (this.#handle === null) {
        this.#unheld = false;
        this.#start();
      } else if (this.#state.getSnapshot().status !== "loading") {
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
      this.#account.updates(this.#gcToken, null);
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
