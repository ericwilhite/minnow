/**
 * Streaming evaluation of one window partition too large to hold:
 * memory is bounded by the frame, not the partition.
 *
 * The partition's rows are a spilled run, in order. A first pass (only when a function needs
 * it) counts the rows and takes whole-partition totals and the last row. The main pass reads
 * the pages once, keeping a deque of decoded pages and ring arrays per row (argument values,
 * sequential cumulative sums and counts, running extremes, peer groups, RANGE keys) only for
 * the rows some function can still need: from the earliest frame start (or lag target, or the
 * peer start an EXCLUDE needs) of the next row to output, to the rows read ahead. A row goes out
 * once every function's frame for it is complete: its frame end is read (ROWS / GROUPS / RANGE
 * offsets, peers, lead offsets) or the partition is over.
 *
 * Results equal the resident evaluator's (window-frames.ts) exactly:
 * - Exact integer sums and counts are differences of cumulative values (bigints past 2^53).
 * - Numeric aggregates combine exact summaries from the partition's spill pages.
 * - Float sums add the frame's members in order. A frame that starts at the partition's head
 *   uses the cumulative sum (itself a left-to-right sum), then adds the rest of the members in
 *   order. A moving frame re-adds its members from the ring.
 * - MIN / MAX take a running extreme for a head-anchored prefix, else scan the frame's members.
 *
 * Not streamed: a moving-head frame ending at UNBOUNDED FOLLOWING for float sums or non-numeric MIN/MAX,
 * the same with EXCLUDE (both would re-read the rest of the partition per row, as PostgreSQL
 * re-aggregates), lag/lead/ntile/nth_value amounts from a column, and nth_value past
 * `NTH_LIMIT`. `streamable` names them; the operator refuses such a partition past its
 * resident limit.
 */
import { isValidSlot, slotOf } from "./kernels/vectors.js";
import { DeferredInitPlanError } from "./kernels/compile.js";
import { noRoom } from "./errors.js";
import { expressionDataError } from "./expression-errors.js";
import { isFloat8Final, WindowFloat, type Float8Final } from "./window-float.js";
import { bigintBytes, MemoryAdmissionError } from "../memory/governor.js";
import type { DecimalResult } from "./kernels/decimal-div.js";
import {
  DecimalFrame,
  decimalWindowVector,
  isDecimalWindow,
  type DecimalChunk,
  type DecimalWindowKind,
} from "./window-decimal.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { BATCH_ROWS, type Batch } from "../vector/vector.js";
import { ColumnStore, nullConstant } from "./column-store.js";
import { keysEqual, markChanges, type SortColumn } from "./sort-keys.js";
import type { Slice, SlicedJob } from "./slices.js";
import type { SpilledRun } from "./spill-pages.js";
import {
  compareTarget,
  exactKeyMicros,
  IntervalTarget,
  keyMicros,
  pastSafe,
  targetOverflow,
  temporalKey,
  type TemporalKey,
} from "./window-interval.js";
import type { Charge, Pool, SpillIo } from "./spill-pool.js";
import { emptyWideChunks, WindowOwner, WindowPage } from "./window-owner.js";
import {
  better,
  SAFE_PREFIX,
  WINDOW_STEP_ROWS,
  floatRangeContains,
  membersOf,
  negativeOffset,
  readsEndFirst,
  WindowError,
  type Frame,
  type FrameBound,
} from "./window-frames.js";

/** nth_value's largest n a stream serves from its copy of the partition's first rows. */
const NTH_LIMIT = 4096;

interface StreamFunction {
  readonly offsetValue?: (batch: Batch) => Vector;
  readonly defaultValue?: (batch: Batch) => Vector;
  readonly plainDefault?: true;
  readonly fn: string;
  readonly arg: number | null;
  readonly amount?: number | { readonly column: number } | null;
  readonly fallback?: Vector | null;
  readonly frame: Frame | null;
  readonly type: PhysicalType;
}

export interface StreamSpec {
  readonly types: readonly PhysicalType[];
  readonly orderBy: readonly SortColumn[];
  readonly functions: readonly StreamFunction[];
}

const VALUE = new Set(["lag", "lead", "first_value", "last_value", "nth_value"]);

function integral(type: PhysicalType | undefined): boolean {
  return type?.kind === "int32" || type?.kind === "int64";
}

/** The frame a call uses (PostgreSQL's default when null). */
function effective(call: StreamFunction, ordered: boolean): Frame {
  if (call.frame !== null) return call.frame;
  const up: FrameBound = { kind: "unbounded-preceding", offset: null };
  return ordered
    ? { unit: "range", start: up, end: { kind: "current-row", offset: null }, exclude: "no-others" }
    : {
        unit: "rows",
        start: up,
        end: { kind: "unbounded-following", offset: null },
        exclude: "no-others",
      };
}

/** Why a call cannot stream, or null when it can. */
export function streamable(spec: StreamSpec, call: StreamFunction): string | null {
  if (call.offsetValue !== undefined) return `${call.fn} with an amount from a scalar expression`;
  const amount = call.amount;
  if (amount !== undefined && amount !== null && typeof amount !== "number")
    return `${call.fn} with an amount from a column`;
  if (call.fn === "nth_value" && typeof amount === "number" && amount > NTH_LIMIT)
    return `nth_value past ${String(NTH_LIMIT)}`;
  if (
    VALUE.has(call.fn) ||
    ["row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile"].includes(call.fn)
  )
    return null;
  const frame = effective(call, spec.orderBy.length > 0);
  const type = call.arg === null ? undefined : spec.types[call.arg];
  const exact =
    call.fn === "count" ||
    call.fn === "count_star" ||
    isDecimalWindow(call.fn, type?.kind) ||
    ((call.fn === "sum" || call.fn === "avg") && integral(type));
  if (frame.end.kind === "unbounded-following" && !exact)
    if (frame.start.kind !== "unbounded-preceding" || frame.exclude !== "no-others")
      return `${call.fn} over a moving frame to UNBOUNDED FOLLOWING`;
  return null;
}

/** Whether a call needs the partition's row count (or totals) before its first row. */
function needsCount(call: StreamFunction, ordered: boolean): boolean {
  if (call.fn === "ntile" || call.fn === "percent_rank" || call.fn === "cume_dist") return true;
  if (
    call.fn === "lag" ||
    call.fn === "lead" ||
    call.fn === "row_number" ||
    call.fn === "rank" ||
    call.fn === "dense_rank"
  )
    return false;
  return effective(call, ordered).end.kind === "unbounded-following";
}

/** One INTERVAL frame bound's targets by ring row (window-interval.ts). */
interface RowTargets {
  readonly next: IntervalTarget;
  /** The first row that `next` overflowed at; `values` holds the target before it. */
  overflowRow: number;
  values: Float64Array;
  /** Exact targets, live with `#keyBig`. */
  big: bigint[] | null;
}

/** Per-call state over the ring. */
interface CallState {
  readonly call: StreamFunction;
  readonly decimal: DecimalWindowKind | null;
  /** A one-row NULL of the call's type (made once, for the gathers of NULL results). */
  nullValue?: Vector;
  readonly frame: Frame;
  /** Which bound's error comes first on one row. */
  readonly endFirst: boolean;
  readonly exact: boolean;
  /** SUM / AVG keep cumulative sums; COUNT only counts. */
  readonly sums: boolean;
  /** MIN / MAX keep extremes, exactly (bigints) once an int64 value passes 2^53. */
  readonly extremes: boolean;
  /** Exact argument values and running extremes by ring row, once a value passes 2^53. */
  vBig: bigint[] | null;
  extremeBig: bigint[] | null;
  runExtremeBig: bigint | null;
  totalExtremeBig: bigint | null;
  /** Ring arrays: argument value, validity, cumulative sum / count through the row, running extreme. */
  v: Float64Array;
  ok: Uint8Array;
  sum: Float64Array;
  count: Float64Array;
  extreme: Float64Array;
  /** Exact cumulative sums past 2^53 (bigints, same indexing), else null. */
  big: bigint[] | null;
  /** Running totals while reading (the next row's cumulative values start from them). */
  runSum: number;
  readonly runFloat: WindowFloat | null;
  readonly totalFloat: WindowFloat | null;
  readonly scanFloat: WindowFloat | null;
  runError: number;
  totalError: number;
  squares: Float64Array | null;
  runBig: bigint | null;
  runCount: number;
  runExtreme: number;
  runSeen: boolean;
  /** Each ring row's targets for an INTERVAL frame offset: the start's, then the end's. */
  readonly targets: ReadonlyArray<RowTargets | null>;
  /** Pass A totals. */
  totalSum: number;
  totalBig: bigint | null;
  totalCount: number;
  totalExtreme: number;
  totalSeen: boolean;
  /** Value functions: the partition's first rows (nth / first) and its last row. */
  readonly headLimit: number;
  head: ColumnStore | null;
  last: ColumnStore | null;
}

export interface StreamHost {
  readonly io: SpillIo;
  readonly charge: Charge;
  /** Output and gather stores draw from the spill pool (room made per bounded step). */
  readonly pool: Pool;
  readonly slice: Slice;
  /** Stop only after a successfully delivered prefix. */
  readonly stopped?: () => boolean;
  /** Runs a subquery that a default turned out to read. */
  readonly resolveInitPlan?: (slot: number) => Promise<void>;
  /** Pushes `count` dense rows (payload columns then one column per function). */
  push(columns: Vector[], count: number): SlicedJob<void>;
  /** A numeric function's results as a vector of its type. */
  resultVector(
    call: StreamFunction,
    f: number,
    values: Float64Array,
    valid: Uint8Array,
    big: bigint[] | null,
    count: number,
    /** Integer AVG: the divisor of each row's exact sum. */
    divisors: Float64Array | null,
  ): FlatVector;
}

const SAFE = 9007199254740991;

/** A cumulative sum whose differences may pass 2^53 (or its value itself): it goes to bigints. */
function unsafePrefix(sum: number): boolean {
  return sum >= SAFE_PREFIX || sum <= -SAFE_PREFIX;
}

/** Charged bytes of one retained int64-derived bigint (up to 128 bits) and its array slot. */
export const BIGINT_BYTES = 48;

/** An int64 value past 2^53 (its double rounds: only its bigint is exact). */
function wide(x: { value: number; big: bigint | null }): boolean {
  return x.big !== null && (x.value > SAFE || x.value < -SAFE);
}

function numberAt(vector: Vector, row: number): { ok: boolean; value: number; big: bigint | null } {
  if (!isValidSlot(vector, row)) return { ok: false, value: 0, big: null };
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data;
  switch (data.layout) {
    case "i32":
    case "f32":
    case "f64":
    case "bool":
      return { ok: true, value: data.values[slot] ?? 0, big: null };
    case "int64": {
      if (data.values.repr === "safe")
        return { ok: true, value: data.values.values[slot] ?? 0, big: null };
      const v = data.values.values[slot] ?? 0n;
      return { ok: true, value: Number(v), big: v };
    }
    default:
      return { ok: true, value: 0, big: null };
  }
}

/** Streams one spilled partition (see the module comment). */
export class PartitionStream {
  readonly #calls: CallState[];
  readonly #ordered: boolean;
  readonly #readyThroughRead: boolean;
  #n = -1;
  /** Peer groups in the partition (the counting pass), or −1 when not counted. */
  #totalGroups = -1;
  #pages: WindowPage[] = [];
  /** Partition rows read (the next row the reader gives is `#read`). */
  #read = 0;
  #ended = false;
  /** Ring base and capacity (rows `#base … #read` live in the ring arrays). */
  #base = 0;
  #capacity = 0;
  #ring: WindowOwner<Array<Float64Array | Uint8Array | bigint[]>> | null = null;
  #result: WindowOwner<{
    values: Float64Array[];
    valid: Uint8Array[];
    bigs: Array<bigint[] | null>;
    divisors: Array<Float64Array | null>;
  }> | null = null;
  #decimalResults: WindowOwner<Array<Array<DecimalResult | null> | undefined>> | null = null;
  #decimalFrames: Array<DecimalFrame | null> = [];
  #decimalPage: WindowPage | null = null;
  #decimalRows = 0;
  #closed = false;
  // Peer groups: each row's group, each group's first row (from `#groupBase`).
  #group = new Float64Array(0);
  #groupStarts: number[] = [];
  #groupBase = 0;
  #groups = 0;
  #key = new Float64Array(0);
  #keyOk = new Uint8Array(0);
  /** Exact RANGE keys by ring row, once a key passes 2^53 (else null). */
  #keyBig: bigint[] | null = null;
  /** Whether a call has a RANGE frame (its offsets compare the first key). */
  readonly #ranged: boolean;
  /** The first key's kind when a frame has an INTERVAL offset: `#key` then holds microseconds. */
  readonly #temporal: TemporalKey | null;
  /** The first row whose date no timestamp can hold: an INTERVAL frame edge cannot pass it. */
  #farRow = Number.POSITIVE_INFINITY;
  #defaultRow: WindowOwner<Uint16Array> | null = null;
  /** Bigint ring arrays live (each charged BIGINT_BYTES a ring slot). */
  #bigArrays = 0;
  readonly #prev: ColumnStore;
  #prevVectors: Vector[] = [];
  /** The current page's peer changes (`markChanges`), charged as it grows. */
  #changed: WindowOwner<Uint8Array> | null = null;
  readonly #orderColumns: readonly number[];
  readonly #maxHeadLimit: number;
  readonly #gathers: Array<ColumnStore | null>;
  readonly #out: ColumnStore;

  constructor(
    readonly spec: StreamSpec,
    readonly host: StreamHost,
    // Tests can model retired peer groups without materializing their input rows.
    retiredGroups = 0,
  ) {
    this.#groups = this.#groupBase = retiredGroups;
    this.#ordered = spec.orderBy.length > 0;
    this.#ranged = spec.functions.some((call) => call.frame?.unit === "range");
    this.#temporal = spec.functions.some(
      (call) => call.frame?.start.interval !== undefined || call.frame?.end.interval !== undefined,
    )
      ? temporalKey(spec.types[spec.orderBy[0]?.column ?? 0])
      : null;
    this.#orderColumns = spec.orderBy.map((key) => key.column);
    this.#prev = new ColumnStore(
      this.#orderColumns.map((c) => spec.types[c] ?? { kind: "int32", bits: 32 }),
      host.charge,
      { chunkRows: 1, varlenBytes: 64 },
    );
    // Leave headroom in the 1 MiB spill pool for value gathers and decoded pages.
    this.#out = new ColumnStore(spec.types, host.pool, { targetBytes: 256 << 10 });
    this.#calls = spec.functions.map((call) => {
      const type = call.arg === null ? undefined : spec.types[call.arg];
      const frame = effective(call, this.#ordered);
      const headLimit =
        call.arg === null
          ? 0
          : call.fn === "first_value"
            ? 1
            : call.fn === "nth_value" && typeof call.amount === "number" && call.amount > 0
              ? Math.min(NTH_LIMIT, call.amount)
              : 0;
      const needsLast =
        call.fn === "last_value" && call.arg !== null && frame.end.kind === "unbounded-following";
      const decimal = isDecimalWindow(call.fn, type?.kind) ? call.fn : null;
      const floating =
        (call.fn === "sum" || isFloat8Final(call.fn)) && !integral(type) && decimal === null;
      return {
        call,
        decimal,
        frame,
        endFirst: readsEndFirst(spec.functions, frame),
        exact: call.fn === "count" || call.fn === "count_star" || integral(type),
        sums: call.fn === "sum" || isFloat8Final(call.fn),
        extremes: call.fn === "min" || call.fn === "max",
        vBig: null,
        extremeBig: null,
        runExtremeBig: null,
        totalExtremeBig: null,
        v: new Float64Array(0),
        ok: new Uint8Array(0),
        sum: new Float64Array(0),
        count: new Float64Array(0),
        extreme: new Float64Array(0),
        big: null,
        runSum: floating && call.fn === "sum" ? -0 : 0,
        runFloat: floating
          ? new WindowFloat(call.fn !== "sum", call.fn === "sum" && type?.kind === "float32")
          : null,
        totalFloat: floating
          ? new WindowFloat(call.fn !== "sum", call.fn === "sum" && type?.kind === "float32")
          : null,
        scanFloat: floating
          ? new WindowFloat(call.fn !== "sum", call.fn === "sum" && type?.kind === "float32")
          : null,
        runError: -1,
        totalError: -1,
        squares: floating && call.fn !== "sum" ? new Float64Array(0) : null,
        runBig: null,
        runCount: 0,
        runExtreme: Number.NaN,
        runSeen: false,
        targets: [frame.start, frame.end].map((bound, index) =>
          bound.interval === undefined || this.#temporal === null
            ? null
            : {
                next: new IntervalTarget(
                  bound.interval,
                  this.#temporal,
                  bound.kind === "preceding",
                  index === 1,
                  spec.orderBy[0]?.direction === "desc",
                ),
                overflowRow: Number.POSITIVE_INFINITY,
                values: new Float64Array(0),
                big: null,
              },
        ),
        totalSum: floating && call.fn === "sum" ? -0 : 0,
        totalBig: null,
        totalCount: 0,
        totalExtreme: Number.NaN,
        totalSeen: false,
        headLimit,
        head:
          headLimit > 0
            ? new ColumnStore([type ?? call.type], host.charge, {
                chunkRows: headLimit === 1 ? 1 : 2048,
                varlenBytes: headLimit === 1 ? 64 : 4096,
              })
            : null,
        last: needsLast
          ? new ColumnStore([type ?? call.type], host.charge, { chunkRows: 1, varlenBytes: 64 })
          : null,
      };
    });
    this.#maxHeadLimit = this.#calls.reduce((max, state) => Math.max(max, state.headLimit), 0);
    const notAhead = (bound: FrameBound): boolean =>
      bound.kind === "unbounded-preceding" ||
      bound.kind === "current-row" ||
      (bound.kind === "preceding" && bound.offset !== null && bound.offset >= 0);
    this.#readyThroughRead = this.#calls.every(
      ({ call, frame, sums, extremes }) =>
        (sums || extremes || call.fn === "count" || call.fn === "count_star") &&
        frame.unit === "rows" &&
        frame.exclude === "no-others" &&
        notAhead(frame.start) &&
        notAhead(frame.end),
    );
    this.#gathers = spec.functions.map((call) =>
      VALUE.has(call.fn)
        ? new ColumnStore([call.type], host.pool, { targetBytes: 256 << 10, varlenBytes: 4096 })
        : null,
    );
  }

  /** Frees everything it holds. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#defaultRow?.release();
    this.#defaultRow = null;
    for (const page of this.#pages) page.release();
    this.#pages = [];
    for (const frame of this.#decimalFrames) frame?.close();
    this.#decimalFrames = [];
    this.#releaseDecimalPage();
    this.#releaseDecimalResults();
    this.#result?.release();
    this.#result = null;
    // The access fields borrow the ring's arrays. Drop them before releasing its charge.
    this.#keyBig = null;
    this.#group = this.#key = new Float64Array(0);
    this.#keyOk = new Uint8Array(0);
    this.#groupStarts.length = 0;
    for (const state of this.#calls) {
      if (state.head !== null) emptyWideChunks(state.head);
      if (state.last !== null) emptyWideChunks(state.last);
      state.head?.close();
      state.last?.close();
    }
    this.#calls.length = 0;
    this.#ring?.release();
    this.#ring = null;
    this.#prevVectors.length = 0;
    this.#prev.close();
    this.#changed?.release();
    this.#changed = null;
    // Both lend their chunk as batch columns.
    emptyWideChunks(this.#out);
    this.#out.close();
    for (const gather of this.#gathers) {
      if (gather !== null) emptyWideChunks(gather);
      gather?.close();
    }
  }

  *run(run: SpilledRun): SlicedJob<void> {
    this.#decimalRows = run.rows;
    if (
      this.#calls.some(
        (state) =>
          !(state.decimal !== null && state.frame.unit === "rows") &&
          needsCount(state.call, this.#ordered),
      )
    )
      yield* this.#count(run);
    yield* this.#main(run);
  }

  // --- pass A ----------------------------------------------------------------------------

  *#readPage(run: SpilledRun, p: number, start: number): SlicedJob<WindowPage> {
    let loaded: WindowPage | null = null;
    // An output row is a copy of one of the page's rows and a value for each gather, each in a
    // buffer that at most doubles.
    const copies = 1 + this.#gathers.filter((gather) => gather !== null).length;
    const beside = copies * 2 * (run.pages[p]?.length ?? 0) + (64 << 10);
    yield WindowPage.read(this.host.io, run, p, start, this.spec.types, beside).then((page) => {
      if (this.#closed) page.release();
      else {
        this.#pages.push(page);
        loaded = page;
      }
    });
    const page = loaded as WindowPage | null;
    if (page === null) throw new RangeError("A window page was not read");
    return page;
  }

  #releaseDecimalPage(): void {
    this.#decimalPage?.release();
    this.#decimalPage = null;
  }

  #releaseDecimalResults(): void {
    this.#decimalResults?.release();
    this.#decimalResults = null;
  }

  async #loadDecimalPage(run: SpilledRun, page: number, start: number): Promise<void> {
    const loaded = await WindowPage.read(this.host.io, run, page, start, this.spec.types);
    if (this.#closed) loaded.release();
    else this.#decimalPage = loaded;
  }

  /** A boundary may address an old prefix or a future suffix, independent of ring retention. */
  *#decimalChunk(run: SpilledRun, arg: number, row: number): SlicedJob<DecimalChunk> {
    let page = this.#pageOf(row) ?? this.#decimalPage;
    if (page === null || row < page.start || row >= page.start + page.rows) {
      const location = run.pageAtRow(row);
      this.#releaseDecimalPage();
      yield this.#loadDecimalPage(run, location.page, location.start);
      page = this.#decimalPage;
      if (page === null) throw new RangeError("A numeric window page was not read");
    }
    // A suspended frame may keep this handle, but not an independent view of the bytes.
    return { start: page.start, page, column: arg };
  }

  *#count(run: SpilledRun): SlicedJob<void> {
    let n = 0;
    let groups = 0;
    const prev = this.#prev;
    for (let p = 0; p < run.pages.length; p++) {
      const page = yield* this.#readPage(run, p, n);
      try {
        for (const state of this.#calls) {
          const arg = state.call.arg;
          if (arg !== null && state.decimal === null && !VALUE.has(state.call.fn)) {
            const vector = page.columns[arg];
            if (vector === undefined) continue;
            for (let r = 0; r < page.rows; r++) {
              const x = numberAt(vector, r);
              if (!x.ok) continue;
              state.totalCount++;
              if (state.sums) {
                if (state.totalFloat !== null) {
                  state.totalFloat.add(x.value);
                  state.totalSum = state.totalFloat.sum;
                  if (state.totalError < 0 && state.totalFloat.bad) state.totalError = n + r;
                } else if (
                  state.exact &&
                  (state.totalBig !== null ||
                    x.big !== null ||
                    unsafePrefix(state.totalSum + x.value))
                ) {
                  state.totalBig =
                    (state.totalBig ?? BigInt(state.totalSum)) + (x.big ?? BigInt(x.value));
                } else state.totalSum += x.value;
              }
              if (state.extremes) {
                const max = state.call.fn === "max";
                if (state.totalExtremeBig !== null || wide(x)) {
                  const v = x.big ?? BigInt(x.value);
                  const best =
                    state.totalExtremeBig ?? (state.totalSeen ? BigInt(state.totalExtreme) : null);
                  state.totalExtremeBig = best === null || (max ? v > best : v < best) ? v : best;
                  state.totalExtreme = Number(state.totalExtremeBig);
                } else if (!state.totalSeen || better(x.value, state.totalExtreme, max))
                  state.totalExtreme = x.value;
                state.totalSeen = true;
              }
            }
          }
          if (state.last !== null && arg !== null && page.rows > 0) {
            const vector =
              page.columns[arg] ?? (state.nullValue ??= nullConstant(state.call.type, 1));
            state.last.reset(true);
            if (state.last.append([vector], null, page.rows - 1, 1) === 0) {
              const need = state.last.appendNeed([vector], page.rows - 1);
              if (need > 0 && this.host.charge.grant.reclaimRoom !== undefined)
                yield this.host.charge.grant
                  .reclaimRoom(need, this.host.io.context.signal)
                  .then(() => undefined);
              if (state.last.append([vector], null, page.rows - 1, 1) !== 1)
                throw noRoom("window", need, "a partition's last value");
            }
          }
        }
        // Peer groups (the last group's end is then known without reading ahead).
        const types = this.spec.types;
        const order = this.spec.orderBy;
        for (let r = 0; r < page.rows; r++) {
          const same =
            n + r > 0 &&
            (r === 0
              ? keysEqual(types, order, this.#prevVectors, 0, page.columns, r)
              : keysEqual(types, order, page.columns, r - 1, page.columns, r));
          if (!same) groups++;
        }
        if (page.rows > 0 && this.#orderColumns.length > 0) {
          prev.reset();
          prev.append(
            this.#orderColumns.map(
              (c) => page.columns[c] ?? nullConstant({ kind: "int32", bits: 32 }, 1),
            ),
            null,
            page.rows - 1,
            1,
          );
          const held = prev.vectors();
          this.#prevVectors = [];
          this.#orderColumns.forEach((c, k) => {
            const v = held[k];
            if (v !== undefined) this.#prevVectors[c] = v;
          });
        }
        n += page.rows;
      } finally {
        this.#pages.pop()?.release();
      }
      if (this.host.slice.due()) yield;
    }
    this.#prevVectors = [];
    prev.reset();
    this.#n = n;
    this.#totalGroups = groups;
  }

  // --- the ring --------------------------------------------------------------------------

  /** Grows or compacts the ring so row `#read` fits (keeping rows from `keep`). */
  #fit(keep: number): void {
    const need = this.#read - this.#base + 1;
    if (need <= this.#capacity) return;
    // Rows before `keep` are no longer needed: slide the live rows down when that frees half.
    const drop = Math.max(0, keep - this.#base);
    if (drop >= this.#capacity / 2 && drop > 0) {
      this.#slide(drop);
      return;
    }
    const capacity = Math.max(1024, this.#capacity * 2);
    const bytes = capacity * this.#perRow() + this.#bigArrays * BIGINT_BYTES;
    // The new arrays are charged in full while the old ones are still live (governor rule 4:
    // the overlap), and the old charge goes once they are copied.
    if (!this.host.charge.allocate(bytes)) {
      if (drop === 0) throw noRoom("window", bytes, "the rows of a frame");
      this.#slide(drop);
      return;
    }
    const old = this.#ring;
    const arrays: Array<Float64Array | Uint8Array | bigint[]> = [];
    const ring = (this.#ring = new WindowOwner(arrays, this.host.charge, bytes));
    const grow = <T extends Float64Array | Uint8Array>(old: T, make: (n: number) => T): T => {
      const next = make(capacity);
      next.set(old.subarray(0, this.#read - this.#base));
      arrays.push(next);
      ring.own(next);
      return next;
    };
    this.#group = grow(this.#group, (n) => new Float64Array(n));
    this.#key = grow(this.#key, (n) => new Float64Array(n));
    this.#keyOk = grow(this.#keyOk, (n) => new Uint8Array(n));
    for (const s of this.#calls) {
      s.v = grow(s.v, (n) => new Float64Array(n));
      s.ok = grow(s.ok, (n) => new Uint8Array(n));
      s.sum = grow(s.sum, (n) => new Float64Array(n));
      s.count = grow(s.count, (n) => new Float64Array(n));
      s.extreme = grow(s.extreme, (n) => new Float64Array(n));
      if (s.squares !== null) s.squares = grow(s.squares, (n) => new Float64Array(n));
      for (const target of s.targets)
        if (target !== null) target.values = grow(target.values, (n) => new Float64Array(n));
    }
    // Bigint backing arrays also grow at explicit capacities: no uncharged push/splice
    // spare capacity. Their replacements overlap the old arrays under the charge above.
    const growBig = (array: bigint[] | null): bigint[] | null => {
      if (array === null) return null;
      const next = new Array<bigint>(capacity);
      for (let i = 0; i < this.#read - this.#base; i++) next[i] = array[i] ?? 0n;
      arrays.push(next);
      return next;
    };
    this.#keyBig = growBig(this.#keyBig);
    for (const s of this.#calls) {
      s.big = growBig(s.big);
      s.vBig = growBig(s.vBig);
      s.extremeBig = growBig(s.extremeBig);
      for (const target of s.targets) if (target !== null) target.big = growBig(target.big);
    }
    this.#capacity = capacity;
    old?.release();
  }

  /** Ring bytes a row: the typed arrays, and each live bigint array's slot (BIGINT_BYTES). */
  #perRow(): number {
    return (
      8 +
      9 +
      this.#calls.length * (8 + 1 + 8 + 8 + 8) +
      this.#calls.filter((s) => s.squares !== null).length * 8 +
      this.#calls.reduce((sum, s) => sum + s.targets.filter((t) => t !== null).length, 0) * 8 +
      this.#bigArrays * BIGINT_BYTES
    );
  }

  /**
   * A bigint ring array goes live (exact sums, extremes or RANGE keys): its slots are charged
   * for the ring's capacity now, and with every ring growth after.
   */
  #newBigArray(): bigint[] {
    const bytes = (Math.max(this.#capacity, 1024) + 1) * BIGINT_BYTES;
    if (!this.host.charge.allocate(bytes)) throw noRoom("window", bytes, "a frame's exact values");
    const ring = this.#ring;
    const arrays = ring?.value;
    if (ring === null || arrays == null) throw new RangeError("Window ring was not allocated");
    ring.addCharge(bytes);
    this.#bigArrays++;
    const array = new Array<bigint>(this.#capacity);
    arrays.push(array);
    return array;
  }

  /** MIN / MAX: exact values and extremes from ring row `at` on (earlier ones were safe). */
  #widen(s: CallState, at: number): void {
    s.vBig = this.#newBigArray();
    s.extremeBig = this.#newBigArray();
    for (let k = 0; k < at; k++) {
      s.vBig[k] = s.ok[k] === 1 ? BigInt(s.v[k] ?? 0) : 0n;
      s.extremeBig[k] = (s.count[k] ?? 0) > 0 ? BigInt(s.extreme[k] ?? 0) : 0n;
    }
    if (s.runSeen) s.runExtremeBig = BigInt(s.runExtreme);
  }

  #slide(drop: number): void {
    const live = this.#read - this.#base - drop;
    const move = (a: Float64Array | Int32Array | Uint8Array) => a.copyWithin(0, drop, drop + live);
    move(this.#group);
    move(this.#key);
    move(this.#keyOk);
    const moveBig = (array: bigint[] | null) => {
      if (array === null) return;
      array.copyWithin(0, drop, drop + live);
      array.fill(0n, live);
    };
    for (const s of this.#calls) {
      move(s.v);
      move(s.ok);
      move(s.sum);
      move(s.count);
      move(s.extreme);
      if (s.squares !== null) move(s.squares);
      moveBig(s.big);
      moveBig(s.vBig);
      moveBig(s.extremeBig);
      for (const target of s.targets) {
        if (target === null) continue;
        move(target.values);
        moveBig(target.big);
      }
    }
    moveBig(this.#keyBig);
    this.#base += drop;
  }

  // --- the main pass ---------------------------------------------------------------------

  /** The page's peer changes (row r against row r − 1, for r ≥ 1). */
  #pageChanges(columns: readonly FlatVector[], rows: number): Uint8Array | null {
    if (this.#orderColumns.length === 0) return null;
    let changed = this.#changed?.value;
    if (changed == null || rows > changed.length) {
      const size = Math.max(rows, 2 * (changed?.length ?? 0), 512);
      if (!this.host.charge.allocate(size)) throw noRoom("window", size, "a page's peer flags");
      changed = new Uint8Array(size);
      this.#changed?.release();
      this.#changed = new WindowOwner(changed, this.host.charge, size);
    }
    changed.fill(0, 0, rows);
    markChanges(this.spec.types, this.spec.orderBy, columns, rows, changed);
    return changed;
  }

  /** Takes row `#read` from the page (row r) into the ring. */
  #take(
    columns: readonly FlatVector[],
    changed: Uint8Array | null,
    rows: number,
    r: number,
    keep: number,
  ): void {
    this.#fit(keep);
    const j = this.#read;
    const at = j - this.#base;
    // Peer group: a new one when the ORDER BY keys differ from the previous row's (within the
    // page: its flags; its first row: the last row of the page before, kept in `#prev`).
    const same =
      j > 0 &&
      (changed === null ||
        (r > 0
          ? changed[r] === 0
          : keysEqual(this.spec.types, this.spec.orderBy, this.#prevVectors, 0, columns, r)));
    if (!same) {
      this.#groupStarts.push(j);
      this.#groups++;
    }
    this.#group[at] = this.#groups - 1;
    if (changed !== null && r === rows - 1) {
      this.#prev.reset();
      this.#prev.append(
        this.#orderColumns.map((c) => columns[c] ?? nullConstant({ kind: "int32", bits: 32 }, 1)),
        null,
        r,
        1,
      );
      const held = this.#prev.vectors();
      const vectors: Vector[] = [];
      this.#orderColumns.forEach((c, k) => {
        const v = held[k];
        if (v !== undefined) vectors[c] = v;
      });
      this.#prevVectors = vectors;
    }
    if (changed !== null && this.#ranged) {
      const key = numberAt(
        columns[this.#orderColumns[0] ?? 0] ?? nullConstant({ kind: "int32", bits: 32 }, 1),
        r,
      );
      if (this.#temporal !== null) {
        key.value = keyMicros(this.#temporal, key.value, key.big);
        if (key.ok && Number.isNaN(key.value)) this.#farRow = Math.min(this.#farRow, j);
      }
      this.#key[at] = key.value;
      this.#keyOk[at] = key.ok ? 1 : 0;
      if (this.#temporal !== null) this.#setTargets(at, key);
      // A RANGE key past 2^53 keeps its exact value.
      else if (this.#keyBig === null && key.ok && wide(key)) {
        this.#keyBig = this.#newBigArray();
        for (let k = 0; k < at; k++) this.#keyBig[k] = BigInt(this.#key[k] ?? 0);
      }
      if (this.#keyBig !== null)
        this.#keyBig[at] = key.ok ? exactKeyMicros(key.value, key.big) : 0n;
    }
    for (const s of this.#calls) {
      const arg = s.call.arg;
      if (s.decimal !== null) continue;
      if (arg === null) {
        s.ok[at] = 1;
        s.count[at] = ++s.runCount;
        continue;
      }
      if (VALUE.has(s.call.fn)) continue;
      const x = numberAt(columns[arg] ?? nullConstant(s.call.type, 1), r);
      s.v[at] = x.value;
      s.ok[at] = x.ok ? 1 : 0;
      if (s.extremes && s.vBig === null && x.ok && wide(x)) this.#widen(s, at);
      if (s.vBig !== null) s.vBig[at] = x.ok ? (x.big ?? BigInt(x.value)) : 0n;
      if (x.ok) {
        s.runCount++;
        if (s.sums) {
          if (s.runFloat !== null) {
            s.runFloat.add(x.value);
            s.runSum = s.runFloat.sum;
            if (s.runError < 0 && s.runFloat.bad) s.runError = j;
          } else if (
            s.exact &&
            (s.runBig !== null || x.big !== null || unsafePrefix(s.runSum + x.value))
          ) {
            if (s.big === null) {
              s.big = this.#newBigArray();
              for (let k = 0; k < at; k++) s.big[k] = BigInt(s.sum[k] ?? 0);
            }
            s.runBig = (s.runBig ?? BigInt(s.runSum)) + (x.big ?? BigInt(x.value));
          } else s.runSum += x.value;
        }
        if (s.extremes) {
          const max = s.call.fn === "max";
          if (s.vBig !== null) {
            const v = s.vBig[at] ?? 0n;
            const best = s.runExtremeBig;
            s.runExtremeBig = best === null || (max ? v > best : v < best) ? v : best;
            s.runExtreme = Number(s.runExtremeBig);
          } else if (!s.runSeen || better(x.value, s.runExtreme, max)) s.runExtreme = x.value;
          s.runSeen = true;
        }
      }
      s.sum[at] = s.runSum;
      if (s.squares !== null) s.squares[at] = s.runFloat?.squares ?? 0;
      if (s.big !== null) s.big[at] = s.runBig ?? BigInt(s.runSum);
      s.count[at] = s.runCount;
      s.extreme[at] = s.runSeen ? s.runExtreme : Number.NaN;
      if (s.extremeBig !== null) s.extremeBig[at] = s.runExtremeBig ?? 0n;
    }
    this.#read++;
  }

  /** A row's targets for each INTERVAL bound; exact arrays go live when one needs them. */
  #setTargets(at: number, key: { ok: boolean; value: number; big: bigint | null }): void {
    let exact = key.ok && pastSafe(key.value);
    for (const s of this.#calls)
      for (const target of s.targets) {
        if (target === null) continue;
        if (key.ok) {
          target.next.next(key.value, key.big);
          if (target.next.overflowed)
            target.overflowRow = Math.min(target.overflowRow, this.#base + at);
        }
        target.values[at] = key.ok ? target.next.value : 0;
        exact ||= key.ok && pastSafe(target.next.value);
      }
    const widen = (values: Float64Array): bigint[] => {
      const big = this.#newBigArray();
      for (let k = 0; k < at; k++) big[k] = exactKeyMicros(values[k] ?? 0, null);
      return big;
    };
    if (exact) this.#keyBig ??= widen(this.#key);
    if (this.#keyBig === null) return;
    for (const s of this.#calls)
      for (const target of s.targets) {
        if (target === null) continue;
        target.big ??= widen(target.values);
        target.big[at] = key.ok ? target.next.big : 0n;
      }
  }

  /** The first row of group g, or −1 when not known yet. */
  #groupStart(g: number): number {
    if (g < 0) return 0;
    if (this.#totalGroups >= 0 && g >= this.#totalGroups) return this.#n;
    if (g >= this.#groups) return this.#ended ? this.#total() : -1;
    return this.#groupStarts[g - this.#groupBase] ?? -1;
  }

  /** The last row of group g, or −1 when not known yet. */
  #groupEnd(g: number): number {
    if (this.#totalGroups >= 0 && g >= this.#totalGroups - 1) return this.#n - 1;
    if (g >= this.#groups) return this.#ended ? this.#total() - 1 : -1;
    if (g + 1 < this.#groups) return (this.#groupStarts[g + 1 - this.#groupBase] ?? 0) - 1;
    return this.#ended ? this.#read - 1 : -1;
  }

  #total(): number {
    return this.#n >= 0 ? this.#n : this.#read;
  }

  #groupOf(i: number): number {
    return this.#group[i - this.#base] ?? 0;
  }

  /** One bound of row i's frame for a state, or null when not known yet. */
  #bound(s: CallState, i: number, b: FrameBound, end: boolean): number | null {
    const frame = s.frame;
    {
      switch (b.kind) {
        case "unbounded-preceding":
          return 0;
        case "unbounded-following":
          if (s.decimal !== null) return this.#decimalRows - 1;
          return this.#n >= 0 ? this.#n - 1 : this.#ended ? this.#read - 1 : null;
        case "current-row": {
          if (frame.unit === "rows") return i;
          const group = this.#groupOf(i);
          if (!end) return this.#groupStart(group);
          const pe = this.#groupEnd(group);
          return pe < 0 ? null : pe;
        }
      }
      const offset = b.offset;
      if (offset === null) throw new WindowError("frame offset must not be null", "22004");
      if (frame.unit !== "range" || this.#keyOk[i - this.#base] === 1) {
        if (b.interval !== undefined && Number.isNaN(this.#key[i - this.#base]))
          throw targetOverflow();
        if (offset < 0 || Number.isNaN(offset)) throw negativeOffset();
      }
      const sign = b.kind === "preceding" ? -1 : 1;
      if (frame.unit === "rows") {
        const at = i + sign * offset;
        if (s.decimal !== null)
          return end
            ? Math.min(at, this.#decimalRows - 1)
            : Math.min(Math.max(0, at), this.#decimalRows);
        if (end) {
          if (at < this.#read) return at;
          return this.#ended ? this.#read - 1 : null;
        }
        if (at <= 0) return 0;
        if (at < this.#read) return at;
        return this.#ended ? this.#read : null;
      }
      const g = this.#groupOf(i);
      if (frame.unit === "groups") {
        const target = g + sign * offset;
        if (end) {
          if (target < 0) return -1;
          const e = this.#groupEnd(target);
          return e < 0 ? null : e;
        }
        const st = this.#groupStart(target);
        return st < 0 ? null : st;
      }
      const target = s.targets[end ? 1 : 0];
      const edge =
        target !== null && target !== undefined
          ? this.#targetBound(i, target, end, this.#groupStart(g), this.#groupEnd(g))
          : this.#rangeBound(i, sign * offset, end, this.#groupStart(g), this.#groupEnd(g));
      // A search that ends at the ring's own edge found no row before it. `#keepFrom` drops rows
      // that an edge can still reach only from the first peer group: the edge is before that.
      if (this.#base > 0 && edge === (end ? this.#base - 1 : this.#base)) return end ? -1 : 0;
      return edge;
    }
  }

  /**
   * Frame bounds of row i for a state: [s, e] (e may be n − 1 past the rows read when the
   * count is known), or null when not known yet. PostgreSQL has settled the first bound, or
   * raised its error, before it looks at the second.
   */
  #bounds(s: CallState, i: number): [number, number] | null {
    const { start, end } = s.frame;
    const first = this.#bound(s, i, s.endFirst ? end : start, s.endFirst);
    if (first === null) return null;
    const second = this.#bound(s, i, s.endFirst ? start : end, !s.endFirst);
    if (second === null) return null;
    return s.endFirst ? [second, first] : [first, second];
  }

  /** `#rangeBound` for an INTERVAL offset: a search of the sorted keys for row i's own target. */
  #targetBound(
    i: number,
    targets: RowTargets,
    end: boolean,
    ps: number,
    pe: number,
  ): number | null {
    const at = i - this.#base;
    if (this.#keyOk[at] !== 1) return end ? (pe < 0 ? null : pe) : ps;
    const target = targets.values[at] ?? 0;
    if (Number.isNaN(target)) throw targetOverflow();
    const overflowed = i >= targets.overflowRow;
    // The row's own key: its peers' edge, whatever peers have left the ring.
    if (!overflowed && target === this.#key[at] && !pastSafe(target)) {
      // PostgreSQL compares the row after the peers too.
      if (end && pe + 1 === this.#farRow) throw targetOverflow();
      return end ? (pe < 0 ? null : pe) : ps;
    }
    const targetBig = targets.big?.[at] ?? 0n;
    const descending = this.spec.orderBy[0]?.direction === "desc";
    const nullLow = this.spec.orderBy[0]?.nulls === "first";
    // −1, 0, 1: row j's key (along the direction) against the target; NULLs below or above.
    const cmp = (j: number): number => {
      const k = j - this.#base;
      if (this.#keyOk[k] !== 1) return nullLow ? -1 : 1;
      return compareTarget(
        this.#key[k] ?? 0,
        this.#keyBig?.[k] ?? 0n,
        target,
        targetBig,
        descending,
      );
    };
    // The first ring row past the target (an end) or not before it (a start).
    let low = this.#base;
    let high = Math.min(this.#read, this.#farRow);
    while (low < high) {
      const middle = (low + high) >>> 1;
      const order = cmp(middle);
      if (end ? order <= 0 : order < 0) low = middle + 1;
      else high = middle;
    }
    if (low >= this.#read && !this.#ended) return null;
    // PostgreSQL compares row `low`, where the edge stops, with this row's own target.
    if (low < this.#read && this.#keyOk[low - this.#base] === 1)
      if (overflowed || low === this.#farRow) throw targetOverflow();
    if (end) return low - 1;
    return low >= this.#read ? this.#total() : low;
  }

  /** The first ring row of row j's peers. */
  #peersFrom(j: number): number {
    const at = j - this.#base;
    const group = this.#group[at] ?? 0;
    // Most groups are one row.
    if (at === 0 || this.#group[at - 1] !== group) return j;
    return Math.max(this.#base, this.#groupStart(group));
  }

  /** The last ring row of row j's peers. */
  #peersTo(j: number): number {
    const at = j - this.#base;
    const group = this.#group[at] ?? 0;
    if (j + 1 >= this.#read || this.#group[at + 1] !== group) return j;
    const end = this.#groupEnd(group);
    return end < 0 ? this.#read - 1 : Math.min(end, this.#read - 1);
  }

  /** RANGE offset bound of row i (keys sorted along the direction; NULLs frame their peers). */
  #rangeBound(i: number, delta: number, end: boolean, ps: number, pe: number): number | null {
    const at = i - this.#base;
    if (this.#keyOk[at] !== 1) return end ? (pe < 0 ? null : pe) : ps;
    if (this.#keyBig !== null) return this.#rangeBoundExact(i, delta, end);
    const base = this.#key[at] ?? 0;
    // Finite offsets cannot move an infinity; no offset moves a NaN. Their boundary is
    // the peer edge even when older peer rows have left the ring.
    if (Number.isNaN(base) || (!Number.isFinite(base) && Number.isFinite(delta)))
      return end ? (pe < 0 ? null : pe) : ps;
    const descending = this.spec.orderBy[0]?.direction === "desc";
    const nullsFirst = this.spec.orderBy[0]?.nulls === "first";
    const contains = (j: number) =>
      this.#keyOk[j - this.#base] !== 1
        ? end
          ? nullsFirst
          : !nullsFirst
        : floatRangeContains(
            this.#key[j - this.#base] ?? 0,
            this.#key[at] ?? 0,
            delta,
            descending,
            end,
          );
    // Find either side of i: offsets leave NaN/infinity peers unchanged, so the boundary
    // need not lie on the side of i suggested by the offset's sign. Peers have one key.
    let j = i;
    if (end) {
      while (j >= this.#base && !contains(j)) j = this.#peersFrom(j) - 1;
      while (j + 1 < this.#read && contains(j + 1)) j = this.#peersTo(j + 1);
      if (j + 1 >= this.#read && !this.#ended) return null;
      return j;
    }
    while (j > this.#base && contains(j - 1)) j = this.#peersFrom(j - 1);
    while (j < this.#read && !contains(j)) j = this.#peersTo(j) + 1;
    if (j >= this.#read) return this.#ended ? this.#total() : null;
    return j;
  }

  /**
   * `#rangeBound` over exact int64 keys (a key passed 2^53): the same walks, in bigints, the
   * offset applied exactly. NULL keys are below or above every value.
   */
  #rangeBoundExact(i: number, delta: number, end: boolean): number | null {
    const keys = this.#keyBig;
    if (keys === null) return null;
    if (!Number.isInteger(delta))
      throw new RangeError("A RANGE offset over int8 keys is an integer");
    const dir = this.spec.orderBy[0]?.direction === "desc" ? -1n : 1n;
    const target = (keys[i - this.#base] ?? 0n) * dir + BigInt(delta);
    const nullLow = this.spec.orderBy[0]?.nulls === "first";
    // −1, 0, 1: row j's key (along the direction) against the target.
    const cmp = (j: number): number => {
      if (this.#keyOk[j - this.#base] !== 1) return nullLow ? -1 : 1;
      const v = (keys[j - this.#base] ?? 0n) * dir;
      return v < target ? -1 : v > target ? 1 : 0;
    };
    if (end) {
      if (delta >= 0) {
        let j = i;
        while (j + 1 < this.#read && cmp(j + 1) <= 0) j = this.#peersTo(j + 1);
        if (j + 1 >= this.#read && !this.#ended) return null;
        return j;
      }
      let j = i;
      while (j >= this.#base && cmp(j) > 0) j = this.#peersFrom(j) - 1;
      return j;
    }
    if (delta <= 0) {
      let j = i;
      while (j > this.#base && cmp(j - 1) >= 0) j = this.#peersFrom(j - 1);
      return j;
    }
    let j = i;
    while (j < this.#read && cmp(j) < 0) j = this.#peersTo(j) + 1;
    if (j >= this.#read) return this.#ended ? this.#total() : null;
    return j;
  }

  /** Members of row i's frame [s, e] after EXCLUDE: up to three ranges. */
  #members(s: CallState, i: number, a: number, b: number, out: number[]): number {
    const exclude = s.frame.exclude;
    if (exclude === "no-others" || exclude === "current-row")
      return membersOf(exclude, i, a, b, i, i, out);
    const g = this.#groupOf(i);
    let end = s.decimal !== null && !this.#ordered ? this.#decimalRows - 1 : this.#groupEnd(g);
    // The rows read since an open group began are its peers, and the frame has no later one.
    if (end < 0) end = this.#read - 1;
    return membersOf(exclude, i, a, b, this.#groupStart(g), end, out);
  }

  /** Whether row i can be computed now (every frame end and peer end known). */
  #ready(i: number): boolean {
    // These frame bounds depend only on rows already read, not future rows or peers.
    if (this.#readyThroughRead) return i < this.#read;
    for (const s of this.#calls) {
      const fn = s.call.fn;
      if (
        fn === "row_number" ||
        fn === "rank" ||
        fn === "dense_rank" ||
        fn === "ntile" ||
        fn === "percent_rank"
      )
        continue;
      if (fn === "lag" || fn === "lead") {
        if (s.call.frame !== null && this.#bounds(s, i) === null) return false;
        const k = typeof s.call.amount === "number" ? s.call.amount : 1;
        const target = fn === "lag" ? i - k : i + k;
        if (target >= this.#read && !this.#ended) return false;
        continue;
      }
      if (fn === "cume_dist") {
        if (this.#groupEnd(this.#groupOf(i)) < 0) return false;
        continue;
      }
      const bounds = this.#bounds(s, i);
      if (bounds === null) return false;
      // Every row read since an open peer group began is in it: excluding the group needs its
      // end only for a frame that goes on past the rows read.
      if (
        (s.frame.exclude === "group" || s.frame.exclude === "ties") &&
        (s.decimal === null || this.#ordered) &&
        bounds[1] >= this.#read &&
        this.#groupEnd(this.#groupOf(i)) < 0
      )
        return false;
      if (s.decimal !== null) continue;
      // A value function needs its member row itself (read, or the partition's last row).
      if (VALUE.has(fn) && !this.#ended) {
        const target = this.#target(s, i, bounds);
        if (target >= this.#read && !(target === this.#n - 1 && s.last?.rows === 1)) return false;
        continue;
      }
      // A frame end past the rows read is only served by the pass-A totals (UNBOUNDED FOLLOWING).
      if (bounds[1] >= this.#read && s.frame.end.kind !== "unbounded-following" && !this.#ended)
        return false;
    }
    return true;
  }

  /**
   * The first row that a frame edge needs, now or for a later row, when its cumulative values
   * are those of `row`. An edge not known yet (null) is past the rows read. An edge of whole peer
   * groups that is before the partition needs no row now, and a later one needs none before the
   * end of the first group.
   */
  #edgeRow(unit: Frame["unit"], row: number | null): number {
    if (row === null) return this.#read;
    if (row >= 0 || unit === "rows") return row;
    const first = this.#groupEnd(0);
    return first < 0 ? this.#read : first;
  }

  /** The earliest row any call needs for row i (the ring keeps rows from there). */
  #keepFrom(i: number): number {
    // A row not read yet needs at least what the last row read needs (retention only moves on).
    if (i >= this.#read) return this.#read > 0 ? this.#keepFrom(this.#read - 1) : this.#base;
    let keep = i;
    const g = this.#groupOf(i);
    const ps = this.#groupStart(g);
    for (const s of this.#calls) {
      const fn = s.call.fn;
      if (fn === "lag" || fn === "lead") {
        // The target row, whichever way it lies (a negative offset reverses the direction:
        // lead(x, −k) looks back).
        const k = typeof s.call.amount === "number" ? s.call.amount : 1;
        keep = Math.min(keep, fn === "lag" ? i - k : i + k);
        continue;
      }
      if (
        fn === "row_number" ||
        fn === "rank" ||
        fn === "dense_rank" ||
        fn === "ntile" ||
        fn === "percent_rank" ||
        fn === "cume_dist"
      )
        continue;
      // Indexed numeric input is not kept in the ring. ROWS bounds need only row addresses;
      // the current peer metadata remains live for EXCLUDE GROUP/TIES.
      if (s.decimal !== null && s.frame.unit === "rows") continue;
      const { exclude, unit } = s.frame;
      // An end behind the row (… PRECEDING): its row holds the cumulative values read for it.
      if (s.frame.end.kind === "preceding")
        keep = Math.min(keep, this.#edgeRow(unit, this.#bound(s, i, s.frame.end, true)));
      // Excluding or keeping one row, or a peer group, splits the frame at the row before it.
      if (exclude === "current-row" || exclude === "ties") keep = Math.min(keep, i - 1);
      if (exclude === "group" || exclude === "ties")
        keep = Math.min(keep, this.#edgeRow("groups", ps - 1));
      if (s.frame.start.kind === "unbounded-preceding") continue;
      // A start ahead of the row needs nothing before it (but the row before, for differences).
      if (s.frame.start.kind === "following" && s.frame.unit === "rows") {
        keep = Math.min(keep, i - 1);
        continue;
      }
      // RANGE/GROUPS FOLLOWING can still start at an earlier peer (zero offsets, NaN
      // or infinity). Retain its actual prefix boundary, not merely i - 1.
      const start = this.#bound(s, i, s.frame.start, false);
      keep = Math.min(keep, this.#edgeRow(unit, start === null ? null : start - 1));
    }
    return Math.max(this.#base, Math.min(Math.max(0, keep), this.#read));
  }

  *#main(run: SpilledRun): SlicedJob<void> {
    // Result doubles/validity and possible exact result arrays are separate from ring state.
    const averages = this.#calls.filter((s) => s.exact && s.call.fn === "avg").length;
    const bytes = BATCH_ROWS * (this.#calls.length * (9 + BIGINT_BYTES) + averages * 8);
    if (!this.host.charge.allocate(bytes))
      throw new MemoryAdmissionError(
        "window results",
        bytes,
        0,
        "need memory the query does not have",
      );
    const values = this.#calls.map(() => new Float64Array(BATCH_ROWS));
    const valid = this.#calls.map(() => new Uint8Array(BATCH_ROWS));
    const bigs: Array<bigint[] | null> = this.#calls.map(() => null);
    const divisors = this.#calls.map((s) =>
      s.exact && s.call.fn === "avg" ? new Float64Array(BATCH_ROWS) : null,
    );
    this.#result = new WindowOwner({ values, valid, bigs, divisors }, this.host.charge, bytes);
    this.#result.ownAll(values);
    this.#result.ownAll(valid);
    this.#result.ownAll(divisors.filter((held) => held !== null));
    // Use prepaid room at the admission floor, leaving half a MiB for spill pages and output.
    const decimalCharge = {
      allocate: (bytes: number) =>
        !this.host.pool.owes && this.host.pool.allocate(bytes, 512 * 1024),
      free: (bytes: number) => this.host.pool.free(bytes),
    };
    const decimalFrames = (this.#decimalFrames = this.#calls.map((s) => {
      const arg = s.call.arg;
      return s.decimal === null || arg === null
        ? null
        : new DecimalFrame(s.decimal, run.rows, decimalCharge, this.host.slice, (row) =>
            this.#decimalChunk(run, arg, row),
          );
    }));
    const hasVolatileDefault = this.#calls.some(
      (s) => s.call.defaultValue !== undefined && s.call.plainDefault !== true,
    );
    const usesDefault = (row: number): boolean =>
      hasVolatileDefault &&
      this.#calls.some((s) => {
        if (s.call.defaultValue === undefined || s.call.plainDefault === true) return false;
        const offset = typeof s.call.amount === "number" ? s.call.amount : 1;
        const target = s.call.fn === "lag" ? row - offset : row + offset;
        return target < 0 || target >= this.#total();
      });
    let next = 0;
    let outRows = 0;
    let p = 0;
    const ranges: number[] = [0, 0, 0, 0, 0, 0];
    let unpinStep: (() => void) | null = null;
    const releaseStepPin = (): void => {
      const release = unpinStep;
      unpinStep = null;
      release?.();
    };
    const resetEmpty = (): void => {
      this.#out.reset(true);
      for (const gather of this.#gathers) gather?.reset(true);
      for (let f = 0; f < bigs.length; f++) bigs[f] = null;
      this.#releaseDecimalResults();
    };
    const flush = function* (this: PartitionStream): SlicedJob<void> {
      if (outRows === 0) return;
      // A variable-width result may end the batch before all staged input rows were evaluated.
      if (this.#out.rows > outRows) this.#out.truncate(outRows);
      const columns: Vector[] = this.#out.vectors();
      for (let f = 0; f < this.#calls.length; f++) {
        const s = this.#calls[f];
        if (s === undefined) continue;
        const owner = this.#decimalResults;
        const decimal = owner?.value?.[f];
        if (owner !== null && decimal !== undefined) {
          columns.push(decimalWindowVector(owner, s.call.type, decimal, outRows));
          continue;
        }
        const gather = this.#gathers[f];
        if (gather !== null && gather !== undefined) {
          if (gather.rows > outRows) gather.truncate(outRows);
          if (gather.rows !== outRows)
            throw new RangeError(
              `A window value gather lost rows (have ${String(gather.rows)}, expected ${String(outRows)})`,
            );
          const vector = gather.vectors()[0];
          if (vector !== undefined) columns.push(vector);
          continue;
        }
        columns.push(
          this.host.resultVector(
            s.call,
            f,
            values[f] ?? new Float64Array(0),
            valid[f] ?? new Uint8Array(0),
            bigs[f] ?? null,
            outRows,
            divisors[f] ?? null,
          ),
        );
      }
      yield* this.host.push(columns, outRows);
      resetEmpty();
      releaseStepPin();
      outRows = 0;
    }.bind(this);
    let singleRow = false;
    let borrowedRow = -1;
    let borrowedNeed = 0;
    let borrowedDecimalBytes = 0;
    let knownDefaults: Map<number, number> | null = null;
    try {
      for (;;) {
        if (this.host.stopped?.()) return;
        // Read ahead until the next row to output is ready (or the run is over).
        while (next >= this.#read || !this.#ready(next)) {
          if (p >= run.pages.length) {
            this.#ended = true;
            if (this.#n < 0) this.#n = this.#read;
            break;
          }
          const page = yield* this.#readPage(run, p++, this.#read);
          const keep = this.#keepFrom(next);
          const { columns, rows } = page;
          const changed = this.#pageChanges(columns, rows);
          for (let r = 0; r < rows; r++) {
            const rowIndex = this.#read;
            this.#take(columns, changed, rows, r, keep);
            if (rowIndex < this.#maxHeadLimit) {
              for (const s of this.#calls) {
                if (s.head === null || rowIndex >= s.headLimit || s.call.arg === null) continue;
                const vector =
                  columns[s.call.arg] ?? (s.nullValue ??= nullConstant(s.call.type, 1));
                if (s.head.append([vector], null, r, 1) === 0) {
                  if (outRows > 0) {
                    yield* flush();
                    if (s.head.append([vector], null, r, 1) === 1) continue;
                  }
                  const need = s.head.appendNeed([vector], r);
                  if (need > 0 && this.host.charge.grant.reclaimRoom !== undefined)
                    yield this.host.charge.grant
                      .reclaimRoom(need, this.host.io.context.signal)
                      .then(() => undefined);
                  if (s.head.append([vector], null, r, 1) !== 1)
                    throw noRoom("window", need, "a partition's first values");
                }
              }
            }
            if ((r & 511) === 511 && this.host.slice.due()) yield;
          }
          if (this.host.slice.due()) yield;
        }
        if (next >= this.#read) break;
        // Once the run is read every row is ready: anything else is a stall, not a wait.
        if (this.#ended && !this.#ready(next)) throw new RangeError(this.#stall(next));
        // Output every ready row, in order.
        while (next < this.#read && this.#ready(next)) {
          if (usesDefault(next)) yield* flush();
          if (this.host.stopped?.()) return;
          const page = this.#pageOf(next);
          if (page === null) throw new RangeError("A window row's page is gone");
          // A run of ready rows of one page goes into the output chunk at once.
          const pageEnd = page.start + page.rows;
          let end = next + 1;
          while (
            !singleRow &&
            !usesDefault(next) &&
            !usesDefault(end) &&
            end < this.#read &&
            end < pageEnd &&
            end - next < BATCH_ROWS - outRows &&
            this.#ready(end)
          )
            end++;
          const taken = this.#out.append(page.columns, null, next - page.start, end - next);
          if (taken === 0) {
            // The output chunk is full of bytes: flush it; an empty one makes room for one row.
            if (outRows > 0) yield* flush();
            else {
              resetEmpty();
              releaseStepPin();
              if (borrowedRow !== next) {
                knownDefaults = null;
                borrowedDecimalBytes = 0;
              }
              const need = Math.max(
                this.#out.appendNeed(page.columns, next - page.start) +
                  this.#valueRowNeed(next, ranges, knownDefaults) +
                  borrowedDecimalBytes,
                64 << 10,
              );
              const totalNeed = this.host.pool.used + need;
              if (borrowedRow === next && totalNeed <= borrowedNeed)
                throw noRoom("window", need, "a row of results");
              singleRow = true;
              borrowedRow = next;
              borrowedNeed = totalNeed;
              yield this.host.io.need(need);
              unpinStep = this.host.pool.pinStep();
            }
            continue;
          }
          let j = next;
          const past = next + taken;
          let gatherNeed = -1;
          let refusedCall = -1;
          let refusedDecimal = false;
          for (; j < past; j++) {
            try {
              for (let f = 0; f < this.#calls.length; f++) {
                const s = this.#calls[f];
                if (s === undefined) continue;
                const frame = decimalFrames[f];
                if (frame != null) {
                  const bounds = this.#bounds(s, j);
                  if (bounds === null) throw new RangeError("A numeric frame is not ready");
                  const value = yield* frame.evaluate(
                    ranges,
                    this.#members(s, j, bounds[0], bounds[1], ranges),
                  );
                  const bytes = 48 + (value === null ? 0 : 64 + bigintBytes(value.coefficient));
                  if (!this.host.pool.allocate(bytes)) {
                    gatherNeed = bytes;
                    refusedCall = -1;
                    refusedDecimal = true;
                    break;
                  }
                  const owner = (this.#decimalResults ??= new WindowOwner<
                    Array<Array<DecimalResult | null> | undefined>
                  >([], this.host.pool, 0));
                  const results = owner.value;
                  if (results === null)
                    throw new RangeError("Numeric window results were released");
                  owner.addCharge(bytes);
                  (results[f] ??= [])[outRows] = value;
                  continue;
                }
                if (VALUE.has(s.call.fn)) {
                  let need: number;
                  try {
                    need = this.#value(s, f, j, ranges);
                  } catch (error) {
                    if (
                      !(error instanceof DeferredInitPlanError) ||
                      this.host.resolveInitPlan === undefined
                    )
                      throw error;
                    if (outRows === 0) {
                      // Then the same function again.
                      yield this.host.resolveInitPlan(error.slot);
                      f--;
                      continue;
                    }
                    // The subquery may raise an error: the rows before this one go down first.
                    need = 0;
                  }
                  if (need >= 0) {
                    gatherNeed = need;
                    refusedCall = f;
                    break;
                  }
                  continue;
                }
                const computation = this.#compute(
                  s,
                  f,
                  j,
                  outRows,
                  values[f] ?? new Float64Array(0),
                  valid[f] ?? new Uint8Array(0),
                  bigs,
                  divisors[f] ?? null,
                  ranges,
                );
                if (computation !== undefined) yield* computation;
              }
            } catch (error) {
              if (!expressionDataError(error)) throw error;
              yield* flush();
              if (this.host.stopped?.()) return;
              throw error;
            }
            if (gatherNeed >= 0) break;
            outRows++;
            if (this.host.slice.due()) yield;
            // Retire a chunk before its variable-width coefficients come to dominate the pool.
            if ((this.#decimalResults?.byteLength ?? 0) >= 128 * 1024) {
              j++;
              break;
            }
          }
          if (gatherNeed >= 0) {
            if (outRows > 0) {
              next = j;
              yield* flush();
            } else {
              // Row `j` could not fit its value gather into an empty batch.
              // If `#out` pre-staged multiple rows, retrying row `j` alone frees their bytes;
              // otherwise borrow one combined step for `#out` and every value gather of row `j`.
              const hadMultiple = taken > 1;
              const hadLoan = this.host.pool.loaned;
              const outUsed = taken === 1 ? this.#out.retainedBytes : 0;
              const rowDecimalBytes =
                (this.#decimalResults?.byteLength ?? 0) + (refusedDecimal ? gatherNeed : 0);
              let defaults: Map<number, number> | null = borrowedRow === j ? knownDefaults : null;
              for (let f = 0; f < this.#calls.length; f++) {
                const s = this.#calls[f];
                if (s?.call.defaultValue === undefined) continue;
                const gather = this.#gathers[f];
                const used =
                  f === refusedCall
                    ? gatherNeed
                    : (gather?.rows ?? 0) > 0
                      ? (gather?.retainedBytes ?? 0)
                      : 0;
                if (used > 0) {
                  defaults ??= new Map();
                  defaults.set(f, Math.max(defaults.get(f) ?? 0, used));
                }
              }
              resetEmpty();
              releaseStepPin();
              if (hadMultiple && !hadLoan) {
                singleRow = true;
              } else {
                knownDefaults = defaults;
                borrowedDecimalBytes =
                  borrowedRow === j
                    ? Math.max(borrowedDecimalBytes, rowDecimalBytes)
                    : rowDecimalBytes;
                const outNeed = Math.max(
                  outUsed,
                  this.#out.appendNeed(page.columns, j - page.start),
                );
                const need = Math.max(
                  outNeed + this.#valueRowNeed(j, ranges, knownDefaults) + borrowedDecimalBytes,
                  64 << 10,
                );
                const totalNeed = this.host.pool.used + need;
                if (borrowedRow === j && totalNeed <= borrowedNeed)
                  throw noRoom(
                    "window",
                    need,
                    refusedDecimal ? "a frame's numeric result" : "a row of results",
                  );
                singleRow = true;
                borrowedRow = j;
                borrowedNeed = totalNeed;
                yield this.host.io.need(need);
                unpinStep = this.host.pool.pinStep();
              }
            }
            continue;
          }
          singleRow = false;
          borrowedRow = -1;
          borrowedNeed = 0;
          borrowedDecimalBytes = 0;
          knownDefaults = null;
          const usedDefault = usesDefault(next);
          next = j;
          if (
            outRows === BATCH_ROWS ||
            usedDefault ||
            this.host.pool.owes ||
            (this.#decimalResults?.byteLength ?? 0) >= 128 * 1024
          )
            yield* flush();
          if (this.host.slice.due()) yield;
        }
        // Release what no future row needs.
        this.#release(Math.min(next, this.#keepFrom(next)));
      }
      yield* flush();
      if (this.#n >= 0 && next !== this.#n) throw new RangeError("A window stream lost rows");
    } finally {
      releaseStepPin();
    }
  }

  /** Which call could not be computed at row i after the run was read (a defect). */
  #stall(i: number): string {
    const g = this.#groupOf(i);
    const notes = this.#calls.map(
      (state) => `${state.call.fn} ${JSON.stringify(this.#bounds(state, i))}`,
    );
    return `A window stream stalled at row ${String(i)} (group ${String(g)}, groups ${String(this.#groupBase)}…${String(this.#groups)}, base ${String(this.#base)}, read ${String(this.#read)}): ${notes.join("; ")}`;
  }

  #pageOf(row: number): WindowPage | null {
    for (const page of this.#pages)
      if (row >= page.start && row < page.start + page.rows) return page;
    return null;
  }

  #release(keep: number): void {
    while (this.#pages.length > 0) {
      const first = this.#pages[0];
      if (first === undefined || first.start + first.rows > keep) break;
      this.#pages.shift();
      first.release();
    }
    // Groups wholly before `keep` (but the one holding keep − 1) go too.
    while (this.#groupStarts.length > 1 && (this.#groupStarts[1] ?? 0) <= keep - 1) {
      this.#groupStarts.shift();
      this.#groupBase++;
    }
  }

  /** One function's result for row i, at output position `at`. */
  #compute(
    s: CallState,
    f: number,
    i: number,
    at: number,
    values: Float64Array,
    valid: Uint8Array,
    bigs: Array<bigint[] | null>,
    divisors: Float64Array | null,
    ranges: number[],
  ): void | SlicedJob<void> {
    const fn = s.call.fn;
    valid[at] = 1;
    switch (fn) {
      case "row_number":
        values[at] = i + 1;
        return;
      case "rank":
        values[at] = this.#groupStart(this.#groupOf(i)) + 1;
        return;
      case "dense_rank":
        values[at] = this.#groupOf(i) + 1;
        return;
      case "percent_rank":
        values[at] = this.#n <= 1 ? 0 : this.#groupStart(this.#groupOf(i)) / (this.#n - 1);
        return;
      case "cume_dist":
        values[at] = (this.#groupEnd(this.#groupOf(i)) + 1) / this.#n;
        return;
      case "ntile": {
        const count = typeof s.call.amount === "number" ? s.call.amount : null;
        if (count === null) {
          valid[at] = 0;
          values[at] = 0;
          return;
        }
        if (count <= 0)
          throw new WindowError("argument of ntile must be greater than zero", "22014");
        const n = this.#n;
        const size = Math.floor(n / count);
        const larger = n % count;
        const boundary = larger * (size + 1);
        values[at] =
          i < boundary
            ? Math.floor(i / (size + 1)) + 1
            : larger + Math.floor((i - boundary) / Math.max(size, 1)) + 1;
        return;
      }
    }
    const bounds = this.#bounds(s, i);
    if (bounds === null) throw new RangeError("A window row was computed before it was ready");
    const k = this.#members(s, i, bounds[0], bounds[1], ranges);
    // Counts of valid rows in the members (cumulative differences; the tail past the rows read
    // is the pass-A total's).
    const countTo = (j: number) =>
      j < 0 ? 0 : j >= this.#read ? s.totalCount : (s.count[j - this.#base] ?? 0);
    const sumTo = (j: number) =>
      j < 0 ? 0 : j >= this.#read ? s.totalSum : (s.sum[j - this.#base] ?? 0);
    const bigTo = (j: number): bigint =>
      j < 0
        ? 0n
        : j >= this.#read
          ? (s.totalBig ?? BigInt(s.totalSum))
          : (s.big?.[j - this.#base] ?? BigInt(s.sum[j - this.#base] ?? 0));
    let rows = 0;
    let count = 0;
    for (let r = 0; r < k; r++) {
      const a = ranges[2 * r] ?? 0;
      const b = ranges[2 * r + 1] ?? -1;
      rows += b - a + 1;
      count += fn === "count_star" ? 0 : countTo(b) - countTo(a - 1);
    }
    if (fn === "count_star" || fn === "count") {
      values[at] = fn === "count_star" ? rows : count;
      return;
    }
    if (count === 0) {
      values[at] = 0;
      valid[at] = 0;
      return;
    }
    if (fn === "sum" || isFloat8Final(fn)) {
      if (s.exact) {
        // AVG divides when the batch is emitted (window.ts); only its exact sum is made here.
        if (divisors !== null) divisors[at] = count;
        const useBig = s.big !== null || s.totalBig !== null;
        if (useBig) {
          let sum = 0n;
          for (let r = 0; r < k; r++)
            sum += bigTo(ranges[2 * r + 1] ?? -1) - bigTo((ranges[2 * r] ?? 0) - 1);
          values[at] = Number(sum);
          exactOut(bigs, f, at, values, valid)[at] = sum;
        } else {
          let sum = 0;
          for (let r = 0; r < k; r++)
            sum += sumTo(ranges[2 * r + 1] ?? -1) - sumTo((ranges[2 * r] ?? 0) - 1);
          values[at] = sum;
          const out = bigs[f];
          if (out !== null && out !== undefined) out[at] = BigInt(sum);
        }
        return;
      }
      const state = s.scanFloat;
      if (state === null) throw Error("missing float window state");
      state.reset();
      let r = 0;
      if (k > 0 && (ranges[0] ?? 0) === 0) {
        const end = ranges[1] ?? -1,
          total = end >= this.#read;
        const error = total ? s.totalError : s.runError;
        if (error >= 0 && end >= error) {
          state.bad = true;
          state.check();
        }
        state.sum = sumTo(end);
        state.count = countTo(end);
        state.squares = total ? (s.totalFloat?.squares ?? 0) : (s.squares?.[end - this.#base] ?? 0);
        r = 1;
      }
      if (scanRows(ranges, r, k) > WINDOW_STEP_ROWS)
        return this.#longFrame(s, f, at, values, valid, bigs, ranges, r, k, {
          kind: "sum",
          state,
          fn,
        });
      for (; r < k; r++) {
        const end = ranges[2 * r + 1] ?? -1;
        for (let j = ranges[2 * r] ?? 0; j <= end; j++)
          if (s.ok[j - this.#base] === 1) {
            state.add(s.v[j - this.#base] ?? 0);
            state.check();
          }
      }
      state.check();
      this.#finishFloat(state, fn, at, values, valid);
      return;
    }
    // MIN / MAX: a head-anchored prefix from the running extreme, the rest scanned.
    const max = fn === "max";
    if (s.vBig !== null || s.totalExtremeBig !== null) {
      // Exact int64 extremes (a value past 2^53 was seen): compared and returned as bigints.
      let best: bigint | null = null;
      let r = 0;
      if (k > 0 && (ranges[0] ?? 0) === 0) {
        const b = ranges[1] ?? -1;
        if (b >= this.#read)
          best = s.totalSeen ? (s.totalExtremeBig ?? BigInt(s.totalExtreme)) : null;
        else if (countTo(b) > 0)
          best = s.extremeBig?.[b - this.#base] ?? BigInt(s.extreme[b - this.#base] ?? 0);
        r = 1;
      }
      if (scanRows(ranges, r, k) > WINDOW_STEP_ROWS)
        return this.#longFrame(s, f, at, values, valid, bigs, ranges, r, k, {
          kind: "big",
          value: best,
        });
      for (; r < k; r++) {
        const b = ranges[2 * r + 1] ?? -1;
        for (let j = ranges[2 * r] ?? 0; j <= b; j++) {
          if (s.ok[j - this.#base] !== 1) continue;
          const v = s.vBig?.[j - this.#base] ?? BigInt(s.v[j - this.#base] ?? 0);
          if (best === null || (max ? v > best : v < best)) best = v;
        }
      }
      values[at] = best === null ? 0 : Number(best);
      valid[at] = best === null ? 0 : 1;
      exactOut(bigs, f, at, values, valid)[at] = best ?? 0n;
      return;
    }
    let best = Number.NaN;
    let seen = false;
    let r = 0;
    if (k > 0 && (ranges[0] ?? 0) === 0) {
      const b = ranges[1] ?? -1;
      if (b >= this.#read) {
        best = s.totalExtreme;
        seen = s.totalSeen;
      } else if (countTo(b) > 0) {
        best = s.extreme[b - this.#base] ?? Number.NaN;
        seen = true;
      }
      r = 1;
    }
    if (scanRows(ranges, r, k) > WINDOW_STEP_ROWS)
      return this.#longFrame(s, f, at, values, valid, bigs, ranges, r, k, {
        kind: "float",
        value: best,
        seen,
      });
    for (; r < k; r++) {
      const b = ranges[2 * r + 1] ?? -1;
      for (let j = ranges[2 * r] ?? 0; j <= b; j++) {
        if (s.ok[j - this.#base] !== 1) continue;
        const v = s.v[j - this.#base] ?? 0;
        if (!seen || better(v, best, max)) best = v;
        seen = true;
      }
    }
    values[at] = best;
    valid[at] = seen ? 1 : 0;
    const out = bigs[f];
    if (out !== null && out !== undefined) out[at] = seen ? BigInt(best) : 0n;
  }

  #finishFloat(
    state: WindowFloat,
    fn: Float8Final | "sum",
    at: number,
    values: Float64Array,
    valid: Uint8Array,
  ): void {
    const value = state.finish(fn);
    values[at] = value ?? 0;
    if (value === null) valid[at] = 0;
  }

  /** Long moving-frame scans suspend inside a frame; short frames keep the synchronous path. */
  *#longFrame(
    s: CallState,
    f: number,
    at: number,
    values: Float64Array,
    valid: Uint8Array,
    bigs: Array<bigint[] | null>,
    ranges: readonly number[],
    from: number,
    k: number,
    state:
      | { kind: "sum"; state: WindowFloat; fn: Float8Final | "sum" }
      | { kind: "float"; value: number; seen: boolean }
      | { kind: "big"; value: bigint | null },
  ): SlicedJob<void> {
    const max = s.call.fn === "max";
    for (let r = from; r < k; r++) {
      const end = ranges[2 * r + 1] ?? -1;
      for (let j = ranges[2 * r] ?? 0; j <= end; j++) {
        const slot = j - this.#base;
        if (s.ok[slot] === 1) {
          if (state.kind === "sum") {
            state.state.add(s.v[slot] ?? 0);
            state.state.check();
          } else if (state.kind === "big") {
            const value = s.vBig?.[slot] ?? BigInt(s.v[slot] ?? 0);
            if (state.value === null || (max ? value > state.value : value < state.value))
              state.value = value;
          } else {
            const value = s.v[slot] ?? 0;
            if (!state.seen || better(value, state.value, max)) state.value = value;
            state.seen = true;
          }
        }
        if ((j & (WINDOW_STEP_ROWS - 1)) === WINDOW_STEP_ROWS - 1 && this.host.slice.due()) yield;
      }
    }
    if (state.kind === "sum") this.#finishFloat(state.state, state.fn, at, values, valid);
    else if (state.kind === "big") {
      values[at] = state.value === null ? 0 : Number(state.value);
      valid[at] = state.value === null ? 0 : 1;
      exactOut(bigs, f, at, values, valid)[at] = state.value ?? 0n;
    } else {
      values[at] = state.value;
      valid[at] = state.seen ? 1 : 0;
      const out = bigs[f];
      if (out !== null && out !== undefined) out[at] = state.seen ? BigInt(state.value) : 0n;
    }
  }

  /** The member row a first / last / nth value reads for row i (−1: none). */
  #target(s: CallState, i: number, bounds: [number, number]): number {
    const ranges: number[] = [0, 0, 0, 0, 0, 0];
    const k = this.#members(s, i, bounds[0], bounds[1], ranges);
    if (k === 0) return -1;
    if (s.call.fn === "first_value") return ranges[0] ?? -1;
    if (s.call.fn === "last_value") return ranges[2 * k - 1] ?? -1;
    const nth = typeof s.call.amount === "number" ? s.call.amount : 0;
    let left = nth - 1;
    if (left < 0) return -1;
    for (let r = 0; r < k; r++) {
      const a = ranges[2 * r] ?? 0;
      const b = ranges[2 * r + 1] ?? -1;
      if (left <= b - a) return a + left;
      left -= b - a + 1;
    }
    return -1;
  }

  /**
   * A value function's result row for row i, appended to its gather store.
   * Returns -1 on success, or the byte need (>= 0) when the gather refused growth.
   */
  #value(s: CallState, f: number, i: number, ranges: number[]): number {
    const gather = this.#gathers[f];
    if (gather === null || gather === undefined) return -1;
    const fn = s.call.fn;
    const arg = s.call.arg ?? 0;
    const type = s.call.type;
    const appendVector = (vector: Vector, row: number): number => {
      const src = [vector];
      if (gather.append(src, null, row, 1) === 1) return -1;
      return gather.appendNeed(src, row);
    };
    const appendFromStore = (source: ColumnStore, row: number): number => {
      if (gather.appendFrom(source, [0], [row], 0, 1) === 1) return -1;
      return gather.appendFromNeed(source, [0], row);
    };
    const fromRow = (row: number): number => {
      // The partition's first rows are in `head`, later rows in the pages, the last in `last`.
      const page = this.#pageOf(row);
      if (page !== null)
        return appendVector(
          page.columns[arg] ?? (s.nullValue ??= nullConstant(type, 1)),
          row - page.start,
        );
      if (s.head !== null && row < s.head.rows) return appendFromStore(s.head, row);
      if (s.last !== null && row === this.#n - 1 && s.last.rows === 1)
        return appendFromStore(s.last, 0);
      throw new RangeError("A window value row is gone");
    };
    const nul = (): number => appendVector((s.nullValue ??= nullConstant(type, 1)), 0);
    if (fn === "lag" || fn === "lead") {
      const k = typeof s.call.amount === "number" ? s.call.amount : 1;
      const target = fn === "lag" ? i - k : i + k;
      if (target >= 0 && target < this.#total()) return fromRow(target);
      if (s.call.defaultValue !== undefined) {
        const page = this.#pageOf(i);
        if (page === null) throw new RangeError("A default's current row is gone");
        const row = i - page.start;
        let selection = this.#defaultRow?.value;
        if (selection == null) {
          if (!this.host.charge.allocate(2)) throw noRoom("window", 2, "a default value");
          selection = new Uint16Array(1);
          this.#defaultRow = new WindowOwner(selection, this.host.charge, 2);
        }
        selection[0] = row;
        const vector = s.call.defaultValue({
          length: page.rows,
          columns: page.columns,
          selection: { rows: selection, count: 1 },
        });
        return appendVector(vector, row);
      }
      if (s.call.fallback !== undefined && s.call.fallback !== null)
        return appendVector(s.call.fallback, 0);
      return nul();
    }
    const bounds = this.#bounds(s, i);
    if (bounds === null) throw new RangeError("A window row was computed before it was ready");
    const k = this.#members(s, i, bounds[0], bounds[1], ranges);
    if (k === 0) return nul();
    if (fn === "first_value") return fromRow(ranges[0] ?? 0);
    if (fn === "last_value") return fromRow(ranges[2 * k - 1] ?? 0);
    const nth = typeof s.call.amount === "number" ? s.call.amount : null;
    if (nth === null) return nul();
    if (nth <= 0) throw new WindowError("argument of nth_value must be greater than zero", "22016");
    let left = nth - 1;
    for (let r = 0; r < k; r++) {
      const a = ranges[2 * r] ?? 0;
      const b = ranges[2 * r + 1] ?? -1;
      if (left <= b - a) return fromRow(a + left);
      left -= b - a + 1;
    }
    return nul();
  }

  /** Upper bound on gather bytes needed for all value functions on row i (empty-batch retry). */
  #valueRowNeed(
    i: number,
    ranges: number[],
    knownDefaults: ReadonlyMap<number, number> | null = null,
  ): number {
    let total = 0;
    for (let f = 0; f < this.#calls.length; f++) {
      const s = this.#calls[f];
      const gather = this.#gathers[f];
      if (s === undefined || gather === null || gather === undefined) continue;
      const fn = s.call.fn;
      const arg = s.call.arg ?? 0;
      const type = s.call.type;
      const nulNeed = (): number => gather.appendNeed([(s.nullValue ??= nullConstant(type, 1))], 0);
      const fromRowNeed = (row: number): number => {
        const page = this.#pageOf(row);
        if (page !== null)
          return gather.appendNeed(
            [page.columns[arg] ?? (s.nullValue ??= nullConstant(type, 1))],
            row - page.start,
          );
        if (s.head !== null && row < s.head.rows) return gather.appendFromNeed(s.head, [0], row);
        if (s.last !== null && row === this.#n - 1 && s.last.rows === 1)
          return gather.appendFromNeed(s.last, [0], 0);
        return 0;
      };
      let need = 0;
      if (fn === "lag" || fn === "lead") {
        const k = typeof s.call.amount === "number" ? s.call.amount : 1;
        const target = fn === "lag" ? i - k : i + k;
        if (target >= 0 && target < this.#total()) need = fromRowNeed(target);
        else if (s.call.defaultValue !== undefined) need = knownDefaults?.get(f) ?? 0;
        else if (s.call.fallback !== undefined && s.call.fallback !== null)
          need = gather.appendNeed([s.call.fallback], 0);
        else need = nulNeed();
      } else {
        const bounds = this.#bounds(s, i);
        if (bounds !== null) {
          const k = this.#members(s, i, bounds[0], bounds[1], ranges);
          if (k === 0) need = nulNeed();
          else if (fn === "first_value") need = fromRowNeed(ranges[0] ?? 0);
          else if (fn === "last_value") need = fromRowNeed(ranges[2 * k - 1] ?? 0);
          else {
            const nth = typeof s.call.amount === "number" ? s.call.amount : null;
            if (nth === null || nth <= 0) need = nulNeed();
            else {
              let left = nth - 1;
              let found = false;
              for (let r = 0; r < k; r++) {
                const a = ranges[2 * r] ?? 0;
                const b = ranges[2 * r + 1] ?? -1;
                if (left <= b - a) {
                  need = fromRowNeed(a + left);
                  found = true;
                  break;
                }
                left -= b - a + 1;
              }
              if (!found) need = nulNeed();
            }
          }
        }
      }
      total += Math.max(need, knownDefaults?.get(f) ?? 0);
    }
    return total;
  }
}

/**
 * A function's exact output column for the current output chunk: made when its first row needs
 * a bigint, the chunk's earlier rows (exact as doubles) converted then (the result vector then
 * reads every row from it).
 */
function exactOut(
  bigs: Array<bigint[] | null>,
  f: number,
  at: number,
  values: Float64Array,
  valid: Uint8Array,
): bigint[] {
  let out = bigs[f] ?? null;
  if (out === null) {
    out = new Array<bigint>(BATCH_ROWS).fill(0n);
    for (let k = 0; k < at; k++) if (valid[k] === 1) out[k] = BigInt(values[k] ?? 0);
    bigs[f] = out;
  }
  return out;
}

/** Members that still require a scan (prefix ranges were already handled by cumulative state). */
function scanRows(ranges: readonly number[], from: number, count: number): number {
  let rows = 0;
  for (let r = from; r < count; r++)
    rows += Math.max(0, (ranges[2 * r + 1] ?? -1) - (ranges[2 * r] ?? 0) + 1);
  return rows;
}
