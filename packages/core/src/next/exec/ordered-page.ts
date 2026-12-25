/**
 * The rows of one page, found at the end of an index (`OrderedPage`, ir.ts).
 *
 * Before a table's source starts, this walks the index from the end the sort wants, testing the
 * page's other conditions on each stretch of entries, until `offset + limit` rows pass. The last of
 * them, K, bounds the page: every row of it is at or before K in the index's order. Rows that tie
 * with K on the index's columns are added, since the sort's other keys order those. The source
 * then reads these rows only, in storage order, and the plan above it runs as it always does: the
 * result is the full scan's, down to the order of rows that tie on every key.
 *
 * ## When it stops
 * Rows found through an index lie anywhere in the table, and reading them that way costs far more
 * per row than a scan. The walk therefore counts what it has read and what it can expect to read
 * (from the share of rows passing so far), and gives up as soon as the scan is the cheaper way.
 * What it has spent by then is a small part of that scan.
 *
 * It is optional throughout: it takes memory only if some is free, and any failure (a condition
 * that raises an error, a refused read) leaves the source to run in full and report it.
 */
import type { IndexCursor, IndexRangePlan, KeyRange, MaybePromise } from "../access/key-index.js";
import type { Segment, TableReadRecipe, TableSnapshot } from "../access/snapshot.js";
import type { IndexBound, OrderedPage, Rel, ScalarExpr } from "../ir/ir.js";
import { jsonExpression } from "../ir/json-expression.js";
import { KeyBatch, encodeKeyBatch } from "../keys/key-encoding.js";
import { batchTargetFor, type Grant } from "../memory/governor.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { trackSizing } from "../page/read-bounds.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection } from "../vector/vector.js";
import { Predicate } from "./filter.js";
import { encodeIndexKey, INDEX_KEY_FIXED_SLACK } from "./index-access.js";
import { DeferredInitPlanError, type CompileContext } from "./kernels/compile.js";
import { OutputArena } from "./kernels/vectors.js";
import { selectedSegment } from "./late-fetch.js";
import { ensureRowExpressionHost, grantGrow, type RowExpressionHost } from "./row-expr-host.js";
import type { QueryRuntime } from "./run.js";
import { TableScan, memoryScanBufferBytes } from "./table-scan.js";

type Source = Extract<Rel, { op: "scan" | "indexRange" | "keyLookup" }>;

/** Tests see each page read, and may set what one may cost. */
export interface OrderedPageObserver {
  /** The cost a page may reach, where `scan` is the full scan's. */
  budget(scan: number): number;
  /** The index gave `rows` rows after testing `tested`, or null: the source reads on its own. */
  done(rows: number | null, tested: number): void;
  /** What ended a page without an answer. */
  failed?(error: unknown): void;
}
let observer: OrderedPageObserver | null = null;
/** Test seam: see `OrderedPageObserver`. */
export function observeOrderedPages(to: OrderedPageObserver | null): void {
  observer = to;
}

/** Cost, in rows of a scan, of visiting one stretch of storage for a few of its rows. */
const STRETCH_COST = 1000;
/** Cost, in rows of a scan, of each row read that way. */
const ROW_COST = 60;
/**
 * A scan's cost beside its rows, when its filter keeps the share `kept` of them: it reads the
 * filter's columns of every row, and the others' only near the rows it keeps.
 */
const scanShare = (kept: number) => Math.min(1, 0.1 + 5 * kept);
/** Small initial probe when a page walk has a residual filter, avoiding wasted work on zero-match filters. */
const RESIDUAL_PROBE_ROWS = 16;
/** Minimum rows tested before extrapolating match share and stretch density to abort a walk. */
const MIN_EXTRAPOLATE_ROWS = 64;
/** Maximum wasted cost budget while zero rows have matched a residual filter (finite budgets only). */
const ZERO_MATCH_BUDGET_SHARE = 0.08;
const ZERO_MATCH_BUDGET_CAP = 6_000;
/** Tables up to this many rows are scanned: a page could not save anything. */
const SMALL_TABLE_ROWS = 2 * BATCH_ROWS;
/** Room for the bounds and the last row's key. */
const KEY_BYTES = 2 * INDEX_KEY_FIXED_SLACK + 32 * 1024;

/** `source`'s table, or only the rows of its page. */
export function pagedTable(
  runtime: QueryRuntime,
  source: Source,
  pinned: MaybePromise<TableSnapshot>,
): MaybePromise<TableSnapshot> {
  if (source.page === undefined) return pinned;
  return (async () => {
    const table = await pinned;
    const locators = await pageLocators(runtime, source, table);
    return locators === null ? table : selectedTable(table, locators);
  })();
}

/** The rows of `source`'s page, ascending and distinct, or null to read them all. */
export async function pageLocators(
  runtime: QueryRuntime,
  source: Source,
  table: TableSnapshot,
): Promise<Float64Array | null> {
  const { page } = source;
  if (page === undefined) return null;
  const scan = table.liveRowCount;
  const budget = observer?.budget(scan) ?? (scan <= SMALL_TABLE_ROWS ? 0 : scan);
  const { limit, offset } = runtime.bounds(page);
  const wanted = (limit ?? Infinity) + offset;
  if (limit === 0 || wanted > BATCH_ROWS || wanted * ROW_COST > budget) return null;
  const walk = new PageWalk(runtime, table, page, wanted, budget);
  // The execution's teardown waits for the read in flight.
  const found = await trackSizing(runtime.signal, walk.run());
  observer?.done(found?.length ?? null, walk.tested);
  return found;
}

/** Splits ascending `locators` into runs with one value of `of`. */
function* runsOf(
  locators: Float64Array,
  of: (locator: number) => number,
): Generator<readonly [value: number, from: number, to: number]> {
  for (let from = 0; from < locators.length;) {
    const value = of(locators[from] ?? -1);
    let to = from + 1;
    while (to < locators.length && of(locators[to] ?? -1) === value) to++;
    yield [value, from, to];
    from = to;
  }
}

const stretchOf = (locator: number) => Math.floor(locator / BATCH_ROWS);

/** What reading the rows at ascending `locators` costs, in rows of a scan. */
function costOf(locators: Float64Array): number {
  const stretches = [...runsOf(locators, stretchOf)].length;
  return stretches * STRETCH_COST + locators.length * ROW_COST;
}

/**
 * `table` with only the rows at `locators` (ascending, distinct), which keep their places. Its rows
 * in memory are read through `held`.
 */
function selectedTable(
  table: TableSnapshot,
  locators: Float64Array,
  held?: TableSnapshot,
): TableSnapshot {
  const segments: Segment[] = [];
  for (const [index, from, to] of runsOf(locators, locatorSegment)) {
    let segment = table.segments[index];
    if (segment?.kind === "memory") segment = held?.segments[index] ?? segment;
    const positions = Uint16Array.from(locators.subarray(from, to), locatorPosition);
    if (segment === undefined || (positions[positions.length - 1] ?? 0) >= segment.rowCount)
      throw new RangeError("Index locator outside snapshot");
    segments.push(selectedSegment(segment, index, positions));
  }
  return { ...table, segments, liveRowCount: locators.length };
}

function ascending(locators: Iterable<number>): Float64Array {
  const sorted = Float64Array.from(locators).sort();
  let count = 0;
  for (const locator of sorted)
    if (count === 0 || locator !== sorted[count - 1]) sorted[count++] = locator;
  return sorted.subarray(0, count);
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

class PageWalk {
  /** Entries whose rows the conditions were tested on. */
  tested = 0;
  /** What testing them cost. */
  #spent = 0;
  #grant: Grant | null = null;
  #cursor: IndexCursor | null = null;
  #scan: TableScan | null = null;
  /** The table's rows still in memory, held there: a read of them needs no room for pages. */
  #held: TableReadRecipe | null = null;
  /** Compiled JSON/variable residual predicate, reused across batches of one walk. */
  #jsonFilter: {
    readonly arena: OutputArena;
    readonly host: RowExpressionHost;
    readonly predicate: Predicate;
  } | null = null;
  readonly #target: number;
  readonly #entries = new Float64Array(BATCH_ROWS);

  constructor(
    readonly runtime: QueryRuntime,
    readonly table: TableSnapshot,
    readonly page: OrderedPage,
    readonly wanted: number,
    readonly budget: number,
  ) {
    this.#target = Math.min(64 * 1024, batchTargetFor(runtime.governor.capBytes, 8));
  }

  /** The page's rows, or null when the scan is cheaper, there is no room, or something failed. */
  async run(): Promise<Float64Array | null> {
    this.runtime.onAbort(() => this.#stop());
    try {
      return await this.#walk();
    } catch (error) {
      this.runtime.signal.throwIfAborted();
      observer?.failed?.(error);
      return null;
    } finally {
      this.#stop();
      if (this.#jsonFilter !== null) {
        this.#jsonFilter.host.retire();
        this.#jsonFilter.arena.close();
        this.#jsonFilter = null;
      }
      this.#held?.close();
      const grant = this.#grant;
      if (grant !== null) {
        if (grant.allocated > 0) grant.free(grant.allocated);
        grant.close();
      }
    }
  }

  async #walk(): Promise<Float64Array | null> {
    const { page, wanted } = this;
    if (!(await this.#admit())) return null;
    const lower = page.lower === null ? null : await this.#key(page.lower);
    const upper = page.upper === null ? null : await this.#key(page.upper);
    // A bound that is NULL matches nothing; the source finds that out by itself.
    if (lower === undefined || upper === undefined) return null;
    const range: KeyRange = {
      lower: lower && { kind: page.lower?.inclusive ? "atLeast" : "after", key: lower },
      upper: upper && { kind: page.upper?.inclusive ? "through" : "before", key: upper },
    };
    const kept: number[] = [];
    if (page.bothEnds === true) {
      const firstMin = await this.#walkEnd(range, "asc", 1, kept);
      this.#stop();
      if (firstMin === null) return null;
      if (firstMin === "empty") return page.whole ? this.#affordable(ascending(kept)) : null;
      const firstMax = await this.#walkEnd(range, "desc", 1, kept);
      this.#stop();
      if (firstMax === null || firstMax === "empty") return null;
      const minKey = await this.#keyOf(firstMin);
      if (!(await this.#appendTies(minKey, kept))) return null;
      if (firstMax !== firstMin) {
        const maxKey = await this.#keyOf(firstMax);
        if (!sameBytes(minKey, maxKey) && !(await this.#appendTies(maxKey, kept))) return null;
      }
      return this.#affordable(ascending(kept));
    }
    const last = await this.#walkEnd(range, page.descending ? "desc" : "asc", wanted, kept);
    this.#stop();
    if (last === null) return null;
    if (last === "empty") return page.whole ? this.#affordable(ascending(kept)) : null;
    const key = await this.#keyOf(last);
    if (!(await this.#appendTies(key, kept))) return null;
    return this.#affordable(ascending(kept));
  }

  /**
   * Walks one end of `range` in `direction` until `wanted` passing rows are appended to `kept`.
   * Returns the last passing locator, `"empty"` if the range ended first, or `null` if over budget.
   */
  async #walkEnd(
    range: KeyRange,
    direction: "asc" | "desc",
    wanted: number,
    kept: number[],
  ): Promise<number | "empty" | null> {
    const { page } = this;
    const base = kept.length;
    const zeroBudget = Number.isFinite(this.budget)
      ? Math.min(this.budget * ZERO_MATCH_BUDGET_SHARE, ZERO_MATCH_BUDGET_CAP)
      : Infinity;
    const probe = Math.min(
      RESIDUAL_PROBE_ROWS,
      Math.max(1, Math.floor(this.budget / (2 * (STRETCH_COST + ROW_COST)))),
    );
    const minSample = Math.max(MIN_EXTRAPOLATE_ROWS, wanted);
    this.#start(range, direction);
    // With a residual filter, start with a small probe and grow geometrically while still sampling;
    // do not extrapolate match share from a tiny sample before `minSample` rows are tested.
    for (let rows = page.residual === null ? wanted : probe; ;) {
      const read = await this.#next(rows);
      const passing = page.residual === null ? null : await this.#passing(read, page.residual);
      if (passing === undefined) return null;
      for (const locator of read) {
        if (passing?.has(locator) === false) continue;
        if (kept.push(locator) - base === wanted) return locator;
      }
      if (read.length < rows) return "empty";
      const found = kept.length - base;
      if (found === 0 && this.#spent >= zeroBudget) return null;
      if (this.#spent > this.budget) return null;
      if (found === 0) {
        rows = Math.min(BATCH_ROWS, rows * 2);
        continue;
      }
      // Read on for the missing rows, at the share that passed so far.
      const share = Math.max(kept.length, 0.5) / Math.max(this.tested, 1);
      const missing = (wanted - found) / share;
      if (
        this.tested >= minSample &&
        this.#spent + this.#expected(missing) > this.budget * scanShare(share)
      )
        return null;
      rows = Math.min(BATCH_ROWS, Math.max(16, Math.ceil(missing)));
    }
  }

  /** Appends all index entries tying with `key` (on `page.width` columns); false if > BATCH_ROWS. */
  async #appendTies(key: Uint8Array, kept: number[]): Promise<boolean> {
    this.#start({ lower: { kind: "atLeast", key }, upper: { kind: "through", key } }, "asc");
    const tied = await this.#next(BATCH_ROWS);
    this.#stop();
    if (kept.length + tied.length > BATCH_ROWS) return false;
    for (const locator of tied) kept.push(locator);
    return true;
  }

  /** What testing `rows` more entries costs, when they lie as those before them did. */
  #expected(rows: number): number {
    const stretchSpent = Math.max(0, this.#spent - this.tested * ROW_COST);
    // While every tested row has lain in a single stretch, do not divide one stretch's fixed
    // setup cost by a small sample count (which exaggerates clustered scans by 100x).
    const denom =
      stretchSpent <= STRETCH_COST
        ? Math.max(this.tested, Math.min(BATCH_ROWS, this.tested + rows))
        : this.tested;
    const each = stretchSpent / denom;
    const all = (this.table.liveRowCount / BATCH_ROWS) * STRETCH_COST;
    return Math.min(rows * each, all) + rows * ROW_COST;
  }

  #affordable(rows: Float64Array): Float64Array | null {
    return this.#spent + costOf(rows) <= this.budget ? rows : null;
  }

  /** Room for the walk, if some is free now: a query never waits for what only saves time. */
  async #admit(): Promise<boolean> {
    const { runtime, page, table } = this;
    const cursor = this.#plan({ lower: null, upper: null }, "asc").minimumBytes;
    const types = page.columns.map((id) => {
      const def = table.columns.find((column) => column.id === id);
      if (def === undefined) throw new RangeError(`Column ${String(id)} is not in the table`);
      return def.type;
    });
    this.#grant = runtime.governor.tryAdmit({
      label: `query#${String(runtime.request.queryId)}/ordered-page#${String(page.id)}`,
      minimumBytes:
        cursor +
        this.#entries.byteLength +
        KEY_BYTES +
        (await runtime.heldTableBytes(table.tableId)) +
        3 * this.#target +
        memoryScanBufferBytes(types),
      spillable: false,
    });
    if (this.#grant === null) return false;
    // A subquery of the page's conditions may wait for memory beside it.
    runtime.keep(this.#grant);
    this.#held = await runtime.heldTable(table.tableId, this.#grant);
    return this.#grant.allocate(this.#entries.byteLength);
  }

  #room(): Grant {
    if (this.#grant === null) throw new Error("No room was admitted");
    return this.#grant;
  }

  #plan(range: KeyRange, direction: "asc" | "desc"): IndexRangePlan {
    const index = this.runtime.view.index(this.table.tableId, this.page.indexId);
    const plan = index.planRange?.(range, direction);
    if (plan === undefined) throw new TypeError("Native index has no range plan");
    return plan;
  }

  #start(range: KeyRange, direction: "asc" | "desc"): void {
    this.#cursor = this.#plan(range, direction).open({
      budget: this.#room(),
      signal: this.runtime.signal,
    });
  }

  /** Abandons what is open; a read in flight settles by itself. */
  #stop(): void {
    this.#cursor?.close();
    this.#cursor = null;
    this.#scan?.abort();
    this.#scan = null;
  }

  /** The next `rows` entries, or fewer at the range's end. */
  async #next(rows: number): Promise<Float64Array> {
    let count = 0;
    while (count < rows) {
      const read = (await this.#cursor?.next(this.#entries.subarray(count, rows))) ?? 0;
      this.runtime.signal.throwIfAborted();
      if (read === 0) break;
      count += read;
    }
    return this.#entries.subarray(0, count);
  }

  /** `bound`'s key as the index encodes it; undefined when it holds a NULL. */
  async #key(bound: IndexBound): Promise<Uint8Array | undefined> {
    const grant = this.#room();
    for (;;) {
      const keys = new KeyBatch(grant, Infinity);
      const context = this.#context();
      try {
        const key = encodeIndexKey(bound.keys, context, grant, keys);
        return key === null ? undefined : Uint8Array.from(key);
      } catch (error) {
        // The bound is a subquery's value, which runs when first asked for.
        if (!(error instanceof DeferredInitPlanError)) throw error;
        await this.runtime.resolveInitPlan(error.slot);
        this.runtime.signal.throwIfAborted();
      } finally {
        keys.close();
        context.arena.close();
      }
    }
  }

  /** For one use: its arena is closed after it, so the next has the same room. */
  #context(): CompileContext {
    const { runtime } = this;
    return {
      arena: new OutputArena(this.#room(), BATCH_ROWS),
      input: [],
      params: runtime.params,
      resolveInitPlan: (slot) => runtime.resolveInitPlan(slot),
    };
  }

  /** The index key of the row at `locator`, as far as it decides the row's place. */
  async #keyOf(locator: number): Promise<Uint8Array> {
    const { page, runtime, table } = this;
    const index = runtime.view.index(table.tableId, page.indexId);
    const columns = index.def.columnIds.slice(0, page.width);
    const keys = new KeyBatch(this.#room(), Infinity);
    try {
      let key: Uint8Array | undefined;
      await this.#read(Float64Array.of(locator), columns, null, (batch) => {
        const specs = batch.columns
          .slice(0, columns.length)
          .map((vector) => ({ vector, direction: "asc" as const, nulls: "last" as const }));
        if (encodeKeyBatch("equality", specs, batch, keys).done) key = Uint8Array.from(keys.key(0));
      });
      if (key === undefined) throw new RangeError("Index omitted physical row");
      return key;
    } finally {
      keys.close();
    }
  }

  /** Which rows of `entries` satisfy `filter`; undefined when finding out costs too much. */
  async #passing(
    entries: Float64Array,
    filter: ScalarExpr,
  ): Promise<ReadonlySet<number> | undefined> {
    const rows = ascending(entries);
    this.#spent += costOf(rows);
    if (this.#spent > this.budget) return undefined;
    this.tested += rows.length;
    const passing = new Set<number>();
    if (!jsonExpression(filter)) {
      await this.#read(rows, this.page.columns, filter, (batch) => {
        const locators = batch.columns[this.page.columns.length];
        if (locators?.form !== "flat" || locators.data.layout !== "f64")
          throw new TypeError("Scan locator layout");
        const count = batch.selection?.count ?? batch.length;
        for (let k = 0; k < count; k++)
          passing.add(locators.data.values[batch.selection?.rows[k] ?? k] ?? -1);
      });
      return passing;
    }
    const { host, predicate } = this.#compileJsonFilter(filter);
    await this.#read(rows, this.page.columns, null, async (batch) => {
      const locators = batch.columns[this.page.columns.length];
      if (locators?.form !== "flat" || locators.data.layout !== "f64")
        throw new TypeError("Scan locator layout");
      let kept: Selection;
      try {
        for (;;) {
          try {
            kept = await host.evalAsync(() => predicate.select(batch));
            break;
          } catch (error) {
            if (!(error instanceof DeferredInitPlanError)) throw error;
            host.retire();
            await this.runtime.resolveInitPlan(error.slot);
            this.runtime.signal.throwIfAborted();
          }
        }
        for (let k = 0; k < kept.count; k++)
          passing.add(locators.data.values[kept.rows[k] ?? 0] ?? -1);
      } finally {
        host.retire();
      }
    });
    return passing;
  }

  #compileJsonFilter(filter: ScalarExpr): {
    readonly arena: OutputArena;
    readonly host: RowExpressionHost;
    readonly predicate: Predicate;
  } {
    if (this.#jsonFilter !== null) return this.#jsonFilter;
    const grant = this.#room();
    const grow = grantGrow(grant);
    const charge: ByteCharge = {
      allocate(bytes: number): boolean {
        if (grant.allocate(bytes)) return true;
        return grow(bytes) && grant.allocate(bytes);
      },
      free(bytes: number): void {
        grant.free(bytes);
      },
    };
    const arena = new OutputArena(charge, BATCH_ROWS);
    const host = ensureRowExpressionHost(arena, {
      signal: this.runtime.signal,
      grow,
    });
    try {
      const input = this.page.columns.map((id) => {
        const def = this.table.columns.find((column) => column.id === id);
        if (def === undefined) throw new RangeError(`Column ${String(id)} is not in the table`);
        return def.type;
      });
      const predicate = new Predicate(filter, {
        arena,
        input,
        params: this.runtime.params,
        resolveInitPlan: (slot) => this.runtime.resolveInitPlan(slot),
      });
      this.#jsonFilter = { arena, host, predicate };
      return this.#jsonFilter;
    } catch (error) {
      host.retire();
      arena.close();
      throw error;
    }
  }

  /** Gives `take` each batch of the rows at `locators`, their locators last. */
  async #read(
    locators: Float64Array,
    columns: readonly number[],
    filter: ScalarExpr | null,
    take: (batch: Batch) => MaybePromise<void>,
  ): Promise<void> {
    const { runtime, table } = this;
    const grant = this.#room();
    const context = this.#context();
    const directories = directoryCacheFor(runtime.view.pages);
    const scan = new TableScan({
      table: selectedTable(table, locators, this.#held?.table),
      pages: runtime.readPages(runtime.view.pages),
      reads: runtime.request.reads,
      ...(directories === undefined ? {} : { directories }),
      budget: grant,
      columns,
      filter,
      emitLocator: true,
      context,
      targetBytes: this.#target,
      boundedMemory: true,
      singleRows: true,
      retire: (work) => {
        trackSizing(runtime.signal, work);
      },
    });
    this.#scan = scan;
    try {
      for (let item = await scan.next(); item !== null; item = await scan.next()) {
        runtime.signal.throwIfAborted();
        try {
          await take(item.batch);
        } finally {
          item.transfer?.release();
        }
      }
    } finally {
      scan.close();
      this.#scan = null;
      context.arena.close();
    }
  }
}
