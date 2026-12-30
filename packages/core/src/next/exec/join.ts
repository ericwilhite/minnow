import { joinKeyPageBytes } from "./join-key-size.js";
/**
 * The hash join: typed tables, every join kind, residual ON conditions,
 * grace/hybrid spill with recursive repartitioning and chunked heavy hitters, and dynamic join
 * filters for the probe side.
 *
 * ## Wiring (the executor composes it; exec/executor.ts)
 * ```text
 * build pipeline:  right input ─▶ join.build            (an Operator sink)
 * probe pipeline:  left input  ─▶ join.probe(downstream) (an Operator) ─▶ downstream
 * ```
 * The build pipeline must finish before the probe pipeline pushes. Keys are input column
 * indexes: the executor projects key expressions first (as it does for `aggregate.groupBy`).
 * `join.runtimeFilters` is set when the build finishes; the executor hands it to the scans the
 * IR's `publishes` name (exec/join-filter.ts).
 *
 * ## Output (IR `join`: left = probe, right = build)
 * - inner, left, right, full: probe columns ++ build columns; a missing side is null.
 * - semi, anti: probe columns, each probe row at most once.
 * - mark: probe columns ++ one bool: `probe.T IN (build.T where build.C = probe.C)` with SQL's
 *   three-valued result (below). Lowering emits `NOT mark` for NOT IN.
 *
 * - No keys: every kind but mark may have empty `probeKeys` / `buildKeys`, the
 *   ON condition being the residual alone; such a join runs over one constant key (`Keyless`).
 *
 * ## Semantics (law: PostgreSQL; join.pglite.test.ts compares every kind against it)
 * - A pair matches when every key is equal (`=`: NULL never matches; `nullSafe`: IS NOT
 *   DISTINCT FROM) and the residual is TRUE. FALSE and NULL residuals are both non-matches.
 * - Outer kinds null-extend a row that has no matching pair after the residual; right and full
 *   track matches per build row and emit the unmatched build rows when the probe ends.
 * - Mark (`correlated` leading keys C, the rest the tested keys T): the
 *   three-valued OR, over the build rows whose C equals the probe's C (`=`; a null probe C
 *   matches nothing), of `T = T' AND residual`: TRUE if some row gives TRUE, else NULL if some
 *   row gives NULL, else FALSE (so no matching row gives FALSE). `T = T'` is SQL's row
 *   comparison, exact per column: FALSE when some column is provably different, NULL when none
 *   is but one is null — `(1, 2) IN (SELECT 3, NULL)` is FALSE, never a global "has NULL"
 *   shortcut. Without a residual this is `T IN (SELECT T' … WHERE C' = C)`. The mark's `filter`
 *   is the subquery's WHERE: a build row takes part only where it is TRUE.
 *
 * ## Execution
 * - **Build.** Rows are copied into a chunked `ColumnStore` under the join's spillable grant. At
 *   the end the table is built from the exact size (join-table.ts: direct addressing for dense
 *   integer keys, otherwise open addressing with inline key words).
 * - **Probe.** Per batch: canonical keys, one lookup per row, then output. When no build key
 *   repeats and there is no residual, the output is the probe batch itself (borrowed, zero copy)
 *   with a selection, plus build columns gathered aligned to its rows. Otherwise matches expand
 *   into dense pair batches (≤ 2,048 pairs, byte-bounded), the residual runs over them as a
 *   vector predicate, and outer/semi/anti/mark outcomes are folded per probe row.
 * - **Backpressure.** `push` returns `blocked` when the downstream blocks (or a spill write
 *   waits); the batch stays borrowed and the join resumes it inside `ready()`.
 *
 * ## Spill: grant-or-spill, never refuse
 * - When the build store or table is refused memory the join partitions by the top bits of the
 *   level's hash: 16 ways at first, and 2 to 16 ways further down (`chooseFanout`: as many as the
 *   partition needs). A mark join has one partition, as it cannot split by T. Every row goes to
 *   typed, checksummed spill pages (exec/spill-pages.ts). At the end of the build, partitions are
 *   read back while they fit (hybrid): their probe rows join at once; the others' are spilled too.
 * - Right and full joins write build rows with a NULL key, which match nothing, to a run of their
 *   own, and emit them from there. Other kinds drop them.
 * - After the probe, each spilled partition pair is joined one level down, whose hash bits are
 *   independent (join-keys.ts `levelHash`), in one of three ways:
 *   - **Swapped**, when the probe side is clearly the smaller one and the join is inner or outer
 *     without a residual: the table is built on the probe rows and the build rows stream by.
 *   - **A sub-join** over the build rows, which splits again if they overflow.
 *   - **Chunks**, for a partition that does not split (one hash, or a mark join): as many build
 *     rows as fit form a table, the whole probe run is replayed against it, per-probe-row state
 *     (matched, mark class) survives across chunks, and a final replay emits unmatched / mark rows.
 *     Bounded memory, always terminates. A sub-join that cannot hold one page's rows does the same.
 * - The rows of a sub-join or chunk leave the replay beside them room for its step, but keep half
 *   of the pool themselves (`replayKeep`): the replay borrows before a chunk shrinks to a row.
 * - I/O per external pass ≈ 2 × (spilled build + spilled probe bytes); recursion adds passes.
 *
 * ## Memory
 * Everything the join holds is allocated from its grant. Its admitted minimum
 * (`hashJoinMinimumBytes`) covers the batch scratch, the two output chunks, the page buffer and a
 * spill pool for page reads and partition staging, so spilling never needs memory the grant has
 * no room for. A single value larger than the pool takes a progress loan (memory/governor.ts
 * rule 5).
 *
 * ## Progress with wide values
 * Pages stop at 64 KiB of varlen bytes (a larger row is a page of its own), rows load in row
 * units, and a page whose rows all belong to one sub-partition is forwarded without a copy. A
 * step that the pool and grant cannot hold takes one loan sized for that step (a row and its
 * page; a page, a row, its table and the replay's headroom in chunk mode), repaid when the step's
 * usage fits the ordinary pool again. Chunk loading and probe replay reserve the larger of
 * their phase peaks. A single-row probe stays borrowed during pair output; completed chunks
 * shrink output arenas before starting another step. This includes two-sided 850 KiB values
 * at the minimum grant; a value whose required bounded step exceeds the reserve is still a
 * `ValueTooLargeError` (the governor's size error).
 *
 * ## Limits (this increment)
 * - Runtime filters are published only when the build stays resident (a spilled build publishes
 *   none: correct, just unfiltered).
 * - Mark joins do not partition on C; an oversized mark build runs in chunks.
 * - Chunk mode keeps 2 bits per probe row of the partition in memory (charged).
 */
import type { JoinKind, ScalarExpr } from "../ir/ir.js";
import type { Grant } from "../memory/governor.js";
import { SPILL_BATCH_BYTES, type SpillService } from "../spill/contract.js";
import { layoutOf, type PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS as IMPORTED_BATCH_ROWS,
  BATCH_TARGET_BYTES,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import {
  YIELD_INTERVAL_MS,
  isPromise,
  yieldTask,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import { Slice, SLICE_ROWS, runSliced, runToEnd, type SlicedJob } from "./slices.js";
import { noRoom } from "./errors.js";
import { DeferredInitPlanError } from "./kernels/compile.js";
import { JoinRuntimeFilter, kindPublishes } from "./join-filter.js";
import { EitherIndex, type EitherCursor, type JoinEither } from "./join-either.js";
import { RangeIndex, type JoinRange } from "./join-range.js";

const BATCH_ROWS = IMPORTED_BATCH_ROWS;
import {
  KEY_STEP_BYTES,
  KeyLayout,
  KeyScratch,
  KeyWork,
  equalJob,
  extractKeys,
  extractKeysJob,
  extractRawFlatJob,
  extractRawKeysSync,
  keyNulls,
  keyStepRows,
  levelHash,
} from "./join-keys.js";
import {
  PageWriter,
  SharedSpillFile,
  SpillFiles,
  SpilledRun,
  type DecodedPage,
} from "./spill-pages.js";
import { loanGuardedSpillCharge } from "./spill-charge.js";
import { ColumnStore, columnStoreFixedBytes, nullConstant } from "./column-store.js";
import { Charge, Pool, RowStep, SpillIo, SubCharge } from "./spill-pool.js";
import { JoinTable, chunkKeys } from "./join-table.js";
import { BuildDictCapture, BuildTextDict, ProbeTextDict } from "./join-text-dict.js";
import { JoinCheckpoint } from "./join-checkpoint.js";
import { RecordCheckpoint } from "./record-checkpoint.js";

type MaybePromise<T> = T | Promise<T>;

/** The internal flag is a view when checkpointing resident matches, a constant otherwise. */
function matchVector(length: number, values?: Uint8Array): Vector {
  const type: PhysicalType = { kind: "bool" };
  return values
    ? { form: "flat", type, length, validity: null, data: { layout: "bool", values } }
    : {
        form: "constant",
        type,
        length,
        value: {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "bool", values: new Uint8Array(1) },
        },
      };
}

/** A compiled boolean condition over a batch (the executor's expression kernels satisfy it). */
export interface VectorPredicate {
  /**
   * Writes into `out` the active rows of `batch` (its selection, or 0 … length) where the
   * condition is TRUE — not FALSE, not NULL — ascending, and returns it. Synchronous; does not
   * retain `batch`.
   */
  filter(batch: Batch, out: Selection): Selection;
  /**
   * Like `filter`, for the rows where the condition is NULL. Required for a mark join's residual
   * (its UNKNOWN counts); other kinds never call it.
   */
  unknown?(batch: Batch, out: Selection): Selection;
  /**
   * Optional scalar IR for inner-join pre-gather pair filtering. When present and reducible to a
   * conjunction of fixed-width column/constant comparisons, `HashJoin` evaluates it directly over
   * `(pairProbe, pairBuild)` before gathering pair batches.
   */
  readonly expr?: ScalarExpr;
  /**
   * Number of original probe columns visible to `expr` (defaults to `spec.probeTypes.length`).
   * Column indices `< leftColumns` reference probe columns; indices `>= leftColumns` reference
   * build columns at `index - leftColumns`.
   */
  readonly leftColumns?: number;
}

export type HashJoinKind = Exclude<JoinKind, "cross">;

export interface HashJoinSpec {
  /**
   * A row of either side meets the rows that match it in the order those were read, spilled or
   * not: `UPDATE ... FROM` takes the first source row, and the target may be either side.
   */
  readonly oldestFirst?: boolean;
  readonly kind: HashJoinKind;
  readonly probeTypes: readonly PhysicalType[];
  readonly buildTypes: readonly PhysicalType[];
  /** Key columns of the probe (left) input. */
  readonly probeKeys: readonly number[];
  /** Key columns of the build (right) input, pairwise with `probeKeys`. */
  readonly buildKeys: readonly number[];
  /** Per key: IS NOT DISTINCT FROM instead of `=` (never on a mark join's tested keys). */
  readonly nullSafe: readonly boolean[];
  /** Mark joins: how many leading keys are correlation keys (C); the rest are tested (T). */
  readonly correlated?: number;
  /** Remaining ON conditions over probe columns ++ build columns, after the key match. */
  readonly residual: VectorPredicate | null;
  /** The residual's bounds on a build value, for the sorted index of a range join (join-range.ts). */
  readonly range?: JoinRange | null;
  /** The residual's OR of equalities, for lookups by each arm (join-either.ts); before `range`. */
  readonly either?: JoinEither | null;
  /**
   * Mark joins only: the subquery's own WHERE, correlated conditions included. A
   * build row takes part only where it is TRUE (FALSE and NULL exclude it); `residual` is then
   * only the [NOT] IN / quantified comparison, three-valued.
   */
  readonly filter?: VectorPredicate | null;
  /** Runtime filters to publish: filter id and key position (inner, semi and right only). */
  readonly publishes: ReadonlyArray<{ readonly id: number; readonly key: number }>;
  /**
   * Inner joins without a residual: build columns no consumer reads. They are never gathered
   * for matched pairs and are emitted as typed NULL constants instead (output column demand).
   */
  readonly unusedBuild?: readonly number[];
  /**
   * Inner joins without a residual: probe columns no consumer reads. Any column not reused by a
   * used build key is omitted from `#pairBatch`'s probe gather and emitted as a typed NULL constant.
   */
  readonly unusedProbe?: readonly number[];
  /**
   * Smaller fixed buffers (`COMPACT_BUFFERS`), for a plan of many joins. The table and its output
   * batches grow as they would otherwise; rows that spill go out in smaller pages, and a wide
   * row takes more of the step the join reserved.
   */
  readonly compact?: boolean;
}

export interface HashJoinContext {
  /** Spillable; the join allocates its state from it and closes it when done or aborted. */
  readonly grant: Grant;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal?: AbortSignal;
  /** Plan id, for spill page headers and diagnostics. */
  readonly relId?: number;
  /** Test seam: disable direct addressing. */
  readonly direct?: boolean;
  /**
   * Test seam: when an inner join with a one-comparison pre-filter packs its build chains.
   * `auto` (the default) packs long, scattered chains once the probe has paid for it; `always`
   * skips the chain-shape test; `eager` also packs before the first probe row; `never` keeps
   * the linked walk. Results are the same under every policy.
   */
  readonly chainPacking?: "auto" | "always" | "eager" | "never";
  /**
   * Test seam: when a join whose residual bounds a build value sorts its build rows, or groups
   * them for an OR of equalities. `auto` (the default) once the probe has compared enough pairs to
   * have paid for the index; `eager` before
   * the first probe row; `never` keeps comparing every pair. Results are the same.
   */
  readonly rangeIndex?: "auto" | "eager" | "never";
  /** Resolves a lazily evaluated initPlan parameter slot on demand before re-running residual/filter. */
  readonly resolveInitPlan?: (slot: number) => Promise<void>;
}

/** Test observation of output demand; null in production (one null check, no allocation). */
let gatherObserver: ((relId: number | undefined, gathered: readonly number[]) => void) | null =
  null;

/**
 * Test-only: reports each join's gathered build columns, by plan id, until reset with null.
 * It never changes what a join does.
 */
export function observeJoinGathers(observer: typeof gatherObserver): void {
  gatherObserver = observer;
}

export interface HashJoinProfile {
  rowsOut: number;
  batchesOut: number;
  buildRows: number;
  probeRows: number;
  spilledBytes: number;
  /** Sub-joins and chunk passes run over spilled partitions. */
  spillPasses: number;
  /** Chunk passes (heavy hitters, mark joins over budget). */
  chunkPasses: number;
  /** Progress loans taken (one bounded step each) and their largest size. */
  loans: number;
  largestLoan: number;
  /** Spill pages appended whole to a sub-partition, without a copy. */
  forwardedPages: number;
  peakHeldBytes: number;
  table: "direct" | "words" | "bytes" | null;
  /**
   * Bytes of the packed build chains a one-comparison pre-filter swept (0: never packed, the
   * linked walk answered throughout). Charged to the join's grant like the table while held.
   */
  packedChainBytes?: number;
  /** Bytes of the largest sorted range index built (0: none), charged to the grant while held. */
  rangeIndexBytes?: number;
  /** Deepest spill recursion level reached (0: resident or single-level spill). */
  maxLevel?: number;
  /** Spilled partitions where the smaller probe side was built instead of the build side. */
  swappedPartitions?: number;
  /** Stores of spilled rows that kept less than their replay's step (`replayKeep`): it may borrow. */
  shortReplays?: number;
  /** Loans taken while a spilled side was read against such a store (a chunk, a sub-join, a swap). */
  replayLoans?: number;
}

const FANOUT_BITS = 4;
const FANOUT = 1 << FANOUT_BITS;
/** Levels whose hash bits stay independent before chunking takes over. */
const MAX_LEVEL = 6;
const DONE = 0;
const BLOCKED = 1;
type Step = typeof DONE | typeof BLOCKED | Promise<void>;

const TRUE_CLASS = 2;
const NULL_CLASS = 1;

/** The sizes of the buffers a join is admitted with. */
interface JoinBuffers {
  /**
   * A staging page stops at this many varlen bytes (one larger row is a page of its own), so a
   * page read or written is a bounded step; the service batches pages into large writes.
   */
  readonly pageTarget: number;
  /** The most fixed-width bytes of a staging page. */
  readonly pageFixed: number;
  /**
   * Pool floor when the build side has live varlen columns. With `FULL_BUFFERS` it guarantees
   * that a near-reserve (1 MiB - 1) build row and a coexisting near-reserve spill page fit within
   * `minimum + 1 MiB reserve` (governor rules 3-5, join-reserve-boundary law). With compact ones
   * the step is what has room for wide rows, and the floor is for a chunk of the build side to
   * hold more than a page of it (join-replay-passes law).
   */
  readonly varlenFloor: number;
  /** What a store of spilled rows may start with, however little room is left. */
  readonly leastStore: number;
  /** Rows of an output batch: fewer than `BATCH_ROWS` until `Shared.growOutputs`. */
  readonly outputRows: number;
  readonly outputVarlen: number;
  /** The most fixed bytes an output store of decimals takes once each is in the 128-bit tier. */
  readonly outputDecimals: number;
}
const FULL_BUFFERS: JoinBuffers = {
  pageTarget: 64 * 1024,
  pageFixed: 32 * 1024,
  varlenFloor: (1 << 20) + 192 * 1024,
  leastStore: 32 * 1024,
  outputRows: BATCH_ROWS,
  outputVarlen: 16 * 1024,
  outputDecimals: 256 * 1024,
};
/** For a join with many others around it: `HashJoinSpec.compact`. */
const COMPACT_BUFFERS: JoinBuffers = {
  pageTarget: 16 * 1024,
  pageFixed: 8 * 1024,
  varlenFloor: 192 * 1024,
  leastStore: 4 * 1024,
  outputRows: 256,
  outputVarlen: 1024,
  outputDecimals: 64 * 1024,
};
const buffersOf = (spec: HashJoinSpec): JoinBuffers =>
  spec.compact === true ? COMPACT_BUFFERS : FULL_BUFFERS;
/** One page in flight (read or being encoded), at its bounded size. */
const pageBytes = (buffers: JoinBuffers): number =>
  2 * (buffers.pageTarget + buffers.pageFixed) + 16 * 1024;
const STAGING_VARLEN_BYTES = 4096;

/** Bytes one row of `types` is estimated at (varlen at 36). */
function rowBytes(types: readonly PhysicalType[]): number {
  let bytes = 0;
  for (const type of types) {
    switch (type.kind) {
      case "bool":
        bytes += 2;
        break;
      case "int32":
      case "date":
      case "float32":
        bytes += 5;
        break;
      case "uuid":
      case "interval":
        bytes += 17;
        break;
      case "text":
      case "bytes":
      case "json":
      case "enum":
      case "array":
        bytes += 40;
        break;
      default:
        bytes += 9;
    }
  }
  return Math.max(1, bytes);
}

/** Rows per staging page: a power of two with at most `pageFixed` of fixed-width data. */
function stagingRows(types: readonly PhysicalType[], buffers: JoinBuffers): number {
  let rows = 16;
  while (rows < BATCH_ROWS && rows * 2 * rowBytes(types) <= buffers.pageFixed) rows *= 2;
  return rows;
}

/** Exact initial chunk bytes one staging store of `types` holds before its varlen arenas grow. */
function stagingBytes(types: readonly PhysicalType[], buffers: JoinBuffers): number {
  return columnStoreFixedBytes(types, stagingRows(types, buffers), STAGING_VARLEN_BYTES) + 64;
}

/** Exact initial chunk bytes one output store of `types` holds before its varlen arenas grow. */
function outputBytes(types: readonly PhysicalType[], buffers: JoinBuffers): number {
  return types.length === 0
    ? 0
    : columnStoreFixedBytes(types, buffers.outputRows, buffers.outputVarlen) + 1024;
}

function hasVarlen(types: readonly PhysicalType[]): boolean {
  for (const type of types) {
    if (layoutOf(type) === "varlen") return true;
  }
  return false;
}

function nextPow2(n: number): number {
  let p = 1;
  while (p < n) p *= 2;
  return p;
}

function varlenCount(types: readonly PhysicalType[], cols?: readonly number[]): number {
  let n = 0;
  if (cols === undefined) {
    for (const t of types) if (layoutOf(t) === "varlen") n++;
  } else {
    for (const c of cols) {
      const t = types[c];
      if (t !== undefined && layoutOf(t) === "varlen") n++;
    }
  }
  return n;
}

/** Upper bound on varlen arena growth when appending one row from a page of `pageBytes`. */
function oneRowVarlenReserve(varlenCols: number, pageBytes: number, targetBytes: number): number {
  if (varlenCols === 0 || pageBytes === 0) return 0;
  if (varlenCols === 1) {
    return pageBytes <= targetBytes ? nextPow2(Math.max(16 * 1024, pageBytes)) : pageBytes;
  }
  return Math.min(2 * pageBytes, pageBytes + varlenCols * targetBytes);
}

/** Picks a power-of-two chunk size for a spilled store so one chunk fits `budgetBytes` (≥ 16). */
function fitSpillChunkRows(
  types: readonly PhysicalType[],
  skipped: ReadonlySet<number>,
  maxRows: number,
  budgetBytes: number,
): number {
  const live = skipped.size === 0 ? types : types.filter((_, c) => !skipped.has(c));
  let rows = Math.min(BATCH_ROWS, nextPow2(Math.max(16, maxRows)));
  while (rows > 16) {
    let bytes = columnStoreFixedBytes(live, rows, Math.min(16 * 1024, rows * 32));
    for (const t of live) if (t.kind === "decimal") bytes += rows * 8;
    if (bytes <= budgetBytes) break;
    rows >>= 1;
  }
  return rows;
}

/**
 * Rows per chunk of an output store once the join is short of memory. A decimal column is widened
 * in place when its first large value arrives, and with 2,048 rows that takes more than the 1 MiB
 * reserve from 12 columns on, so one pair of rows would be refused. The fast paths that fill a
 * whole 2,048-row chunk without `append` never take a decimal column: only a store that holds one
 * gets smaller chunks.
 */
function tightOutputRows(
  types: readonly PhysicalType[],
  skipped: ReadonlySet<number>,
  buffers: JoinBuffers,
): number {
  return types.some((type, c) => type.kind === "decimal" && !skipped.has(c))
    ? fitSpillChunkRows(types, skipped, BATCH_ROWS, buffers.outputDecimals)
    : BATCH_ROWS;
}

const NO_COLUMNS: ReadonlySet<number> = new Set();

function isExistenceJoin(kind: HashJoinKind): boolean {
  return kind === "semi" || kind === "anti" || kind === "mark";
}

/** Active output chunk bytes actually allocated by `spec` (pruned/unused columns & kinds skipped). */
function outputPoolBytes(
  spec: HashJoinSpec,
  layout: KeyLayout,
  correlated: number,
  buffers: JoinBuffers,
): number {
  const conditioned = spec.residual !== null || (spec.filter ?? null) !== null;
  const unused = new Set(spec.unusedBuild ?? []);
  const keyCols = new Set(spec.buildKeys);
  const droppedBuild = new Set<number>();
  for (const c of unused) if (!keyCols.has(c)) droppedBuild.add(c);
  const reuse = spec.buildTypes.map(() => -1);
  spec.buildKeys.forEach((column, i) => {
    if (spec.kind === "mark" && conditioned && i >= correlated) return;
    const part = layout.parts[i];
    if (part === "w1" || part === "w2i" || part === "w4" || part === "raw")
      if ((reuse[column] ?? -1) < 0) reuse[column] = spec.probeKeys[i] ?? -1;
  });
  const gatherTypes = spec.buildTypes.filter((_, c) => (reuse[c] ?? -1) < 0 && !unused.has(c));
  const neededByBuild = new Set<number>();
  for (let c = 0; c < spec.buildTypes.length; c++) {
    const p = reuse[c] ?? -1;
    if (p >= 0 && !unused.has(c)) neededByBuild.add(p);
  }
  const unusedProbe = new Set<number>();
  for (const c of spec.unusedProbe ?? []) if (!neededByBuild.has(c)) unusedProbe.add(c);
  const probeGatherTypes = spec.probeTypes.filter((_, c) => !unusedProbe.has(c));

  const needsProbeOut = !isExistenceJoin(spec.kind) || conditioned;
  const needsBuildPart = (spec.kind !== "semi" && spec.kind !== "anti") || spec.residual !== null;
  const needsBuildOut = spec.kind === "left" || spec.kind === "right" || spec.kind === "full";
  const liveBuildTypes =
    droppedBuild.size > 0
      ? spec.buildTypes.filter((_, c) => !droppedBuild.has(c))
      : spec.buildTypes;
  const markCompatBytes =
    spec.kind === "mark" ? Math.max(0, layout.types.length - correlated) * 1024 : 0;

  return (
    (needsProbeOut ? outputBytes(probeGatherTypes, buffers) : 0) +
    (needsBuildPart ? outputBytes(gatherTypes, buffers) : 0) +
    (needsBuildOut ? outputBytes(liveBuildTypes, buffers) : 0) +
    markCompatBytes
  );
}

/**
 * The upfront pool: active output chunks, one page in flight, and one active staging store.
 * Multi-partition staging overflows lazily into the grant when spilling with free memory and
 * flushes open staging partitions on demand under tight caps instead of admitting all 16
 * staging partitions up front.
 */
function poolBytes(
  spec: HashJoinSpec,
  layout: KeyLayout,
  correlated: number,
  buffers = buffersOf(spec),
): number {
  const unused = new Set(spec.unusedBuild ?? []);
  const keyCols = new Set(spec.buildKeys);
  const liveBuildTypes = spec.buildTypes.filter((_, c) => !unused.has(c) || keyCols.has(c));
  const side = Math.max(
    stagingBytes(liveBuildTypes, buffers),
    stagingBytes(spec.probeTypes, buffers),
  );
  const markGroupExtra =
    spec.kind === "mark" && correlated > 0
      ? KeyScratch.bytes(
          new KeyLayout(layout.types.slice(0, correlated), layout.nullSafe.slice(0, correlated)),
          BATCH_ROWS,
        )
      : 0;
  const needed =
    pageBytes(buffers) +
    (side + buffers.pageTarget) +
    outputPoolBytes(spec, layout, correlated, buffers) +
    markGroupExtra;
  return hasVarlen(liveBuildTypes) ? Math.max(needed, buffers.varlenFloor) : needed;
}

/** Shared scratch arrays (charged once). */
const SCRATCH_BYTES =
  BATCH_ROWS * (4 + 4 + 2 + 4 + 1 + 1 + 1 + 4 + 2 * 3) + 4 * (FANOUT + 1) + BATCH_ROWS;

/** The bytes a join needs admitted before it runs (fixed buffers; state grows or spills). */
export function hashJoinMinimumBytes(declared: HashJoinSpec): number {
  // A keyless join's is its keyed form's (its constant key columns).
  const spec =
    declared.probeKeys.length === 0 && declared.kind !== "mark"
      ? new Keyless(declared).spec
      : declared;
  const keyTypes = spec.probeKeys
    .map((c) => spec.probeTypes[c])
    .filter((type): type is PhysicalType => type !== undefined);
  const layout = new KeyLayout(keyTypes, spec.nullSafe);
  const correlated = spec.kind === "mark" ? (spec.correlated ?? 0) : spec.probeKeys.length;
  return KeyScratch.bytes(layout, BATCH_ROWS) + SCRATCH_BYTES + poolBytes(spec, layout, correlated);
}

/** Validates immutable join metadata without allocating a hash table, pool or batch buffer. */
function checkJoinSpec(spec: HashJoinSpec): { layout: KeyLayout; correlated: number } {
  if (spec.probeKeys.length !== spec.buildKeys.length)
    throw new RangeError("Join keys must pair up");
  const keyTypes = spec.probeKeys.map((c) => {
    const type = spec.probeTypes[c];
    if (type === undefined) throw new RangeError("Probe key column out of range");
    return type;
  });
  for (let i = 0; i < spec.buildKeys.length; i++) {
    const type = spec.buildTypes[spec.buildKeys[i] ?? -1];
    if (type === undefined) throw new RangeError("Build key column out of range");
    if (type.kind !== keyTypes[i]?.kind)
      throw new TypeError("Join keys must have the same type on both sides (lowering casts)");
  }
  const correlated = spec.kind === "mark" ? (spec.correlated ?? 0) : spec.probeKeys.length;
  if (spec.kind === "mark") {
    if (correlated < 0 || correlated >= keyTypes.length)
      throw new RangeError("A mark join tests at least one key");
    for (let i = correlated; i < keyTypes.length; i++)
      if (spec.nullSafe[i] === true) throw new TypeError("A mark join's tested keys use =");
  }
  if (spec.kind !== "mark" && (spec.filter ?? null) !== null)
    throw new TypeError("Only a mark join has a filter apart from its residual");
  if (spec.kind === "mark" && spec.residual !== null && spec.residual.unknown === undefined)
    throw new TypeError("A mark join's residual must report NULL rows (`unknown`)");
  if (spec.publishes.length > 0 && !kindPublishes(spec.kind))
    throw new TypeError(
      `A ${spec.kind} join keeps its probe misses: it cannot publish runtime filters`,
    );
  // An existence join gathers pairs for its conditions alone, and the planner knows what they read.
  const mayOmit =
    isExistenceJoin(spec.kind) ||
    ((spec.kind === "inner" || spec.kind === "left") &&
      spec.residual === null &&
      (spec.filter ?? null) === null);
  const unused = spec.unusedBuild ?? [];
  if (unused.length > 0) {
    if (!mayOmit) throw new TypeError("A conditioned or outer join may not omit build columns");
    if (
      new Set(unused).size !== unused.length ||
      unused.some((c) => !Number.isSafeInteger(c) || c < 0 || c >= spec.buildTypes.length)
    )
      throw new RangeError("Unused build columns must be distinct build column indexes");
  }
  const unusedProbe = spec.unusedProbe ?? [];
  if (unusedProbe.length > 0) {
    if (!mayOmit) throw new TypeError("A conditioned or outer join may not omit probe columns");
    if (
      new Set(unusedProbe).size !== unusedProbe.length ||
      unusedProbe.some((c) => !Number.isSafeInteger(c) || c < 0 || c >= spec.probeTypes.length)
    )
      throw new RangeError("Unused probe columns must be distinct probe column indexes");
  }
  const layout = new KeyLayout(keyTypes, spec.nullSafe);
  return { layout, correlated };
}

export function validateHashJoinSpec(declared: HashJoinSpec): void {
  const spec =
    declared.probeKeys.length === 0 && declared.buildKeys.length === 0
      ? new Keyless(declared).spec
      : declared;
  checkJoinSpec(spec);
}

const SHARED_SCRATCH_BYTES = BATCH_ROWS * 28 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4;
const SHARED_SCRATCH_POOL: ArrayBuffer[] = [];
const MAX_SHARED_SCRATCH_POOL = 8;

function acquireSharedScratch(): ArrayBuffer {
  return SHARED_SCRATCH_POOL.pop() ?? new ArrayBuffer(SHARED_SCRATCH_BYTES);
}

/** State shared by every level of one join: spec, scratch, outputs, spill, downstream. */
class Shared {
  /** Restored RIGHT/FULL records carry their match bit through repartitioning. */
  readonly buildTypes: readonly PhysicalType[];
  readonly initialMatchColumn: number;
  readonly kind: HashJoinKind;
  readonly layout: KeyLayout;
  readonly correlated: number;
  readonly charge: Charge;
  readonly pool: Pool;
  #files: SpillFiles | null = null;
  /** Held from the start: a join that runs short of memory writes pages with it. */
  readonly pages: PageWriter;
  #io: SpillIo | null = null;
  readonly scratch: KeyScratch;
  readonly #scratchBuf = acquireSharedScratch();
  #scratchReleased = false;
  readonly heads = new Int32Array(this.#scratchBuf, 0, BATCH_ROWS);
  readonly aligned = new Int32Array(this.#scratchBuf, BATCH_ROWS * 4, BATCH_ROWS);
  readonly pairBuild = new Int32Array(this.#scratchBuf, BATCH_ROWS * 8, BATCH_ROWS);
  readonly order = new Int32Array(this.#scratchBuf, BATCH_ROWS * 12, BATCH_ROWS);
  /**
   * Lent to `JoinTable.buildJob`, which writes it while it inserts keys. No probe batch is open
   * then, so no pairs are held in it; a lookup never writes it.
   */
  readonly slotScratch = this.pairBuild;
  readonly counts = new Int32Array(this.#scratchBuf, BATCH_ROWS * 16, FANOUT + 1);
  readonly markValidity = new Uint32Array(
    this.#scratchBuf,
    BATCH_ROWS * 16 + (FANOUT + 1) * 4,
    BATCH_ROWS >>> 5,
  );
  readonly pairProbe = new Uint16Array(
    this.#scratchBuf,
    BATCH_ROWS * 16 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
    BATCH_ROWS,
  );
  readonly resident: Selection = {
    rows: new Uint16Array(
      this.#scratchBuf,
      BATCH_ROWS * 18 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
      BATCH_ROWS,
    ),
    count: 0,
  };
  readonly out: Selection = {
    rows: new Uint16Array(
      this.#scratchBuf,
      BATCH_ROWS * 20 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
      BATCH_ROWS,
    ),
    count: 0,
  };
  readonly passing: Selection = {
    rows: new Uint16Array(
      this.#scratchBuf,
      BATCH_ROWS * 22 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
      BATCH_ROWS,
    ),
    count: 0,
  };
  readonly admitted: Selection = {
    rows: new Uint16Array(
      this.#scratchBuf,
      BATCH_ROWS * 24 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
      BATCH_ROWS,
    ),
    count: 0,
  };
  readonly rowState = new Uint8Array(
    this.#scratchBuf,
    BATCH_ROWS * 26 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
    BATCH_ROWS,
  );
  readonly partition = new Uint8Array(
    this.#scratchBuf,
    BATCH_ROWS * 27 + (FANOUT + 1) * 4 + (BATCH_ROWS >>> 5) * 4,
    BATCH_ROWS,
  );
  /** Mark joins: a filter or residual must see each pair (no count shortcuts). */
  readonly conditioned: boolean;
  /** Whether any phase reads `rowState` (inner and right joins never do). */
  readonly trackRowState: boolean;
  #probeOut: ColumnStore | null = null;
  readonly #probeGatherTypes: readonly PhysicalType[];
  #probeOutOptions: {
    readonly targetBytes: number;
    readonly chunkRows: number;
    readonly varlenBytes: number;
  };
  readonly probeGatherColumns: readonly number[];
  readonly unusedProbe: ReadonlySet<number>;
  #probeDicts: ReadonlyArray<ProbeTextDict | null> | null = null;
  readonly probeOutColumns: Vector[];
  readonly outColumns: Vector[];
  readonly markOutColumns: Vector[];
  readonly allBuildVarlenCaptured: boolean;
  #buildOut: ColumnStore | null = null;
  #buildOutOptions: {
    readonly targetBytes: number;
    readonly chunkRows: number;
    readonly varlenBytes: number;
    readonly skipped?: ReadonlySet<number>;
  };
  readonly markOut: FlatVector;
  readonly probeNulls: readonly Vector[];
  #buildNulls: readonly Vector[] | null = null;
  get buildNulls(): readonly Vector[] {
    return (this.#buildNulls ??= this.spec.buildTypes.map((type) => nullConstant(type, 0)));
  }
  readonly buildColumns: readonly number[];
  /**
   * Build columns gathered for matched rows; the others are key columns equal to their probe key
   * in representation as well as value (integers, dates, timestamps, uuid, raw bytes), so a
   * matched output reuses the probe's vector instead of gathering (`reuse[c]` = probe column).
   */
  readonly gatherColumns: readonly number[];
  readonly reuse: readonly number[];
  readonly unused: ReadonlySet<number>;
  /** Build columns neither read nor used as join keys (omitted from Level.store completely). */
  readonly droppedBuild: ReadonlySet<number>;
  /**
   * Non-key gathered text build columns eligible for streaming dictionary capture (inner/left
   * without residual): maps build column index → index in `gatherColumns`.
   */
  readonly dictCaptureCols: ReadonlyMap<number, number>;
  buffers: JoinBuffers;
  #buildPart: ColumnStore | null = null;
  readonly #buildPartTypes: readonly PhysicalType[];
  #buildPartOptions: {
    readonly targetBytes: number;
    readonly chunkRows: number;
    readonly varlenBytes: number;
  };
  /** Rows per chunk of each output store once memory is short (`tightOutputRows`). */
  readonly #tightRows: Readonly<Record<"probeOut" | "buildOut" | "buildPart", number>>;
  readonly profile: HashJoinProfile = {
    rowsOut: 0,
    batchesOut: 0,
    buildRows: 0,
    probeRows: 0,
    spilledBytes: 0,
    spillPasses: 0,
    chunkPasses: 0,
    loans: 0,
    largestLoan: 0,
    forwardedPages: 0,
    peakHeldBytes: 0,
    table: null,
    packedChainBytes: 0,
    rangeIndexBytes: 0,
  };
  downstream: Operator | null = null;
  aborted: unknown = undefined;
  /** The slice of the current build, probe push or finish work. */
  readonly slice = new Slice(YIELD_INTERVAL_MS);
  /** The key-byte budget every hash and comparison spends. */
  readonly work = new KeyWork();
  /** Mark joins: scratch for each tested key's compatibility test (index: key position). */
  readonly compat: Array<CompatScratch | undefined> = [];
  /** Largest encoded key page in each live run; scalar metadata, never row payload. */
  readonly keyPages = new WeakMap<SpilledRun, number>();
  /** Highest storage tier observed per source column in each spilled run. */
  readonly runTiers = new WeakMap<SpilledRun, Uint8Array>();
  /** Runs with a page of more than one row. The row of a one-row page is lent to the output. */
  readonly sharedPages = new WeakSet<SpilledRun>();
  /** Compiled pre-gather residual filter for inner hash joins (null if unsupported or non-inner). */
  readonly preFilter: ResidualPreFilter | null;
  /** Reusable per-batch probe column views for `preFilter` (zero per-batch allocation). */
  readonly preFilterProbe: ProbePreFilterCol[];

  constructor(
    readonly spec: HashJoinSpec,
    readonly context: HashJoinContext,
    restoreMatches = false,
  ) {
    this.initialMatchColumn = restoreMatches ? spec.buildTypes.length : -1;
    this.buildTypes = restoreMatches ? [...spec.buildTypes, { kind: "bool" }] : spec.buildTypes;
    this.kind = spec.kind;
    this.buffers = buffersOf(spec);
    const checked = checkJoinSpec(spec);
    this.correlated = checked.correlated;
    this.layout = checked.layout;
    this.conditioned = spec.residual !== null || (spec.filter ?? null) !== null;
    this.trackRowState = spec.kind !== "inner" && spec.kind !== "right";
    this.charge = new Charge(context.grant);
    if (!this.charge.allocate(SCRATCH_BYTES))
      throw new RangeError("A join's minimum must be admitted before it is built");
    const isFull = this.buffers === FULL_BUFFERS;
    const poolSize = poolBytes(spec, this.layout, this.correlated, this.buffers);
    const fullPoolSize = isFull
      ? poolSize
      : poolBytes(spec, this.layout, this.correlated, FULL_BUFFERS);
    // Compact buffers grow to the same batches: an output takes what the grant has for it.
    const outputTarget = Math.min(
      BATCH_TARGET_BYTES,
      Math.max(64 * 1024, Math.floor(fullPoolSize / 3)),
    );
    this.#missingOutputs = isFull
      ? 0
      : outputPoolBytes(spec, this.layout, this.correlated, FULL_BUFFERS) -
        outputPoolBytes(spec, this.layout, this.correlated, this.buffers);
    this.#missingPool = fullPoolSize - poolSize;
    this.smallOutputs = this.buffers.outputRows < BATCH_ROWS;
    const output = {
      targetBytes: outputTarget,
      chunkRows: this.buffers.outputRows,
      varlenBytes: this.buffers.outputVarlen,
    };
    this.pool = new Pool(this.charge, poolSize);
    this.pages = new PageWriter(this.pool, 16 * 1024);
    this.scratch = new KeyScratch(this.layout, BATCH_ROWS, this.charge, this.pool);
    if (spec.kind === "mark")
      for (let i = this.correlated; i < this.layout.types.length; i++) {
        const type = this.layout.types[i];
        if (type === undefined) continue;
        const layout = new KeyLayout([type], [false]);
        this.compat[i] = {
          probe: new KeyScratch(layout, 1, this.pool),
          build: new KeyScratch(layout, 1, this.pool),
          ids: new Int32Array(1),
        };
      }
    this.unused = new Set(spec.unusedBuild ?? []);
    const keyCols = new Set(spec.buildKeys);
    const droppedBuild = new Set<number>();
    for (const c of this.unused) {
      if (!keyCols.has(c)) droppedBuild.add(c);
    }
    this.droppedBuild = droppedBuild;
    this.#buildOutOptions = droppedBuild.size > 0 ? { ...output, skipped: droppedBuild } : output;
    this.markOut = {
      form: "flat",
      type: { kind: "bool" },
      length: 0,
      validity: null,
      data: { layout: "bool", values: new Uint8Array(spec.kind === "mark" ? BATCH_ROWS : 0) },
    };
    this.buildColumns = spec.buildTypes.map((_, c) => c);
    const reuse = spec.buildTypes.map(() => -1);
    spec.buildKeys.forEach((column, i) => {
      // Conditioned mark joins evaluate filter/residual on Phase-4 NULL-compatible pairs where
      // tested keys are not equal; only correlated keys may reuse probe vectors there.
      if (spec.kind === "mark" && this.conditioned && i >= this.correlated) return;
      const part = this.layout.parts[i];
      if (part === "w1" || part === "w2i" || part === "w4" || part === "raw")
        if ((reuse[column] ?? -1) < 0) reuse[column] = spec.probeKeys[i] ?? -1;
    });
    this.reuse = reuse;
    // Unread build columns are emitted as NULL constants, never gathered (output demand).
    this.gatherColumns = this.buildColumns.filter(
      (c) => (reuse[c] ?? -1) < 0 && !this.unused.has(c),
    );
    const dictCaptureCols = new Map<number, number>();
    if ((spec.kind === "inner" || spec.kind === "left") && spec.residual === null) {
      for (let j = 0; j < this.gatherColumns.length; j++) {
        const col = this.gatherColumns[j] ?? -1;
        if (col >= 0 && !keyCols.has(col) && spec.buildTypes[col]?.kind === "text") {
          dictCaptureCols.set(col, j);
        }
      }
    }
    this.dictCaptureCols = dictCaptureCols;
    let allBuildVarlenCaptured = dictCaptureCols.size > 0;
    if (allBuildVarlenCaptured) {
      for (let c = 0; c < spec.buildTypes.length; c++) {
        if (droppedBuild.has(c)) continue;
        const t = spec.buildTypes[c];
        if (t !== undefined && layoutOf(t) === "varlen" && !dictCaptureCols.has(c)) {
          allBuildVarlenCaptured = false;
          break;
        }
      }
    }
    this.allBuildVarlenCaptured = allBuildVarlenCaptured;
    let allGatherVarlenCaptured = dictCaptureCols.size > 0;
    if (allGatherVarlenCaptured) {
      for (const c of this.gatherColumns) {
        const t = spec.buildTypes[c];
        if (t !== undefined && layoutOf(t) === "varlen" && !dictCaptureCols.has(c)) {
          allGatherVarlenCaptured = false;
          break;
        }
      }
    }
    if (gatherObserver !== null) gatherObserver(context.relId, this.gatherColumns);
    const gatherTypes = this.gatherColumns.map((c) => columnOf(spec.buildTypes, c));
    this.#buildPartTypes = gatherTypes;
    this.#buildPartOptions = allGatherVarlenCaptured ? { ...output, varlenBytes: 64 } : output;
    // Prune unread probe columns that no used build column reuses as its key vector.
    const neededByBuild = new Set<number>();
    for (let c = 0; c < this.buildColumns.length; c++) {
      const p = reuse[c] ?? -1;
      if (p >= 0 && !this.unused.has(c)) neededByBuild.add(p);
    }
    const unusedProbe = new Set<number>();
    for (const c of spec.unusedProbe ?? []) {
      if (!neededByBuild.has(c)) unusedProbe.add(c);
    }
    this.unusedProbe = unusedProbe;
    this.probeNulls =
      spec.kind === "right" || spec.kind === "full" || unusedProbe.size > 0
        ? spec.probeTypes.map((type) => nullConstant(type, 0))
        : [];
    this.probeGatherColumns = spec.probeTypes.map((_, c) => c).filter((c) => !unusedProbe.has(c));
    const probeGatherTypes = this.probeGatherColumns.map((c) => columnOf(spec.probeTypes, c));
    this.#probeGatherTypes = probeGatherTypes;
    this.#probeOutOptions = output;
    this.#tightRows = {
      probeOut: tightOutputRows(probeGatherTypes, NO_COLUMNS, this.buffers),
      buildOut: tightOutputRows(spec.buildTypes, droppedBuild, this.buffers),
      buildPart: tightOutputRows(gatherTypes, NO_COLUMNS, this.buffers),
    };
    this.probeOutColumns = new Array<Vector>(spec.probeTypes.length);
    this.outColumns = new Array<Vector>(spec.probeTypes.length + spec.buildTypes.length);
    this.markOutColumns = spec.kind === "mark" ? new Array<Vector>(spec.probeTypes.length + 1) : [];
    this.preFilter =
      spec.kind === "inner" && spec.residual?.expr !== undefined
        ? compileResidualPreFilter(
            spec.residual.expr,
            spec.residual.leftColumns ?? spec.probeTypes.length,
            spec.probeTypes,
            spec.buildTypes,
            this.gatherColumns,
          )
        : null;
    this.preFilterProbe =
      this.preFilter === null
        ? []
        : this.preFilter.probeCols.map(() => ({ values: EMPTY_PRE_I32, validity: null }));
  }

  /**
   * The output stores still hold `JoinBuffers.outputRows` rows a chunk. The paths that fill a
   * whole batch without `append` wait until they do not.
   */
  smallOutputs: boolean;
  /** What full output stores take beyond the pool's share for small ones, and full buffers in all. */
  #missingOutputs: number;
  #missingPool: number;
  /** Refused, the grant is asked again after this many more batches that outgrow the small stores. */
  #growAfter = 1;
  #outgrown = 0;
  get files(): SpillFiles {
    return (this.#files ??= new SpillFiles(
      this.context.spill,
      this.context.queryId,
      loanGuardedSpillCharge(this.context.grant, this.charge),
    ));
  }

  releaseScratch(): void {
    if (this.#scratchReleased) return;
    this.#scratchReleased = true;
    if (SHARED_SCRATCH_POOL.length < MAX_SHARED_SCRATCH_POOL) {
      this.counts.fill(0);
      this.markValidity.fill(0);
      SHARED_SCRATCH_POOL.push(this.#scratchBuf);
    }
  }

  get hasFiles(): boolean {
    return this.#files !== null;
  }

  get io(): SpillIo {
    if (this.#io === null) {
      const io = new SpillIo(
        this.pool,
        this.files,
        this.pages,
        this.context,
        () => {
          this.checkAborted();
        },
        () => this.pace(),
      );
      io.onPage = (run, columns, rows, header) => {
        this.noteRunTiers(run, columns, rows);
        this.keyPage(run, columns, rows, (header.run & 0x1000) !== 0 ? "probe" : "build");
      };
      this.#io = io;
    }
    return this.#io;
  }

  get buildOut(): ColumnStore {
    return (this.#buildOut ??= new ColumnStore(
      this.spec.buildTypes,
      this.pool,
      this.#buildOutOptions,
    ));
  }

  get buildPart(): ColumnStore {
    return (this.#buildPart ??= new ColumnStore(
      this.#buildPartTypes,
      this.pool,
      this.#buildPartOptions,
    ));
  }

  get probeOut(): ColumnStore {
    return (this.#probeOut ??= new ColumnStore(
      this.#probeGatherTypes,
      this.pool,
      this.#probeOutOptions,
    ));
  }

  get probeDicts(): ReadonlyArray<ProbeTextDict | null> {
    return (this.#probeDicts ??= this.probeGatherColumns.map((c) => {
      const type = columnOf(this.spec.probeTypes, c);
      return type.kind === "text" ? new ProbeTextDict(type, this.charge) : null;
    }));
  }

  closeProbeOut(): void {
    this.#probeOut?.close();
  }

  closeBuildOut(): void {
    this.#buildOut?.close();
  }

  closeBuildPart(): void {
    this.#buildPart?.close();
  }

  closeFiles(): Promise<void> {
    return this.#files === null ? Promise.resolve() : this.#files.closeAll();
  }

  /**
   * More rows are ready than a small store holds: makes the stores full-sized, if the grant has
   * the room. Between batches only: what the stores held is gone.
   */
  growOutputs(): boolean {
    if (++this.#outgrown < this.#growAfter) return false;
    this.#outgrown = 0;
    if (!this.pool.grow(this.#missingOutputs)) {
      this.#growAfter = Math.min(1024, 2 * this.#growAfter);
      return false;
    }
    this.#missingPool -= this.#missingOutputs;
    this.#missingOutputs = 0;
    if (this.#probeOut !== null) this.#probeOut.release(BATCH_ROWS);
    else this.#probeOutOptions = { ...this.#probeOutOptions, chunkRows: BATCH_ROWS };
    if (this.#buildOut !== null) this.#buildOut.release(BATCH_ROWS);
    else this.#buildOutOptions = { ...this.#buildOutOptions, chunkRows: BATCH_ROWS };
    if (this.#buildPart !== null) this.#buildPart.release(BATCH_ROWS);
    else this.#buildPartOptions = { ...this.#buildPartOptions, chunkRows: BATCH_ROWS };
    this.smallOutputs = false;
    return true;
  }
  /** Rows went to scratch pages, which freed memory: takes the room of the full buffers of it. */
  fillPool(): void {
    if (this.buffers === FULL_BUFFERS || !this.pool.grow(this.#missingPool)) return;
    this.#missingPool = this.#missingOutputs = 0;
    this.buffers = FULL_BUFFERS;
  }

  closeProbeDicts(): void {
    if (this.#probeDicts === null) return;
    for (const dict of this.#probeDicts) dict?.close();
  }

  /**
   * The most pairs the next output batch gathers: twice what the last one took, once one side's
   * output held fewer than the other's. Otherwise, with a few wide rows to a batch, each batch
   * would gather the other side's values of all the pairs again.
   */
  pairLimit = BATCH_ROWS;

  /** An output batch took `taken` of the `tried` pairs it gathered, out of `left`. */
  tookPairs(taken: number, tried: number, left: number): void {
    if (taken < tried || tried < left)
      this.pairLimit = Math.min(BATCH_ROWS, Math.max(1, 2 * taken));
  }

  /** Output probe columns for gathered pairs: gathered columns + NULL constants for pruned ones. */
  matchedProbeColumns(length: number): Vector[] {
    if (this.unusedProbe.size === 0) return this.probeOut.vectors();
    const gathered = this.probeOut.vectors();
    let next = 0;
    return this.spec.probeTypes.map((_, c) => {
      if (this.unusedProbe.has(c)) {
        const nulls = this.probeNulls[c];
        if (nulls === undefined) throw new RangeError("Unused probe column out of range");
        return withLength(nulls, length);
      }
      return gathered[next++] as Vector;
    });
  }

  /** Output build columns for matched rows: gathered ones, probe key vectors for reused keys,
   * and NULL constants for columns no consumer reads. */
  matchedBuildColumns(probeColumns: readonly Vector[], length: number): Vector[] {
    const gathered = this.gatherColumns.length === 0 ? [] : this.buildPart.vectors();
    let next = 0;
    return this.buildColumns.map((c) => {
      if (this.unused.has(c)) {
        const nulls = this.buildNulls[c];
        if (nulls === undefined) throw new RangeError("Unused build column out of range");
        return withLength(nulls, length);
      }
      const probe = this.reuse[c] ?? -1;
      if (probe >= 0) return columnOf(probeColumns, probe);
      return gathered[next++] as Vector;
    });
  }

  checkAborted(): void {
    if (this.aborted !== undefined)
      throw this.aborted instanceof Error
        ? this.aborted
        : new Error("Aborted", { cause: this.aborted });
    this.context.signal?.throwIfAborted();
  }

  /**
   * Runs a job in the current slice: task yields between slices, the abort check at each
   * resumption. Its deadline is the worker's task clock (nothing here starts a slice; a
   * task begins only at a real yield or an owner entry point).
   */
  sliced<T>(job: SlicedJob<T>): MaybePromise<T> {
    return runSliced(job, this.slice, () => {
      this.checkAborted();
    });
  }

  /** Between async steps (pages, partitions, rows): a task yield and the abort check when due. */
  pace(): Promise<void> | null {
    if (!this.slice.due()) return null;
    return yieldTask().then(() => {
      this.checkAborted();
    });
  }

  /** Emits one output batch downstream (nothing for an empty one). */
  emit(batch: Batch): typeof DONE | typeof BLOCKED {
    const downstream = this.downstream;
    if (downstream === null) throw new TypeError("The join's probe has no downstream");
    const rows = batch.selection === null ? batch.length : batch.selection.count;
    if (rows === 0) return DONE;
    this.profile.rowsOut += rows;
    this.profile.batchesOut++;
    return downstream.push(batch) === "blocked" ? BLOCKED : DONE;
  }

  waitDownstream(): Promise<void> {
    return this.downstream?.ready() ?? Promise.resolve();
  }

  /** Room in the pool for one bounded step of `bytes` (see `Pool`). */
  need(bytes: number): Promise<void> {
    return this.io.need(bytes);
  }

  /** Room for a step estimated from above (see `Pool.needUpTo`). */
  needUpTo(atLeast: number, wanted: number): Promise<void> {
    return this.io.needUpTo(atLeast, wanted);
  }

  /** Routing and lookup keep hashes/null masks, never the encoded byte buffer.
   * Return that loan before asking the staging/output step for another resource. */
  resetKeys(): void {
    if (!this.pool.owes) return;
    this.scratch.encoded?.shrink();
    this.scratch.encodedParts?.shrink();
    this.pool.settle();
  }

  reset(store: ColumnStore): void {
    store.reset(this.pool.owes);
    this.pool.settle();
  }

  /**
   * Gives back the output buffers, and with them the room their step was lent. A spilled partition
   * measures its room before it starts, and buffers grown or widened for the one before would
   * leave the pool in debt, which keeps a sub-join from using the grant. From here on the buffers
   * are the small ones a tight step can widen.
   */
  releaseOutputs(): void {
    if (this.#probeOut !== null)
      this.#probeOut.release(Math.min(this.#probeOut.chunkRows, this.#tightRows.probeOut));
    else
      this.#probeOutOptions = {
        ...this.#probeOutOptions,
        chunkRows: Math.min(this.#probeOutOptions.chunkRows, this.#tightRows.probeOut),
      };
    if (this.#buildOut !== null)
      this.#buildOut.release(Math.min(this.#buildOut.chunkRows, this.#tightRows.buildOut));
    else
      this.#buildOutOptions = {
        ...this.#buildOutOptions,
        chunkRows: Math.min(this.#buildOutOptions.chunkRows, this.#tightRows.buildOut),
      };
    if (this.#buildPart !== null)
      this.#buildPart.release(Math.min(this.#buildPart.chunkRows, this.#tightRows.buildPart));
    else
      this.#buildPartOptions = {
        ...this.#buildPartOptions,
        chunkRows: Math.min(this.#buildPartOptions.chunkRows, this.#tightRows.buildPart),
      };
    this.resetKeys();
    this.pool.settle();
  }

  /** One pair of rows found no room in the pair buffers: empties them, and makes them small ones. */
  tightenPairs(): void {
    if (this.#probeOut !== null) {
      if (this.#probeOut.chunkRows > this.#tightRows.probeOut)
        this.#probeOut.release(this.#tightRows.probeOut);
      else this.#probeOut.reset(true);
    } else if (this.#probeOutOptions.chunkRows > this.#tightRows.probeOut) {
      this.#probeOutOptions = { ...this.#probeOutOptions, chunkRows: this.#tightRows.probeOut };
    }
    if (this.#buildPart !== null) {
      if (this.#buildPart.chunkRows > this.#tightRows.buildPart)
        this.#buildPart.release(this.#tightRows.buildPart);
      else this.#buildPart.reset(true);
    } else if (this.#buildPartOptions.chunkRows > this.#tightRows.buildPart) {
      this.#buildPartOptions = { ...this.#buildPartOptions, chunkRows: this.#tightRows.buildPart };
    }
  }

  /**
   * The pool room that a store of spilled rows leaves to the replay after it: that replay's whole
   * step (`step`), as long as the store has half of the room. A store with less would hold a row at
   * a time and replay the other side for each of them, so the replay borrows for its step instead,
   * and only what no loan could cover stays free for it.
   */
  replayKeep(step: number, atLeast = 0): number {
    const half = this.pool.lastingRoom >>> 1;
    if (step > half) this.profile.shortReplays = (this.profile.shortReplays ?? 0) + 1;
    const lent = this.context.grant.lendable ?? Infinity;
    return Math.min(step, Math.max(atLeast, step - lent, half));
  }

  noteReplayLoans(before: number): void {
    this.profile.replayLoans = (this.profile.replayLoans ?? 0) + this.pool.loans - before;
  }

  /**
   * Before a page's step of `bytes`, while the output buffers are empty: the pages before it may
   * have grown them into the room kept for this step, and they give that back before the step takes
   * a loan (or a level writes out rows it staged).
   */
  yieldOutputs(bytes: number): void {
    const missing = bytes - this.pool.room;
    if (missing <= 0) return;
    if (this.charge.allocate(missing)) {
      this.charge.free(missing);
      return;
    }
    if (this.#probeOut !== null) this.#probeOut.reset(true);
    if (this.#buildOut !== null) this.#buildOut.reset(true);
    if (this.#buildPart !== null) this.#buildPart.reset(true);
  }

  /**
   * Bytes of the output buffers that replaying `probe` over a chunk of `build` creates or widens,
   * and the stores then keep. The values' tiers are known, so a column of small ones is not
   * reserved at its widest. `buildOut` holds outer rows, which chunk mode emits after its replays.
   */
  uncreatedOutputBytes(build: SpilledRun, probe: SpilledRun): number {
    return (
      (this.sharedPages.has(probe)
        ? this.probeOut.stepBytesForTiers(this.runTiers.get(probe), this.probeGatherColumns)
        : 0) + this.buildPart.stepBytesForTiers(this.runTiers.get(build), this.gatherColumns)
    );
  }

  readPage(run: SpilledRun, index: number): Promise<{ bytes: Uint8Array; charged: number }> {
    return this.io.readPage(run, index);
  }

  releasePage(page: { charged: number }): void {
    this.io.releasePage(page);
  }

  decode(
    page: { bytes: Uint8Array; charged: number },
    types: readonly PhysicalType[],
  ): Promise<DecodedPage> {
    return this.io.decode(page, types);
  }

  noteRunTiers(run: SpilledRun, columns: readonly Vector[], rows: number): void {
    if (rows > 1) this.sharedPages.add(run);
    let tiers = this.runTiers.get(run);
    if (tiers === undefined) {
      tiers = new Uint8Array(columns.length);
      this.runTiers.set(run, tiers);
    }
    for (let c = 0; c < columns.length && c < tiers.length; c++) {
      const vec = columns[c];
      if (vec === undefined) continue;
      const flat = vec.form === "flat" ? vec : vec.form === "constant" ? vec.value : vec.dictionary;
      const tier = ColumnStore.vectorTier(flat);
      if (tier > (tiers[c] ?? 0)) tiers[c] = tier;
    }
  }

  keyPage(
    run: SpilledRun,
    columns: readonly Vector[],
    rows: number,
    side: "build" | "probe",
  ): void {
    const positions = side === "build" ? this.spec.buildKeys : this.spec.probeKeys;
    if (this.layout.family !== "enc") return;
    const bytes = joinKeyPageBytes(
      positions.map((c) => {
        const column = columnOf(columns, c);
        if (column.form !== "flat") throw new Error("Spill key statistics require flat columns");
        return column;
      }),
      rows,
    );
    this.keyPages.set(run, Math.max(this.keyPages.get(run) ?? 0, bytes));
  }

  async flush(
    staging: ColumnStore,
    run: SpilledRun,
    header: { run: number; partition: number },
  ): Promise<void> {
    await this.io.flush(staging, run, header);
    this.profile.spilledBytes = this.files.written;
  }

  async stage(
    staging: ColumnStore,
    run: SpilledRun,
    header: { run: number; partition: number },
    vectors: readonly Vector[],
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): Promise<void> {
    await this.io.stage(staging, run, header, vectors, ids, from, count);
    this.profile.spilledBytes = this.files.written;
  }
}

/** Per-probe-row state across the chunks of one partition (chunk mode). */
interface ChunkState {
  /** Bit per probe ordinal: matched (mark: TRUE). */
  readonly matched: Uint32Array;
  /** Bit per probe ordinal: mark NULL class. */
  readonly nulls: Uint32Array;
  /** Ordinal of the current batch's row 0. */
  base: number;
}

const getBit = (bits: Uint32Array, i: number) => ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0;
const setBit = (bits: Uint32Array, i: number) => {
  bits[i >>> 5] = (bits[i >>> 5] ?? 0) | (1 << (i & 31));
};

/** Right-sized power-of-two fanout in `[2, FANOUT]` from total build bytes and what fit. */
function chooseFanout(buildBytes: number, fittedBytes: number): number {
  const ratio = (buildBytes * 1.6) / Math.max(64 * 1024, fittedBytes);
  let fanout = 2;
  while (fanout < FANOUT && fanout < ratio) fanout <<= 1;
  return fanout;
}

interface Partitions {
  readonly fanout: number;
  readonly fanoutBits: number;
  /** The files the partitions of each side share. */
  readonly buildFile: SharedSpillFile;
  readonly probeFile: SharedSpillFile;
  readonly build: SpilledRun[];
  readonly probe: SpilledRun[];
  /** Right/full: unmatchable NULL-key build rows kept out of partition 0 and emitted directly. */
  readonly nullBuild: SpilledRun | null;
  nullBuildStaging: ColumnStore | null;
  readonly buildStaging: Array<ColumnStore | null>;
  readonly probeStaging: Array<ColumnStore | null>;
  readonly resident: boolean[];
  /** Per-partition build hash diversity: 1 while every build row in p had the same 32-bit hash. */
  readonly hashSeen: Uint8Array;
  readonly firstHash: Int32Array;
  readonly sameHash: Uint8Array;
}

/**
 * One hash join over one set of build rows: the whole build (level 0), one spilled partition
 * (level ≥ 1), or one chunk of a partition (chunk mode, `partitionable` false).
 */
class Level {
  readonly store: ColumnStore;
  table: JoinTable | null = null;
  /** Right/full: 1 per build row some probe row matched. */
  matched: Uint8Array | null = null;
  parts: Partitions | null = null;
  // Mark joins: groups by C, T-null per build row, memoised group null counts.
  groups: JoinTable | null = null;
  groupScratch: KeyScratch | null = null;
  tNull: Uint8Array | null = null;
  groupNulls: Int32Array | null = null;
  hasBuildTestNull = false;
  #extraBytes = 0;
  #flatFastBytes = 0;
  /** What the table, match flags and mark groups are charged to (see `buildTable`). */
  #tableCharge: ByteCharge;
  #closed = false;
  /** Cached non-null fixed-width chunk arrays for `shared.gatherColumns` (indexed by gather pos). */
  buildFast: Array<BuildFastCol | null> = [];
  /** Cached build-side column views for `shared.preFilter` (null when unavailable for this level). */
  preFilterCols: readonly BuildPreFilterCol[] | null = null;
  /**
   * Packed build chains for a one-comparison probe-vs-build `shared.preFilter` (see `JoinCsr`).
   * Optional: null until the probe has shown packing pays (`csrPending`, `packChains`), and for
   * good when the level is not the resident whole build, its chains are short or already walk
   * adjacent rows, the comparison has no packed kernel, or the grant refused the bytes.
   */
  csr: JoinCsr | null = null;
  /** The build's chains are worth packing once the linked walk has scanned enough candidates. */
  csrPending = false;
  /** Candidates the pre-filtered linked walk has scanned on this level while `csrPending`. */
  csrScanned = 0;
  /** The build rows sorted for a range residual or grouped for an either-or one, once built. */
  range: RangeIndex | EitherIndex | null = null;
  /** The residual has a range or either-or form this level may still build an index for. */
  rangePending = false;
  /** Pairs the walks of this level have compared while `rangePending`. */
  rangeScanned = 0;
  /** Pairs to compare before the sort is paid for. */
  #rangeRent = 0;
  #rangeJob: SlicedJob<RangeIndex | EitherIndex | null> | null = null;
  /** What the build rows held when they stopped fitting. */
  #fittedBytes = 0;
  /** Largest serialized spill page in this level's build run (0 when built from live input). */
  maxBuildPage = 0;
  #csrJob: SlicedJob<void> | null = null;
  #csrBytes = 0;
  /** Optional low-cardinality text dictionaries for `shared.gatherColumns` (indexed by gather pos). */
  buildDicts: Array<BuildTextDict | null> = [];
  /** Composed `directHeads[x] -> rowToCode[head - 1] + 1` table (0 = miss) for 1-hop inner dict probes. */
  directDictCodes: Int32Array | null = null;
  #directDictBytes = 0;
  /** Streaming dictionary captures active during level-0 resident build (indexed by gather pos). */
  dictCaptures: Array<BuildDictCapture | null> | null = null;
  /** Gather positions where streaming capture failed/aborted (never retried on this level). */
  #dictCaptureFailed: Uint8Array | null = null;
  /** Gather positions whose `buildDicts[j]` holds exclusive column data not flattened into `store`. */
  #dictExclusive: Uint8Array | null = null;
  /** True iff every column in `shared.gatherColumns` has a `buildFast` or `buildDicts` accelerator. */
  allBuildFast = false;
  /** True iff at least one column in `shared.gatherColumns` has a `buildFast` or `buildDicts` accelerator. */
  anyBuildFast = false;
  /** True iff at least one column in `shared.gatherColumns` uses `buildFast` (needs a `buildPart` chunk). */
  hasBuildFastCol = false;
  /** Per-gather-column map for `ColumnStore.appendFrom`: `-1` skips accelerated columns. */
  slowGatherColumns: number[] = [];
  /** Per-build-column map for outer `ColumnStore.appendFrom`: `-1` skips accelerated columns. */
  slowBuildColumns: number[] = [];

  constructor(
    readonly shared: Shared,
    readonly level: number,
    /** May this level partition 16 ways when it overflows (false: one partition, chunked). */
    readonly partitionable: boolean,
    /** What its store and table are charged to (the pool for a chunk of chunk mode). */
    readonly charge: ByteCharge = shared.charge,
    chunkRows?: number,
  ) {
    const captured = level === 0 && shared.allBuildVarlenCaptured;
    this.store = new ColumnStore(shared.buildTypes, charge, {
      // Captured text is appended as empty slots, so its width says nothing about the store.
      fitWidth: !captured,
      ...(chunkRows !== undefined ? { chunkRows } : {}),
      ...(shared.droppedBuild.size > 0 ? { skipped: shared.droppedBuild } : {}),
      ...(captured ? { varlenBytes: 64 } : {}),
    });
    this.#tableCharge = charge;
    if (level === 0 && shared.dictCaptureCols.size > 0) {
      const n = shared.gatherColumns.length;
      this.dictCaptures = new Array<BuildDictCapture | null>(n).fill(null);
      this.#dictCaptureFailed = new Uint8Array(n);
      this.#dictExclusive = new Uint8Array(n);
    }
  }

  /** Chunk `k` of build column `c`, reading from an active capture or exclusive dict when present. */
  chunkVector(c: number, k: number): Vector {
    const j = this.shared.dictCaptureCols.get(c);
    if (j !== undefined) {
      const offset = k * this.store.chunkRows;
      const len = Math.max(0, Math.min(this.store.chunkRows, this.store.rows - offset));
      const capture = this.dictCaptures?.[j];
      if (capture !== null && capture !== undefined) return capture.chunkVector(offset, len);
      if (this.#dictExclusive?.[j] === 1) {
        const dict = this.buildDicts[j];
        if (dict !== null && dict !== undefined) return dict.chunkVector(offset, len);
      }
    }
    return this.store.chunkVector(c, k);
  }

  #closeCaptures(): void {
    const captures = this.dictCaptures;
    if (captures === null) return;
    for (let j = 0; j < captures.length; j++) {
      const capture = captures[j];
      if (capture !== null && capture !== undefined) {
        capture.close();
        captures[j] = null;
      }
    }
    this.#dictCaptureFailed?.fill(1);
  }

  /** Every build row this level saw (resident or spilled, dropped rows excluded). */
  get totalBuildRows(): number {
    const parts = this.parts;
    if (parts === null) return this.store.rows;
    let rows = parts.nullBuild?.rows ?? 0;
    for (const run of parts.build) rows += run.rows;
    return rows;
  }

  // --- build ---------------------------------------------------------------------------------

  /** Appends build rows; spills (async) when the grant refuses. */
  addBuild(
    vectors: readonly Vector[],
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): MaybePromise<void> {
    this.shared.checkAborted();
    if (this.parts === null) {
      const captures = this.dictCaptures;
      const failed = this.#dictCaptureFailed;
      if (captures !== null && failed !== null && count > 0) {
        const rowsBefore = this.store.rows;
        let storeVecs: Vector[] | null = null;
        let overflowNeeded = false;
        const sourceLen = vectors[0]?.length ?? from + count;
        for (const [col, j] of this.shared.dictCaptureCols) {
          if (failed[j] === 1) continue;
          const vec = vectors[col];
          if (vec === undefined) continue;
          let capture = captures[j] ?? null;
          if (capture === null) {
            if (rowsBefore !== 0) {
              failed[j] = 1;
              continue;
            }
            const type = this.shared.spec.buildTypes[col];
            if (type === undefined) {
              failed[j] = 1;
              continue;
            }
            capture = new BuildDictCapture(type, this.charge);
            if (!capture.tryAppend(vec, ids, from, count)) {
              capture.close();
              failed[j] = 1;
              continue;
            }
            captures[j] = capture;
          } else if (!capture.tryAppend(vec, ids, from, count)) {
            // Capture cannot absorb this batch: backfill prior rows into `this.store`.
            const cap = capture;
            const backfilled = this.store.backfillVarlenColumn(col, (off, len) =>
              cap.chunkVector(off, len),
            );
            if (!backfilled) {
              // Refused memory while backfilling: roll back any earlier captures appended in this
              // batch and spill cleanly (overflow reads `capture.chunkVector` directly).
              for (const [, oj] of this.shared.dictCaptureCols) {
                const oc = captures[oj];
                if (oc !== null && oc !== undefined && oc.rows > rowsBefore)
                  oc.truncate(rowsBefore);
              }
              overflowNeeded = true;
              break;
            }
            capture.close();
            captures[j] = null;
            failed[j] = 1;
            continue;
          }
          storeVecs ??= vectors.slice();
          const nullCol = this.shared.buildNulls[col];
          if (nullCol !== undefined) storeVecs[col] = withLength(nullCol, sourceLen);
        }
        if (overflowNeeded) {
          return this.#overflow().then(() => this.#route(vectors, ids, from, count));
        }
        const done = this.store.append(storeVecs ?? vectors, ids, from, count);
        if (done === count) return;
        for (const [, j] of this.shared.dictCaptureCols) {
          const cap = captures[j];
          if (cap !== null && cap !== undefined) cap.truncate(rowsBefore + done);
        }
        return this.#overflow().then(() => this.#route(vectors, ids, from + done, count - done));
      }
      const done = this.store.append(vectors, ids, from, count);
      if (done === count) return;
      return this.#overflow().then(() => this.#route(vectors, ids, from + done, count - done));
    }
    return this.#route(vectors, ids, from, count);
  }

  /**
   * Adds the rows of a spill page read back (`bytes`, decoded as `columns`). When this level is
   * partitioned and the whole page belongs to one partition, the page itself is appended there:
   * no copy, so a page of one wide row costs one page of memory, not three (read, staged,
   * re-encoded). Returns false if overflow was needed when zero rows had fit in memory (caller
   * should switch to chunk mode directly instead of re-partitioning with no build room).
   */
  async addPage(
    bytes: Uint8Array,
    rows: number,
    columns: readonly Vector[],
    totalBuildBytes = 0,
  ): Promise<boolean> {
    this.shared.checkAborted();
    if (this.parts === null) {
      const done = this.store.append(columns, null, 0, rows);
      if (done === rows) return true;
      if (
        this.store.rows === 0 &&
        done === 0 &&
        this.maxBuildPage <= this.shared.buffers.pageTarget
      )
        return false;
      const fanout =
        totalBuildBytes > 0 ? chooseFanout(totalBuildBytes, this.store.retainedBytes) : undefined;
      await this.#overflow(fanout);
      if (done > 0) {
        await this.#route(columns, null, done, rows - done);
        return true;
      }
    }
    if (await this.forwardPage("build", bytes, rows, columns)) return true;
    await this.#route(columns, null, 0, rows);
    return true;
  }

  /**
   * Appends a whole spill page to the one spilled partition all its rows route to (build side;
   * or probe side, when none of its rows is unmatchable). False when the rows spread, some must
   * be dropped or stay, or this level is not partitioned.
   */
  async forwardPage(
    side: "build" | "probe",
    bytes: Uint8Array,
    rows: number,
    columns: readonly Vector[],
  ): Promise<boolean> {
    const parts = this.parts;
    const shared = this.shared;
    if (parts === null || rows === 0 || rows > BATCH_ROWS) return false;
    try {
      const keyColumns = side === "build" ? shared.spec.buildKeys : shared.spec.probeKeys;
      const keys = keyColumns.map((c) => columnOf(columns, c));
      const mask = this.unmatchableMask();
      let p = -1;
      for (let at = 0, n = rows; at < rows;) {
        n = await extractSome(shared, keys, null, at, Math.min(2 * n, rows - at), shared.scratch);
        for (let k = 0; k < n; k++) if (((shared.scratch.nulls[k] ?? 0) & mask) !== 0) return false;
        const counts = this.groupByPartition(null, at, n, false);
        if (p < 0) p = counts.indexOf(n) - 1;
        // Every row of the page belongs to one partition, or its rows are routed.
        if (p < 0 || (counts[p + 1] ?? 0) - (counts[p] ?? 0) !== n) return false;
        if (side === "build") this.#noteBuildHashes(parts, p, n);
        // The hashes are read: the page's own step may need the room.
        shared.resetKeys();
        at += n;
      }
      if (side === "probe" && parts.resident[p] === true) return false;
      const run = side === "build" ? parts.build[p] : parts.probe[p];
      if (run === undefined) return false;
      const staged = (side === "build" ? parts.buildStaging : parts.probeStaging)[p];
      // Rows of this partition that came earlier go first (`oldestFirst`), from either side.
      if (shared.spec.oldestFirst === true && staged && staged.rows > 0)
        await shared.flush(staged, run, {
          run: side === "build" ? this.level : 0x1000 | this.level,
          partition: p,
        });
      shared.noteRunTiers(run, columns, rows);
      shared.keyPage(run, columns, rows, side);
      await shared.files.append(run, bytes, rows);
      shared.profile.spilledBytes = shared.files.written;
      shared.profile.forwardedPages++;
      return true;
    } finally {
      shared.resetKeys();
    }
  }

  /** Converts to partitioned mode, spilling every resident row. */
  async spill(): Promise<void> {
    if (this.parts === null) await this.#overflow();
  }

  /** Tracks whether every matchable build row in partition `p` shares one 32-bit hash. */
  #noteBuildHash(parts: Partitions, p: number, hash: number): void {
    const h = hash | 0;
    if (parts.hashSeen[p] === 0) {
      parts.hashSeen[p] = 1;
      parts.firstHash[p] = h;
      parts.sameHash[p] = 1;
    } else if (parts.sameHash[p] === 1 && (parts.firstHash[p] ?? 0) !== h) {
      parts.sameHash[p] = 0;
    }
  }

  #noteBuildHashes(parts: Partitions, p: number, rows: number): void {
    const hashes = this.shared.scratch.hashes;
    for (let k = 0; k < rows; k++) {
      this.#noteBuildHash(parts, p, hashes[k] ?? 0);
      if (parts.sameHash[p] === 0) return;
    }
  }

  async #overflow(fanoutOverride?: number): Promise<void> {
    const shared = this.shared;
    const fanout =
      !this.partitionable || shared.kind === "mark"
        ? 1
        : fanoutOverride !== undefined
          ? Math.max(2, Math.min(FANOUT, fanoutOverride))
          : FANOUT;
    const fanoutBits = fanout === 1 ? 0 : Math.log2(fanout);
    const buildFile = new SharedSpillFile();
    const probeFile = new SharedSpillFile();
    this.parts = {
      fanout,
      fanoutBits,
      buildFile,
      probeFile,
      build: Array.from({ length: fanout }, () => new SpilledRun(null, buildFile)),
      probe: Array.from({ length: fanout }, () => new SpilledRun(null, probeFile)),
      nullBuild: this.#dropsUnmatchedBuild() ? null : new SpilledRun(null),
      nullBuildStaging: null,
      buildStaging: new Array<ColumnStore | null>(fanout).fill(null),
      probeStaging: new Array<ColumnStore | null>(fanout).fill(null),
      resident: new Array<boolean>(fanout).fill(false),
      hashSeen: new Uint8Array(fanout),
      firstHash: new Int32Array(fanout),
      sameHash: new Uint8Array(fanout),
    };
    // Spill the resident rows chunk by chunk, freeing each chunk as it goes. The first rows go
    // first: a partition's pages keep the order the rows came in, which `oldestFirst` needs.
    const store = this.store;
    this.#fittedBytes = store.retainedBytes;
    for (let k = 0; k < store.chunkCount; k++) {
      const vectors = store.types.map((_, c) => this.chunkVector(c, k));
      const count = vectors[0]?.length ?? 0;
      await this.#route(vectors, null, 0, count);
      store.dropChunk(k);
    }
    store.restart();
    this.#closeCaptures();
    this.#dropTable();
    shared.fillPool();
  }

  #nullBuildStaging(): ColumnStore {
    const parts = this.parts;
    if (parts === null) throw new TypeError("Not partitioned");
    if (parts.nullBuildStaging !== null) return parts.nullBuildStaging;
    const types = this.shared.buildTypes;
    const store = new ColumnStore(types, this.shared.pool, {
      chunkRows: stagingRows(types, this.shared.buffers),
      targetBytes: this.shared.buffers.pageTarget,
      varlenBytes: STAGING_VARLEN_BYTES,
    });
    parts.nullBuildStaging = store;
    return store;
  }

  #staging(side: "build" | "probe", p: number): ColumnStore {
    const parts = this.parts;
    if (parts === null) throw new TypeError("Not partitioned");
    const list = side === "build" ? parts.buildStaging : parts.probeStaging;
    const existing = list[p];
    if (existing !== null && existing !== undefined) return existing;
    const types = side === "build" ? this.shared.buildTypes : this.shared.spec.probeTypes;
    const store = new ColumnStore(types, this.shared.pool, {
      chunkRows: stagingRows(types, this.shared.buffers),
      targetBytes: this.shared.buffers.pageTarget,
      varlenBytes: STAGING_VARLEN_BYTES,
    });
    list[p] = store;
    return store;
  }

  /** Keys whose null makes a row unmatchable: every strict key, or C for a mark join. */
  unmatchableMask(): number {
    const shared = this.shared;
    const strict = ~shared.layout.nullSafeMask;
    return shared.kind === "mark" ? strict & ((1 << shared.correlated) - 1) : strict;
  }

  /**
   * Groups rows `ids[from … from + n)` by partition into `shared.order` (counting sort); keys are
   * in `shared.scratch`. Rows in partition 255 are dropped; rows in partition 254 (right/full
   * unmatchable NULL build rows) are excluded from `counts[0..fanout]` and handled via `nullBuild`.
   * Returns the partition starts.
   */
  groupByPartition(
    ids: ArrayLike<number> | null,
    from: number,
    n: number,
    dropUnmatchable: boolean,
    trackBuildHashes = false,
  ): Int32Array {
    const shared = this.shared;
    const parts = this.parts;
    if (parts === null) throw new TypeError("Not partitioned");
    const counts = shared.counts;
    counts.fill(0);
    const partition = shared.partition;
    const mask = this.unmatchableMask();
    const shift = 32 - parts.fanoutBits;
    const hashes = shared.scratch.hashes;
    for (let k = 0; k < n; k++) {
      const unmatchable = ((shared.scratch.nulls[k] ?? 0) & mask) !== 0;
      const p = unmatchable
        ? dropUnmatchable
          ? 255
          : parts.nullBuild !== null && trackBuildHashes
            ? 254
            : 0
        : parts.fanout === 1
          ? 0
          : levelHash(hashes[k] ?? 0, this.level) >>> shift;
      partition[k] = p;
      if (p < parts.fanout) {
        counts[p + 1] = (counts[p + 1] ?? 0) + 1;
        if (trackBuildHashes && !unmatchable) this.#noteBuildHash(parts, p, hashes[k] ?? 0);
      }
    }
    for (let p = 0; p < parts.fanout; p++) counts[p + 1] = (counts[p + 1] ?? 0) + (counts[p] ?? 0);
    const cursor = shared.heads; // reused as the scatter cursor (≤ FANOUT entries)
    for (let p = 0; p < parts.fanout; p++) cursor[p] = counts[p] ?? 0;
    for (let k = 0; k < n; k++) {
      const p = partition[k] ?? 0;
      if (p >= parts.fanout) continue;
      const at = cursor[p] ?? 0;
      shared.order[at] = ids === null ? from + k : (ids[from + k] ?? 0);
      cursor[p] = at + 1;
    }
    return counts;
  }

  /** Build rows that can never match nor show (inner, left, semi, anti) are dropped when spilling. */
  #dropsUnmatchedBuild(): boolean {
    const kind = this.shared.kind;
    return (
      kind === "inner" || kind === "left" || kind === "semi" || kind === "anti" || kind === "mark"
    );
  }

  /**
   * Ensures staging partition `keepPartition` on `side` has room in `shared.pool` or via lazy
   * overflow into `shared.charge`. Under tight caps where lazy overflow is refused, flushes and
   * closes other open staging partitions on demand so spilling stays bounded without holding all
   * `FANOUT` staging stores simultaneously. A step's extra bytes do not count as room.
   */
  async #ensureStagingRoom(side: "build" | "probe", keepPartition: number): Promise<void> {
    const shared = this.shared;
    const parts = this.parts;
    if (parts === null) return;
    const list = side === "build" ? parts.buildStaging : parts.probeStaging;
    const existing = list[keepPartition];
    const types = side === "build" ? shared.buildTypes : shared.spec.probeTypes;
    const needed =
      existing !== null && existing !== undefined
        ? shared.buffers.pageTarget
        : stagingBytes(types, shared.buffers) + shared.buffers.pageTarget;
    // A step's extra bytes are not room for staging: the other partitions' stores would fill it past the
    // step, it could not be repaid, and the next page that needs one would be refused.
    const enough = () => !shared.pool.owes && shared.pool.room >= needed;
    if (enough()) return;
    let hasOther = false;
    for (let q = 0; q < parts.fanout; q++) {
      if (q !== keepPartition && list[q] !== null && list[q] !== undefined) {
        hasOther = true;
        break;
      }
    }
    if (!hasOther) return;
    // Probe whether lazy overflow into the grant is available; if so, keep open staging stores
    // buffered for larger spill page batching.
    const probeBytes = Math.min(needed, stagingBytes(types, shared.buffers));
    if (!shared.pool.owes && shared.charge.allocate(probeBytes)) {
      shared.charge.free(probeBytes);
      return;
    }
    // Flush the largest open staging partition first so tight-cap spills emit full pages
    // rather than repeatedly flushing a small partition 0.
    while (await this.#writeLargest(side, keepPartition)) if (enough()) return;
  }

  /**
   * Room for a page of rows to route: `atLeast` bytes, `wanted` if there are as many. When the page
   * needs a loan, rows staged for the partitions go out until it does not: one that had to go out
   * beside the page would need a second loan for its own.
   */
  async pageRoom(side: "build" | "probe", atLeast: number, wanted: number): Promise<void> {
    const { pool, charge } = this.shared;
    const missing = atLeast - pool.room;
    if (missing > 0 && this.parts !== null) {
      if (charge.allocate(missing)) charge.free(missing);
      else while (pool.room < atLeast && (await this.#writeLargest(side)));
    }
    await this.shared.needUpTo(atLeast, wanted);
  }

  /**
   * Writes out and closes the largest staging store of `side` but `keepPartition`'s, that of NULL
   * keys (partition `FANOUT`) last; false if there is none.
   */
  async #writeLargest(side: "build" | "probe", keepPartition = -1): Promise<boolean> {
    const shared = this.shared;
    const parts = this.parts;
    if (parts === null) return false;
    const list = side === "build" ? parts.buildStaging : parts.probeStaging;
    const runs = side === "build" ? parts.build : parts.probe;
    let best = -1;
    let bestBytes = -1;
    for (let q = 0; q < parts.fanout; q++) {
      if (q === keepPartition) continue;
      const other = list[q];
      if (other !== null && other !== undefined && other.retainedBytes > bestBytes) {
        best = q;
        bestBytes = other.retainedBytes;
      }
    }
    const ofNulls = best < 0 && side === "build" && keepPartition !== FANOUT;
    const staging = ofNulls ? parts.nullBuildStaging : list[best];
    const run = ofNulls ? parts.nullBuild : runs[best];
    if (staging === null || staging === undefined || run === null || run === undefined)
      return false;
    shared.checkAborted();
    const paced = shared.pace();
    if (paced !== null) await paced;
    await shared.flush(staging, run, {
      run: side === "build" ? this.level : 0x1000 | this.level,
      partition: ofNulls ? FANOUT : best,
    });
    staging.close();
    if (ofNulls) parts.nullBuildStaging = null;
    else list[best] = null;
    return true;
  }

  /** Routes build rows to partition staging stores, flushing full ones to spill pages. */
  async #route(
    vectors: readonly Vector[],
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): Promise<void> {
    const shared = this.shared;
    const parts = this.parts;
    if (parts === null) throw new TypeError("Not partitioned");
    const keys = shared.spec.buildKeys.map((c) => columnOf(vectors, c));
    let n = BATCH_ROWS;
    for (let at = 0; at < count; at += n) {
      shared.checkAborted();
      const most = Math.min(BATCH_ROWS, 2 * n, count - at);
      n = await extractSome(shared, keys, ids, from + at, most, shared.scratch);
      const counts = this.groupByPartition(ids, from + at, n, this.#dropsUnmatchedBuild(), true);
      // Collect unmatchable NULL-key build rows (right/full) into `nullBuild` separately.
      let nullRows: number[] | null = null;
      if (parts.nullBuild !== null) {
        for (let k = 0; k < n; k++) {
          if (shared.partition[k] === 254) {
            nullRows ??= [];
            nullRows.push(ids === null ? from + at + k : (ids[from + at + k] ?? 0));
          }
        }
      }
      // `order` is overwritten by the next group: copy each partition's ids out first.
      const order = shared.order.slice(0, counts[parts.fanout] ?? 0);
      shared.resetKeys();
      if (nullRows !== null && parts.nullBuild !== null) {
        await this.#ensureStagingRoom("build", FANOUT);
        await shared.stage(
          this.#nullBuildStaging(),
          parts.nullBuild,
          { run: this.level, partition: FANOUT },
          vectors,
          nullRows,
          0,
          nullRows.length,
        );
      }
      for (let p = 0; p < parts.fanout; p++) {
        const start = counts[p] ?? 0;
        const end = counts[p + 1] ?? 0;
        const run = parts.build[p];
        if (end > start && run !== undefined) {
          await this.#ensureStagingRoom("build", p);
          await shared.stage(
            this.#staging("build", p),
            run,
            { run: this.level, partition: p },
            vectors,
            order,
            start,
            end - start,
          );
        }
      }
    }
  }

  /** Stages probe rows `rows[start … start + count)` of a spilled partition p. */
  async stageProbe(
    p: number,
    columns: readonly Vector[],
    rows: ArrayLike<number>,
    start: number,
    count: number,
  ): Promise<void> {
    const parts = this.parts;
    const run = parts?.probe[p];
    if (run === undefined) throw new RangeError("No such partition");
    await this.#ensureStagingRoom("probe", p);
    return this.shared.stage(
      this.#staging("probe", p),
      run,
      { run: 0x1000 | this.level, partition: p },
      columns,
      rows,
      start,
      count,
    );
  }

  /** Writes out and closes the staging stores of one side; more rows may follow. */
  async writeStaging(side: "build" | "probe"): Promise<void> {
    while (await this.#writeLargest(side));
  }

  /** Ends one side's staging: its stores are written and closed, and its files sealed. */
  async flushStaging(side: "build" | "probe"): Promise<void> {
    const parts = this.parts;
    if (parts === null) return;
    await this.writeStaging(side);
    // The side is written: its buffer's memory goes to the table or the replay.
    await this.shared.files.seal(side === "build" ? parts.buildFile : parts.probeFile);
    if (side === "build" && parts.nullBuild !== null) await this.shared.files.seal(parts.nullBuild);
  }

  /** Ends the build: builds the table (spilling if refused), reloads partitions that fit. */
  endBuild(totalBuildBytes = 0): MaybePromise<void> {
    this.shared.checkAborted();
    if (this.parts === null) {
      const built = this.shared.sliced(this.buildTableJob());
      const after = (ok: boolean): MaybePromise<void> => {
        if (ok) return undefined;
        const fanout =
          totalBuildBytes > 0 ? chooseFanout(totalBuildBytes, this.store.retainedBytes) : undefined;
        return this.#overflow(fanout).then(() => this.#endPartitionedBuild());
      };
      return isPromise(built) ? built.then(after) : after(built);
    }
    return this.#endPartitionedBuild();
  }

  /** Builds table, match flags and mark groups over the resident store; false if refused. */
  buildTable(charge: ByteCharge = this.charge): boolean {
    return runToEnd(this.buildTableJob(charge, new Slice(Infinity)));
  }

  /** `buildTable` as a sliced job. */
  *buildTableJob(
    charge: ByteCharge = this.charge,
    slice: Slice = this.shared.slice,
  ): SlicedJob<boolean> {
    const shared = this.shared;
    const floating = shared.layout.types[0]?.kind === "float64";
    // A resident subset of a partitioned build cannot certify the whole float key domain.
    let direct = shared.context.direct !== false && (!floating || this.parts === null);
    const existenceOnly =
      ((shared.kind === "semi" || shared.kind === "anti") && shared.spec.residual === null) ||
      (shared.kind === "mark" && !shared.conditioned && !floating);
    const countOnly =
      shared.kind === "inner" &&
      shared.spec.residual === null &&
      !shared.spec.oldestFirst &&
      shared.gatherColumns.length === 0;
    for (;;) {
      this.#dropTable();
      this.#tableCharge = charge;
      const table = yield* JoinTable.buildJob(
        this.store,
        shared.spec.buildKeys,
        shared.layout,
        this.level,
        charge,
        shared.scratch,
        slice,
        { direct, existenceOnly, countOnly, slotScratch: shared.slotScratch },
      );
      if (table === null) return false;
      this.table = table;
      if (shared.spec.oldestFirst) yield* table.oldestFirst(slice);
      if (shared.kind === "mark") shared.resetKeys();
      shared.profile.table = table.kind;
      if (yield* this.#buildMatchState(slice)) {
        return yield* this.#buildAccelerators(slice);
      }
      if (table.releaseOptionalCaches()) {
        this.#dropMatchState();
        if (yield* this.#buildMatchState(slice)) {
          return yield* this.#buildAccelerators(slice);
        }
      }
      if (table.kind !== "direct") return this.#dropTable();
      // Optional direct table fit on its own but crowded out match state; retry with words.
      direct = false;
    }
  }

  *#buildMatchState(slice: Slice): SlicedJob<boolean> {
    const shared = this.shared;
    if (shared.kind === "right" || shared.kind === "full") {
      if (!this.#tableCharge.allocate(this.store.rows)) return false;
      this.#extraBytes += this.store.rows;
      this.matched = new Uint8Array(this.store.rows);
      if (shared.initialMatchColumn >= 0)
        for (let k = 0; k < this.store.chunkCount; k++) {
          const column = this.store.chunk(shared.initialMatchColumn, k);
          const values = (column.data as { values: Uint8Array }).values;
          this.matched.set(values.subarray(0, column.length), k * this.store.chunkRows);
          if (slice.due()) yield;
        }
    }
    return shared.kind !== "mark" || (yield* this.#buildGroups(slice));
  }

  /** The output stores grew: the paths that fill whole batches can run. */
  outputsGrew(): void {
    this.#syncGatherMasks();
  }

  #syncGatherMasks(): void {
    const shared = this.shared;
    const gather = shared.gatherColumns;
    const n = gather.length;
    const slowGather = new Array<number>(n);
    const slowBuild = shared.buildColumns.slice();
    for (let c = 0; c < slowBuild.length; c++) {
      if (shared.unused.has(c)) slowBuild[c] = -1;
    }
    let allFast = !shared.smallOutputs;
    let anyFast = false;
    let anyFlatFast = false;
    for (let j = 0; j < n; j++) {
      const col = gather[j] ?? 0;
      const dict = this.buildDicts[j] ?? null;
      const fast = shared.smallOutputs ? null : (this.buildFast[j] ?? null);
      if (dict !== null || fast !== null) {
        slowGather[j] = -1;
        anyFast = true;
        if (fast !== null) anyFlatFast = true;
        if (
          dict !== null ||
          (fast !== null && (fast.layout !== "int64" || shared.buildOut.tier(col) === 0))
        ) {
          slowBuild[col] = -1;
        }
      } else {
        slowGather[j] = col;
        allFast = false;
      }
    }
    this.allBuildFast = allFast;
    this.anyBuildFast = anyFast;
    this.hasBuildFastCol = anyFlatFast;
    this.slowGatherColumns = slowGather;
    this.slowBuildColumns = slowBuild;
  }

  *#buildAccelerators(slice: Slice): SlicedJob<boolean> {
    const shared = this.shared;
    const gather = shared.gatherColumns;
    const n = gather.length;
    this.buildFast = new Array<BuildFastCol | null>(n).fill(null);
    this.buildDicts = new Array<BuildTextDict | null>(n).fill(null);
    this.preFilterCols = null;
    if (n === 0) {
      this.#syncGatherMasks();
      this.preFilterCols = extractPreFilterBuildCols(shared.preFilter, this.store, this.buildFast);
      this.#planRange();
      return true;
    }
    const store = this.store;
    const chunkCount = store.chunkCount;
    const allowDict = this.parts === null && store.rows > 0 && shared.kind !== "mark";
    for (let j = 0; j < n; j++) {
      const col = gather[j] ?? 0;
      const type = shared.spec.buildTypes[col];
      if (type === undefined) continue;
      if (!store.hasNulls(col) && chunkCount > 0 && shared.buildPart.tier(j) === 0) {
        const fast = extractBuildFastCol(
          store,
          col,
          chunkCount,
          allowDict && this.level === 0 && chunkCount > 1 && store.rows <= 32_768
            ? this.#tableCharge
            : null,
        );
        if (fast !== null) {
          this.#flatFastBytes += fast.ownedBytes;
          this.buildFast[j] = fast;
          continue;
        }
      }
      if (allowDict && this.level === 0 && type.kind === "text") {
        const capture = this.dictCaptures?.[j] ?? null;
        if (capture !== null && capture.rows === store.rows) {
          const dict = capture.finish();
          if (dict !== null) {
            this.buildDicts[j] = dict;
            if (this.dictCaptures !== null) this.dictCaptures[j] = null;
            if (this.#dictExclusive !== null) this.#dictExclusive[j] = 1;
            continue;
          }
          // Out-of-memory on BuildTextDict output scratch: backfill store so fallback works.
          if (!store.backfillVarlenColumn(col, (off, len) => capture.chunkVector(off, len))) {
            return false;
          }
          capture.close();
          if (this.dictCaptures !== null) this.dictCaptures[j] = null;
        }
        const dict = yield* BuildTextDict.buildJob(store, col, type, this.#tableCharge, slice);
        if (dict !== null) {
          this.buildDicts[j] = dict;
          continue;
        }
        const storeDict = yield* BuildTextDict.buildStoreDictJob(
          store,
          col,
          type,
          this.#tableCharge,
          slice,
        );
        if (storeDict !== null) {
          this.buildDicts[j] = storeDict;
          continue;
        }
      }
    }
    this.#syncGatherMasks();
    this.#buildDirectDictCodes();
    this.preFilterCols = extractPreFilterBuildCols(shared.preFilter, this.store, this.buildFast);
    this.#planRange();
    return true;
  }

  #buildDirectDictCodes(): void {
    this.#releaseDirectDict();
    const shared = this.shared;
    const table = this.table;
    if (
      table === null ||
      !table.unique ||
      !table.directFloating ||
      !table.directI32Bounds ||
      shared.kind !== "inner" ||
      shared.conditioned ||
      shared.gatherColumns.length !== 1 ||
      this.matched !== null
    )
      return;
    const dHeads = table.directHeads;
    const dict0 = this.buildDicts[0] ?? null;
    if (dHeads === null || dict0 === null || dict0.hasNulls) return;
    const rowToCode = dict0.rowToCode;
    if (rowToCode === null) return;
    const len = dHeads.length < table.directRange ? dHeads.length : table.directRange;
    if (len <= 0 || len > 131_072) return;
    const bytes = len * 4;
    if (!this.#tableCharge.allocate(bytes)) return;
    let codes: Int32Array;
    try {
      codes = new Int32Array(len);
    } catch (error) {
      this.#tableCharge.free(bytes);
      throw error;
    }
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    for (let x = 0; x < len; x++) {
      const h = dHeads[x] as number;
      if (h !== 0) codes[x] = (rowToCode[h - 1] as number) + 1;
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.directDictCodes = codes;
    this.#directDictBytes = bytes;
  }

  #releaseDirectDict(): boolean {
    this.directDictCodes = null;
    if (this.#directDictBytes === 0) return false;
    this.#tableCharge.free(this.#directDictBytes);
    this.#directDictBytes = 0;
    return true;
  }

  /** Decides whether a range residual may sort this build's rows, else plans packed chains. */
  #planRange(): void {
    const { spec, context, kind } = this.shared;
    const policy = context.rangeIndex ?? "auto";
    const next = this.table?.next ?? null;
    const rows = this.store.rows;
    this.rangeScanned = 0;
    this.rangePending =
      policy !== "never" &&
      (spec.range ?? spec.either ?? null) !== null &&
      kind !== "mark" &&
      this.table?.multiplicity === false &&
      next !== null &&
      rows > 0;
    if (!this.rangePending || next === null) {
      this.#planCsr();
      return;
    }
    const long = policy === "eager" || rangeLongChains(next, rows);
    // A one-comparison pre-filter walks short chains faster than a search in each.
    if (!long && this.preFilterCols !== null) {
      this.rangePending = false;
      this.#planCsr();
      return;
    }
    this.#rangeRent = policy === "eager" ? 0 : rows * (long ? 1 : RANGE_SHORT_RENT);
  }

  /** The walks have compared enough pairs to have paid for sorting the build. */
  get rangeDue(): boolean {
    return this.rangePending && this.rangeScanned >= this.#rangeRent;
  }

  /**
   * Sorts or groups the build rows in slices: false while more work remains, true once `range` is built or
   * given up for good (refused bytes, or an operand that failed: the residual decides then).
   */
  buildRange(slice: Slice): boolean {
    const { shared, store } = this;
    const { range = null, either = null } = shared.spec;
    const next = this.table?.next ?? null;
    if ((range !== null || either !== null) && next !== null) {
      if (this.#rangeJob === null) {
        const build = {
          rows: store.rows,
          next,
          chunkRows: store.chunkRows,
          chunkCount: store.chunkCount,
          chunkVector: (c: number, k: number) => this.chunkVector(c, k),
        };
        if (either !== null)
          this.#rangeJob = EitherIndex.buildJob(
            either,
            build,
            shared.charge,
            slice,
            shared.spec.oldestFirst === true,
          );
        else if (range !== null)
          this.#rangeJob = RangeIndex.buildJob(
            range,
            build,
            shared.charge,
            slice,
            shared.spec.oldestFirst === true,
          );
        else return true;
      }
      try {
        const step = this.#rangeJob.next();
        if (step.done !== true) return false;
        this.range = step.value;
        if (step.value !== null)
          shared.profile.rangeIndexBytes = Math.max(
            shared.profile.rangeIndexBytes ?? 0,
            step.value.bytes,
          );
      } catch {
        this.range = null;
      }
    }
    this.#rangeJob = null;
    this.rangePending = false;
    if (this.range === null) this.#planCsr();
    return true;
  }

  #releaseRange(): void {
    this.#rangeJob?.return(null);
    this.#rangeJob = null;
    this.rangePending = false;
    if (this.range !== null) this.shared.charge.free(this.range.bytes);
    this.range = null;
  }

  /**
   * Decides whether this build's chains may be packed for the pre-filter (`csrPending`). Packing
   * itself waits for the probe: see `packChains`.
   */
  #planCsr(): void {
    const term = csrPreFilterTerm(this.shared.preFilter);
    const table = this.table;
    const next = table?.next ?? null;
    const layout = term === null ? undefined : this.preFilterCols?.[term.rightSlot]?.layout;
    const policy = this.shared.context.chainPacking ?? "auto";
    this.csrScanned = 0;
    this.csrPending =
      policy !== "never" &&
      this.level === 0 &&
      this.parts === null &&
      table !== null &&
      !table.multiplicity &&
      next !== null &&
      layout !== undefined &&
      layout !== "f32" &&
      (policy !== "auto" || csrWorthPacking(next, this.store.rows));
  }

  /** The linked walk has scanned enough candidates to have paid for packing the chains. */
  get csrDue(): boolean {
    return (
      this.csrPending &&
      (this.shared.context.chainPacking === "eager" ||
        this.csrScanned >= this.store.rows * CSR_RENT_FACTOR)
    );
  }

  /**
   * Packs the chains (`JoinCsr`) in slices: false while more work remains (the caller yields and
   * calls again), true once `csr` is built or given up for good.
   *
   * Packing costs one walk of every chain, about what the linked walk spends on as many
   * candidates. So it starts only when the probe has already scanned `CSR_RENT_FACTOR` times
   * the build's rows (`csrDue`): a small probe never pays for it, and a large one loses at most
   * about what it had already spent.
   */
  packChains(slice: Slice): boolean {
    this.#csrJob ??= this.#buildCsr(slice);
    if (this.#csrJob.next().done !== true) return false;
    this.#csrJob = null;
    this.csrPending = false;
    return true;
  }

  /**
   * Packs every key's chain of the resident whole build into contiguous `(build row, operand)`
   * entries for a one-comparison probe-vs-build pre-filter, so a probe row sweeps its candidates
   * in order instead of chasing `next` links into the build chunks.
   *
   * Entries keep chain order, so output order is the linked walk's. A build row whose operand is
   * NULL gets no entry: no comparison holds against NULL in an inner join. NaN is a value and is
   * kept. The bytes are charged exactly; a refused charge leaves `csr` null and the linked walk
   * answers.
   */
  *#buildCsr(slice: Slice): SlicedJob<void> {
    const shared = this.shared;
    const term = csrPreFilterTerm(shared.preFilter);
    const next = this.table?.next ?? null;
    const rows = this.store.rows;
    const b = term === null ? undefined : this.preFilterCols?.[term.rightSlot];
    if (b === undefined || b.layout === "f32" || next === null || rows === 0) return;
    const chunkShift = this.store.chunkShift;
    const chunkMask = this.store.chunkMask;
    const validities = b.validities;
    let entries = rows;
    if (validities !== null) {
      entries = 0;
      for (let from = 0; from < rows; from += CSR_STRIDE) {
        entries += csrCountValid(
          validities,
          chunkShift,
          chunkMask,
          from,
          Math.min(rows, from + CSR_STRIDE),
        );
        if (slice.due()) yield;
      }
    }
    const valueBytes = b.layout === "i32" ? 4 : 8;
    const bytes = (rows + 1) * 4 + entries * (4 + valueBytes);
    if (!this.#tableCharge.allocate(bytes)) return;
    this.#csrBytes = bytes;
    const start = new Int32Array(rows + 1);
    const csrRow = new Int32Array(entries);
    const csrVal = b.layout === "i32" ? new Int32Array(entries) : new Float64Array(entries);
    // A chain's head is the one row no `next` link names. Mark the named rows in `start` (each
    // slot is read once by the packing pass, before its start offset overwrites the mark).
    for (let from = 0; from < rows; from += CSR_STRIDE) {
      csrMarkLinked(next, start, from, Math.min(rows, from + CSR_STRIDE));
      if (slice.due()) yield;
    }
    const cursor: CsrPackCursor = { row: 0, link: 0, at: 0 };
    while (
      !csrPackChains(
        next,
        start,
        csrRow,
        csrVal,
        b.chunks,
        validities,
        chunkShift,
        chunkMask,
        rows,
        cursor,
      )
    )
      if (slice.due()) yield;
    if (cursor.at !== entries) {
      // Every row is on exactly one chain, so the counts agree; a table that broke that must
      // not be read through a short index.
      this.#releaseCsr();
      return;
    }
    start[rows] = entries;
    this.csr = { start, rows: csrRow, values: csrVal };
    shared.profile.packedChainBytes = bytes;
  }

  #releaseCsr(): boolean {
    this.csr = null;
    this.csrPending = false;
    this.#csrJob = null;
    if (this.#csrBytes === 0) return false;
    this.#tableCharge.free(this.#csrBytes);
    this.#csrBytes = 0;
    return true;
  }

  releaseOptionalBuildDicts(includeExclusive = false): boolean {
    let freed = this.#releaseCsr();
    if (this.#releaseDirectDict()) freed = true;
    for (let j = 0; j < this.buildDicts.length; j++) {
      if (!includeExclusive && this.#dictExclusive?.[j] === 1) continue;
      const dict = this.buildDicts[j];
      if (dict !== null && dict !== undefined) {
        dict.close();
        this.buildDicts[j] = null;
        if (this.#dictExclusive !== null) this.#dictExclusive[j] = 0;
        freed = true;
      }
    }
    if (this.#flatFastBytes > 0) {
      for (let j = 0; j < this.buildFast.length; j++) {
        const fast = this.buildFast[j];
        if (fast !== null && fast !== undefined && fast.ownedBytes > 0) {
          this.buildFast[j] = {
            layout: fast.layout,
            single: null,
            chunks: fast.chunks,
            ownedBytes: 0,
          };
        }
      }
      this.#tableCharge.free(this.#flatFastBytes);
      this.#flatFastBytes = 0;
      if (this.preFilterCols !== null) {
        this.preFilterCols = this.preFilterCols.map((entry) =>
          entry.fastGatherIdx >= 0
            ? {
                layout: entry.layout,
                single: null,
                chunks: entry.chunks,
                validities: entry.validities,
                fastGatherIdx: -1,
              }
            : entry,
        );
      }
      freed = true;
    }
    if (freed) this.#syncGatherMasks();
    return freed;
  }

  #dropMatchState(): void {
    this.#releaseRange();
    this.releaseOptionalBuildDicts(true);
    this.buildFast = [];
    this.preFilterCols = null;
    this.buildDicts = [];
    this.allBuildFast = false;
    this.anyBuildFast = false;
    this.hasBuildFastCol = false;
    this.slowGatherColumns = [];
    this.slowBuildColumns = [];
    this.matched = null;
    this.groups?.close();
    this.groups = null;
    this.groupScratch?.encoded?.close();
    this.groupScratch?.encodedParts?.close();
    this.groupScratch = null;
    this.tNull = null;
    this.groupNulls = null;
    this.hasBuildTestNull = false;
    if (this.#extraBytes > 0) this.#tableCharge.free(this.#extraBytes);
    this.#extraBytes = 0;
  }

  #dropTable(): false {
    this.table?.close();
    this.table = null;
    this.#dropMatchState();
    return false;
  }

  /** Mark join: T-null flags, the group table on C, a memo of group null counts. */
  *#buildGroups(slice: Slice): SlicedJob<boolean> {
    const shared = this.shared;
    const rows = this.store.rows;
    let anyMaybeNull = false;
    for (let i = shared.correlated; i < shared.spec.buildKeys.length; i++) {
      if (this.store.hasNulls(shared.spec.buildKeys[i] ?? 0)) {
        anyMaybeNull = true;
        break;
      }
    }
    if (
      !anyMaybeNull &&
      shared.correlated === 0 &&
      !shared.conditioned &&
      shared.layout.types[0]?.kind !== "float64"
    ) {
      this.hasBuildTestNull = false;
      return true;
    }
    const bytes = rows * 5;
    if (!this.#tableCharge.allocate(bytes)) return false;
    this.#extraBytes += bytes;
    this.tNull = new Uint8Array(rows);
    this.groupNulls = new Int32Array(rows).fill(-1);
    let anyTNull = false;
    if (anyMaybeNull) {
      const tMask = ~((1 << shared.correlated) - 1);
      for (let k = 0; k < this.store.chunkCount; k++) {
        const keys = chunkKeys(this.store, shared.spec.buildKeys, k);
        const count = Math.min(this.store.chunkRows, this.store.rows - k * this.store.chunkRows);
        // Only the null masks are needed here: no hashing or encoding of the keys.
        keyNulls(keys, null, 0, count, shared.scratch.nulls);
        const base = k * this.store.chunkRows;
        for (let i = 0; i < count; i++) {
          if (((shared.scratch.nulls[i] ?? 0) & tMask) !== 0) {
            this.tNull[base + i] = 1;
            anyTNull = true;
          }
        }
        if (slice.due()) yield;
      }
    }
    this.hasBuildTestNull = anyTNull;
    if (shared.correlated === 0) return true;
    const cLayout = new KeyLayout(
      shared.layout.types.slice(0, shared.correlated),
      shared.layout.nullSafe.slice(0, shared.correlated),
    );
    const scratchBytes = KeyScratch.bytes(cLayout, BATCH_ROWS);
    if (!this.#tableCharge.allocate(scratchBytes)) return false;
    this.#extraBytes += scratchBytes;
    const scratch = new KeyScratch(
      cLayout,
      BATCH_ROWS,
      {
        // Fixed arrays were prepaid above; variable encoders use real pool credit.
        allocate: () => true,
        free: () => undefined,
      },
      shared.pool,
    );
    this.groupScratch = scratch;
    const groups = yield* JoinTable.buildJob(
      this.store,
      shared.spec.buildKeys.slice(0, shared.correlated),
      cLayout,
      this.level,
      this.#tableCharge,
      scratch,
      slice,
      { direct: false, slotScratch: shared.slotScratch },
    );
    if (groups === null) return false;
    this.groups = groups;
    if (shared.pool.owes) {
      scratch.encoded?.writer.reset();
      scratch.encodedParts?.writer.reset();
    }
    return true;
  }

  async #endPartitionedBuild(): Promise<void> {
    const parts = this.parts;
    if (parts === null) return;
    await this.flushStaging("build");
    const release = this.#reserveProbeRoom(parts);
    try {
      await this.#buildResident(parts);
    } finally {
      release();
    }
    for (let p = 0; p < parts.fanout; p++) {
      const run = parts.build[p];
      if (parts.resident[p] === true && run !== undefined) {
        const rows = run.rows;
        await this.shared.files.release(run);
        run.rows = rows;
      }
    }
  }

  /**
   * Holds what the probe will need to spill in full pages: a staging page for each partition and
   * the file's write buffer. A table that took all the memory would leave each probe batch to
   * write a small page to every partition. At most a quarter of the room the build rows had.
   */
  #reserveProbeRoom(parts: Partitions): () => void {
    const shared = this.shared;
    const wanted =
      parts.fanout *
        (stagingBytes(shared.spec.probeTypes, shared.buffers) + shared.buffers.pageTarget) +
      SPILL_BATCH_BYTES;
    const bytes = Math.min(wanted, this.#fittedBytes >> 2);
    if (parts.fanout === 1 || !shared.charge.allocate(bytes)) return () => undefined;
    return () => {
      shared.charge.free(bytes);
    };
  }

  /** Hybrid: reads partitions back while they fit, then builds one table over them. */
  async #buildResident(parts: Partitions): Promise<void> {
    const store = this.store;
    store.truncate(0);
    if (parts.fanout > 1)
      for (let p = 0; p < parts.fanout; p++) {
        const run = parts.build[p];
        if (run === undefined) continue;
        const before = store.rows;
        if (!(await this.#load(run, store))) {
          store.truncate(before);
          break;
        }
        parts.resident[p] = true;
      }
    while (!(await this.shared.sliced(this.buildTableJob()))) {
      // Drop the last resident partition until the table fits.
      let last = -1;
      for (let p = parts.fanout - 1; p >= 0 && last < 0; p--)
        if (parts.resident[p] === true) last = p;
      if (last < 0) {
        // Nothing resident: the (empty) table fits the pool's staging room, idle from now on.
        store.truncate(0);
        if (!this.buildTable(this.shared.pool))
          throw noRoom("join", JoinTable.estimateBytes(this.shared.layout, 0), "an empty table");
        break;
      }
      parts.resident[last] = false;
      store.truncate(store.rows - (parts.build[last]?.rows ?? 0));
    }
  }

  /** Reads a run's pages into `store`; false (partly loaded) when memory ran out. */
  async #load(run: SpilledRun, store: ColumnStore): Promise<boolean> {
    const shared = this.shared;
    for (let i = 0; i < run.pages.length; i++) {
      shared.checkAborted();
      const paced = shared.pace();
      if (paced !== null) await paced;
      const page = await shared.readPage(run, i);
      try {
        const { rows, columns } = await shared.decode(page, shared.buildTypes);
        shared.checkAborted();
        if (store.append(columns, null, 0, rows) < rows) return false;
      } finally {
        shared.releasePage(page);
      }
    }
    return true;
  }

  /** Frees the resident state (keeps spilled runs: the caller releases them). */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#closeCaptures();
    this.#dropTable();
    this.store.close();
    const parts = this.parts;
    if (parts !== null) {
      parts.nullBuildStaging?.close();
      parts.nullBuildStaging = null;
      for (const staging of parts.buildStaging) staging?.close();
      for (const staging of parts.probeStaging) staging?.close();
    }
  }
}

/**
 * Extracts the keys of as many of `count` rows as there is room for, and returns how many: all of
 * them unless memory is short, and at least one (a progress loan holds one row's key). The callers
 * keep only the hashes and null masks, so the rows after those are the next step.
 */
async function extractSome(
  shared: Shared,
  keys: readonly Vector[],
  ids: ArrayLike<number> | null,
  from: number,
  count: number,
  scratch: KeyScratch,
): Promise<number> {
  // Bytes keys hash in byte steps (a task yield when the slice is due); words at once.
  const extract = async (): Promise<number> => {
    const done = runSliced(
      extractKeysJob(keys, ids, from, count, scratch, shared.work, shared.slice),
      shared.slice,
      () => {
        shared.checkAborted();
      },
    );
    return isPromise(done) ? await done : done;
  };
  const done = await extract();
  if (done > 0 || count === 0) return done;
  await shared.need(scratch.rowBytes);
  const first = await extract();
  if (first === 0) throw noRoom("join", scratch.rowBytes, "a row's key");
  return first;
}

/**
 * The probe machine: one probe batch against one level, resumable at every output push
 * (`BLOCKED`) and every spill write or loan (a Promise).
 *
 * Phases: 0 route (spilled partitions' rows go to spill) → 1 keys + lookup → 2 zero-copy
 * output, or 3 pair batches (→ 4 mark candidates) → 5 trailing rows (outer misses, semi, anti,
 * mark) → done.
 */
class Prober {
  batch: Batch | null = null;
  level: Level | null = null;
  chunk: ChunkState | null = null;
  #phase = 0;
  #pk = 0;
  #chain = 0;
  /** Pairs carried into the next pair batch (a byte-bounded output took fewer). */
  #carry = 0;
  #carryPreFiltered = false;
  /**
   * Where a packed-chain sweep stopped inside the chain of probe key `#pk` (an index into
   * `JoinCsr.rows`), or -1. `#chain` names the same build row (+ 1), so the linked walk can
   * always take over, and the sweep resumes only while the two agree.
   */
  #csrPos = -1;
  /** The level's range index has found this batch's runs (`RangeIndex.locate`). */
  #rangeLocated = false;
  /** Those runs are exactly the residual's pairs. */
  #rangeExact = false;
  /** Next position in the run of probe key `#pk`, or -1 before it. */
  #rangePos = -1;
  /** The rows of the run that position is in, and where the run starts in them. */
  #rangeRun: ReturnType<RangeIndex["run"]> | null = null;
  /** The same, by arm, in an either-or index. */
  readonly #either: EitherCursor = { pk: -1, arm: 0, pos: -1, looked: 0 };
  /** InitPlan slots resolved when this batch's probe operands failed (-1: they have not). */
  #rangeFailed = -1;
  /** InitPlan slots already resolved for the current probe batch (prevents infinite retry loops). */
  readonly #resolvedInitSlots = new Set<number>();
  #groupsLooked = false;
  #candidate = 0;
  #candidateCursor = 0;
  /** A resumable key job of the current phase (hashing, then lookups). */
  #job: SlicedJob<number> | null = null;
  /** The room of one output pair, when no more fits (`#pairBatch`). */
  #pairStep: RowStep | null = null;
  #routeHashed = false;
  #identity = false;
  #directMatched = -1;
  /** Whether the matched rows of this batch are marked (`#markChained`). */
  #chainedMarked = false;
  /**
   * Dictionary entries of the probe key, hashed and looked up once each (charged for the
   * dictionary's size). A dictionary key's memo outlives its batch while the next batch carries
   * the same `dictionaryId` (an immutable prefix: a grown dictionary mints a new id) over the
   * same dictionary object, so a steady-state text probe is one memo hit per row; head entries
   * are further tied to the table they were looked up in. A constant key's memo lasts one batch.
   * Released when the key's dictionary changes or the join ends.
   */
  #hashMemo: Map<number, readonly [number, number]> | null = null;
  #headMemo: Map<number, number> | null = null;
  #memoBytes = 0;
  /** The dictionary the memo describes (null: a constant key's one-batch memo). */
  #memoDictionary: FlatVector | null = null;
  #memoDictionaryId = -1;
  /** The table `#headMemo`'s heads came from. */
  #headTable: JoinTable | null = null;
  /** See `#codeHeadsFor`. */
  #codeHeads: Int32Array | null = null;
  #codeHeadsBytes = 0;
  #codeHeadsTable: JoinTable | null = null;
  #codeHeadsDictionary: FlatVector | null = null;
  #codeHeadsDictionaryId = -1;

  constructor(readonly shared: Shared) {}

  /** Frees the dictionary memos and the code-indexed head cache. */
  release(): void {
    this.#releaseMemo();
    this.#dropCodeHeads();
  }

  #releaseMemo(): void {
    if (this.#memoBytes > 0) this.shared.charge.free(this.#memoBytes);
    this.#memoBytes = 0;
    this.#hashMemo = null;
    this.#headMemo = null;
    this.#memoDictionary = null;
    this.#memoDictionaryId = -1;
    this.#headTable = null;
    this.#job = null;
  }

  /** The memo for a raw dictionary probe key (null when not one, or not admitted). */
  #memo(vector: Vector | undefined): Map<number, readonly [number, number]> | null {
    if (this.shared.layout.family !== "raw" || vector === undefined || vector.form === "flat")
      return null;
    if (this.#hashMemo !== null) {
      const same =
        vector.form === "constant"
          ? this.#memoDictionary === null
          : vector.dictionary === this.#memoDictionary &&
            vector.dictionaryId === this.#memoDictionaryId;
      if (same) return this.#hashMemo;
      const job = this.#job;
      this.#releaseMemo();
      this.#job = job;
    }
    const entries = vector.form === "constant" ? 1 : vector.dictionary.length;
    const bytes = 64 * entries;
    if (!this.shared.charge.allocate(bytes)) return null;
    this.#memoBytes = bytes;
    this.#hashMemo = new Map();
    this.#headMemo = new Map();
    if (vector.form === "dictionary") {
      this.#memoDictionary = vector.dictionary;
      this.#memoDictionaryId = vector.dictionaryId;
    }
    return this.#hashMemo;
  }

  /** `#headMemo`, emptied first when its heads came from another table. */
  #headMemoFor(table: JoinTable): Map<number, number> | null {
    const memo = this.#headMemo;
    if (memo !== null && this.#headTable !== table) {
      memo.clear();
      this.#headTable = table;
    }
    return memo;
  }

  #yieldStep(): Promise<void> {
    // The yield begins a task: it stamps the worker's clock.
    return yieldTask();
  }

  start(batch: Batch, level: Level, chunk: ChunkState | null): void {
    // A dictionary memo survives into the next batch (`#memo` drops it on a new dictionary).
    if (this.#memoDictionary === null) this.#releaseMemo();
    this.#job = null;
    this.#routeHashed = false;
    this.#identity = false;
    this.batch = batch;
    this.level = level;
    this.chunk = chunk;
    this.#phase = 0;
    this.#pk = 0;
    this.#chain = 0;
    this.#carry = 0;
    this.#carryPreFiltered = false;
    this.#pairStep?.end();
    this.#csrPos = -1;
    this.#rangeLocated = false;
    this.#rangePos = -1;
    this.#either.pk = -1;
    this.#rangeFailed = -1;
    this.#resolvedInitSlots.clear();
    this.#groupsLooked = false;
    this.#candidate = 0;
    this.#candidateCursor = 0;
    this.#directMatched = -1;
    this.#chainedMarked = false;
    this.shared.resident.count = 0;
    if (this.shared.trackRowState) this.shared.rowState.fill(0, 0, batch.length);
  }

  /** Runs the batch until it is done, blocked downstream, or waiting (a Promise). */
  run(): Step {
    for (;;) {
      if (this.#phase === 9) return DONE;
      const step = this.#step();
      if (step !== DONE) return step;
      // Between steps (each at most one output batch): a task yield once the slice is due;
      // `continue` checks the signal when it resumes.
      if (this.#phase !== 9 && this.shared.slice.due()) return yieldTask();
    }
  }

  /** Continues after `step` until the batch is done, awaiting whatever it waits on. */
  async continue(step: Step): Promise<void> {
    for (let s = step; s !== DONE; s = this.run()) {
      if (s === BLOCKED) {
        await this.shared.waitDownstream();
        this.shared.checkAborted();
        // Readiness may be a resolved promise in the same task. Honour its remaining
        // deadline before doing more probe work; only a real yield can restart it.
        const pause = this.shared.pace();
        if (pause !== null) await pause;
      } else await s;
      this.shared.checkAborted();
    }
  }

  #step(): Step {
    const level = this.level;
    const batch = this.batch;
    if (level === null || batch === null) {
      this.#phase = 9;
      return DONE;
    }
    switch (this.#phase) {
      case 0:
        return this.#route(batch, level);
      case 1:
        return this.#lookup(batch, level);
      case 2:
        return this.#emitAligned(batch, level);
      case 3:
        return this.#emitPairs(batch, level);
      case 4:
        return this.#markCandidates(batch, level);
      case 5:
        return this.#emitTrailing(batch);
      default:
        this.#phase = 9;
        return DONE;
    }
  }

  /** Phase 0: rows of spilled partitions go to spill; the others become `resident`. */
  #route(batch: Batch, level: Level): Step {
    const shared = this.shared;
    const resident = shared.resident;
    const parts = level.parts;
    const selection = batch.selection;
    const active = selection === null ? batch.length : selection.count;
    this.#phase = 1;
    if (parts === null || parts.resident.every((resident) => resident)) {
      if (selection === null) {
        this.#identity = true;
      } else {
        this.#identity = false;
        resident.rows.set(selection.rows.subarray(0, active));
      }
      resident.count = active;
      return DONE;
    }
    this.#identity = false;
    const keys = shared.spec.probeKeys.map((c) => columnOf(batch.columns, c));
    const ids = selection?.rows ?? null;
    if (!this.#routeHashed) {
      let done: number;
      if (shared.layout.family !== "words") {
        // Bytes keys hash in byte steps; this phase resumes here after each yield.
        this.#job ??= extractKeysJob(
          keys,
          ids,
          0,
          active,
          shared.scratch,
          shared.work,
          shared.slice,
          this.#memo(keys[0]),
        );
        const step = this.#job.next();
        if (step.done !== true) {
          this.#phase = 0;
          return step.value ?? this.#yieldStep();
        }
        this.#job = null;
        done = step.value;
      } else done = extractKeys(keys, ids, 0, active, shared.scratch);
      if (done < active) {
        this.#phase = 0;
        return shared.need(shared.scratch.batchBytes);
      }
      this.#routeHashed = true;
    }
    const counts = level.groupByPartition(ids, 0, active, true);
    const mask = level.unmatchableMask();
    // Unmatchable rows and resident partitions stay; keep them ascending.
    for (let k = 0; k < active; k++) {
      const row = ids === null ? k : (ids[k] ?? 0);
      const p = shared.partition[k] ?? 0;
      if (((shared.scratch.nulls[k] ?? 0) & mask) !== 0 || parts.resident[p] === true)
        resident.rows[resident.count++] = row;
    }
    const spilled: Array<[number, number, number]> = [];
    for (let p = 0; p < parts.fanout; p++) {
      const start = counts[p] ?? 0;
      const end = counts[p + 1] ?? 0;
      if (end > start && parts.resident[p] !== true) spilled.push([p, start, end]);
    }
    shared.resetKeys();
    if (spilled.length === 0) return DONE;
    const order = shared.order.slice(0, counts[parts.fanout] ?? 0);
    return (async () => {
      for (const [p, start, end] of spilled) {
        const count = end - start;
        if (count > 0) await level.stageProbe(p, batch.columns, order, start, count);
      }
    })();
  }

  /** Phase 1: canonical keys and first matches of the resident rows. */
  #lookup(batch: Batch, level: Level): Step {
    const shared = this.shared;
    const resident = shared.resident;
    const table = level.table;
    const count = resident.count;
    const identity = this.#identity;
    const rows = identity ? null : resident.rows;
    let direct = -1;
    let key0: Vector | null = null;
    if (count > 0) {
      const probeKeys = shared.spec.probeKeys;
      key0 = probeKeys.length === 1 ? columnOf(batch.columns, probeKeys[0] ?? 0) : null;
      const markDirect =
        shared.kind === "mark" &&
        shared.correlated === 0 &&
        !shared.conditioned &&
        key0 !== null &&
        !level.hasBuildTestNull &&
        shared.layout.nullSafeMask === 0;
      // Fused single-pass direct float64 probes: bypass intermediate `heads` (and `rowState`)
      // round-trips for common unique / existence / mark direct-table joins.
      if (
        table !== null &&
        this.chunk === null &&
        !shared.conditioned &&
        key0 !== null &&
        key0.form === "flat" &&
        key0.validity === null &&
        key0.data.layout === "f64" &&
        table.directFloating &&
        table.directI32Bounds
      ) {
        const pVals = key0.data.values;
        const min = table.directMin;
        const range = table.directRange;
        const dBits = table.directBits;
        const dHeads = table.directHeads;
        if (markDirect && dHeads !== null) {
          const mark = shared.markOut;
          const markVals = (mark.data as { values: Uint8Array }).values;
          const out = shared.out;
          lookupDirectFloatHeadsMark(pVals, rows, count, min, range, dHeads, markVals, out.rows);
          out.count = count;
          mark.length = batch.length;
          mark.validity = null;
          shared.resetKeys();
          shared.profile.probeRows += count;
          this.#phase = 9;
          const markCols = shared.markOutColumns;
          const probeLen = batch.columns.length;
          for (let c = 0; c < probeLen; c++) markCols[c] = columnOf(batch.columns, c);
          markCols[probeLen] = mark;
          return shared.emit({
            length: batch.length,
            columns: markCols,
            selection: identity ? null : out,
          });
        }
        if (
          level.matched === null &&
          (shared.kind === "semi" ||
            shared.kind === "anti" ||
            (shared.kind === "inner" && table.unique && shared.gatherColumns.length === 0))
        ) {
          const out = shared.out;
          const wantMatch = shared.kind !== "anti";
          const outCount =
            dBits !== null
              ? lookupDirectFloatBitsSelect(
                  pVals,
                  rows,
                  count,
                  min,
                  range,
                  dBits,
                  wantMatch,
                  out.rows,
                )
              : dHeads !== null
                ? lookupDirectFloatHeadsSelect(
                    pVals,
                    rows,
                    count,
                    min,
                    range,
                    dHeads,
                    wantMatch,
                    out.rows,
                  )
                : -1;
          if (outCount >= 0) {
            out.count = outCount;
            shared.resetKeys();
            shared.profile.probeRows += count;
            this.#phase = 9;
            if (outCount === 0) return DONE;
            if (shared.kind === "semi" || shared.kind === "anti") {
              return shared.emit({
                length: batch.length,
                columns: batch.columns,
                selection: identity && outCount === batch.length ? null : out,
              });
            }
            const outCols = shared.outColumns;
            const probeLen = batch.columns.length;
            const buildLen = shared.buildColumns.length;
            for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
            for (let c = 0; c < buildLen; c++) {
              if (shared.unused.has(c)) {
                const nulls = shared.buildNulls[c];
                if (nulls === undefined) throw new RangeError("Unused build column out of range");
                outCols[probeLen + c] = withLength(nulls, batch.length);
              } else {
                outCols[probeLen + c] = columnOf(batch.columns, shared.reuse[c] ?? 0);
              }
            }
            return shared.emit({
              length: batch.length,
              columns: outCols,
              selection: identity && outCount === batch.length ? null : out,
            });
          }
        }
        if (
          level.matched === null &&
          table.unique &&
          dHeads !== null &&
          shared.kind === "inner" &&
          shared.gatherColumns.length === 1 &&
          level.allBuildFast
        ) {
          const dict0 = level.buildDicts[0] ?? null;
          if (dict0 !== null && !dict0.hasNulls) {
            const directCodes = level.directDictCodes;
            const outCount =
              directCodes !== null
                ? lookupDirectFloatInnerGather1DictDirect(
                    pVals,
                    rows,
                    count,
                    min,
                    directCodes,
                    dict0.outCodes,
                    shared.out.rows,
                  )
                : lookupDirectFloatInnerGather1Dict(
                    pVals,
                    rows,
                    count,
                    min,
                    range,
                    dHeads,
                    dict0.rowToCode,
                    dict0.outCodes,
                    shared.out.rows,
                  );
            shared.resetKeys();
            shared.profile.probeRows += count;
            this.#phase = 9;
            if (outCount === 0) return DONE;
            const out = shared.out;
            out.count = outCount;
            const dictVec = dict0.dictVector(batch.length);
            const outCols = shared.outColumns;
            const probeLen = batch.columns.length;
            const buildLen = shared.buildColumns.length;
            for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
            for (let c = 0; c < buildLen; c++) {
              if (shared.unused.has(c)) {
                const nulls = shared.buildNulls[c];
                if (nulls === undefined) throw new RangeError("Unused build column out of range");
                outCols[probeLen + c] = withLength(nulls, batch.length);
              } else {
                const p = shared.reuse[c] ?? -1;
                outCols[probeLen + c] = p >= 0 ? columnOf(batch.columns, p) : dictVec;
              }
            }
            return shared.emit({
              length: batch.length,
              columns: outCols,
              selection: identity && outCount === batch.length ? null : out,
            });
          }
        }
        if (
          level.matched === null &&
          table.unique &&
          dHeads !== null &&
          shared.kind === "inner" &&
          shared.gatherColumns.length === 2 &&
          level.allBuildFast
        ) {
          const d0 = level.buildDicts[0] ?? null;
          const d1 = level.buildDicts[1] ?? null;
          const f0 = level.buildFast[0] ?? null;
          const f1 = level.buildFast[1] ?? null;
          const dictIdx =
            d0 !== null && !d0.hasNulls && f1 !== null
              ? 0
              : d1 !== null && !d1.hasNulls && f0 !== null
                ? 1
                : -1;
          if (dictIdx >= 0) {
            const numIdx = 1 - dictIdx;
            const dictCol = dictIdx === 0 ? d0 : d1;
            const fastCol = numIdx === 0 ? f0 : f1;
            if (dictCol === null || fastCol === null) throw new RangeError("Missing gather column");
            if (shared.buildPart.chunkCount === 0) shared.buildPart.vectors();
            const numDst = shared.buildPart.chunk(numIdx, 0);
            const dData = numDst.data;
            if (
              (fastCol.layout === "f64" && dData.layout === "f64") ||
              (fastCol.layout === "int64" &&
                dData.layout === "int64" &&
                dData.values.repr === "safe")
            ) {
              const dstArr =
                dData.layout === "f64"
                  ? dData.values
                  : (dData.values as { values: Float64Array }).values;
              const outCount =
                fastCol.single !== null
                  ? lookupDirectFloatInnerGather2F64DictSingle(
                      pVals,
                      rows,
                      count,
                      min,
                      range,
                      dHeads,
                      fastCol.single as Float64Array,
                      dstArr,
                      dictCol.rowToCode,
                      dictCol.outCodes,
                      shared.out.rows,
                    )
                  : lookupDirectFloatInnerGather2F64DictChunked(
                      pVals,
                      rows,
                      count,
                      min,
                      range,
                      dHeads,
                      fastCol.chunks as readonly Float64Array[],
                      level.store.chunkShift,
                      level.store.chunkMask,
                      dstArr,
                      dictCol.rowToCode,
                      dictCol.outCodes,
                      shared.out.rows,
                    );
              shared.resetKeys();
              shared.profile.probeRows += count;
              this.#phase = 9;
              if (outCount === 0) return DONE;
              const out = shared.out;
              out.count = outCount;
              numDst.length = batch.length;
              numDst.validity = null;
              shared.buildPart.rows = batch.length;
              const dictVec = dictCol.dictVector(batch.length);
              const outCols = shared.outColumns;
              const probeLen = batch.columns.length;
              const buildLen = shared.buildColumns.length;
              const gatherCol0 = shared.gatherColumns[0] ?? -1;
              for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
              for (let c = 0; c < buildLen; c++) {
                if (shared.unused.has(c)) {
                  const nulls = shared.buildNulls[c];
                  if (nulls === undefined) throw new RangeError("Unused build column out of range");
                  outCols[probeLen + c] = withLength(nulls, batch.length);
                } else {
                  const p = shared.reuse[c] ?? -1;
                  if (p >= 0) {
                    outCols[probeLen + c] = columnOf(batch.columns, p);
                  } else {
                    const gIdx = c === gatherCol0 ? 0 : 1;
                    outCols[probeLen + c] = gIdx === numIdx ? numDst : dictVec;
                  }
                }
              }
              return shared.emit({
                length: batch.length,
                columns: outCols,
                selection: identity && outCount === batch.length ? null : out,
              });
            }
          }
        }
        if (
          level.matched === null &&
          table.unique &&
          dHeads !== null &&
          shared.gatherColumns.length === 1 &&
          level.allBuildFast &&
          level.buildDicts[0] === null
        ) {
          const fast0 = level.buildFast[0];
          if (fast0 !== null && fast0 !== undefined) {
            if (shared.kind === "inner") {
              if (shared.buildPart.chunkCount === 0) shared.buildPart.vectors();
              const dst = shared.buildPart.chunk(0, 0);
              const dData = dst.data;
              let outCount = -1;
              if (
                (fast0.layout === "f64" && dData.layout === "f64") ||
                (fast0.layout === "int64" &&
                  dData.layout === "int64" &&
                  dData.values.repr === "safe")
              ) {
                const dstArr =
                  dData.layout === "f64"
                    ? dData.values
                    : (dData.values as { values: Float64Array }).values;
                outCount =
                  fast0.single !== null
                    ? lookupDirectFloatInnerGather1F64(
                        pVals,
                        rows,
                        count,
                        min,
                        range,
                        dHeads,
                        fast0.single as Float64Array,
                        dstArr,
                        shared.out.rows,
                      )
                    : lookupDirectFloatInnerGather1F64Chunked(
                        pVals,
                        rows,
                        count,
                        min,
                        range,
                        dHeads,
                        fast0.chunks as readonly Float64Array[],
                        level.store.chunkShift,
                        level.store.chunkMask,
                        dstArr,
                        shared.out.rows,
                      );
              } else if (fast0.layout === "i32" && dData.layout === "i32") {
                outCount =
                  fast0.single !== null
                    ? lookupDirectFloatInnerGather1I32(
                        pVals,
                        rows,
                        count,
                        min,
                        range,
                        dHeads,
                        fast0.single as Int32Array,
                        dData.values,
                        shared.out.rows,
                      )
                    : lookupDirectFloatInnerGather1I32Chunked(
                        pVals,
                        rows,
                        count,
                        min,
                        range,
                        dHeads,
                        fast0.chunks as readonly Int32Array[],
                        level.store.chunkShift,
                        level.store.chunkMask,
                        dData.values,
                        shared.out.rows,
                      );
              }
              if (outCount >= 0) {
                shared.resetKeys();
                shared.profile.probeRows += count;
                this.#phase = 9;
                if (outCount === 0) return DONE;
                const out = shared.out;
                out.count = outCount;
                dst.length = batch.length;
                dst.validity = null;
                shared.buildPart.rows = batch.length;
                const outCols = shared.outColumns;
                const probeLen = batch.columns.length;
                const buildLen = shared.buildColumns.length;
                for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
                for (let c = 0; c < buildLen; c++) {
                  if (shared.unused.has(c)) {
                    const nulls = shared.buildNulls[c];
                    if (nulls === undefined)
                      throw new RangeError("Unused build column out of range");
                    outCols[probeLen + c] = withLength(nulls, batch.length);
                  } else {
                    const p = shared.reuse[c] ?? -1;
                    outCols[probeLen + c] = p >= 0 ? columnOf(batch.columns, p) : dst;
                  }
                }
                return shared.emit({
                  length: batch.length,
                  columns: outCols,
                  selection: identity && outCount === batch.length ? null : out,
                });
              }
            } else if (
              shared.kind === "left" &&
              fast0.single !== null &&
              identity &&
              count === batch.length &&
              shared.layout.nullSafeMask === 0 &&
              canReuseOuterKeys(
                batch.columns,
                shared.reuse,
                shared.unused,
                shared.buildColumns.length,
              )
            ) {
              if (shared.buildPart.chunkCount === 0) shared.buildPart.vectors();
              const dst = shared.buildPart.chunk(0, 0);
              const dData = dst.data;
              let missFlag = -1;
              const outerValidity = shared.markValidity;
              if (
                (fast0.layout === "f64" && dData.layout === "f64") ||
                (fast0.layout === "int64" &&
                  dData.layout === "int64" &&
                  dData.values.repr === "safe")
              ) {
                const dstArr =
                  dData.layout === "f64"
                    ? dData.values
                    : (dData.values as { values: Float64Array }).values;
                missFlag = lookupDirectFloatLeftGather1F64(
                  pVals,
                  count,
                  min,
                  range,
                  dHeads,
                  fast0.single as Float64Array,
                  dstArr,
                  outerValidity,
                );
              } else if (fast0.layout === "i32" && dData.layout === "i32") {
                missFlag = lookupDirectFloatLeftGather1I32(
                  pVals,
                  count,
                  min,
                  range,
                  dHeads,
                  fast0.single as Int32Array,
                  dData.values,
                  outerValidity,
                );
              }
              if (missFlag >= 0) {
                const anyMiss = missFlag !== 0;
                dst.length = batch.length;
                dst.validity = anyMiss ? outerValidity : null;
                shared.buildPart.rows = batch.length;
                shared.resetKeys();
                shared.profile.probeRows += count;
                this.#phase = 9;
                const outCols = shared.outColumns;
                const probeLen = batch.columns.length;
                const buildLen = shared.buildColumns.length;
                for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
                for (let c = 0; c < buildLen; c++) {
                  if (shared.unused.has(c)) {
                    const nulls = shared.buildNulls[c];
                    if (nulls === undefined)
                      throw new RangeError("Unused build column out of range");
                    outCols[probeLen + c] = withLength(nulls, batch.length);
                  } else {
                    const p = shared.reuse[c] ?? -1;
                    if (p >= 0) {
                      const pCol = columnOf(batch.columns, p);
                      outCols[probeLen + c] = anyMiss
                        ? wrapOuterReuse(pCol, batch.length, outerValidity)
                        : pCol;
                    } else {
                      outCols[probeLen + c] = dst;
                    }
                  }
                }
                return shared.emit({
                  length: batch.length,
                  columns: outCols,
                  selection: null,
                });
              }
            }
          }
        }
      }
      const wantMatchCount =
        !shared.conditioned &&
        (shared.kind === "inner" || shared.kind === "left") &&
        (table?.unique ?? false) &&
        level.matched === null &&
        this.chunk === null;
      direct =
        table !== null && (shared.kind !== "mark" || markDirect) && key0 !== null
          ? table.lookupVector(key0, rows, count, shared.heads, wantMatchCount)
          : -1;
      this.#directMatched = wantMatchCount && direct >= 0 ? direct : -1;
      if (direct < 0) {
        const keys = key0 !== null ? [key0] : probeKeys.map((c) => columnOf(batch.columns, c));
        if (shared.layout.family !== "words") {
          const probeIds = identity ? IDENTITY_ROWS : resident.rows;
          // Fast path: flat raw keys extract and probe synchronously without generator allocation,
          // handing off to `#lookupJob` only on a long key (> LONG_KEY_BYTES) or a due slice yield.
          if (this.#job === null && shared.layout.family === "raw") {
            const rawKey = key0 ?? columnOf(keys, 0);
            if (rawKey.form === "flat") {
              const ext = extractRawKeysSync(
                rawKey,
                rows,
                0,
                count,
                shared.scratch,
                shared.work,
                shared.slice,
              );
              if (ext === count) {
                if (table === null) shared.heads.fill(0, 0, count);
                else {
                  const lk = table.lookupRawSync(
                    shared.scratch,
                    0,
                    count,
                    shared.heads,
                    shared.work,
                    shared.slice,
                  );
                  if (lk !== count) {
                    this.#job = table.lookupRawJobFrom(
                      shared.scratch,
                      count,
                      shared.heads,
                      shared.work,
                      shared.slice,
                      lk < 0 ? -lk - 1 : lk,
                      lk < 0,
                    );
                    const step = this.#job.next();
                    if (step.done !== true) return step.value ?? this.#yieldStep();
                    this.#job = null;
                  }
                }
              } else {
                this.#job = this.#lookupRawFlatJob(
                  rawKey,
                  rows,
                  count,
                  table,
                  ext < 0 ? -ext - 1 : ext,
                  ext < 0,
                );
                const step = this.#job.next();
                if (step.done !== true) return step.value ?? this.#yieldStep();
                this.#job = null;
              }
            } else {
              this.#job = this.#lookupJob(keys, probeIds, count, table);
              const step = this.#job.next();
              if (step.done !== true) return step.value ?? this.#yieldStep();
              this.#job = null;
              if (step.value < 0) return shared.need(shared.scratch.batchBytes);
            }
          } else {
            // Bytes keys: hashing, then lookups with resumable comparisons;
            // this phase resumes here after each yield.
            this.#job ??= this.#lookupJob(keys, probeIds, count, table);
            const step = this.#job.next();
            if (step.done !== true) return step.value ?? this.#yieldStep();
            this.#job = null;
            if (step.value < 0) return shared.need(shared.scratch.batchBytes);
          }
        } else {
          const hashed = table?.hashed ?? false;
          if (extractKeys(keys, rows, 0, count, shared.scratch, hashed) < count)
            return shared.need(shared.scratch.batchBytes);
          if (table === null) shared.heads.fill(0, 0, count);
          else table.lookup(shared.scratch, count, shared.heads);
        }
      }
    }
    const unmatchable = shared.scratch.unmatchable;
    shared.resetKeys();
    shared.profile.probeRows += count;
    const kind = shared.kind;
    const residual = shared.spec.residual;
    if (kind === "mark") {
      if (!shared.conditioned) {
        const heads = shared.heads;
        const state = shared.rowState;
        if (identity) {
          for (let k = 0; k < count; k++) if ((heads[k] ?? 0) !== 0) state[k] = TRUE_CLASS;
        } else {
          for (let k = 0; k < count; k++)
            if ((heads[k] ?? 0) !== 0) state[resident.rows[k] ?? 0] = TRUE_CLASS;
        }
        if (direct >= 0 && key0 !== null) {
          // Single tested key, no build test nulls, nullSafeMask === 0: only NULL probe keys can
          // become NULL_CLASS (and only when the build side is non-empty).
          const validity = key0.form === "flat" ? key0.validity : null;
          if (validity !== null && level.store.rows > 0) {
            if (identity) {
              for (let k = 0; k < count; k++)
                if (((validity[k >>> 5] ?? 0) & (1 << (k & 31))) === 0) state[k] = NULL_CLASS;
            } else {
              for (let k = 0; k < count; k++) {
                const row = resident.rows[k] ?? 0;
                if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) state[row] = NULL_CLASS;
              }
            }
          }
          this.#phase = 5;
        } else if (count === 0 || (!level.hasBuildTestNull && unmatchable === 0)) {
          this.#phase = 5;
        } else if (
          !level.hasBuildTestNull &&
          shared.correlated === 0 &&
          shared.spec.probeKeys.length === 1 &&
          shared.layout.nullSafeMask === 0
        ) {
          if (level.store.rows > 0) {
            const nulls = shared.scratch.nulls;
            if (identity) {
              for (let k = 0; k < count; k++) if ((nulls[k] ?? 0) !== 0) state[k] = NULL_CLASS;
            } else {
              for (let k = 0; k < count; k++)
                if ((nulls[k] ?? 0) !== 0) state[resident.rows[k] ?? 0] = NULL_CLASS;
            }
          }
          this.#phase = 5;
        } else {
          this.#phase = 4;
        }
      } else this.#phase = 3;
      return DONE;
    }
    const unique = table?.unique ?? true;
    this.#phase = residual === null && (unique || kind === "semi" || kind === "anti") ? 2 : 3;
    return DONE;
  }

  /** Resumable flat raw-key extraction + lookup after synchronous progress stopped early. */
  *#lookupRawFlatJob(
    key: Vector,
    rows: Uint16Array | null,
    count: number,
    table: JoinTable | null,
    startAt: number,
    yieldFirst: boolean,
  ): SlicedJob<number> {
    const shared = this.shared;
    yield* extractRawFlatJob(
      key,
      rows,
      0,
      count,
      shared.scratch,
      shared.work,
      shared.slice,
      startAt,
      yieldFirst,
    );
    if (table === null) shared.heads.fill(0, 0, count);
    else
      yield* table.lookupJob(
        shared.scratch,
        count,
        shared.heads,
        shared.work,
        shared.slice,
        this.#headMemoFor(table),
      );
    return count;
  }

  /** Bytes keys of the resident rows: hashed, then looked up (−1: the encoder needs room). */
  *#lookupJob(
    keys: readonly Vector[],
    rows: Uint16Array,
    count: number,
    table: JoinTable | null,
  ): SlicedJob<number> {
    const shared = this.shared;
    const codeHeads = table === null ? null : this.#codeHeadsFor(keys, table);
    if (codeHeads !== null) {
      const matched = this.#codeLookup(keys[0] as DictionaryKey, rows, count, codeHeads);
      if (matched >= 0) {
        if (shared.work.spend(count, shared.slice)) yield;
        return count;
      }
    }
    const memo = this.#memo(keys[0]);
    const done = yield* extractKeysJob(
      keys,
      rows,
      0,
      count,
      shared.scratch,
      shared.work,
      shared.slice,
      memo,
    );
    if (done < count) return -1;
    if (table === null) shared.heads.fill(0, 0, count);
    else {
      yield* table.lookupJob(
        shared.scratch,
        count,
        shared.heads,
        shared.work,
        shared.slice,
        this.#headMemoFor(table),
      );
      // Remember each looked-up dictionary entry's head for the batches that follow.
      if (codeHeads !== null && this.#codeHeads === codeHeads) {
        const key = keys[0] as DictionaryKey;
        const validity = key.validity;
        const codes = key.codes;
        const heads = shared.heads;
        for (let k = 0; k < count; k++) {
          const row = rows[k] ?? 0;
          if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
          const code = codes[row] ?? 0;
          if (code < codeHeads.length) codeHeads[code] = (heads[k] ?? 0) + 1;
        }
      }
    }
    return count;
  }

  /**
   * The code-indexed head cache for a single raw dictionary probe key over `table`: entry `c`
   * is 1 + the first match of dictionary entry `c` (1: none), or 0 when not looked up yet. Valid
   * while the key carries the same `dictionaryId` over the same dictionary object (an immutable
   * prefix) and the table is the same; charged for the dictionary's size. Null when the shape
   * does not apply (null-safe keys, mark joins — those read the key scratch after the lookup —
   * a dictionary over `MAX_CODE_HEADS` entries, or a refused charge).
   */
  #codeHeadsFor(keys: readonly Vector[], table: JoinTable): Int32Array | null {
    const shared = this.shared;
    const key = keys[0];
    if (
      keys.length !== 1 ||
      key?.form !== "dictionary" ||
      shared.layout.family !== "raw" ||
      shared.layout.nullSafeMask !== 0 ||
      shared.kind === "mark"
    )
      return null;
    if (
      this.#codeHeads !== null &&
      this.#codeHeadsTable === table &&
      this.#codeHeadsDictionary === key.dictionary &&
      this.#codeHeadsDictionaryId === key.dictionaryId
    )
      return this.#codeHeads;
    this.#dropCodeHeads();
    const entries = key.dictionary.length;
    if (entries === 0 || entries > MAX_CODE_HEADS || !shared.charge.allocate(4 * entries))
      return null;
    const heads = new Int32Array(entries);
    this.#codeHeads = heads;
    this.#codeHeadsBytes = 4 * entries;
    this.#codeHeadsTable = table;
    this.#codeHeadsDictionary = key.dictionary;
    this.#codeHeadsDictionaryId = key.dictionaryId;
    return heads;
  }

  /** Heads of rows `rows[0 … count)` from `codeHeads`; −1 when an entry is not known yet. */
  #codeLookup(key: DictionaryKey, rows: Uint16Array, count: number, codeHeads: Int32Array): number {
    const heads = this.shared.heads;
    const validity = key.validity;
    const codes = key.codes;
    let matched = 0;
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
        heads[k] = 0;
        continue;
      }
      const head = (codeHeads[codes[row] ?? 0] ?? 0) - 1;
      if (head < 0) return -1;
      heads[k] = head;
      if (head !== 0) matched++;
    }
    return matched;
  }

  #dropCodeHeads(): void {
    if (this.#codeHeadsBytes > 0) this.shared.charge.free(this.#codeHeadsBytes);
    this.#codeHeadsBytes = 0;
    this.#codeHeads = null;
    this.#codeHeadsTable = null;
    this.#codeHeadsDictionary = null;
    this.#codeHeadsDictionaryId = -1;
  }

  /** Phase 2: zero-copy output over the probe batch (no residual; unique keys or existence). */
  #emitAligned(batch: Batch, level: Level): Step {
    const shared = this.shared;
    const kind = shared.kind;
    const resident = shared.resident;
    const out = shared.out;
    const heads = shared.heads;
    const chunk = this.chunk;
    const identity = this.#identity;
    const count = resident.count;
    this.#phase = 9;
    out.count = 0;
    if (kind === "semi" || kind === "anti") {
      const wantSemi = kind === "semi";
      if (chunk === null) {
        if (identity) {
          for (let k = 0; k < count; k++)
            if (((heads[k] ?? 0) !== 0) === wantSemi) out.rows[out.count++] = k;
        } else {
          for (let k = 0; k < count; k++) {
            const row = resident.rows[k] ?? 0;
            if (((heads[k] ?? 0) !== 0) === wantSemi) out.rows[out.count++] = row;
          }
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = identity ? k : (resident.rows[k] ?? 0);
          const hit = (heads[k] ?? 0) !== 0;
          const ordinal = chunk.base + row;
          if (hit && wantSemi && !getBit(chunk.matched, ordinal)) out.rows[out.count++] = row;
          if (hit) setBit(chunk.matched, ordinal);
        }
        if (!wantSemi) return DONE;
      }
      return shared.emit({ length: batch.length, columns: batch.columns, selection: out });
    }
    // inner, left, right, full with unique build keys.
    const outer = (kind === "left" || kind === "full") && chunk === null;
    const matched = level.matched;
    const aligned = shared.aligned;
    const probeLen = batch.columns.length;
    const buildLen = shared.buildColumns.length;
    const outCols = shared.outColumns;

    // Fast outer aligned path: reuse probe key vectors zero-copy with an outer validity bitmap,
    // and gather only `shared.gatherColumns` through fast fixed-width / BuildTextDict paths.
    if (
      outer &&
      shared.layout.nullSafeMask === 0 &&
      level.allBuildFast &&
      canReuseOuterKeys(batch.columns, shared.reuse, shared.unused, buildLen)
    ) {
      const outerValidity = shared.markValidity;
      const directMatched = this.#directMatched;
      let anyMiss = false;
      let outSelection: Selection | null = out;
      if (identity && matched === null) {
        if (directMatched === count) {
          anyMiss = false;
        } else if (directMatched === 0) {
          const words = (count + 31) >>> 5;
          outerValidity.fill(0, 0, words);
          anyMiss = count > 0;
        } else {
          const words = (count + 31) >>> 5;
          for (let w = 0; w < words; w++) {
            const base = w << 5;
            const end = Math.min(count, base + 32);
            let bits = 0;
            /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
            for (let k = base; k < end; k++) {
              if ((heads[k] as number) !== 0) bits |= 1 << (k - base);
            }
            outerValidity[w] = bits;
            const full = end - base === 32 ? -1 : (1 << (end - base)) - 1;
            if ((bits | 0) !== full) anyMiss = true;
          }
        }
        outSelection = null;
      } else {
        for (let k = 0; k < count; k++) {
          const row = identity ? k : (resident.rows[k] as number);
          const head = heads[k] as number;
          if (head !== 0) {
            if (matched !== null) matched[head - 1] = 1;
          } else {
            if (!anyMiss) {
              outerValidity.fill(0xffff_ffff);
              anyMiss = true;
            }
            outerValidity[row >>> 5] = (outerValidity[row >>> 5] as number) & ~(1 << (row & 31));
          }
          out.rows[out.count++] = row;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      const allOuterMatched = identity && !anyMiss && count === batch.length;
      const allOuterMissed = identity && matched === null && directMatched === 0;
      const rowsArg = identity ? null : resident.rows;
      if (level.hasBuildFastCol && shared.buildPart.chunkCount === 0) shared.buildPart.vectors();
      const validity = anyMiss ? outerValidity : null;
      for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
      let gIdx = 0;
      const chunkShift = level.store.chunkShift;
      const chunkMask = level.store.chunkMask;
      for (let c = 0; c < buildLen; c++) {
        if (shared.unused.has(c)) {
          const nulls = shared.buildNulls[c];
          if (nulls === undefined) throw new RangeError("Unused build column out of range");
          outCols[probeLen + c] = withLength(nulls, batch.length);
          continue;
        }
        const p = shared.reuse[c] ?? -1;
        if (p >= 0) {
          const pCol = columnOf(batch.columns, p);
          outCols[probeLen + c] = anyMiss
            ? wrapOuterReuse(pCol, batch.length, outerValidity)
            : pCol;
          continue;
        }
        const dict = level.buildDicts[gIdx];
        if (dict !== null && dict !== undefined) {
          outCols[probeLen + c] = dict.gatherAligned(
            heads,
            rowsArg,
            count,
            batch.length,
            !allOuterMatched,
            allOuterMatched,
          );
        } else {
          const fast = level.buildFast[gIdx];
          if (fast !== null && fast !== undefined) {
            const dst = shared.buildPart.chunk(gIdx, 0);
            if (allOuterMissed) {
              dst.length = batch.length;
              dst.validity = validity;
            } else {
              gatherBuildFastAligned(
                fast,
                dst,
                heads,
                rowsArg,
                count,
                batch.length,
                validity,
                chunkShift,
                chunkMask,
                allOuterMatched,
              );
            }
            outCols[probeLen + c] = dst;
          }
        }
        gIdx++;
      }
      if (level.hasBuildFastCol) shared.buildPart.rows = batch.length;
      return shared.emit({
        length: batch.length,
        columns: outCols,
        selection: outSelection,
      });
    }

    const columns = outer ? shared.buildColumns : shared.gatherColumns;
    if (columns.length === 0 && matched === null && chunk === null) {
      if (identity) {
        if (outer) {
          for (let k = 0; k < count; k++) out.rows[out.count++] = k;
        } else {
          for (let k = 0; k < count; k++) if ((heads[k] ?? 0) !== 0) out.rows[out.count++] = k;
        }
      } else if (outer) {
        for (let k = 0; k < count; k++) out.rows[out.count++] = resident.rows[k] ?? 0;
      } else {
        for (let k = 0; k < count; k++)
          if ((heads[k] ?? 0) !== 0) out.rows[out.count++] = resident.rows[k] ?? 0;
      }
      return shared.emit({
        length: batch.length,
        columns: [...batch.columns, ...shared.matchedBuildColumns(batch.columns, batch.length)],
        selection: identity && out.count === batch.length ? null : out,
      });
    }

    // Fast inner/right aligned path: skip aligned.fill(-1) and ColumnStore.appendFrom completely
    // when every gathered build column is handled by BuildFastCol or BuildTextDict.
    if (!outer && level.allBuildFast) {
      const outRows = out.rows;
      const allRowsMatched = matched === null && chunk === null && this.#directMatched === count;
      if (allRowsMatched) {
        if (!identity) outRows.set(resident.rows.subarray(0, count));
        out.count = count;
      } else {
        // Packs the matched rows and their heads together without a branch, so every gather
        // below reads matches only.
        let n = 0;
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        for (let k = 0; k < count; k++) {
          const row = identity ? k : (resident.rows[k] as number);
          const head = heads[k] as number;
          outRows[n] = row;
          heads[n] = head;
          n += head === 0 ? 0 : 1;
        }
        if (matched !== null) for (let k = 0; k < n; k++) matched[(heads[k] as number) - 1] = 1;
        if (chunk !== null)
          for (let k = 0; k < n; k++) setBit(chunk.matched, chunk.base + (outRows[k] as number));
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        out.count = n;
      }
      if (out.count === 0) return DONE;
      const allMatched = identity && out.count === batch.length;
      const rowsArg = allMatched ? null : outRows;
      if (level.hasBuildFastCol && shared.buildPart.chunkCount === 0) shared.buildPart.vectors();
      const chunkShift = level.store.chunkShift;
      const chunkMask = level.store.chunkMask;
      for (let c = 0; c < probeLen; c++) outCols[c] = columnOf(batch.columns, c);
      let gIdx = 0;
      for (let c = 0; c < buildLen; c++) {
        if (shared.unused.has(c)) {
          const nulls = shared.buildNulls[c];
          if (nulls === undefined) throw new RangeError("Unused build column out of range");
          outCols[probeLen + c] = withLength(nulls, batch.length);
          continue;
        }
        const p = shared.reuse[c] ?? -1;
        if (p >= 0) {
          outCols[probeLen + c] = columnOf(batch.columns, p);
          continue;
        }
        const dict = level.buildDicts[gIdx];
        if (dict !== null && dict !== undefined) {
          outCols[probeLen + c] = dict.gatherAligned(
            heads,
            rowsArg,
            out.count,
            batch.length,
            false,
            allMatched,
          );
        } else {
          const fast = level.buildFast[gIdx];
          if (fast !== null && fast !== undefined) {
            const dst = shared.buildPart.chunk(gIdx, 0);
            gatherBuildFastAligned(
              fast,
              dst,
              heads,
              rowsArg,
              out.count,
              batch.length,
              null,
              chunkShift,
              chunkMask,
              true,
            );
            outCols[probeLen + c] = dst;
          }
        }
        gIdx++;
      }
      if (level.hasBuildFastCol) shared.buildPart.rows = batch.length;
      return shared.emit({
        length: batch.length,
        columns: outCols,
        selection: allMatched ? null : out,
      });
    }

    // Matched-only outputs reuse probe key vectors; outer ones need nulls, so gather non-fast cols.
    const store = outer ? shared.buildOut : shared.buildPart;
    if (batch.length > store.chunkRows) return this.#alignedAsPairs(identity, count);
    aligned.fill(-1, 0, batch.length);
    let anyMiss = false;
    const outerValidity = shared.markValidity;
    if (outer && level.anyBuildFast) {
      if (identity && matched === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head !== 0) {
            aligned[k] = head - 1;
          } else {
            if (!anyMiss) {
              outerValidity.fill(0xffff_ffff);
              anyMiss = true;
            }
            outerValidity[k >>> 5] = (outerValidity[k >>> 5] ?? 0) & ~(1 << (k & 31));
          }
          out.rows[out.count++] = k;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = identity ? k : (resident.rows[k] ?? 0);
          const head = heads[k] ?? 0;
          if (head !== 0) {
            aligned[row] = head - 1;
            if (matched !== null) matched[head - 1] = 1;
          } else {
            if (!anyMiss) {
              outerValidity.fill(0xffff_ffff);
              anyMiss = true;
            }
            outerValidity[row >>> 5] = (outerValidity[row >>> 5] ?? 0) & ~(1 << (row & 31));
          }
          out.rows[out.count++] = row;
        }
      }
    } else if (identity && matched === null && chunk === null) {
      if (outer) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head !== 0) aligned[k] = head - 1;
          out.rows[out.count++] = k;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] ?? 0;
          if (head !== 0) {
            aligned[k] = head - 1;
            out.rows[out.count++] = k;
          }
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = identity ? k : (resident.rows[k] ?? 0);
        const head = heads[k] ?? 0;
        if (head !== 0) {
          aligned[row] = head - 1;
          if (matched !== null) matched[head - 1] = 1;
          if (chunk !== null) setBit(chunk.matched, chunk.base + row);
          out.rows[out.count++] = row;
        } else if (outer) out.rows[out.count++] = row;
      }
    }
    if (!outer && out.count === 0) return DONE;
    shared.reset(store);
    const slowCols = level.anyBuildFast
      ? outer
        ? level.slowBuildColumns
        : level.slowGatherColumns
      : outer && shared.unused.size > 0
        ? level.slowBuildColumns
        : columns;
    const gathered = store.appendFrom(level.store, slowCols, aligned, 0, batch.length);
    if (gathered < batch.length) {
      shared.reset(store);
      return this.#alignedAsPairs(identity, count);
    }
    const buildCols = outer
      ? shared.buildColumns.map((c) =>
          shared.unused.has(c)
            ? withLength(columnOf(shared.buildNulls, c), batch.length)
            : store.chunkVector(c, 0),
        )
      : shared.matchedBuildColumns(batch.columns, batch.length);
    if (level.anyBuildFast) {
      const rowsArg = identity ? null : resident.rows;
      const allMatched = !outer && identity && out.count === batch.length;
      const chunkShift = level.store.chunkShift;
      const chunkMask = level.store.chunkMask;
      const gather = shared.gatherColumns;
      const outerVal = outer && anyMiss ? outerValidity : null;
      for (let j = 0; j < gather.length; j++) {
        const col = gather[j] ?? 0;
        const dict = level.buildDicts[j];
        if (dict !== null && dict !== undefined) {
          buildCols[col] = dict.gatherAligned(
            heads,
            rowsArg,
            count,
            batch.length,
            outer,
            allMatched,
          );
          continue;
        }
        const fast = level.buildFast[j];
        if (fast !== null && fast !== undefined && slowCols[outer ? col : j] === -1) {
          const dst = outer ? shared.buildOut.chunk(col, 0) : shared.buildPart.chunk(j, 0);
          gatherBuildFastAligned(
            fast,
            dst,
            heads,
            rowsArg,
            count,
            batch.length,
            outerVal,
            chunkShift,
            chunkMask,
            allMatched,
          );
          buildCols[col] = dst;
        }
      }
    }
    return shared.emit({
      length: batch.length,
      columns: [...batch.columns, ...buildCols],
      selection: identity && out.count === batch.length ? null : out,
    });
  }

  /** The build side of one aligned batch does not fit its output store: phase 3 emits pairs instead. */
  #alignedAsPairs(identity: boolean, count: number): Step {
    const { rowState, resident, trackRowState } = this.shared;
    if (trackRowState) {
      if (identity) rowState.fill(0, 0, count);
      else for (let k = 0; k < count; k++) rowState[resident.rows[k] ?? 0] = 0;
    }
    this.#phase = 3;
    return DONE;
  }

  /** Phase 3: expands matches into dense pair batches (exact matches, class TRUE). */
  #emitPairs(batch: Batch, level: Level): Step {
    const shared = this.shared;
    const resident = shared.resident;
    const count = resident.count;
    const heads = shared.heads;
    const next = level.table?.next ?? null;
    const pairProbe = shared.pairProbe;
    const pairBuild = shared.pairBuild;
    const identity = this.#identity;
    const resRows = resident.rows;
    let n = this.#carry;
    let pk = this.#pk;
    let chain = this.#chain;
    if (level.rangeDue || level.range !== null) {
      const step = this.#emitRanges(batch, level);
      if (step !== null) return step;
    }
    // A semi or anti join is done with a probe row at its first match.
    if (chain !== 0 && this.#settled(pk)) {
      chain = 0;
      pk++;
    }
    const preFilter = shared.preFilter;
    if (
      preFilter !== null &&
      level.table?.multiplicity !== true &&
      (n === 0 || this.#carryPreFiltered)
    ) {
      if (preFilter.alwaysFalse && n === 0) {
        this.#pk = count;
        this.#chain = 0;
        this.#carry = 0;
        this.#carryPreFiltered = false;
        this.#phase = 9;
        return DONE;
      }
      const bCols = level.preFilterCols;
      if (
        (preFilter.buildCols.length === 0 || bCols !== null) &&
        resolvePreFilterProbe(preFilter, batch, shared.preFilterProbe)
      ) {
        const pCols = shared.preFilterProbe;
        const chunkShift = level.store.chunkShift;
        const chunkMask = level.store.chunkMask;
        // Packed chains: each probe row sweeps its candidates' `(build row, operand)` entries in
        // order and keeps the passing pairs without a branch. A NULL probe operand skips its
        // chain; NULL build operands have no entry. They are packed here, in slices, once the
        // linked walk below has scanned enough candidates to have paid for it; a chain the
        // linked walk is inside is finished by the linked walk.
        if (level.csrDue && !level.packChains(shared.slice)) return this.#yieldStep();
        const csr = level.csr;
        const csrTerm = csr === null ? null : csrPreFilterTerm(preFilter);
        const csrProbe = csrTerm === null ? undefined : pCols[csrTerm.leftSlot];
        if (csr !== null && csrTerm !== null && csrProbe !== undefined) {
          const csrRow = csr.rows;
          const csrVal = csr.values;
          const pArr = csrProbe.values;
          let pos = chain === 0 ? -1 : this.#csrPos;
          const wide = pArr instanceof Float64Array && csrVal instanceof Float64Array;
          if (
            (wide || (pArr instanceof Int32Array && csrVal instanceof Int32Array)) &&
            (chain === 0 || (pos >= 0 && pos < csrRow.length && csrRow[pos] === chain - 1))
          ) {
            const probeRows = identity ? null : resRows;
            for (;;) {
              if (wide)
                fillCsr1PB_F64(
                  csrTerm.cmp,
                  pArr,
                  csrProbe.validity,
                  probeRows,
                  heads,
                  csr.start,
                  csrRow,
                  csrVal,
                  pairProbe,
                  pairBuild,
                  pk,
                  pos,
                  n,
                  count,
                );
              else
                fillCsr1PB_I32(
                  csrTerm.cmp,
                  pArr as Int32Array,
                  csrProbe.validity,
                  probeRows,
                  heads,
                  csr.start,
                  csrRow,
                  csrVal as Int32Array,
                  pairProbe,
                  pairBuild,
                  pk,
                  pos,
                  n,
                  count,
                );
              pk = CSR_CURSOR.pk;
              pos = CSR_CURSOR.pos;
              n = CSR_CURSOR.n;
              if (n > 0 || (pk >= count && pos < 0)) break;
              if (shared.slice.due()) {
                this.#pk = pk;
                this.#csrPos = pos;
                this.#chain = pos < 0 ? 0 : (csrRow[pos] ?? 0) + 1;
                this.#carry = 0;
                this.#carryPreFiltered = false;
                return this.#yieldStep();
              }
            }
            chain = pos < 0 ? 0 : (csrRow[pos] ?? 0) + 1;
            this.#pk = pk;
            this.#csrPos = pos;
            this.#chain = chain;
            if (n === 0) {
              this.#carry = 0;
              this.#carryPreFiltered = false;
              this.#phase = 9;
              return DONE;
            }
            const step = this.#pairBatch(batch, level, n, TRUE_CLASS, true);
            if (this.#carry === 0 && pk >= count && chain === 0) {
              this.#phase = 9;
            }
            return step;
          }
        }
        // Fused single-term non-null probe-vs-build chain walk: hoists probe value outside the
        // build chain loop and writes only passing pairs directly into pairProbe/pairBuild.
        if (
          next !== null &&
          identity &&
          preFilter.terms.length === 1 &&
          bCols !== null &&
          preFilter.terms[0]?.leftSide === "probe" &&
          preFilter.terms[0].rightSide === "build"
        ) {
          const t0 = preFilter.terms[0];
          const p0 = pCols[t0.leftSlot];
          const b0 = bCols[t0.rightSlot];
          if (
            p0 !== undefined &&
            b0 !== undefined &&
            p0.validity === null &&
            b0.validities === null
          ) {
            for (;;) {
              if (t0.floating && p0.values instanceof Float64Array) {
                if (b0.single !== null && b0.single instanceof Float64Array) {
                  fillFilteredChain1PB_F64(
                    t0.cmp,
                    p0.values,
                    b0.single,
                    heads,
                    next,
                    pairProbe,
                    pairBuild,
                    pk,
                    chain,
                    n,
                    count,
                  );
                } else if (b0.layout === "f64") {
                  fillFilteredChain1PB_F64Chunks(
                    t0.cmp,
                    p0.values,
                    b0.chunks as readonly Float64Array[],
                    heads,
                    next,
                    pairProbe,
                    pairBuild,
                    pk,
                    chain,
                    n,
                    count,
                    chunkShift,
                    chunkMask,
                  );
                } else {
                  fillFilteredChain1PB(
                    t0.cmp,
                    t0.floating,
                    p0.values,
                    b0.single,
                    b0.chunks,
                    heads,
                    next,
                    pairProbe,
                    pairBuild,
                    pk,
                    chain,
                    n,
                    count,
                    chunkShift,
                    chunkMask,
                  );
                }
              } else {
                fillFilteredChain1PB(
                  t0.cmp,
                  t0.floating,
                  p0.values,
                  b0.single,
                  b0.chunks,
                  heads,
                  next,
                  pairProbe,
                  pairBuild,
                  pk,
                  chain,
                  n,
                  count,
                  chunkShift,
                  chunkMask,
                );
              }
              pk = CHAIN_CURSOR.pk;
              chain = CHAIN_CURSOR.chain;
              n = CHAIN_CURSOR.n;
              if (level.csrPending) level.csrScanned += CHAIN_CURSOR.scanned;
              if (level.rangePending) level.rangeScanned += CHAIN_CURSOR.scanned;
              if (n > 0 || (pk >= count && chain === 0)) break;
              if (level.rangeDue || shared.slice.due()) {
                this.#pk = pk;
                this.#chain = chain;
                this.#carry = 0;
                this.#carryPreFiltered = false;
                return this.#yieldStep();
              }
            }
            this.#pk = pk;
            this.#chain = chain;
            if (n === 0) {
              this.#carry = 0;
              this.#carryPreFiltered = false;
              this.#phase = 9;
              return DONE;
            }
            const step = this.#pairBatch(batch, level, n, TRUE_CLASS, true);
            if (this.#carry === 0 && pk >= count && chain === 0) {
              this.#phase = 9;
            }
            return step;
          }
        }
        let refillIters = 0;
        for (;;) {
          const startN = n;
          if (next === null) {
            if (identity) {
              while (n < BATCH_ROWS && pk < count) {
                const head = heads[pk] ?? 0;
                if (head !== 0) {
                  pairProbe[n] = pk;
                  pairBuild[n] = head - 1;
                  n++;
                }
                pk++;
              }
            } else {
              while (n < BATCH_ROWS && pk < count) {
                const head = heads[pk] ?? 0;
                if (head !== 0) {
                  pairProbe[n] = resRows[pk] ?? 0;
                  pairBuild[n] = head - 1;
                  n++;
                }
                pk++;
              }
            }
            chain = 0;
          } else if (identity) {
            while (chain !== 0 && n < BATCH_ROWS) {
              const bRow = chain - 1;
              pairProbe[n] = pk;
              pairBuild[n] = bRow;
              n++;
              chain = next[bRow] ?? 0;
              if (chain === 0) pk++;
            }
            while (n < BATCH_ROWS && pk < count) {
              let cur = heads[pk] ?? 0;
              if (cur === 0) {
                pk++;
                continue;
              }
              do {
                const bRow = cur - 1;
                pairProbe[n] = pk;
                pairBuild[n] = bRow;
                n++;
                cur = next[bRow] ?? 0;
              } while (cur !== 0 && n < BATCH_ROWS);
              if (cur !== 0) {
                chain = cur;
                break;
              }
              pk++;
            }
          } else {
            while (chain !== 0 && n < BATCH_ROWS) {
              const bRow = chain - 1;
              pairProbe[n] = resRows[pk] ?? 0;
              pairBuild[n] = bRow;
              n++;
              chain = next[bRow] ?? 0;
              if (chain === 0) pk++;
            }
            while (n < BATCH_ROWS && pk < count) {
              let cur = heads[pk] ?? 0;
              if (cur === 0) {
                pk++;
                continue;
              }
              const probeRow = resRows[pk] ?? 0;
              do {
                const bRow = cur - 1;
                pairProbe[n] = probeRow;
                pairBuild[n] = bRow;
                n++;
                cur = next[bRow] ?? 0;
              } while (cur !== 0 && n < BATCH_ROWS);
              if (cur !== 0) {
                chain = cur;
                break;
              }
              pk++;
            }
          }
          if (n > startN) {
            if (level.csrPending) level.csrScanned += n - startN;
            if (level.rangePending) level.rangeScanned += n - startN;
            n = filterPairsPre(
              preFilter,
              pCols,
              bCols,
              pairProbe,
              pairBuild,
              startN,
              n,
              chunkShift,
              chunkMask,
            );
          }
          if (n >= BATCH_ROWS || (pk >= count && chain === 0)) break;
          if (level.rangeDue || ((++refillIters & 15) === 0 && shared.slice.due())) {
            if (n > 0) break;
            this.#pk = pk;
            this.#chain = chain;
            this.#carry = 0;
            this.#carryPreFiltered = false;
            return this.#yieldStep();
          }
        }
        this.#pk = pk;
        this.#chain = chain;
        if (n === 0) {
          this.#carry = 0;
          this.#carryPreFiltered = false;
          this.#phase = 9;
          return DONE;
        }
        const step = this.#pairBatch(batch, level, n, TRUE_CLASS, true);
        if (this.#carry === 0 && pk >= count && chain === 0) {
          this.#phase = 9;
        }
        return step;
      }
    }
    if (level.table?.multiplicity === true) {
      // Fused branchless path for key-only inner joins with one non-null flat f64/i32/safe-int64
      // probe column and no residual (e.g. join_fact_fact_int): bypasses pairProbe entirely.
      if (
        n === 0 &&
        identity &&
        shared.kind === "inner" &&
        !shared.smallOutputs &&
        shared.spec.residual === null &&
        shared.gatherColumns.length === 0 &&
        shared.probeGatherColumns.length === 1
      ) {
        const pColIdx = shared.probeGatherColumns[0] ?? 0;
        const src = batch.columns[pColIdx];
        if (
          src?.form === "flat" &&
          (src.validity === null || isAllValid(src.validity, batch.length)) &&
          (src.data.layout === "f64" || src.data.layout === "i32")
        ) {
          const probeOut = shared.probeOut;
          if (probeOut.chunkCount === 0) probeOut.vectors();
          const dst = probeOut.chunk(0, 0);
          if (dst.data.layout === src.data.layout) {
            if (src.data.layout === "f64" && dst.data.layout === "f64") {
              const s = src.data.values;
              const d = dst.data.values;
              if (chain > 0) {
                const v = s[pk] ?? 0;
                const take = Math.min(chain, BATCH_ROWS);
                for (let i = 0; i < take; i++) d[i] = v;
                n = take;
                chain -= take;
                if (chain === 0) pk++;
              }
              while (pk < count && n < BATCH_ROWS) {
                const reps = heads[pk] ?? 0;
                if (reps <= 1) {
                  d[n] = s[pk] ?? 0;
                  n += reps;
                  pk++;
                } else {
                  const v = s[pk] ?? 0;
                  const left = BATCH_ROWS - n;
                  if (reps <= left) {
                    const end = n + reps;
                    while (n < end) d[n++] = v;
                    pk++;
                  } else {
                    while (n < BATCH_ROWS) d[n++] = v;
                    chain = reps - left;
                  }
                }
              }
            } else if (src.data.layout === "i32" && dst.data.layout === "i32") {
              const s = src.data.values;
              const d = dst.data.values;
              if (chain > 0) {
                const v = s[pk] ?? 0;
                const take = Math.min(chain, BATCH_ROWS);
                for (let i = 0; i < take; i++) d[i] = v;
                n = take;
                chain -= take;
                if (chain === 0) pk++;
              }
              while (pk < count && n < BATCH_ROWS) {
                const reps = heads[pk] ?? 0;
                if (reps <= 1) {
                  d[n] = s[pk] ?? 0;
                  n += reps;
                  pk++;
                } else {
                  const v = s[pk] ?? 0;
                  const left = BATCH_ROWS - n;
                  if (reps <= left) {
                    const end = n + reps;
                    while (n < end) d[n++] = v;
                    pk++;
                  } else {
                    while (n < BATCH_ROWS) d[n++] = v;
                    chain = reps - left;
                  }
                }
              }
            }
            this.#pk = pk;
            this.#chain = chain;
            if (n === 0) {
              this.#phase = 9;
              return DONE;
            }
            dst.length = n;
            dst.validity = null;
            probeOut.rows = n;
            const probeWidth = shared.spec.probeTypes.length;
            const buildWidth = shared.buildColumns.length;
            const outCols = shared.outColumns;
            for (let c = 0; c < probeWidth; c++) {
              if (c === pColIdx) {
                outCols[c] = dst;
              } else {
                const nulls = shared.probeNulls[c];
                if (nulls === undefined) throw new RangeError("Unused probe column out of range");
                outCols[c] = withLength(nulls, n);
              }
            }
            for (let c = 0; c < buildWidth; c++) {
              if (shared.unused.has(c)) {
                const nulls = shared.buildNulls[c];
                if (nulls === undefined) throw new RangeError("Unused build column out of range");
                outCols[probeWidth + c] = withLength(nulls, n);
              } else {
                const p = shared.reuse[c] ?? -1;
                outCols[probeWidth + c] = columnOf(outCols, p);
              }
            }
            if (pk >= count && chain === 0) this.#phase = 9;
            return shared.emit({ length: n, columns: outCols, selection: null });
          }
        }
      }
      if (identity) {
        if (chain > 0 && n < BATCH_ROWS) {
          const take = Math.min(chain, BATCH_ROWS - n);
          const end = n + take;
          while (n < end) pairProbe[n++] = pk;
          chain -= take;
          if (chain === 0) pk++;
        }
        while (n < BATCH_ROWS && pk < count) {
          const reps = heads[pk] ?? 0;
          if (reps <= 1) {
            pairProbe[n] = pk;
            n += reps;
            pk++;
          } else {
            const left = BATCH_ROWS - n;
            if (reps <= left) {
              const end = n + reps;
              while (n < end) pairProbe[n++] = pk;
              pk++;
            } else {
              while (n < BATCH_ROWS) pairProbe[n++] = pk;
              chain = reps - left;
            }
          }
        }
      } else {
        if (chain > 0 && n < BATCH_ROWS) {
          const probeRow = resRows[pk] ?? 0;
          const take = Math.min(chain, BATCH_ROWS - n);
          const end = n + take;
          while (n < end) pairProbe[n++] = probeRow;
          chain -= take;
          if (chain === 0) pk++;
        }
        while (n < BATCH_ROWS && pk < count) {
          const reps = heads[pk] ?? 0;
          if (reps <= 1) {
            pairProbe[n] = resRows[pk] ?? 0;
            n += reps;
            pk++;
          } else {
            const probeRow = resRows[pk] ?? 0;
            const left = BATCH_ROWS - n;
            if (reps <= left) {
              const end = n + reps;
              while (n < end) pairProbe[n++] = probeRow;
              pk++;
            } else {
              while (n < BATCH_ROWS) pairProbe[n++] = probeRow;
              chain = reps - left;
            }
          }
        }
      }
    } else if (next === null) {
      if (identity) {
        while (n < BATCH_ROWS && pk < count) {
          const head = heads[pk] ?? 0;
          if (head !== 0) {
            pairProbe[n] = pk;
            pairBuild[n] = head - 1;
            n++;
          }
          pk++;
        }
      } else {
        while (n < BATCH_ROWS && pk < count) {
          const head = heads[pk] ?? 0;
          if (head !== 0) {
            pairProbe[n] = resRows[pk] ?? 0;
            pairBuild[n] = head - 1;
            n++;
          }
          pk++;
        }
      }
      chain = 0;
    } else if (identity) {
      // Fused chain-walk + gather for inner non-unique joins with no residual: bypasses pairProbe
      // and pairBuild, hoisting the probe value/code outside the inner chain loop and sharing
      // chunk lookup across build columns (e.g. S_m2m, S_fact_fact, S_q10).
      if (
        n === 0 &&
        (shared.kind === "inner" || shared.kind === "left") &&
        shared.spec.residual === null &&
        level.matched === null &&
        (shared.kind === "left" || !shared.trackRowState) &&
        level.allBuildFast &&
        level.level === 0 &&
        level.parts === null &&
        (batch.length > 1 || level.store.rows > 1) &&
        (shared.probeGatherColumns.length === 1 ||
          (shared.probeGatherColumns.length === 2 && shared.gatherColumns.length === 1)) &&
        (shared.gatherColumns.length === 1 || shared.gatherColumns.length === 2)
      ) {
        const fusedStep = this.#emitChainedFast(batch, level, heads, next, count);
        if (fusedStep !== null) return fusedStep;
      }
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      while (chain !== 0 && n < BATCH_ROWS) {
        const bRow = chain - 1;
        pairProbe[n] = pk;
        pairBuild[n] = bRow;
        n++;
        chain = next[bRow] as number;
        if (chain === 0) pk++;
      }
      while (n < BATCH_ROWS && pk < count) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        do {
          const bRow = cur - 1;
          pairProbe[n] = pk;
          pairBuild[n] = bRow;
          n++;
          cur = next[bRow] as number;
        } while (cur !== 0 && n < BATCH_ROWS);
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    } else {
      while (chain !== 0 && n < BATCH_ROWS) {
        const bRow = chain - 1;
        pairProbe[n] = resRows[pk] ?? 0;
        pairBuild[n] = bRow;
        n++;
        chain = next[bRow] ?? 0;
        if (chain === 0) pk++;
      }
      while (n < BATCH_ROWS && pk < count) {
        let cur = heads[pk] ?? 0;
        if (cur === 0) {
          pk++;
          continue;
        }
        const probeRow = resRows[pk] ?? 0;
        do {
          const bRow = cur - 1;
          pairProbe[n] = probeRow;
          pairBuild[n] = bRow;
          n++;
          cur = next[bRow] ?? 0;
        } while (cur !== 0 && n < BATCH_ROWS);
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
    }
    if (level.rangePending) level.rangeScanned += n - this.#carry;
    this.#pk = pk;
    this.#chain = chain;
    if (n === 0) {
      this.#phase = shared.kind === "mark" ? 4 : 5;
      return DONE;
    }
    const step = this.#pairBatch(batch, level, n, TRUE_CLASS);
    if (this.#carry === 0 && pk >= count && chain === 0) {
      this.#phase =
        shared.kind === "mark" ? 4 : shared.kind === "inner" || shared.kind === "right" ? 9 : 5;
    }
    return step;
  }

  /** A semi or anti join whose probe key `pk` has already matched. */
  #settled(pk: number): boolean {
    const { kind, resident, rowState } = this.shared;
    if (kind !== "semi" && kind !== "anti") return false;
    return rowState[this.#identity ? pk : (resident.rows[pk] ?? 0)] === TRUE_CLASS;
  }

  /**
   * Phase 3 over the level's range index: each probe key's pairs are its run of the sorted build
   * rows (join-range.ts), or its groups in the arms of an either-or index (join-either.ts), after
   * the rest of a chain the linked walk had begun. Null when the index cannot serve this batch:
   * the linked walk goes on.
   */
  #emitRanges(batch: Batch, level: Level): Step | null {
    const shared = this.shared;
    const { resident, pairProbe, pairBuild } = shared;
    const count = resident.count;
    if (level.range === null && !level.buildRange(shared.slice)) return this.#yieldStep();
    const index = level.range;
    const next = level.table?.next ?? null;
    if (index === null || next === null) return null;
    if (!this.#rangeLocated) {
      // A lazy subquery an operand needs is resolved by the residual; try again after it.
      if (this.#rangeFailed === this.#resolvedInitSlots.size) return null;
      try {
        const selection = this.#identity ? null : resident;
        if (index instanceof EitherIndex) {
          index.locate(batch, selection, count);
          this.#rangeExact = false;
        } else this.#rangeExact = index.locate(batch, selection, shared.heads, this.#pk, count);
      } catch {
        this.#rangeFailed = this.#resolvedInitSlots.size;
        return null;
      }
      this.#rangeLocated = true;
    }
    let n = this.#carry;
    let exact = this.#rangeExact && (n === 0 || this.#carryPreFiltered);
    let pk = this.#pk;
    let chain = this.#chain;
    let pos = this.#rangePos;
    if (chain !== 0) {
      if (this.#settled(pk)) chain = 0;
      else {
        const row = this.#identity ? pk : (resident.rows[pk] ?? 0);
        exact = false;
        while (chain !== 0 && n < BATCH_ROWS) {
          pairProbe[n] = row;
          pairBuild[n] = chain - 1;
          n++;
          chain = next[chain - 1] ?? 0;
        }
      }
      if (chain === 0) pk++;
    }
    if (index instanceof EitherIndex) {
      if (chain === 0) {
        n = this.#offerPairs(index, pk, n, count);
        pk = this.#either.pk;
        if (n === 0 && pk < count) {
          this.#pk = pk;
          this.#chain = 0;
          return this.#yieldStep();
        }
      }
    } else if (chain === 0) {
      const { from, to } = index;
      const existence = shared.kind === "semi" || shared.kind === "anti";
      if (pos >= 0 && this.#settled(pk)) {
        pos = -1;
        pk++;
      }
      while (pk < count && n < BATCH_ROWS) {
        const start = from[pk] ?? 0;
        const begin = pos >= 0 ? pos : start;
        const all = to[pk] ?? 0;
        const end = existence && this.#rangeExact ? Math.min(all, begin + 1) : all;
        const taken = Math.min(end - begin, BATCH_ROWS - n);
        if (taken > 0) {
          const row = this.#identity ? pk : (resident.rows[pk] ?? 0);
          const run = (this.#rangeRun = (pos >= 0 ? this.#rangeRun : null) ?? index.run(pk));
          const at = run.at + begin - start;
          if (taken > 16) {
            pairProbe.fill(row, n, n + taken);
            pairBuild.set(run.rows.subarray(at, at + taken), n);
          } else
            for (let i = 0; i < taken; i++) {
              pairProbe[n + i] = row;
              pairBuild[n + i] = run.rows[at + i] ?? 0;
            }
          n += taken;
          if (begin + taken < end) {
            pos = begin + taken;
            break;
          }
        }
        pos = -1;
        pk++;
      }
    }
    this.#pk = pk;
    this.#chain = chain;
    this.#rangePos = pos;
    if (n === 0) {
      this.#phase = 5;
      return DONE;
    }
    const step = this.#pairBatch(batch, level, n, TRUE_CLASS, exact);
    if (this.#carry === 0 && pk >= count && chain === 0)
      this.#phase = shared.kind === "inner" || shared.kind === "right" ? 9 : 5;
    return step;
  }

  /**
   * Adds the candidates an either-or index has for probe keys from `pk` on to the pair batch, from
   * `n` on, until it is full or the slice is due. The cursor's `pk` says where to go on.
   */
  #offerPairs(index: EitherIndex, pk: number, n: number, count: number): number {
    const { resident, pairProbe, pairBuild, heads, slice } = this.shared;
    const arms = index.either.arms.length;
    const at = this.#either;
    if (at.pk !== pk) {
      at.pk = pk;
      at.arm = 0;
      at.pos = -1;
    } else if (this.#settled(pk)) at.arm = arms;
    at.looked = 0;
    while (at.pk < count && n < BATCH_ROWS) {
      if (at.looked >= CSR_SCAN_BUDGET) {
        if (slice.due()) break;
        at.looked = 0;
      }
      const from = n;
      n = index.offer(at, heads[at.pk] ?? 0, pairBuild, n, BATCH_ROWS, CSR_SCAN_BUDGET);
      pairProbe.fill(this.#identity ? at.pk : (resident.rows[at.pk] ?? 0), from, n);
      if (at.arm < arms) continue;
      at.pk++;
      at.arm = 0;
      at.pos = -1;
    }
    return n;
  }

  /**
   * Marks each row that has a chain as matched, for a left join. `#emitChainedFast` can take over
   * in the middle of a batch, once the output stores are full-sized, and does not see single rows.
   */
  #markChained(heads: Int32Array, count: number): void {
    if (this.shared.kind !== "left" || this.#chainedMarked) return;
    this.#chainedMarked = true;
    const state = this.shared.rowState;
    for (let k = 0; k < count; k++) if ((heads[k] ?? 0) !== 0) state[k] = TRUE_CLASS;
  }

  /**
   * Fused chain-walk + gather for inner non-unique joins with 1 probe gather column and 1–2 fast
   * fixed-width build columns (no residual, level 0, identity selection). Writes directly into
   * already-charged output chunks / ProbeTextDict codes without populating pairProbe or pairBuild.
   * Returns null to fall back to the general pair-gather path.
   */
  #emitChainedFast(
    batch: Batch,
    level: Level,
    heads: Int32Array,
    next: Int32Array,
    count: number,
  ): Step | null {
    const shared = this.shared;
    const pLen = shared.probeGatherColumns.length;
    const pColIdx = shared.probeGatherColumns[0] ?? 0;
    const pSrc = batch.columns[pColIdx];
    if (pSrc === undefined) return null;
    const gLen = shared.gatherColumns.length;
    const bFast0 = level.buildFast[0];
    if (bFast0 === null || bFast0 === undefined || level.buildDicts[0] !== null) return null;
    const bFast1 = gLen === 2 ? (level.buildFast[1] ?? null) : null;
    if (gLen === 2 && (bFast1 === null || level.buildDicts[1] !== null)) return null;

    if (pLen === 2) {
      if (gLen !== 1 || bFast0.layout !== "f64") return null;
      const pColIdx1 = shared.probeGatherColumns[1] ?? 0;
      const pSrc1 = batch.columns[pColIdx1];
      if (pSrc1 === undefined) return null;
      const v0 =
        pSrc.form !== "constant" &&
        (pSrc.validity === null || isAllValid(pSrc.validity, batch.length));
      const v1 =
        pSrc1.form !== "constant" &&
        (pSrc1.validity === null || isAllValid(pSrc1.validity, batch.length));
      if (!v0 || !v1) return null;
      let i32Slot: number;
      let dictSlot: number;
      if (pSrc.form === "flat" && pSrc.data.layout === "i32" && pSrc1.form === "dictionary") {
        i32Slot = 0;
        dictSlot = 1;
      } else if (
        pSrc1.form === "flat" &&
        pSrc1.data.layout === "i32" &&
        pSrc.form === "dictionary"
      ) {
        i32Slot = 1;
        dictSlot = 0;
      } else {
        return null;
      }
      const pDict = shared.probeDicts[dictSlot] ?? null;
      const outCodes = pDict?.ensureOutCodes() ?? null;
      if (outCodes === null) return null;
      const buildOut = shared.buildPart;
      if (buildOut.chunkCount === 0) buildOut.vectors();
      const bDst0 = buildOut.chunk(0, 0);
      if (bDst0.data.layout !== "f64") return null;
      const probeOut = shared.probeOut;
      if (probeOut.chunkCount === 0) probeOut.vectors();
      const pDstI32 = probeOut.chunk(i32Slot, 0);
      if (pDstI32.data.layout !== "i32") return null;
      const i32Src = (i32Slot === 0 ? pSrc : pSrc1) as FlatVector;
      const dictSrc = (dictSlot === 0 ? pSrc : pSrc1) as Extract<Vector, { form: "dictionary" }>;
      if (i32Src.data.layout !== "i32") return null;

      CHAIN_CURSOR.pk = this.#pk;
      CHAIN_CURSOR.chain = this.#chain;
      CHAIN_CURSOR.n = 0;
      const single0 = bFast0.single as Float64Array | null;
      if (single0 !== null) {
        chainGatherI32DictF64Single(
          heads,
          next,
          count,
          i32Src.data.values,
          pDstI32.data.values,
          dictSrc.codes,
          outCodes,
          single0,
          bDst0.data.values,
        );
      } else {
        chainGatherI32DictF64Chunks(
          heads,
          next,
          count,
          i32Src.data.values,
          pDstI32.data.values,
          dictSrc.codes,
          outCodes,
          bFast0.chunks as readonly Float64Array[],
          bDst0.data.values,
          level.store.chunkShift,
          level.store.chunkMask,
        );
      }
      const pk = CHAIN_CURSOR.pk;
      const chain = CHAIN_CURSOR.chain;
      const n = CHAIN_CURSOR.n;
      this.#markChained(heads, count);
      this.#pk = pk;
      this.#chain = chain;
      if (n === 0) {
        this.#phase = shared.kind === "left" ? 5 : 9;
        return DONE;
      }
      pDstI32.length = n;
      pDstI32.validity = null;
      probeOut.rows = n;
      bDst0.length = n;
      bDst0.validity = null;
      buildOut.rows = n;
      const dictVec: Vector = {
        form: "dictionary",
        type: dictSrc.type,
        length: n,
        validity: null,
        codes: outCodes,
        dictionary: dictSrc.dictionary,
        dictionaryId: dictSrc.dictionaryId,
      };
      const probeWidth = shared.spec.probeTypes.length;
      const buildWidth = shared.buildColumns.length;
      const outCols = shared.outColumns;
      for (let c = 0; c < probeWidth; c++) {
        if (c === pColIdx) {
          outCols[c] = i32Slot === 0 ? pDstI32 : dictVec;
        } else if (c === pColIdx1) {
          outCols[c] = i32Slot === 1 ? pDstI32 : dictVec;
        } else {
          const nulls = shared.probeNulls[c];
          if (nulls === undefined) throw new RangeError("Unused probe column out of range");
          outCols[c] = withLength(nulls, n);
        }
      }
      for (let c = 0; c < buildWidth; c++) {
        if (shared.unused.has(c)) {
          const nulls = shared.buildNulls[c];
          if (nulls === undefined) throw new RangeError("Unused build column out of range");
          outCols[probeWidth + c] = withLength(nulls, n);
          continue;
        }
        const p = shared.reuse[c] ?? -1;
        if (p >= 0) {
          outCols[probeWidth + c] = columnOf(outCols, p);
          continue;
        }
        outCols[probeWidth + c] = bDst0;
      }
      if (pk >= count && chain === 0) this.#phase = shared.kind === "left" ? 5 : 9;
      return shared.emit({ length: n, columns: outCols, selection: null });
    }

    const pValid =
      pSrc.form !== "constant" &&
      (pSrc.validity === null || isAllValid(pSrc.validity, batch.length));
    const isDictProbe = pSrc.form === "dictionary" && pValid;
    const isFlatI32Probe = pSrc.form === "flat" && pValid && pSrc.data.layout === "i32";
    const isFlatF64Probe = pSrc.form === "flat" && pValid && pSrc.data.layout === "f64";
    if (!isDictProbe && !isFlatI32Probe && !isFlatF64Probe) return null;

    const pDict = isDictProbe ? (shared.probeDicts[0] ?? null) : null;
    const outCodes = isDictProbe ? (pDict?.ensureOutCodes() ?? null) : null;
    if (isDictProbe && outCodes === null) return null;

    const buildOut = shared.buildPart;
    if (buildOut.chunkCount === 0) buildOut.vectors();
    const bDst0 = buildOut.chunk(0, 0);
    if (bFast0.layout !== bDst0.data.layout) return null;
    const bDst1 = gLen === 2 ? buildOut.chunk(1, 0) : null;
    if (gLen === 2 && (bDst1 === null || bFast1?.layout !== bDst1.data.layout)) return null;

    const chunkShift = level.store.chunkShift;
    const chunkMask = level.store.chunkMask;
    CHAIN_CURSOR.pk = this.#pk;
    CHAIN_CURSOR.chain = this.#chain;
    CHAIN_CURSOR.n = 0;

    let probeVec: Vector;
    if (gLen === 1 && isFlatI32Probe && bFast0.layout === "i32" && bDst0.data.layout === "i32") {
      const probeOut = shared.probeOut;
      if (probeOut.chunkCount === 0) probeOut.vectors();
      const pDst = probeOut.chunk(0, 0);
      if (pDst.data.layout !== "i32") return null;
      const single0 = bFast0.single as Int32Array | null;
      if (single0 !== null) {
        chainGather1I32Single(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          single0,
          bDst0.data.values,
        );
      } else {
        chainGather1I32Chunks(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          bFast0.chunks as readonly Int32Array[],
          bDst0.data.values,
          chunkShift,
          chunkMask,
        );
      }
      const n = CHAIN_CURSOR.n;
      pDst.length = n;
      pDst.validity = null;
      probeOut.rows = n;
      probeVec = pDst;
    } else if (
      gLen === 1 &&
      isDictProbe &&
      outCodes !== null &&
      bFast0.layout === "i32" &&
      bDst0.data.layout === "i32"
    ) {
      const single0 = bFast0.single as Int32Array | null;
      if (single0 !== null) {
        chainGather1I32Single(heads, next, count, pSrc.codes, outCodes, single0, bDst0.data.values);
      } else {
        chainGather1I32Chunks(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          bFast0.chunks as readonly Int32Array[],
          bDst0.data.values,
          chunkShift,
          chunkMask,
        );
      }
      probeVec = {
        form: "dictionary",
        type: pSrc.type,
        length: CHAIN_CURSOR.n,
        validity: null,
        codes: outCodes,
        dictionary: pSrc.dictionary,
        dictionaryId: pSrc.dictionaryId,
      };
    } else if (
      gLen === 2 &&
      isDictProbe &&
      outCodes !== null &&
      bFast0.layout === "i32" &&
      bDst0.data.layout === "i32" &&
      bFast1 !== null &&
      bFast1.layout === "f64" &&
      bDst1 !== null &&
      bDst1.data.layout === "f64"
    ) {
      const single0 = bFast0.single as Int32Array | null;
      const single1 = bFast1.single as Float64Array | null;
      if (single0 !== null && single1 !== null) {
        chainGatherDictI32F64Single(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          single0,
          single1,
          bDst0.data.values,
          bDst1.data.values,
        );
      } else {
        chainGatherDictI32F64Chunks(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          bFast0.chunks as readonly Int32Array[],
          bFast1.chunks as readonly Float64Array[],
          bDst0.data.values,
          bDst1.data.values,
          chunkShift,
          chunkMask,
        );
      }
      probeVec = {
        form: "dictionary",
        type: pSrc.type,
        length: CHAIN_CURSOR.n,
        validity: null,
        codes: outCodes,
        dictionary: pSrc.dictionary,
        dictionaryId: pSrc.dictionaryId,
      };
    } else if (
      gLen === 1 &&
      isFlatF64Probe &&
      bFast0.layout === "f64" &&
      bDst0.data.layout === "f64"
    ) {
      const probeOut = shared.probeOut;
      if (probeOut.chunkCount === 0) probeOut.vectors();
      const pDst = probeOut.chunk(0, 0);
      if (pDst.data.layout !== "f64") return null;
      const single0 = bFast0.single as Float64Array | null;
      if (single0 !== null) {
        chainGather1F64Single(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          single0,
          bDst0.data.values,
        );
      } else {
        chainGather1F64Chunks(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          bFast0.chunks as readonly Float64Array[],
          bDst0.data.values,
          chunkShift,
          chunkMask,
        );
      }
      const n = CHAIN_CURSOR.n;
      pDst.length = n;
      pDst.validity = null;
      probeOut.rows = n;
      probeVec = pDst;
    } else if (
      gLen === 1 &&
      isFlatI32Probe &&
      bFast0.layout === "f64" &&
      bDst0.data.layout === "f64"
    ) {
      const probeOut = shared.probeOut;
      if (probeOut.chunkCount === 0) probeOut.vectors();
      const pDst = probeOut.chunk(0, 0);
      if (pDst.data.layout !== "i32") return null;
      const single0 = bFast0.single as Float64Array | null;
      if (single0 !== null) {
        chainGatherDictF64Single(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          single0,
          bDst0.data.values,
        );
      } else {
        chainGatherDictF64Chunks(
          heads,
          next,
          count,
          pSrc.data.values,
          pDst.data.values,
          bFast0.chunks as readonly Float64Array[],
          bDst0.data.values,
          chunkShift,
          chunkMask,
        );
      }
      const n = CHAIN_CURSOR.n;
      pDst.length = n;
      pDst.validity = null;
      probeOut.rows = n;
      probeVec = pDst;
    } else if (
      gLen === 1 &&
      isDictProbe &&
      outCodes !== null &&
      bFast0.layout === "f64" &&
      bDst0.data.layout === "f64"
    ) {
      const single0 = bFast0.single as Float64Array | null;
      if (single0 !== null) {
        chainGatherDictF64Single(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          single0,
          bDst0.data.values,
        );
      } else {
        chainGatherDictF64Chunks(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          bFast0.chunks as readonly Float64Array[],
          bDst0.data.values,
          chunkShift,
          chunkMask,
        );
      }
      probeVec = {
        form: "dictionary",
        type: pSrc.type,
        length: CHAIN_CURSOR.n,
        validity: null,
        codes: outCodes,
        dictionary: pSrc.dictionary,
        dictionaryId: pSrc.dictionaryId,
      };
    } else if (
      gLen === 2 &&
      isDictProbe &&
      outCodes !== null &&
      bFast0.layout === "f64" &&
      bDst0.data.layout === "f64" &&
      bFast1 !== null &&
      bFast1.layout === "f64" &&
      bDst1 !== null &&
      bDst1.data.layout === "f64"
    ) {
      const single0 = bFast0.single as Float64Array | null;
      const single1 = bFast1.single as Float64Array | null;
      if (single0 !== null && single1 !== null) {
        chainGatherDictF64F64Single(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          single0,
          single1,
          bDst0.data.values,
          bDst1.data.values,
        );
      } else {
        chainGatherDictF64F64Chunks(
          heads,
          next,
          count,
          pSrc.codes,
          outCodes,
          bFast0.chunks as readonly Float64Array[],
          bFast1.chunks as readonly Float64Array[],
          bDst0.data.values,
          bDst1.data.values,
          chunkShift,
          chunkMask,
        );
      }
      probeVec = {
        form: "dictionary",
        type: pSrc.type,
        length: CHAIN_CURSOR.n,
        validity: null,
        codes: outCodes,
        dictionary: pSrc.dictionary,
        dictionaryId: pSrc.dictionaryId,
      };
    } else {
      return null;
    }

    const pk = CHAIN_CURSOR.pk;
    const chain = CHAIN_CURSOR.chain;
    const n = CHAIN_CURSOR.n;
    this.#markChained(heads, count);
    this.#pk = pk;
    this.#chain = chain;
    if (n === 0) {
      this.#phase = shared.kind === "left" ? 5 : 9;
      return DONE;
    }
    bDst0.length = n;
    bDst0.validity = null;
    if (bDst1 !== null) {
      bDst1.length = n;
      bDst1.validity = null;
    }
    buildOut.rows = n;

    const probeWidth = shared.spec.probeTypes.length;
    const buildWidth = shared.buildColumns.length;
    const outCols = shared.outColumns;
    for (let c = 0; c < probeWidth; c++) {
      if (c === pColIdx) {
        outCols[c] = probeVec;
      } else {
        const nulls = shared.probeNulls[c];
        if (nulls === undefined) throw new RangeError("Unused probe column out of range");
        outCols[c] = withLength(nulls, n);
      }
    }
    let gIdx = 0;
    for (let c = 0; c < buildWidth; c++) {
      if (shared.unused.has(c)) {
        const nulls = shared.buildNulls[c];
        if (nulls === undefined) throw new RangeError("Unused build column out of range");
        outCols[probeWidth + c] = withLength(nulls, n);
        continue;
      }
      const p = shared.reuse[c] ?? -1;
      if (p >= 0) {
        outCols[probeWidth + c] = columnOf(outCols, p);
        continue;
      }
      outCols[probeWidth + c] = gIdx === 0 ? bDst0 : (bDst1 ?? bDst0);
      gIdx++;
    }
    if (pk >= count && chain === 0) this.#phase = shared.kind === "left" ? 5 : 9;
    return shared.emit({ length: n, columns: outCols, selection: null });
  }

  /**
   * Gathers `n` pairs, applies the residual, and emits them (inner/outer kinds) or folds them
   * into per-row state. A byte-bounded output may take fewer: the rest are carried.
   *
   * When not one pair fits, it asks for its room (`RowStep`) and is called again for that pair.
   */
  #pairBatch(batch: Batch, level: Level, n: number, cls: number, skipResidual = false): Step {
    const step = this.#pairStep;
    if (step === null) return this.#gatherPairs(batch, level, n, cls, skipResidual, false);
    if (!step.held) return this.#gatherPairs(batch, level, n, cls, skipResidual, false);
    try {
      return this.#gatherPairs(batch, level, n, cls, skipResidual, true);
    } finally {
      // Not when the pair asked again: its new room is not held yet.
      if (this.#pairStep?.held) this.#pairStep.end();
    }
  }

  /** Asks for one pair's room. Probe rows staged for spilled partitions are written first if they fill it. */
  async #askPair(level: Level, bytes: number): Promise<void> {
    if (this.shared.pool.room < bytes) await level.writeStaging("probe");
    await (this.#pairStep ??= new RowStep(this.shared.io, "join", "one pair of rows")).ask(bytes);
  }

  /** `#pairBatch`; `held`: the room of one pair is held, and that pair is taken alone. */
  #gatherPairs(
    batch: Batch,
    level: Level,
    n: number,
    cls: number,
    skipResidual: boolean,
    held: boolean,
  ): Step {
    const shared = this.shared;
    const kind = shared.kind;
    const probeOut = shared.probeOut;
    const buildOut = shared.buildPart;
    if (shared.smallOutputs && !held && n > probeOut.chunkRows && shared.growOutputs())
      level.outputsGrew();
    // One physical probe row already has the required dense layout; keep its page borrowed
    // through emission instead of holding a second copy of an oversized value.
    const borrowProbe = n === 1 && batch.length === 1 && shared.pairProbe[0] === 0;
    const borrowBuild =
      shared.gatherColumns.length > 0 &&
      n === 1 &&
      level.store.rows === 1 &&
      shared.pairBuild[0] === 0;

    // Fast pair gather: bypass ColumnStore.append / appendFrom when all gathered probe columns
    // are non-null flat fixed-width (or text handled by ProbeTextDict) and all gathered build
    // columns are handled by BuildFastCol or BuildTextDict.
    if (
      !borrowProbe &&
      !borrowBuild &&
      level.allBuildFast &&
      canFastGatherProbe(
        batch.columns,
        batch.length,
        shared,
        level.level === 0 && level.parts === null,
      )
    ) {
      const probeGather = shared.probeGatherColumns;
      const pLen = probeGather.length;
      if (pLen > 0 && probeOut.chunkCount === 0) probeOut.vectors();
      const pCols = shared.probeOutColumns;
      let probeOk = true;
      for (let j = 0; j < pLen; j++) {
        const c = probeGather[j] ?? 0;
        const src = columnOf(batch.columns, c);
        const dict = shared.probeDicts[j];
        if (dict !== null && dict !== undefined) {
          const dVec = dict.gatherPairs(src, shared.pairProbe, n);
          if (dVec === null) {
            probeOk = false;
            break;
          }
          pCols[c] = dVec;
        }
      }
      if (probeOk) {
        const pairProbe = shared.pairProbe;
        const pairBuild = shared.pairBuild;
        for (let j = 0; j < pLen; j++) {
          const c = probeGather[j] ?? 0;
          if (shared.probeDicts[j] !== null) continue;
          const src = columnOf(batch.columns, c) as FlatVector;
          let aliased = false;
          for (let prev = 0; prev < j; prev++) {
            const pc = probeGather[prev] ?? 0;
            if (shared.probeDicts[prev] === null && batch.columns[pc] === src) {
              pCols[c] = columnOf(pCols, pc);
              aliased = true;
              break;
            }
          }
          if (aliased) continue;
          const dst = probeOut.chunk(j, 0);
          gatherFlatFast(src, dst, pairProbe, n);
          pCols[c] = dst;
        }
        if (pLen > 0) probeOut.rows = n;
        for (let c = 0; c < shared.spec.probeTypes.length; c++) {
          if (shared.unusedProbe.has(c)) {
            const nulls = shared.probeNulls[c];
            if (nulls === undefined) throw new RangeError("Unused probe column out of range");
            pCols[c] = withLength(nulls, n);
          }
        }
        const probeWidth = shared.spec.probeTypes.length;
        const buildWidth = shared.buildColumns.length;
        const outCols = shared.outColumns;
        for (let c = 0; c < probeWidth; c++) outCols[c] = columnOf(pCols, c);
        const gatherLen = shared.gatherColumns.length;
        if (gatherLen > 0 && buildOut.chunkCount === 0) buildOut.vectors();
        const chunkShift = level.store.chunkShift;
        const chunkMask = level.store.chunkMask;
        let fusedPair: readonly FlatVector[] | null = null;
        if (
          gatherLen === 2 &&
          level.buildDicts[0] === null &&
          level.buildDicts[1] === null &&
          level.buildFast[0]?.layout === "i32" &&
          level.buildFast[1]?.layout === "f64"
        ) {
          const fast0 = level.buildFast[0];
          const fast1 = level.buildFast[1];
          const dst0 = buildOut.chunk(0, 0);
          const dst1 = buildOut.chunk(1, 0);
          if (dst0.data.layout === "i32" && dst1.data.layout === "f64") {
            gatherBuildFastPair2I32F64(
              fast0,
              fast1,
              dst0,
              dst1,
              pairBuild,
              n,
              chunkShift,
              chunkMask,
            );
            fusedPair = [dst0, dst1];
          }
        }
        let gIdx = 0;
        for (let c = 0; c < buildWidth; c++) {
          if (shared.unused.has(c)) {
            const nulls = shared.buildNulls[c];
            if (nulls === undefined) throw new RangeError("Unused build column out of range");
            outCols[probeWidth + c] = withLength(nulls, n);
            continue;
          }
          const p = shared.reuse[c] ?? -1;
          if (p >= 0) {
            outCols[probeWidth + c] = columnOf(pCols, p);
            continue;
          }
          if (fusedPair !== null) {
            // Not `buildOut.chunk`: it would set the length back to the previous batch's rows.
            outCols[probeWidth + c] = columnOf(fusedPair, gIdx);
            gIdx++;
            continue;
          }
          const dict = level.buildDicts[gIdx];
          if (dict !== null && dict !== undefined) {
            outCols[probeWidth + c] = dict.gatherPairs(pairBuild, n);
          } else {
            const fast = level.buildFast[gIdx];
            if (fast !== null && fast !== undefined) {
              const dst = buildOut.chunk(gIdx, 0);
              gatherBuildFastPairs(fast, dst, pairBuild, n, chunkShift, chunkMask);
              outCols[probeWidth + c] = dst;
            }
          }
          gIdx++;
        }
        if (gatherLen > 0) buildOut.rows = n;
        const pairs: Batch = { length: n, columns: outCols, selection: null };
        const residual = skipResidual ? null : shared.spec.residual;
        const filter = kind === "mark" ? (shared.spec.filter ?? null) : null;
        let passing: Selection | null;
        let unknown: Selection | undefined;
        try {
          const admitted = filter === null ? null : filter.filter(pairs, shared.admitted);
          const tested: Batch = admitted === null ? pairs : { ...pairs, selection: admitted };
          passing = residual === null ? admitted : residual.filter(tested, shared.passing);
          if (kind === "mark" && residual !== null) {
            unknown = residual.unknown?.(tested, shared.out);
            if (unknown === undefined)
              throw new TypeError("A mark join's residual must report NULL rows");
          }
        } catch (error) {
          if (
            error instanceof DeferredInitPlanError &&
            shared.context.resolveInitPlan !== undefined
          ) {
            if (this.#resolvedInitSlots.has(error.slot)) {
              throw new Error(
                `DeferredInitPlanError rethrown after resolving slot ${String(error.slot)}`,
                { cause: error },
              );
            }
            this.#resolvedInitSlots.add(error.slot);
            this.#carry = n;
            this.#carryPreFiltered = skipResidual;
            return shared.context.resolveInitPlan(error.slot);
          }
          throw error;
        }
        const count = passing === null ? n : passing.count;
        const matched = level.matched;
        const state = shared.rowState;
        if (matched !== null || shared.trackRowState) {
          for (let i = 0; i < count; i++) {
            const pair = passing === null ? i : (passing.rows[i] ?? 0);
            if (matched !== null) matched[pairBuild[pair] ?? 0] = 1;
            if (shared.trackRowState) {
              const row = pairProbe[pair] ?? 0;
              if ((state[row] ?? 0) < cls) state[row] = cls;
            }
          }
        }
        if (unknown !== undefined) {
          for (let i = 0; i < unknown.count; i++) {
            const row = pairProbe[unknown.rows[i] ?? 0] ?? 0;
            if ((state[row] ?? 0) < NULL_CLASS) state[row] = NULL_CLASS;
          }
        }
        this.#carry = 0;
        this.#carryPreFiltered = false;
        if (kind === "inner" || kind === "left" || kind === "right" || kind === "full")
          return shared.emit(
            passing === null ? pairs : { length: n, columns: pairs.columns, selection: passing },
          );
        return DONE;
      }
    }

    if (!held) {
      shared.reset(probeOut);
      shared.reset(buildOut);
    }
    const allowProbeDict = level.level === 0 && level.parts === null;
    let fastProbeDictCols: Array<
      readonly [number, number, Extract<Vector, { form: "dictionary" }>]
    > | null = null;
    let probeSource: readonly Vector[];
    if (borrowProbe) {
      probeSource = batch.columns;
    } else {
      const probeGather = shared.probeGatherColumns;
      let builtSource: Vector[] | null = null;
      if (allowProbeDict) {
        for (let j = 0; j < probeGather.length; j++) {
          const c = probeGather[j] ?? 0;
          const src = columnOf(batch.columns, c);
          const dict = shared.probeDicts[j];
          if (
            dict !== null &&
            dict !== undefined &&
            src.form === "dictionary" &&
            dict.ensureOutCodes() !== null
          ) {
            fastProbeDictCols ??= [];
            fastProbeDictCols.push([c, j, src]);
            builtSource ??=
              shared.unusedProbe.size === 0
                ? batch.columns.slice()
                : probeGather.map((pc) => columnOf(batch.columns, pc));
            const nulls = shared.probeNulls[c];
            if (nulls !== undefined) builtSource[j] = withLength(nulls, batch.length);
          }
        }
      }
      probeSource =
        builtSource ??
        (shared.unusedProbe.size === 0
          ? batch.columns
          : probeGather.map((c) => columnOf(batch.columns, c)));
    }
    const skipBuildAppend = level.allBuildFast && !level.hasBuildFastCol;
    const buildAppendCols = level.anyBuildFast ? level.slowGatherColumns : shared.gatherColumns;
    const tried = held ? 1 : Math.min(n, shared.pairLimit);
    let limit = tried;
    let taken: number;
    let borrowBuildFallback: boolean;
    for (;;) {
      taken = borrowProbe
        ? 1
        : probeSource.length === 0
          ? limit
          : probeOut.append(probeSource, shared.pairProbe, 0, limit);
      borrowBuildFallback =
        shared.gatherColumns.length > 0 &&
        taken === 1 &&
        level.store.rows === 1 &&
        shared.pairBuild[0] === 0;
      const built = borrowBuildFallback
        ? 1
        : shared.gatherColumns.length === 0 || skipBuildAppend
          ? taken
          : buildOut.appendFrom(level.store, buildAppendCols, shared.pairBuild, 0, taken);
      if (built > 0 || taken <= 1 || borrowProbe) {
        if (built < taken) {
          if (!borrowProbe && probeSource.length > 0) probeOut.truncate(built);
          taken = built;
        }
        break;
      }
      // Probe output filled the pool before build output could take even one row: shrink and halve.
      probeOut.reset(true);
      buildOut.reset(true);
      limit = Math.max(1, taken >> 1);
    }
    if (!held) shared.tookPairs(taken, tried, n);
    if (taken === 0) {
      // One output pair is one bounded step: shrink the buffers first so appendNeed and
      // appendFromNeed measure row 0 across all columns from empty.
      shared.tightenPairs();
      this.#carry = n;
      this.#carryPreFiltered = skipResidual;
      // The one row of a single-row table is lent to the output, not copied.
      const lent = level.store.rows === 1 && shared.pairBuild[0] === 0;
      const bytes =
        (borrowProbe || probeSource.length === 0
          ? 0
          : probeOut.appendNeed(probeSource, shared.pairProbe[0] ?? 0)) +
        (buildAppendCols.length === 0 || skipBuildAppend || lent
          ? 0
          : buildOut.appendFromNeed(level.store, buildAppendCols, shared.pairBuild[0] ?? 0));
      return this.#askPair(level, bytes);
    }
    let probeColumns: readonly Vector[];
    if (borrowProbe) {
      probeColumns = batch.columns;
    } else {
      const mutableProbe = shared.matchedProbeColumns(taken);
      if (fastProbeDictCols !== null) {
        for (const [c, j, src] of fastProbeDictCols) {
          const dict = shared.probeDicts[j];
          const gathered = dict?.gatherPairs(src, shared.pairProbe, taken) ?? null;
          if (gathered !== null) mutableProbe[c] = gathered;
        }
      }
      probeColumns = mutableProbe;
    }
    let buildCols: Vector[];
    if (borrowBuildFallback) {
      buildCols = shared.buildColumns.map((c) => {
        if (shared.unused.has(c)) {
          const nulls = shared.buildNulls[c];
          if (nulls === undefined) throw new RangeError("Unused build column out of range");
          return withLength(nulls, taken);
        }
        return level.chunkVector(c, 0);
      });
    } else if (skipBuildAppend) {
      buildCols = shared.buildColumns.map((c) => {
        if (shared.unused.has(c)) {
          const nulls = shared.buildNulls[c];
          if (nulls === undefined) throw new RangeError("Unused build column out of range");
          return withLength(nulls, taken);
        }
        const p = shared.reuse[c] ?? -1;
        return p >= 0
          ? columnOf(probeColumns, p)
          : withLength(columnOf(shared.buildNulls, c), taken);
      });
    } else {
      buildCols = shared.matchedBuildColumns(probeColumns, taken);
    }
    if (!borrowBuildFallback && level.anyBuildFast) {
      const chunkShift = level.store.chunkShift;
      const chunkMask = level.store.chunkMask;
      const gather = shared.gatherColumns;
      for (let j = 0; j < gather.length; j++) {
        const col = gather[j] ?? 0;
        const dict = level.buildDicts[j];
        if (dict !== null && dict !== undefined) {
          buildCols[col] = dict.gatherPairs(shared.pairBuild, taken);
          continue;
        }
        const fast = level.buildFast[j];
        if (fast !== null && fast !== undefined && buildAppendCols[j] === -1) {
          const dst = buildOut.chunk(j, 0);
          gatherBuildFastPairs(fast, dst, shared.pairBuild, taken, chunkShift, chunkMask);
          buildCols[col] = dst;
        }
      }
    }
    const pairs: Batch = {
      length: taken,
      columns: [...probeColumns, ...buildCols],
      selection: null,
    };
    const residual = skipResidual ? null : shared.spec.residual;
    // A mark's filter decides which pairs take part at all.
    const filter = kind === "mark" ? (shared.spec.filter ?? null) : null;
    let passing: Selection | null;
    let unknown: Selection | undefined;
    try {
      const admitted = filter === null ? null : filter.filter(pairs, shared.admitted);
      const tested: Batch = admitted === null ? pairs : { ...pairs, selection: admitted };
      passing = residual === null ? admitted : residual.filter(tested, shared.passing);
      if (kind === "mark" && residual !== null) {
        // A NULL residual makes the pair's condition NULL, whether its keys were equal (`cls`
        // TRUE) or only not provably different (`cls` NULL).
        unknown = residual.unknown?.(tested, shared.out);
        if (unknown === undefined)
          throw new TypeError("A mark join's residual must report NULL rows");
      }
    } catch (error) {
      if (error instanceof DeferredInitPlanError && shared.context.resolveInitPlan !== undefined) {
        if (this.#resolvedInitSlots.has(error.slot)) {
          throw new Error(
            `DeferredInitPlanError rethrown after resolving slot ${String(error.slot)}`,
            { cause: error },
          );
        }
        this.#resolvedInitSlots.add(error.slot);
        this.#carry = n;
        this.#carryPreFiltered = skipResidual;
        return shared.context.resolveInitPlan(error.slot);
      }
      throw error;
    }
    const count = passing === null ? taken : passing.count;
    const matched = level.matched;
    const state = shared.rowState;
    if (matched !== null || shared.trackRowState) {
      for (let i = 0; i < count; i++) {
        const pair = passing === null ? i : (passing.rows[i] ?? 0);
        if (matched !== null) matched[shared.pairBuild[pair] ?? 0] = 1;
        if (shared.trackRowState) {
          const row = shared.pairProbe[pair] ?? 0;
          if ((state[row] ?? 0) < cls) state[row] = cls;
        }
      }
    }
    if (unknown !== undefined) {
      for (let i = 0; i < unknown.count; i++) {
        const row = shared.pairProbe[unknown.rows[i] ?? 0] ?? 0;
        if ((state[row] ?? 0) < NULL_CLASS) state[row] = NULL_CLASS;
      }
    }
    // Carry the untaken pairs to the front for the next batch.
    if (taken < n) {
      shared.pairProbe.copyWithin(0, taken, n);
      shared.pairBuild.copyWithin(0, taken, n);
    }
    this.#carry = n - taken;
    this.#carryPreFiltered = this.#carry > 0 ? skipResidual : false;
    if (kind === "inner" || kind === "left" || kind === "right" || kind === "full")
      return shared.emit(
        passing === null ? pairs : { length: taken, columns: pairs.columns, selection: passing },
      );
    return DONE;
  }

  /**
   * Phase 4 (mark): a row without TRUE is NULL when its group holds a row that is not provably
   * different; with a residual, such candidates are confirmed as pairs. A resumable job:
   * the group lookup hashes and compares through the key jobs, every candidate
   * visited spends key work (a deadline checkpoint per candidate, accepted or rejected), and
   * the compatibility test compares tested keys through `equalJob`.
   */
  #markCandidates(batch: Batch, level: Level): Step {
    this.#job ??= this.#markCandidatesJob(batch, level);
    const step = this.#job.next();
    if (step.done !== true) return step.value ?? this.#yieldStep();
    this.#job = null;
    const n = step.value;
    if (n > 0) return this.#pairBatch(batch, level, n, NULL_CLASS);
    if (this.#candidate >= this.shared.resident.count) this.#phase = 5;
    return DONE;
  }

  /** The pairs (or NULL marks) of phase 4 up to one pair batch: returns the pairs found. */
  *#markCandidatesJob(batch: Batch, level: Level): SlicedJob<number> {
    const shared = this.shared;
    const work = shared.work;
    const slice = shared.slice;
    const resident = shared.resident;
    const correlated = shared.correlated;
    const tests = shared.layout.types.length - correlated;
    const cMask = (1 << correlated) - 1;
    const store = level.store;
    const groupHeads = shared.aligned;
    if (!this.#groupsLooked) {
      if (level.groups !== null && level.groupScratch !== null && resident.count > 0) {
        const keys = shared.spec.probeKeys
          .slice(0, correlated)
          .map((c) => columnOf(batch.columns, c));
        const scratch = level.groupScratch;
        const rows = this.#identity ? IDENTITY_ROWS : resident.rows;
        const extract = (): SlicedJob<number> =>
          extractKeysJob(keys, rows, 0, resident.count, scratch, work, slice);
        if ((yield* extract()) < resident.count) {
          const bytes = scratch.batchBytes;
          yield shared.need(bytes);
          if ((yield* extract()) < resident.count) throw noRoom("join", bytes, "a batch's keys");
        }
        yield* level.groups.lookupJob(scratch, resident.count, groupHeads, work, slice);
        if (shared.pool.owes) {
          scratch.encoded?.shrink();
          scratch.encodedParts?.shrink();
        }
      } else
        groupHeads.fill(
          store.rows > 0 && level.groups === null && correlated === 0 ? 1 : 0,
          0,
          resident.count,
        );
      this.#groupsLooked = true;
    }
    const groupNext = level.groups?.next ?? null;
    const implicit = correlated === 0;
    const nextInGroup = (row: number): number =>
      implicit ? (row + 1 < store.rows ? row + 2 : 0) : (groupNext?.[row] ?? 0);
    const tNull = level.tNull;
    const state = shared.rowState;
    let n = this.#carry;
    while (this.#candidate < resident.count && n < BATCH_ROWS) {
      const k = this.#candidate;
      const row = this.#identity ? k : (resident.rows[k] ?? 0);
      const probeNulls = shared.scratch.nulls[k] ?? 0;
      const groupHead = groupHeads[k] ?? 0;
      if (work.spend(CANDIDATE_WORK, slice)) yield;
      if (
        state[row] !== 0 ||
        groupHead === 0 ||
        (probeNulls & cMask & ~shared.layout.nullSafeMask) !== 0
      ) {
        this.#candidate++;
        this.#candidateCursor = 0;
        continue;
      }
      const probeTNull = (probeNulls & ~cMask) !== 0;
      if (!shared.conditioned && tests === 1) {
        if (
          probeTNull ||
          (yield* groupNullCountJob(level, groupHead - 1, nextInGroup, work, slice)) > 0
        )
          state[row] = NULL_CLASS;
        this.#candidate++;
        continue;
      }
      let cursor = this.#candidateCursor === 0 ? groupHead : this.#candidateCursor;
      let decided = false;
      while (cursor !== 0 && n < BATCH_ROWS) {
        const buildRow = cursor - 1;
        cursor = nextInGroup(buildRow);
        // A checkpoint per candidate, whether the tests below reject it or not.
        this.#candidateCursor = cursor;
        if (work.spend(CANDIDATE_WORK, slice)) yield;
        if (!probeTNull && (tNull?.[buildRow] ?? 0) !== 1) continue;
        if (!(yield* compatibleJob(shared, batch, row, store, buildRow))) continue;
        if (!shared.conditioned) {
          state[row] = NULL_CLASS;
          decided = true;
          break;
        }
        shared.pairProbe[n] = row;
        shared.pairBuild[n] = buildRow;
        n++;
      }
      if (!decided && cursor !== 0) {
        this.#candidateCursor = cursor;
        break;
      }
      this.#candidateCursor = 0;
      this.#candidate++;
    }
    return n;
  }

  /** Phase 5: outer misses (left/full), matched (semi), misses (anti), every row (mark). */
  #emitTrailing(batch: Batch): Step {
    const shared = this.shared;
    const kind = shared.kind;
    const resident = shared.resident;
    const state = shared.rowState;
    const out = shared.out;
    const chunk = this.chunk;
    const identity = this.#identity;
    const count = resident.count;
    this.#phase = 9;
    out.count = 0;
    if (kind === "inner" || kind === "right") return DONE;
    if (chunk !== null) {
      // Chunk mode folds state; semi emits first matches, the final replay emits the rest.
      for (let k = 0; k < count; k++) {
        const row = identity ? k : (resident.rows[k] ?? 0);
        const ordinal = chunk.base + row;
        if (state[row] === TRUE_CLASS) {
          if (kind === "semi" && !getBit(chunk.matched, ordinal)) out.rows[out.count++] = row;
          setBit(chunk.matched, ordinal);
        } else if (state[row] === NULL_CLASS) setBit(chunk.nulls, ordinal);
      }
      if (kind !== "semi") return DONE;
      return shared.emit({ length: batch.length, columns: batch.columns, selection: out });
    }
    if (kind === "mark") {
      const mark = shared.markOut;
      const values = (mark.data as { values: Uint8Array }).values;
      let validity: Uint32Array | null = null;
      if (identity) {
        for (let k = 0; k < count; k++) {
          const s = state[k] ?? 0;
          values[k] = s === TRUE_CLASS ? 1 : 0;
          if (s === NULL_CLASS) {
            if (validity === null) {
              validity = shared.markValidity;
              validity.fill(0xffff_ffff);
            }
            validity[k >>> 5] = (validity[k >>> 5] ?? 0) & ~(1 << (k & 31));
          }
        }
        mark.length = batch.length;
        mark.validity = validity;
        return shared.emit({
          length: batch.length,
          columns: [...batch.columns, mark],
          selection: null,
        });
      }
      for (let k = 0; k < count; k++) {
        const row = resident.rows[k] ?? 0;
        const s = state[row] ?? 0;
        values[row] = s === TRUE_CLASS ? 1 : 0;
        if (s === NULL_CLASS) {
          if (validity === null) {
            validity = shared.markValidity;
            validity.fill(0xffff_ffff);
          }
          validity[row >>> 5] = (validity[row >>> 5] ?? 0) & ~(1 << (row & 31));
        }
        out.rows[out.count++] = row;
      }
      mark.length = batch.length;
      mark.validity = validity;
      return shared.emit({
        length: batch.length,
        columns: [...batch.columns, mark],
        selection: out,
      });
    }
    const wantMatched = kind === "semi";
    for (let k = 0; k < count; k++) {
      const row = identity ? k : (resident.rows[k] ?? 0);
      if ((state[row] === TRUE_CLASS) === wantMatched) out.rows[out.count++] = row;
    }
    if (kind === "semi" || kind === "anti")
      return shared.emit({ length: batch.length, columns: batch.columns, selection: out });
    return shared.emit({
      length: batch.length,
      columns: [
        ...batch.columns,
        ...shared.buildNulls.map((vector) => withLength(vector, batch.length)),
      ],
      selection: out,
    });
  }
}

/** A dictionary-form probe key vector. */
type DictionaryKey = Extract<Vector, { form: "dictionary" }>;

/** The largest probe dictionary given a code-indexed head cache (256 KiB of heads). */
const MAX_CODE_HEADS = 1 << 16;

/** Shared read-only identity row index vector (`0 .. BATCH_ROWS - 1`) for unpartitioned dense probes. */
const IDENTITY_ROWS = Uint16Array.from({ length: BATCH_ROWS }, (_, i) => i);

/** Item `c` of a column list; a missing one is a planning bug. */
function columnOf<T>(columns: readonly T[], c: number): T {
  const column = columns[c];
  if (column === undefined) throw new RangeError(`No column ${String(c)}`);
  return column;
}

function withLength(vector: Vector, length: number): Vector {
  vector.length = length;
  return vector;
}

type FastArray = Int32Array | Float64Array | Float32Array | Uint8Array;

interface BuildFastCol {
  readonly layout: "i32" | "f64" | "f32" | "bool" | "int64";
  readonly single: FastArray | null;
  readonly chunks: readonly FastArray[];
  readonly ownedBytes: number;
}

function fastArrayOf(vec: FlatVector): FastArray | null {
  const data = vec.data;
  switch (data.layout) {
    case "i32":
    case "f64":
    case "f32":
    case "bool":
      return data.values;
    case "int64":
      return data.values.repr === "safe" ? data.values.values : null;
    default:
      return null;
  }
}

function extractBuildFastCol(
  store: ColumnStore,
  col: number,
  chunkCount: number,
  flattenCharge: ByteCharge | null = null,
): BuildFastCol | null {
  const first = store.chunk(col, 0);
  const layout = first.data.layout;
  if (
    layout !== "i32" &&
    layout !== "f64" &&
    layout !== "f32" &&
    layout !== "bool" &&
    !(layout === "int64" && first.data.values.repr === "safe")
  )
    return null;
  const arr0 = fastArrayOf(first);
  if (arr0 === null) return null;
  if (chunkCount === 1) {
    return { layout, single: arr0, chunks: [arr0], ownedBytes: 0 };
  }
  const chunks: FastArray[] = [arr0];
  for (let k = 1; k < chunkCount; k++) {
    const arr = fastArrayOf(store.chunk(col, k));
    if (arr === null) return null;
    chunks.push(arr);
  }
  if (flattenCharge !== null && (layout === "i32" || layout === "f64" || layout === "int64")) {
    const rows = store.rows;
    const bytes = rows * (layout === "i32" ? 4 : 8);
    if (flattenCharge.allocate(bytes)) {
      const flat = layout === "i32" ? new Int32Array(rows) : new Float64Array(rows);
      let offset = 0;
      for (let k = 0; k < chunkCount; k++) {
        const len = store.chunk(col, k).length;
        const src = chunks[k];
        if (src !== undefined) flat.set(src.subarray(0, len), offset);
        offset += len;
      }
      return { layout, single: flat, chunks, ownedBytes: bytes };
    }
  }
  return { layout, single: null, chunks, ownedBytes: 0 };
}

type PreFilterCmp = "=" | "<>" | "<" | "<=" | ">" | ">=";
type PreFilterLayout = "i32" | "f64" | "f32" | "int64";
type PreFilterNumArray = Int32Array | Float64Array | Float32Array;

const EMPTY_PRE_I32 = new Int32Array(0);

interface PreFilterTerm {
  readonly cmp: PreFilterCmp;
  readonly floating: boolean;
  readonly leftSide: "probe" | "build";
  readonly leftSlot: number;
  readonly rightSide: "probe" | "build" | "const";
  readonly rightSlot: number;
  readonly rightConst: number;
}

interface ResidualPreFilter {
  readonly alwaysFalse: boolean;
  readonly terms: readonly PreFilterTerm[];
  readonly probeCols: readonly number[];
  readonly probeLayouts: readonly PreFilterLayout[];
  readonly buildCols: readonly number[];
  readonly buildLayouts: readonly PreFilterLayout[];
  /** Corresponding index into `shared.gatherColumns`, or `-1` if not a gathered column. */
  readonly buildGatherIdx: readonly number[];
}

interface BuildPreFilterCol {
  readonly layout: PreFilterLayout;
  readonly single: PreFilterNumArray | null;
  readonly chunks: readonly PreFilterNumArray[];
  readonly validities: ReadonlyArray<Uint32Array | null> | null;
  readonly fastGatherIdx: number;
}

interface ProbePreFilterCol {
  values: PreFilterNumArray;
  validity: Uint32Array | null;
}

function preFilterLayoutOf(type: PhysicalType): PreFilterLayout | null {
  switch (type.kind) {
    case "int32":
    case "date":
      return "i32";
    case "float64":
      return "f64";
    case "float32":
      return "f32";
    case "int64":
    case "time":
    case "timestamp":
      return "int64";
    default:
      return null;
  }
}

function flipCmp(cmp: PreFilterCmp): PreFilterCmp {
  switch (cmp) {
    case "<":
      return ">";
    case "<=":
      return ">=";
    case ">":
      return "<";
    case ">=":
      return "<=";
    default:
      return cmp;
  }
}

function evalFloatCmp(cmp: PreFilterCmp, x: number, y: number): boolean {
  switch (cmp) {
    case "<":
      return x < y || (y !== y && x === x);
    case "<=":
      return x <= y || y !== y;
    case ">":
      return x > y || (x !== x && y === y);
    case ">=":
      return x >= y || x !== x;
    case "=":
      return x === y || (x !== x && y !== y);
    case "<>":
      return x !== y && (x === x || y === y);
  }
}

function evalIntCmp(cmp: PreFilterCmp, x: number, y: number): boolean {
  switch (cmp) {
    case "<":
      return x < y;
    case "<=":
      return x <= y;
    case ">":
      return x > y;
    case ">=":
      return x >= y;
    case "=":
      return x === y;
    case "<>":
      return x !== y;
  }
}

function flattenAndExpr(expr: ScalarExpr, out: ScalarExpr[]): void {
  if (expr.op === "and") {
    for (const arg of expr.args) flattenAndExpr(arg, out);
  } else {
    out.push(expr);
  }
}

function compileResidualPreFilter(
  expr: ScalarExpr,
  leftCols: number,
  probeTypes: readonly PhysicalType[],
  buildTypes: readonly PhysicalType[],
  gatherColumns: readonly number[],
): ResidualPreFilter | null {
  if (leftCols < 0 || leftCols > probeTypes.length) return null;
  const conjuncts: ScalarExpr[] = [];
  flattenAndExpr(expr, conjuncts);
  if (conjuncts.length === 0) return null;

  const probeCols: number[] = [];
  const probeLayouts: PreFilterLayout[] = [];
  const probeSlotMap = new Map<number, number>();
  const buildCols: number[] = [];
  const buildLayouts: PreFilterLayout[] = [];
  const buildGatherIdx: number[] = [];
  const buildSlotMap = new Map<number, number>();

  const registerProbe = (col: number, layout: PreFilterLayout): number => {
    const existing = probeSlotMap.get(col);
    if (existing !== undefined) return existing;
    const slot = probeCols.length;
    probeCols.push(col);
    probeLayouts.push(layout);
    probeSlotMap.set(col, slot);
    return slot;
  };
  const registerBuild = (col: number, layout: PreFilterLayout): number => {
    const existing = buildSlotMap.get(col);
    if (existing !== undefined) return existing;
    const slot = buildCols.length;
    buildCols.push(col);
    buildLayouts.push(layout);
    buildGatherIdx.push(gatherColumns.indexOf(col));
    buildSlotMap.set(col, slot);
    return slot;
  };

  interface ParsedOp {
    readonly side: "probe" | "build" | "const";
    readonly col: number;
    readonly value: number;
    readonly isNull: boolean;
  }

  const parseOperand = (
    node: ScalarExpr,
    expectedKind: PhysicalType["kind"],
    expectedLayout: PreFilterLayout,
  ): ParsedOp | null => {
    if (node.op === "column") {
      if (node.type.kind !== expectedKind) return null;
      if (node.index >= 0 && node.index < leftCols) {
        if (probeTypes[node.index]?.kind !== expectedKind) return null;
        return { side: "probe", col: node.index, value: 0, isNull: false };
      }
      const bCol = node.index - leftCols;
      if (bCol >= 0 && bCol < buildTypes.length) {
        if (buildTypes[bCol]?.kind !== expectedKind) return null;
        return { side: "build", col: bCol, value: 0, isNull: false };
      }
      return null;
    }
    if (node.op === "literal") {
      if (node.type.kind !== expectedKind || node.value.length !== 1) return null;
      if (node.value.validity !== null && ((node.value.validity[0] ?? 0) & 1) === 0) {
        return { side: "const", col: 0, value: 0, isNull: true };
      }
      const data = node.value.data;
      if (expectedLayout === "i32" && data.layout === "i32") {
        return { side: "const", col: 0, value: data.values[0] ?? 0, isNull: false };
      }
      if (expectedLayout === "f64" && data.layout === "f64") {
        return { side: "const", col: 0, value: data.values[0] ?? 0, isNull: false };
      }
      if (expectedLayout === "f32" && data.layout === "f32") {
        return { side: "const", col: 0, value: data.values[0] ?? 0, isNull: false };
      }
      if (expectedLayout === "int64" && data.layout === "int64" && data.values.repr === "safe") {
        return { side: "const", col: 0, value: data.values.values[0] ?? 0, isNull: false };
      }
      return null;
    }
    return null;
  };

  let alwaysFalse = false;
  const terms: PreFilterTerm[] = [];
  for (const conj of conjuncts) {
    if (conj.op !== "compare" || conj.collation !== null) return null;
    const kind = conj.left.type.kind;
    if (conj.right.type.kind !== kind) return null;
    const layout = preFilterLayoutOf(conj.left.type);
    if (layout === null) return null;
    const leftOp = parseOperand(conj.left, kind, layout);
    const rightOp = parseOperand(conj.right, kind, layout);
    if (leftOp === null || rightOp === null) return null;
    if (leftOp.isNull || rightOp.isNull) {
      alwaysFalse = true;
      continue;
    }
    const floating = layout === "f64" || layout === "f32";
    if (leftOp.side === "const" && rightOp.side === "const") {
      const ok = floating
        ? evalFloatCmp(conj.cmp, leftOp.value, rightOp.value)
        : evalIntCmp(conj.cmp, leftOp.value, rightOp.value);
      if (!ok) alwaysFalse = true;
      continue;
    }
    let cmp: PreFilterCmp = conj.cmp;
    let lhs = leftOp;
    let rhs = rightOp;
    if (lhs.side === "const" || (lhs.side === "build" && rhs.side === "probe")) {
      cmp = flipCmp(cmp);
      lhs = rightOp;
      rhs = leftOp;
    }
    const leftSide = lhs.side as "probe" | "build";
    const leftSlot =
      leftSide === "probe" ? registerProbe(lhs.col, layout) : registerBuild(lhs.col, layout);
    const rightSide = rhs.side;
    const rightSlot =
      rightSide === "probe"
        ? registerProbe(rhs.col, layout)
        : rightSide === "build"
          ? registerBuild(rhs.col, layout)
          : 0;
    terms.push({
      cmp,
      floating,
      leftSide,
      leftSlot,
      rightSide,
      rightSlot,
      rightConst: rhs.value,
    });
  }

  if (alwaysFalse) {
    return {
      alwaysFalse: true,
      terms: [],
      probeCols: [],
      probeLayouts: [],
      buildCols: [],
      buildLayouts: [],
      buildGatherIdx: [],
    };
  }
  return {
    alwaysFalse: false,
    terms,
    probeCols,
    probeLayouts,
    buildCols,
    buildLayouts,
    buildGatherIdx,
  };
}

function preFilterNumArrayOf(vec: FlatVector, expected: PreFilterLayout): PreFilterNumArray | null {
  const data = vec.data;
  if (expected === "i32" && data.layout === "i32") return data.values;
  if (expected === "f64" && data.layout === "f64") return data.values;
  if (expected === "f32" && data.layout === "f32") return data.values;
  if (expected === "int64" && data.layout === "int64" && data.values.repr === "safe") {
    return data.values.values;
  }
  return null;
}

function extractPreFilterBuildCols(
  preFilter: ResidualPreFilter | null,
  store: ColumnStore,
  buildFast: ReadonlyArray<BuildFastCol | null>,
): readonly BuildPreFilterCol[] | null {
  if (preFilter === null || preFilter.alwaysFalse || preFilter.buildCols.length === 0) return null;
  const chunkCount = store.chunkCount;
  if (store.rows === 0 || chunkCount === 0) return null;
  const cols: BuildPreFilterCol[] = [];
  for (let i = 0; i < preFilter.buildCols.length; i++) {
    const bCol = preFilter.buildCols[i] ?? 0;
    const layout = preFilter.buildLayouts[i] ?? "i32";
    const gIdx = preFilter.buildGatherIdx[i] ?? -1;
    const hasNulls = store.hasNulls(bCol);
    const chunks: PreFilterNumArray[] = [];
    const validities: Array<Uint32Array | null> | null = hasNulls ? [] : null;
    for (let k = 0; k < chunkCount; k++) {
      const vec = store.chunk(bCol, k);
      const arr = preFilterNumArrayOf(vec, layout);
      if (arr === null) return null;
      chunks.push(arr);
      if (validities !== null) validities.push(vec.validity);
    }
    let single: PreFilterNumArray | null = null;
    let fastGatherIdx = -1;
    if (!hasNulls) {
      if (chunkCount === 1) {
        single = chunks[0] ?? null;
      } else if (gIdx >= 0) {
        const fast = buildFast[gIdx];
        if (fast?.layout === layout && fast.single !== null) {
          single = fast.single as PreFilterNumArray;
          fastGatherIdx = gIdx;
        }
      }
    }
    cols.push({ layout, single, chunks, validities, fastGatherIdx });
  }
  return cols;
}

function resolvePreFilterProbe(
  preFilter: ResidualPreFilter,
  batch: Batch,
  out: ProbePreFilterCol[],
): boolean {
  const probeCols = preFilter.probeCols;
  const probeLayouts = preFilter.probeLayouts;
  for (let i = 0; i < probeCols.length; i++) {
    const vec = batch.columns[probeCols[i] ?? 0];
    if (vec?.form !== "flat") return false;
    const arr = preFilterNumArrayOf(vec, probeLayouts[i] ?? "i32");
    if (arr === null) return false;
    const slot = out[i];
    if (slot === undefined) return false;
    slot.values = arr;
    slot.validity = vec.validity;
  }
  return true;
}

function filterPair1PB(
  cmp: PreFilterCmp,
  floating: boolean,
  pArr: PreFilterNumArray,
  bSingle: PreFilterNumArray | null,
  bChunks: readonly PreFilterNumArray[],
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  start: number,
  end: number,
  chunkShift: number,
  chunkMask: number,
): number {
  let write = start;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (bSingle !== null) {
    if (floating) {
      switch (cmp) {
        case "<":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x < y) | (+(y !== y) & +(x === x));
          }
          return write;
        case "<=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x <= y) | +(y !== y);
          }
          return write;
        case ">":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x > y) | (+(x !== x) & +(y === y));
          }
          return write;
        case ">=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x >= y) | +(x !== x);
          }
          return write;
        case "=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x === y) | (+(x !== x) & +(y !== y));
          }
          return write;
        case "<>":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            const x = pArr[p] as number;
            const y = bSingle[b] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +(x !== y) & (+(x === x) | +(y === y));
          }
          return write;
      }
    } else {
      switch (cmp) {
        case "<":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) < (bSingle[b] as number));
          }
          return write;
        case "<=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) <= (bSingle[b] as number));
          }
          return write;
        case ">":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) > (bSingle[b] as number));
          }
          return write;
        case ">=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) >= (bSingle[b] as number));
          }
          return write;
        case "=":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) === (bSingle[b] as number));
          }
          return write;
        case "<>":
          for (let i = start; i < end; i++) {
            const p = pairProbe[i] as number;
            const b = pairBuild[i] as number;
            pairProbe[write] = p;
            pairBuild[write] = b;
            write += +((pArr[p] as number) !== (bSingle[b] as number));
          }
          return write;
      }
    }
  }
  if (floating) {
    switch (cmp) {
      case "<":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x < y) | (+(y !== y) & +(x === x));
        }
        return write;
      case "<=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x <= y) | +(y !== y);
        }
        return write;
      case ">":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x > y) | (+(x !== x) & +(y === y));
        }
        return write;
      case ">=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x >= y) | +(x !== x);
        }
        return write;
      case "=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x === y) | (+(x !== x) & +(y !== y));
        }
        return write;
      case "<>":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          const x = pArr[p] as number;
          const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(x !== y) & (+(x === x) | +(y === y));
        }
        return write;
    }
  } else {
    switch (cmp) {
      case "<":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) <
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
      case "<=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) <=
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
      case ">":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) >
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
      case ">=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) >=
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
      case "=":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) ===
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
      case "<>":
        for (let i = start; i < end; i++) {
          const p = pairProbe[i] as number;
          const b = pairBuild[i] as number;
          pairProbe[write] = p;
          pairBuild[write] = b;
          write += +(
            (pArr[p] as number) !==
            ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
          );
        }
        return write;
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
}

/**
 * Monomorphic Float64Array single-buffer fused chain-walk + comparison pre-filter.
 * Hoists `x === x` outside the inner chain loop and uses negated IEEE-754 comparisons
 * (`!(x >= y)` for `<`, `!(x > y)` for `<=`) so all 6 PostgreSQL NaN-ordered float
 * operators execute in a single floating-point compare per chain node.
 */
function fillFilteredChain1PB_F64(
  cmp: PreFilterCmp,
  pArr: Float64Array,
  bSingle: Float64Array,
  heads: Int32Array,
  next: Int32Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  pk: number,
  chain: number,
  n: number,
  count: number,
): void {
  let budget = 65_536;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0 && n < BATCH_ROWS) {
    const x = pArr[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
      budget--;
      const b = chain - 1;
      if (evalFloatCmp(cmp, x, bSingle[b] as number)) {
        pairProbe[n] = pk;
        pairBuild[n] = b;
        n++;
      }
      chain = next[b] as number;
    }
    if (chain === 0) pk++;
    if (budget === 0) {
      CHAIN_CURSOR.pk = pk;
      CHAIN_CURSOR.chain = chain;
      CHAIN_CURSOR.n = n;
      CHAIN_CURSOR.scanned = 65_536 - budget;
      return;
    }
  }
  switch (cmp) {
    case "<":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +!(x >= (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            cur = next[cur - 1] as number;
          } while (cur !== 0 && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "<=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +!(x > (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const y = bSingle[b] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y !== y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case ">":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x > (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const y = bSingle[b] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y === y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case ">=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x >= (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n++;
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x === (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const y = bSingle[b] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y !== y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "<>":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x !== (bSingle[b] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const y = bSingle[b] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y === y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
  CHAIN_CURSOR.scanned = 65_536 - budget;
}

/**
 * Monomorphic Float64Array multi-chunk fused chain-walk + comparison pre-filter.
 * Caches the active build chunk so adjacent chain nodes in the same 4096-row chunk skip the
 * `bChunks` array lookup, and hoists `x === x` outside the inner chain loop.
 */
function fillFilteredChain1PB_F64Chunks(
  cmp: PreFilterCmp,
  pArr: Float64Array,
  bChunks: readonly Float64Array[],
  heads: Int32Array,
  next: Int32Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  pk: number,
  chain: number,
  n: number,
  count: number,
  chunkShift: number,
  chunkMask: number,
): void {
  let budget = 65_536;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let cArr = bChunks[0] as Float64Array;
  if (chain !== 0 && n < BATCH_ROWS) {
    const x = pArr[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
      budget--;
      const b = chain - 1;
      const ci = b >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        cArr = bChunks[ci] as Float64Array;
      }
      if (evalFloatCmp(cmp, x, cArr[b & chunkMask] as number)) {
        pairProbe[n] = pk;
        pairBuild[n] = b;
        n++;
      }
      chain = next[b] as number;
    }
    if (chain === 0) pk++;
    if (budget === 0) {
      CHAIN_CURSOR.pk = pk;
      CHAIN_CURSOR.chain = chain;
      CHAIN_CURSOR.n = n;
      CHAIN_CURSOR.scanned = 65_536 - budget;
      return;
    }
  }
  switch (cmp) {
    case "<":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +!(x >= (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            cur = next[cur - 1] as number;
          } while (cur !== 0 && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "<=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +!(x > (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            const y = cArr[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y !== y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case ">":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x > (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            const y = cArr[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y === y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case ">=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x >= (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n++;
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "=":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x === (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            const y = cArr[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y !== y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
    case "<>":
      while (n < BATCH_ROWS && pk < count && budget > 0) {
        let cur = heads[pk] as number;
        if (cur === 0) {
          pk++;
          continue;
        }
        const x = pArr[pk] as number;
        if (x === x) {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x !== (cArr[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        } else {
          do {
            budget--;
            const b = cur - 1;
            const ci = b >>> chunkShift;
            if (ci !== cIdx) {
              cIdx = ci;
              cArr = bChunks[ci] as Float64Array;
            }
            const y = cArr[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(y === y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
        }
        if (cur !== 0) {
          chain = cur;
          break;
        }
        pk++;
      }
      break;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
  CHAIN_CURSOR.scanned = 65_536 - budget;
}

function fillFilteredChain1PB(
  cmp: PreFilterCmp,
  floating: boolean,
  pArr: PreFilterNumArray,
  bSingle: PreFilterNumArray | null,
  bChunks: readonly PreFilterNumArray[],
  heads: Int32Array,
  next: Int32Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  pk: number,
  chain: number,
  n: number,
  count: number,
  chunkShift: number,
  chunkMask: number,
): void {
  // Cap total candidates scanned per call so huge non-matching skew chains yield cooperatively.
  let budget = 65_536;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (bSingle !== null) {
    if (chain !== 0 && n < BATCH_ROWS) {
      const x = pArr[pk] as number;
      if (floating) {
        while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
          budget--;
          const b = chain - 1;
          if (evalFloatCmp(cmp, x, bSingle[b] as number)) {
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n++;
          }
          chain = next[b] as number;
        }
      } else {
        while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
          budget--;
          const b = chain - 1;
          if (evalIntCmp(cmp, x, bSingle[b] as number)) {
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n++;
          }
          chain = next[b] as number;
        }
      }
      if (chain === 0) pk++;
      if (budget === 0) {
        CHAIN_CURSOR.pk = pk;
        CHAIN_CURSOR.chain = chain;
        CHAIN_CURSOR.n = n;
        CHAIN_CURSOR.scanned = 65_536 - budget;
        return;
      }
    }
    if (floating) {
      switch (cmp) {
        case "<":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x < y) | (+(y !== y) & +(x === x));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "<=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x <= y) | +(y !== y);
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case ">":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x > y) | (+(x !== x) & +(y === y));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case ">=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x >= y) | +(x !== x);
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x === y) | (+(x !== x) & +(y !== y));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "<>":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              const y = bSingle[b] as number;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x !== y) & (+(x === x) | +(y === y));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
      }
    } else {
      switch (cmp) {
        case "<":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x < (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "<=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x <= (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case ">":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x > (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case ">=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x >= (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "=":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x === (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
        case "<>":
          while (n < BATCH_ROWS && pk < count && budget > 0) {
            let cur = heads[pk] as number;
            if (cur === 0) {
              pk++;
              continue;
            }
            const x = pArr[pk] as number;
            do {
              budget--;
              const b = cur - 1;
              pairProbe[n] = pk;
              pairBuild[n] = b;
              n += +(x !== (bSingle[b] as number));
              cur = next[b] as number;
            } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
            if (cur !== 0) {
              chain = cur;
              break;
            }
            pk++;
          }
          break;
      }
    }
    CHAIN_CURSOR.pk = pk;
    CHAIN_CURSOR.chain = chain;
    CHAIN_CURSOR.n = n;
    CHAIN_CURSOR.scanned = 65_536 - budget;
    return;
  }

  if (chain !== 0 && n < BATCH_ROWS) {
    const x = pArr[pk] as number;
    if (floating) {
      while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
        budget--;
        const b = chain - 1;
        const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
        if (evalFloatCmp(cmp, x, y)) {
          pairProbe[n] = pk;
          pairBuild[n] = b;
          n++;
        }
        chain = next[b] as number;
      }
    } else {
      while (chain !== 0 && n < BATCH_ROWS && budget > 0) {
        budget--;
        const b = chain - 1;
        const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
        if (evalIntCmp(cmp, x, y)) {
          pairProbe[n] = pk;
          pairBuild[n] = b;
          n++;
        }
        chain = next[b] as number;
      }
    }
    if (chain === 0) pk++;
    if (budget === 0) {
      CHAIN_CURSOR.pk = pk;
      CHAIN_CURSOR.chain = chain;
      CHAIN_CURSOR.n = n;
      CHAIN_CURSOR.scanned = 65_536 - budget;
      return;
    }
  }
  if (floating) {
    switch (cmp) {
      case "<":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x < y) | (+(y !== y) & +(x === x));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "<=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x <= y) | +(y !== y);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case ">":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x > y) | (+(x !== x) & +(y === y));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case ">=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x >= y) | +(x !== x);
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x === y) | (+(x !== x) & +(y !== y));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "<>":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            const y = (bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x !== y) & (+(x === x) | +(y === y));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
    }
  } else {
    switch (cmp) {
      case "<":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x < ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "<=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(
              x <= ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
            );
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case ">":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(x > ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number));
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case ">=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(
              x >= ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
            );
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "=":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(
              x === ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
            );
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
      case "<>":
        while (n < BATCH_ROWS && pk < count && budget > 0) {
          let cur = heads[pk] as number;
          if (cur === 0) {
            pk++;
            continue;
          }
          const x = pArr[pk] as number;
          do {
            budget--;
            const b = cur - 1;
            pairProbe[n] = pk;
            pairBuild[n] = b;
            n += +(
              x !== ((bChunks[b >>> chunkShift] as PreFilterNumArray)[b & chunkMask] as number)
            );
            cur = next[b] as number;
          } while (cur !== 0 && n < BATCH_ROWS && budget > 0);
          if (cur !== 0) {
            chain = cur;
            break;
          }
          pk++;
        }
        break;
    }
  }
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
  CHAIN_CURSOR.scanned = 65_536 - budget;
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
}

/**
 * Packed build chains of one resident build for a one-comparison probe-vs-build pre-filter
 * (compressed sparse rows keyed by chain head).
 *
 * `rows[k]` / `values[k]` are a build row and its operand; `start[h] … start[h + 1]` bounds the
 * entries of the chain whose head is build row `h` (the probe's `heads[k] - 1`), in chain order.
 * Rows whose operand is NULL have no entry. `values` is a `Float64Array` for float64 and safe
 * int64 operands and an `Int32Array` for int32 and date operands.
 */
interface JoinCsr {
  readonly start: Int32Array;
  readonly rows: Int32Array;
  readonly values: Float64Array | Int32Array;
}

/** Rows (or links) one packing step handles between slice checks. */
const CSR_STRIDE = 32_768;
/** Rows sampled to decide whether packing can pay. */
const CSR_SAMPLES = 2048;
/** Packing starts once the linked walk has scanned this many candidates per build row. */
const CSR_RENT_FACTOR = 1;
/** Average rows per key from which a range residual sorts them as soon as one scan of them. */
const RANGE_CHAIN_ROWS = 64;
/** Pairs compared per build row before shorter chains are sorted too. */
const RANGE_SHORT_RENT = 16;
/** A link to a row at most this far away stays in memory the walk has just touched. */
const CSR_NEAR_ROWS = 256;
/** Candidates one packed sweep call scans before its caller checks the slice (as the linked walk). */
const CSR_SCAN_BUDGET = 65_536;
/** Out-parameters of a packed sweep: next probe key, position inside its chain (-1: none), pairs. */
const CSR_CURSOR = { pk: 0, pos: -1, n: 0 };

/**
 * Whether packing a build's chains can beat walking them, from an even sample of its rows.
 *
 * Packing buys locality: a probe row reads its candidates from adjacent slots instead of one
 * scattered `next` link and one scattered operand per candidate. It costs three scattered reads
 * per probe row before the first candidate, so it pays only when (a) chains are long, here at
 * least three quarters of the rows sharing their key with an earlier row (four or more rows a
 * key on average), and (b) most links leave the walk's neighbourhood. A build whose equal keys
 * arrive together (order lines by order) already walks adjacent rows: packing it is slower.
 */
function csrWorthPacking(next: Int32Array, rows: number): boolean {
  const samples = Math.min(rows, CSR_SAMPLES);
  const stride = rows / samples;
  let linked = 0;
  let near = 0;
  for (let i = 0; i < samples; i++) {
    const row = Math.floor(i * stride);
    const link = next[row] ?? 0;
    if (link === 0) continue;
    linked++;
    if (Math.abs(link - 1 - row) <= CSR_NEAR_ROWS) near++;
  }
  return linked * 4 >= samples * 3 && near * 2 < linked;
}

/** Whether a build's keys hold `RANGE_CHAIN_ROWS` rows each on average, from an even sample. */
function rangeLongChains(next: Int32Array, rows: number): boolean {
  const samples = Math.min(rows, CSR_SAMPLES);
  const stride = rows / samples;
  let ends = 0;
  for (let i = 0; i < samples; i++) if ((next[Math.floor(i * stride)] ?? 0) === 0) ends++;
  return ends * RANGE_CHAIN_ROWS <= samples;
}

/** Valid slots among build rows `[from, to)` of a chunked column's validity bitmaps. */
function csrCountValid(
  validities: ReadonlyArray<Uint32Array | null>,
  chunkShift: number,
  chunkMask: number,
  from: number,
  to: number,
): number {
  let count = 0;
  for (let row = from; row < to; row++) {
    const valid = validities[row >>> chunkShift];
    const slot = row & chunkMask;
    if (valid === null || valid === undefined) count++;
    else count += ((valid[slot >>> 5] ?? 0) >>> (slot & 31)) & 1;
  }
  return count;
}

/** Marks in `start` every build row that a `next` link of rows `[from, to)` names. */
function csrMarkLinked(next: Int32Array, start: Int32Array, from: number, to: number): void {
  for (let row = from; row < to; row++) {
    const link = next[row] ?? 0;
    if (link !== 0) start[link - 1] = 1;
  }
}

/** Where `csrPackChains` stopped: next row to visit, the open chain's link (0: none), entries. */
interface CsrPackCursor {
  row: number;
  link: number;
  at: number;
}

/**
 * One bounded step of packing: visits rows in order, gives each its start offset (replacing the
 * mark `csrMarkLinked` left), and appends the chain of every unmarked row (a head) in link order,
 * leaving out rows whose operand is NULL. Stops after `CSR_STRIDE` rows and links; true when
 * every row was visited.
 */
function csrPackChains(
  next: Int32Array,
  start: Int32Array,
  csrRow: Int32Array,
  csrVal: Int32Array | Float64Array,
  chunks: readonly PreFilterNumArray[],
  validities: ReadonlyArray<Uint32Array | null> | null,
  chunkShift: number,
  chunkMask: number,
  rows: number,
  cursor: CsrPackCursor,
): boolean {
  let row = cursor.row;
  let link = cursor.link;
  let at = cursor.at;
  let budget = CSR_STRIDE;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (;;) {
    while (link === 0 && row < rows && budget > 0) {
      budget--;
      const named = start[row] as number;
      start[row] = at;
      row++;
      if (named === 0) link = row;
    }
    if (link === 0 || budget <= 0) break;
    do {
      budget--;
      const member = link - 1;
      const slot = member & chunkMask;
      const valid = validities === null ? null : validities[member >>> chunkShift];
      if (
        valid === null ||
        valid === undefined ||
        (((valid[slot >>> 5] as number) >>> (slot & 31)) & 1) !== 0
      ) {
        csrRow[at] = member;
        csrVal[at] = (chunks[member >>> chunkShift] as PreFilterNumArray)[slot] as number;
        at++;
      }
      link = next[member] as number;
    } while (link !== 0 && budget > 0);
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  cursor.row = row;
  cursor.link = link;
  cursor.at = at;
  return link === 0 && row >= rows;
}

/** The pre-filter's comparison when it is exactly one `probe OP build` term, else null. */
function csrPreFilterTerm(preFilter: ResidualPreFilter | null): PreFilterTerm | null {
  if (preFilter === null || preFilter.alwaysFalse || preFilter.terms.length !== 1) return null;
  const term = preFilter.terms[0];
  return term?.leftSide === "probe" && term.rightSide === "build" ? term : null;
}

/**
 * One bounded stretch of a packed chain for a NaN probe value. PostgreSQL orders NaN equal to
 * NaN and above every other float, so a build value passes `>=` always, `<` never, `<=` and `=`
 * when it is NaN, and `>` and `<>` when it is not. NaN probes are rare: one loop serves all six.
 * Returns the new position; the pair count is left in `CSR_CURSOR.n`.
 */
function csrNanStretch(
  cmp: PreFilterCmp,
  pRow: number,
  csrRow: Int32Array,
  csrVal: Float64Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  k: number,
  end: number,
  n: number,
): number {
  const whenNaN = cmp === ">=" || cmp === "<=" || cmp === "=" ? 1 : 0;
  const whenNumber = cmp === ">=" || cmp === ">" || cmp === "<>" ? 1 : 0;
  const stop = Math.min(end, k + (BATCH_ROWS - n));
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (; k < stop; k++) {
    const y = csrVal[k] as number;
    pairProbe[n] = pRow;
    pairBuild[n] = csrRow[k] as number;
    n += y !== y ? whenNaN : whenNumber;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CSR_CURSOR.n = n;
  return k;
}

/**
 * Packed-chain sweep with a float64 or safe-int64 comparison pre-filter (both are `Float64Array`
 * operands; integers simply hold no NaN).
 *
 * For each probe key from `pk` (resuming at entry `pos` of its chain when `pos >= 0`), every
 * candidate pair is written at the output cursor and the cursor advances by the comparison's
 * result, so a failing pair is overwritten by the next one: no data-dependent branch. Each
 * comparator is one IEEE comparison and an inversion (`<` is NOT `>=`, `<=` is NOT `>`, `<>` is
 * NOT `=`); a NaN build value fails `>=`, `>` and `=`, so against a number it passes exactly `<`,
 * `<=` and `<>`, which is PostgreSQL's order. NaN probe values take `csrNanStretch`.
 *
 * `rows` maps probe key positions to batch rows (null: identity); `pValid` is the probe
 * operand's validity (a NULL operand matches nothing). Stops when the output is full, the keys
 * are done, or `CSR_SCAN_BUDGET` candidates were scanned; the state is left in `CSR_CURSOR`.
 */
function fillCsr1PB_F64(
  cmp: PreFilterCmp,
  pArr: Float64Array,
  pValid: Uint32Array | null,
  rows: Uint16Array | null,
  heads: Int32Array,
  csrStart: Int32Array,
  csrRow: Int32Array,
  csrVal: Float64Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  pk: number,
  pos: number,
  n: number,
  count: number,
): void {
  let budget = CSR_SCAN_BUDGET;
  let k = 0;
  let end = 0;
  let pRow = 0;
  let x = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (pos >= 0) {
    k = pos;
    end = csrStart[heads[pk] as number] as number;
    pRow = rows === null ? pk : (rows[pk] as number);
    x = pArr[pRow] as number;
  }
  const inv = cmp === "<" || cmp === "<=" || cmp === "<>" ? 1 : 0;
  if (cmp === "<" || cmp === ">=") {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      if (x === x) {
        const stop = Math.min(end, k + (BATCH_ROWS - n));
        budget -= stop - k;
        for (; k < stop; k++) {
          pairProbe[n] = pRow;
          pairBuild[n] = csrRow[k] as number;
          n += +(x >= (csrVal[k] as number)) ^ inv;
        }
      } else {
        const from = k;
        k = csrNanStretch(cmp, pRow, csrRow, csrVal, pairProbe, pairBuild, k, end, n);
        n = CSR_CURSOR.n;
        budget -= k - from;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  } else if (cmp === "<=" || cmp === ">") {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      if (x === x) {
        const stop = Math.min(end, k + (BATCH_ROWS - n));
        budget -= stop - k;
        for (; k < stop; k++) {
          pairProbe[n] = pRow;
          pairBuild[n] = csrRow[k] as number;
          n += +(x > (csrVal[k] as number)) ^ inv;
        }
      } else {
        const from = k;
        k = csrNanStretch(cmp, pRow, csrRow, csrVal, pairProbe, pairBuild, k, end, n);
        n = CSR_CURSOR.n;
        budget -= k - from;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  } else {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      if (x === x) {
        const stop = Math.min(end, k + (BATCH_ROWS - n));
        budget -= stop - k;
        for (; k < stop; k++) {
          pairProbe[n] = pRow;
          pairBuild[n] = csrRow[k] as number;
          n += +(x === (csrVal[k] as number)) ^ inv;
        }
      } else {
        const from = k;
        k = csrNanStretch(cmp, pRow, csrRow, csrVal, pairProbe, pairBuild, k, end, n);
        n = CSR_CURSOR.n;
        budget -= k - from;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CSR_CURSOR.pk = pk;
  CSR_CURSOR.pos = k < end ? k : -1;
  CSR_CURSOR.n = n;
}

/**
 * Packed-chain sweep with an int32 (or date) comparison pre-filter: `fillCsr1PB_F64` over
 * `Int32Array` operands, where no value is NaN.
 */
function fillCsr1PB_I32(
  cmp: PreFilterCmp,
  pArr: Int32Array,
  pValid: Uint32Array | null,
  rows: Uint16Array | null,
  heads: Int32Array,
  csrStart: Int32Array,
  csrRow: Int32Array,
  csrVal: Int32Array,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  pk: number,
  pos: number,
  n: number,
  count: number,
): void {
  let budget = CSR_SCAN_BUDGET;
  let k = 0;
  let end = 0;
  let pRow = 0;
  let x = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (pos >= 0) {
    k = pos;
    end = csrStart[heads[pk] as number] as number;
    pRow = rows === null ? pk : (rows[pk] as number);
    x = pArr[pRow] as number;
  }
  const inv = cmp === "<" || cmp === "<=" || cmp === "<>" ? 1 : 0;
  if (cmp === "<" || cmp === ">=") {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      const stop = Math.min(end, k + (BATCH_ROWS - n));
      budget -= stop - k;
      for (; k < stop; k++) {
        pairProbe[n] = pRow;
        pairBuild[n] = csrRow[k] as number;
        n += +(x >= (csrVal[k] as number)) ^ inv;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  } else if (cmp === "<=" || cmp === ">") {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      const stop = Math.min(end, k + (BATCH_ROWS - n));
      budget -= stop - k;
      for (; k < stop; k++) {
        pairProbe[n] = pRow;
        pairBuild[n] = csrRow[k] as number;
        n += +(x > (csrVal[k] as number)) ^ inv;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  } else {
    for (;;) {
      if (k === end) {
        if (pk >= count || n >= BATCH_ROWS || budget <= 0) break;
        const head = heads[pk] as number;
        if (head === 0) {
          pk++;
          continue;
        }
        pRow = rows === null ? pk : (rows[pk] as number);
        if (pValid !== null && (((pValid[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          pk++;
          continue;
        }
        k = csrStart[head - 1] as number;
        end = csrStart[head] as number;
        if (k === end) {
          pk++;
          continue;
        }
        x = pArr[pRow] as number;
      }
      const stop = Math.min(end, k + (BATCH_ROWS - n));
      budget -= stop - k;
      for (; k < stop; k++) {
        pairProbe[n] = pRow;
        pairBuild[n] = csrRow[k] as number;
        n += +(x === (csrVal[k] as number)) ^ inv;
      }
      if (k === end) pk++;
      else if (n >= BATCH_ROWS || budget <= 0) break;
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CSR_CURSOR.pk = pk;
  CSR_CURSOR.pos = k < end ? k : -1;
  CSR_CURSOR.n = n;
}

function filterPairsPre(
  preFilter: ResidualPreFilter,
  pCols: readonly ProbePreFilterCol[],
  bCols: readonly BuildPreFilterCol[] | null,
  pairProbe: Uint16Array,
  pairBuild: Int32Array,
  start: number,
  end: number,
  chunkShift: number,
  chunkMask: number,
): number {
  const terms = preFilter.terms;
  const tLen = terms.length;
  if (tLen === 0) return end;
  if (tLen === 1) {
    const t = terms[0];
    if (t?.leftSide === "probe" && t.rightSide === "build" && bCols !== null) {
      const p = pCols[t.leftSlot];
      const b = bCols[t.rightSlot];
      if (p !== undefined && b !== undefined && p.validity === null && b.validities === null) {
        return filterPair1PB(
          t.cmp,
          t.floating,
          p.values,
          b.single,
          b.chunks,
          pairProbe,
          pairBuild,
          start,
          end,
          chunkShift,
          chunkMask,
        );
      }
    }
  }

  let write = start;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let i = start; i < end; i++) {
    const pRow = pairProbe[i] as number;
    const bRow = pairBuild[i] as number;
    let ok = true;
    for (let k = 0; k < tLen; k++) {
      const t = terms[k] as PreFilterTerm;
      let lv: number;
      if (t.leftSide === "probe") {
        const p = pCols[t.leftSlot] as ProbePreFilterCol;
        const pv = p.validity;
        if (pv !== null && (((pv[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          ok = false;
          break;
        }
        lv = p.values[pRow] as number;
      } else {
        const b = (bCols as readonly BuildPreFilterCol[])[t.leftSlot] as BuildPreFilterCol;
        if (b.single !== null) {
          lv = b.single[bRow] as number;
        } else {
          const ci = bRow >>> chunkShift;
          const ri = bRow & chunkMask;
          if (b.validities !== null) {
            const bv = b.validities[ci];
            if (
              bv !== null &&
              bv !== undefined &&
              (((bv[ri >>> 5] as number) >>> (ri & 31)) & 1) === 0
            ) {
              ok = false;
              break;
            }
          }
          lv = (b.chunks[ci] as PreFilterNumArray)[ri] as number;
        }
      }
      let rv: number;
      if (t.rightSide === "const") {
        rv = t.rightConst;
      } else if (t.rightSide === "probe") {
        const p = pCols[t.rightSlot] as ProbePreFilterCol;
        const pv = p.validity;
        if (pv !== null && (((pv[pRow >>> 5] as number) >>> (pRow & 31)) & 1) === 0) {
          ok = false;
          break;
        }
        rv = p.values[pRow] as number;
      } else {
        const b = (bCols as readonly BuildPreFilterCol[])[t.rightSlot] as BuildPreFilterCol;
        if (b.single !== null) {
          rv = b.single[bRow] as number;
        } else {
          const ci = bRow >>> chunkShift;
          const ri = bRow & chunkMask;
          if (b.validities !== null) {
            const bv = b.validities[ci];
            if (
              bv !== null &&
              bv !== undefined &&
              (((bv[ri >>> 5] as number) >>> (ri & 31)) & 1) === 0
            ) {
              ok = false;
              break;
            }
          }
          rv = (b.chunks[ci] as PreFilterNumArray)[ri] as number;
        }
      }
      if (!(t.floating ? evalFloatCmp(t.cmp, lv, rv) : evalIntCmp(t.cmp, lv, rv))) {
        ok = false;
        break;
      }
    }
    if (ok) {
      pairProbe[write] = pRow;
      pairBuild[write] = bRow;
      write++;
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return write;
}

function canReuseOuterKeys(
  probeColumns: readonly Vector[],
  reuse: readonly number[],
  unused: ReadonlySet<number>,
  buildLen: number,
): boolean {
  for (let c = 0; c < buildLen; c++) {
    if (unused.has(c)) continue;
    const p = reuse[c] ?? -1;
    if (p < 0) continue;
    const col = probeColumns[p];
    if (col === undefined || (col.form !== "flat" && col.form !== "dictionary")) return false;
  }
  return true;
}

function wrapOuterReuse(col: Vector, length: number, validity: Uint32Array): Vector {
  if (col.form === "flat") {
    return { form: "flat", type: col.type, length, validity, data: col.data };
  }
  if (col.form === "dictionary") {
    return {
      form: "dictionary",
      type: col.type,
      length,
      validity,
      codes: col.codes,
      dictionary: col.dictionary,
      dictionaryId: col.dictionaryId,
    };
  }
  return col;
}

function isAllValid(validity: Uint32Array, length: number): boolean {
  const full = length >>> 5;
  for (let w = 0; w < full; w++) {
    if ((validity[w] ?? 0) !== 0xffff_ffff) return false;
  }
  const rem = length & 31;
  if (rem > 0) {
    const mask = ((1 << rem) >>> 0) - 1;
    if (((validity[full] ?? 0) & mask) !== mask) return false;
  }
  return true;
}

function canFastGatherProbe(
  probeColumns: readonly Vector[],
  length: number,
  shared: Shared,
  allowProbeDict: boolean,
): boolean {
  const gather = shared.probeGatherColumns;
  for (let j = 0; j < gather.length; j++) {
    const c = gather[j] ?? 0;
    const src = probeColumns[c];
    if (src === undefined) return false;
    if (shared.probeDicts[j] !== null) {
      if (!allowProbeDict) return false;
      if (src.form === "dictionary") continue;
      if (src.form === "flat" && src.data.layout === "varlen") continue;
      return false;
    }
    if (src.form !== "flat") return false;
    if (src.validity !== null && !isAllValid(src.validity, length)) return false;
    const data = src.data;
    if (
      data.layout === "i32" ||
      data.layout === "f64" ||
      data.layout === "f32" ||
      data.layout === "bool"
    )
      continue;
    if (data.layout === "int64" && data.values.repr === "safe" && shared.probeOut.tier(j) === 0)
      continue;
    return false;
  }
  return true;
}

function gatherFlatFast(src: FlatVector, dst: FlatVector, rows: Uint16Array, n: number): void {
  dst.length = n;
  dst.validity = null;
  const sData = src.data;
  const dData = dst.data;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (sData.layout === "i32" && dData.layout === "i32") {
    const s = sData.values;
    const d = dData.values;
    for (let i = 0; i < n; i++) d[i] = s[rows[i] as number] as number;
  } else if (sData.layout === "f64" && dData.layout === "f64") {
    const s = sData.values;
    const d = dData.values;
    for (let i = 0; i < n; i++) d[i] = s[rows[i] as number] as number;
  } else if (
    sData.layout === "int64" &&
    dData.layout === "int64" &&
    sData.values.repr === "safe" &&
    dData.values.repr === "safe"
  ) {
    const s = sData.values.values;
    const d = dData.values.values;
    for (let i = 0; i < n; i++) d[i] = s[rows[i] as number] as number;
  } else if (sData.layout === "f32" && dData.layout === "f32") {
    const s = sData.values;
    const d = dData.values;
    for (let i = 0; i < n; i++) d[i] = s[rows[i] as number] as number;
  } else if (sData.layout === "bool" && dData.layout === "bool") {
    const s = sData.values;
    const d = dData.values;
    for (let i = 0; i < n; i++) d[i] = s[rows[i] as number] as number;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
}

function gatherBuildFastPair2I32F64(
  fast0: BuildFastCol,
  fast1: BuildFastCol,
  dst0: FlatVector,
  dst1: FlatVector,
  pairBuild: Int32Array,
  n: number,
  chunkShift: number,
  chunkMask: number,
): void {
  dst0.length = n;
  dst0.validity = null;
  dst1.length = n;
  dst1.validity = null;
  const d0 = (dst0.data as { values: Int32Array }).values;
  const d1 = (dst1.data as { values: Float64Array }).values;
  const s0 = fast0.single as Int32Array | null;
  const s1 = fast1.single as Float64Array | null;
  if (s0 !== null && s1 !== null) {
    for (let i = 0; i < n; i++) {
      const b = pairBuild[i] ?? 0;
      d0[i] = s0[b] ?? 0;
      d1[i] = s1[b] ?? 0;
    }
    return;
  }
  const c0 = fast0.chunks as readonly Int32Array[];
  const c1 = fast1.chunks as readonly Float64Array[];
  for (let i = 0; i < n; i++) {
    const b = pairBuild[i] ?? 0;
    const ci = b >>> chunkShift;
    const bi = b & chunkMask;
    const ch0 = c0[ci];
    const ch1 = c1[ci];
    d0[i] = ch0 !== undefined ? (ch0[bi] ?? 0) : 0;
    d1[i] = ch1 !== undefined ? (ch1[bi] ?? 0) : 0;
  }
}

/** Synchronous cursor for standalone chained fast-gather helpers (never live across yield). */
/** `scanned`: candidates a pre-filtered chain walk visited in its last call (others leave it). */
const CHAIN_CURSOR = { pk: 0, chain: 0, n: 0, scanned: 0 };

function chainGather1I32Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  ps: Int32Array,
  pd: Int32Array,
  s0: Int32Array,
  bd0: Int32Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  if (chain !== 0) {
    const pv = ps[pk] ?? 0;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      pd[n] = pv;
      bd0[n] = s0[bRow] ?? 0;
      n++;
      chain = next[bRow] ?? 0;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] ?? 0;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = ps[pk] ?? 0;
    do {
      const bRow = cur - 1;
      pd[n] = pv;
      bd0[n] = s0[bRow] ?? 0;
      n++;
      cur = next[bRow] ?? 0;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGather1I32Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  ps: Int32Array,
  pd: Int32Array,
  chunks0: readonly Int32Array[],
  bd0: Int32Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Int32Array;
  if (chain !== 0) {
    const pv = ps[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Int32Array;
      }
      pd[n] = pv;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = ps[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Int32Array;
      }
      pd[n] = pv;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGather1F64Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  ps: Float64Array,
  pd: Float64Array,
  s0: Float64Array,
  bd0: Float64Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0) {
    const pv = ps[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      pd[n] = pv;
      bd0[n] = s0[bRow] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = ps[pk] as number;
    do {
      const bRow = cur - 1;
      pd[n] = pv;
      bd0[n] = s0[bRow] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGather1F64Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  ps: Float64Array,
  pd: Float64Array,
  chunks0: readonly Float64Array[],
  bd0: Float64Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Float64Array;
  if (chain !== 0) {
    const pv = ps[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      pd[n] = pv;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = ps[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      pd[n] = pv;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherI32DictF64Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pI32: Int32Array,
  outI32: Int32Array,
  pCodes: Int32Array,
  outCodes: Int32Array,
  s0: Float64Array,
  bd0: Float64Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0) {
    const pv = pI32[pk] as number;
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      outI32[n] = pv;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = pI32[pk] as number;
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      outI32[n] = pv;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherI32DictF64Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pI32: Int32Array,
  outI32: Int32Array,
  pCodes: Int32Array,
  outCodes: Int32Array,
  chunks0: readonly Float64Array[],
  bd0: Float64Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Float64Array;
  if (chain !== 0) {
    const pv = pI32[pk] as number;
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      outI32[n] = pv;
      outCodes[n] = pc;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pv = pI32[pk] as number;
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      outI32[n] = pv;
      outCodes[n] = pc;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictF64Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  s0: Float64Array,
  bd0: Float64Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictF64Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  chunks0: readonly Float64Array[],
  bd0: Float64Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Float64Array;
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      outCodes[n] = pc;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
      }
      outCodes[n] = pc;
      bd0[n] = c0[bRow & chunkMask] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictI32F64Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  s0: Int32Array,
  s1: Float64Array,
  bd0: Int32Array,
  bd1: Float64Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      bd1[n] = s1[bRow] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      bd1[n] = s1[bRow] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictI32F64Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  chunks0: readonly Int32Array[],
  chunks1: readonly Float64Array[],
  bd0: Int32Array,
  bd1: Float64Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Int32Array;
  let c1 = chunks1[0] as Float64Array;
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Int32Array;
        c1 = chunks1[ci] as Float64Array;
      }
      const bi = bRow & chunkMask;
      outCodes[n] = pc;
      bd0[n] = c0[bi] as number;
      bd1[n] = c1[bi] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Int32Array;
        c1 = chunks1[ci] as Float64Array;
      }
      const bi = bRow & chunkMask;
      outCodes[n] = pc;
      bd0[n] = c0[bi] as number;
      bd1[n] = c1[bi] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictF64F64Single(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  s0: Float64Array,
  s1: Float64Array,
  bd0: Float64Array,
  bd1: Float64Array,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      bd1[n] = s1[bRow] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      outCodes[n] = pc;
      bd0[n] = s0[bRow] as number;
      bd1[n] = s1[bRow] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function chainGatherDictF64F64Chunks(
  heads: Int32Array,
  next: Int32Array,
  count: number,
  pCodes: Int32Array,
  outCodes: Int32Array,
  chunks0: readonly Float64Array[],
  chunks1: readonly Float64Array[],
  bd0: Float64Array,
  bd1: Float64Array,
  chunkShift: number,
  chunkMask: number,
): void {
  let pk = CHAIN_CURSOR.pk;
  let chain = CHAIN_CURSOR.chain;
  let n = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  let cIdx = -1;
  let c0 = chunks0[0] as Float64Array;
  let c1 = chunks1[0] as Float64Array;
  if (chain !== 0) {
    const pc = pCodes[pk] as number;
    while (chain !== 0 && n < BATCH_ROWS) {
      const bRow = chain - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
        c1 = chunks1[ci] as Float64Array;
      }
      const bi = bRow & chunkMask;
      outCodes[n] = pc;
      bd0[n] = c0[bi] as number;
      bd1[n] = c1[bi] as number;
      n++;
      chain = next[bRow] as number;
    }
    if (chain === 0) pk++;
  }
  while (n < BATCH_ROWS && pk < count) {
    let cur = heads[pk] as number;
    if (cur === 0) {
      pk++;
      continue;
    }
    const pc = pCodes[pk] as number;
    do {
      const bRow = cur - 1;
      const ci = bRow >>> chunkShift;
      if (ci !== cIdx) {
        cIdx = ci;
        c0 = chunks0[ci] as Float64Array;
        c1 = chunks1[ci] as Float64Array;
      }
      const bi = bRow & chunkMask;
      outCodes[n] = pc;
      bd0[n] = c0[bi] as number;
      bd1[n] = c1[bi] as number;
      n++;
      cur = next[bRow] as number;
    } while (cur !== 0 && n < BATCH_ROWS);
    if (cur !== 0) {
      chain = cur;
      break;
    }
    pk++;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  CHAIN_CURSOR.pk = pk;
  CHAIN_CURSOR.chain = chain;
  CHAIN_CURSOR.n = n;
}

function gatherBuildFastPairs(
  fast: BuildFastCol,
  dst: FlatVector,
  pairBuild: Int32Array,
  n: number,
  chunkShift: number,
  chunkMask: number,
): void {
  dst.length = n;
  dst.validity = null;
  const single = fast.single;
  const dData = dst.data;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (fast.layout === "i32" && dData.layout === "i32") {
    const d = dData.values;
    if (single !== null) {
      const s = single as Int32Array;
      for (let i = 0; i < n; i++) d[i] = s[pairBuild[i] as number] as number;
    } else {
      const chunks = fast.chunks as readonly Int32Array[];
      for (let i = 0; i < n; i++) {
        const b = pairBuild[i] as number;
        d[i] = (chunks[b >>> chunkShift] as Int32Array)[b & chunkMask] as number;
      }
    }
    return;
  }
  if (
    (fast.layout === "f64" && dData.layout === "f64") ||
    (fast.layout === "int64" && dData.layout === "int64" && dData.values.repr === "safe")
  ) {
    const d =
      dData.layout === "f64" ? dData.values : (dData.values as { values: Float64Array }).values;
    if (single !== null) {
      const s = single as Float64Array;
      for (let i = 0; i < n; i++) d[i] = s[pairBuild[i] as number] as number;
    } else {
      const chunks = fast.chunks as readonly Float64Array[];
      for (let i = 0; i < n; i++) {
        const b = pairBuild[i] as number;
        d[i] = (chunks[b >>> chunkShift] as Float64Array)[b & chunkMask] as number;
      }
    }
    return;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  const dArr = fastArrayOf(dst);
  if (dArr === null) return;
  if (single !== null) {
    for (let i = 0; i < n; i++) dArr[i] = single[pairBuild[i] ?? 0] ?? 0;
    return;
  }
  const chunks = fast.chunks;
  for (let i = 0; i < n; i++) {
    const b = pairBuild[i] ?? 0;
    const chunk = chunks[b >>> chunkShift];
    dArr[i] = chunk !== undefined ? (chunk[b & chunkMask] ?? 0) : 0;
  }
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function lookupDirectFloatHeadsMark(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  markVals: Uint8Array,
  outRows: Uint16Array,
): void {
  const limit = table.length < range ? table.length : range;
  const end4 = count - 3;
  let k = 0;
  if (rows === null) {
    for (; k < end4; k += 4) {
      const v0 = values[k] as number;
      const i0 = v0 | 0;
      const x0 = i0 - min;
      markVals[k] = i0 === v0 && x0 >>> 0 < limit && (table[x0] as number) !== 0 ? 1 : 0;
      const v1 = values[k + 1] as number;
      const i1 = v1 | 0;
      const x1 = i1 - min;
      markVals[k + 1] = i1 === v1 && x1 >>> 0 < limit && (table[x1] as number) !== 0 ? 1 : 0;
      const v2 = values[k + 2] as number;
      const i2 = v2 | 0;
      const x2 = i2 - min;
      markVals[k + 2] = i2 === v2 && x2 >>> 0 < limit && (table[x2] as number) !== 0 ? 1 : 0;
      const v3 = values[k + 3] as number;
      const i3 = v3 | 0;
      const x3 = i3 - min;
      markVals[k + 3] = i3 === v3 && x3 >>> 0 < limit && (table[x3] as number) !== 0 ? 1 : 0;
    }
    for (; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      markVals[k] = iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0 ? 1 : 0;
    }
    return;
  }
  for (; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    markVals[row] = iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0 ? 1 : 0;
    outRows[k] = row;
  }
}

function lookupDirectFloatBitsSelect(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  bits: Uint32Array,
  wantMatch: boolean,
  outRows: Uint16Array,
): number {
  const maxBits = bits.length << 5;
  const limit = maxBits < range ? maxBits : range;
  let outCount = 0;
  if (rows === null) {
    if (wantMatch) {
      const end4 = count - 3;
      let k = 0;
      for (; k < end4; k += 4) {
        const v0 = values[k] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        if (i0 === v0 && x0 >>> 0 < limit && (((bits[x0 >>> 5] as number) >>> (x0 & 31)) & 1) !== 0)
          outRows[outCount++] = k;
        const v1 = values[k + 1] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        if (i1 === v1 && x1 >>> 0 < limit && (((bits[x1 >>> 5] as number) >>> (x1 & 31)) & 1) !== 0)
          outRows[outCount++] = k + 1;
        const v2 = values[k + 2] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        if (i2 === v2 && x2 >>> 0 < limit && (((bits[x2 >>> 5] as number) >>> (x2 & 31)) & 1) !== 0)
          outRows[outCount++] = k + 2;
        const v3 = values[k + 3] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        if (i3 === v3 && x3 >>> 0 < limit && (((bits[x3 >>> 5] as number) >>> (x3 & 31)) & 1) !== 0)
          outRows[outCount++] = k + 3;
      }
      for (; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (
          iv === v &&
          idx >>> 0 < limit &&
          (((bits[idx >>> 5] as number) >>> (idx & 31)) & 1) !== 0
        )
          outRows[outCount++] = k;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        const hit =
          iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
        if (hit === 0) outRows[outCount++] = k;
      }
    }
    return outCount;
  }
  if (wantMatch) {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit && (((bits[idx >>> 5] as number) >>> (idx & 31)) & 1) !== 0)
        outRows[outCount++] = row;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      const hit =
        iv === v && idx >>> 0 < limit ? ((bits[idx >>> 5] as number) >>> (idx & 31)) & 1 : 0;
      if (hit === 0) outRows[outCount++] = row;
    }
  }
  return outCount;
}

function lookupDirectFloatHeadsSelect(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  wantMatch: boolean,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  if (rows === null) {
    if (wantMatch) {
      for (let k = 0; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0) outRows[outCount++] = k;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (!(iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0))
          outRows[outCount++] = k;
      }
    }
    return outCount;
  }
  if (wantMatch) {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0) outRows[outCount++] = row;
    }
  } else {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (!(iv === v && idx >>> 0 < limit && (table[idx] as number) !== 0))
        outRows[outCount++] = row;
    }
  }
  return outCount;
}

function lookupDirectFloatInnerGather1DictDirect(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  directCodes: Int32Array,
  dstCodes: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = directCodes.length;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    let k = 0;
    const end4 = count & ~3;
    for (; k < end4; k += 4) {
      const v0 = values[k] as number;
      const i0 = v0 | 0;
      const x0 = i0 - min;
      const v1 = values[k + 1] as number;
      const i1 = v1 | 0;
      const x1 = i1 - min;
      const v2 = values[k + 2] as number;
      const i2 = v2 | 0;
      const x2 = i2 - min;
      const v3 = values[k + 3] as number;
      const i3 = v3 | 0;
      const x3 = i3 - min;
      if (
        i0 !== v0 ||
        i1 !== v1 ||
        i2 !== v2 ||
        i3 !== v3 ||
        x0 >>> 0 >= limit ||
        x1 >>> 0 >= limit ||
        x2 >>> 0 >= limit ||
        x3 >>> 0 >= limit
      )
        break;
      const c0 = directCodes[x0] as number;
      const c1 = directCodes[x1] as number;
      const c2 = directCodes[x2] as number;
      const c3 = directCodes[x3] as number;
      if (c0 === 0 || c1 === 0 || c2 === 0 || c3 === 0) break;
      dstCodes[k] = c0 - 1;
      dstCodes[k + 1] = c1 - 1;
      dstCodes[k + 2] = c2 - 1;
      dstCodes[k + 3] = c3 - 1;
    }
    for (; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv !== v || idx >>> 0 >= limit) break;
      const c = directCodes[idx] as number;
      if (c === 0) break;
      dstCodes[k] = c - 1;
    }
    if (k === count) return count;
    for (let j = 0; j < k; j++) outRows[j] = j;
    let outCount = k;
    for (; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const c = directCodes[idx] as number;
        if (c !== 0) {
          dstCodes[k] = c - 1;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  let outCount = 0;
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const c = directCodes[idx] as number;
      if (c !== 0) {
        dstCodes[row] = c - 1;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

function lookupDirectFloatInnerGather1F64Chunked(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  srcChunks: readonly Float64Array[],
  chunkShift: number,
  chunkMask: number,
  dst: Float64Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dst[k] = (srcChunks[bRow >>> chunkShift] as Float64Array)[bRow & chunkMask] as number;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        const bRow = head - 1;
        dst[row] = (srcChunks[bRow >>> chunkShift] as Float64Array)[bRow & chunkMask] as number;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

function lookupDirectFloatInnerGather1I32Chunked(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  srcChunks: readonly Int32Array[],
  chunkShift: number,
  chunkMask: number,
  dst: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dst[k] = (srcChunks[bRow >>> chunkShift] as Int32Array)[bRow & chunkMask] as number;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        const bRow = head - 1;
        dst[row] = (srcChunks[bRow >>> chunkShift] as Int32Array)[bRow & chunkMask] as number;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

function lookupDirectFloatInnerGather1Dict(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  rowToCode: Int32Array | null,
  dstCodes: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    let k = 0;
    const end4 = count & ~3;
    if (rowToCode !== null) {
      for (; k < end4; k += 4) {
        const v0 = values[k] as number;
        const i0 = v0 | 0;
        const x0 = i0 - min;
        const v1 = values[k + 1] as number;
        const i1 = v1 | 0;
        const x1 = i1 - min;
        const v2 = values[k + 2] as number;
        const i2 = v2 | 0;
        const x2 = i2 - min;
        const v3 = values[k + 3] as number;
        const i3 = v3 | 0;
        const x3 = i3 - min;
        if (
          i0 !== v0 ||
          i1 !== v1 ||
          i2 !== v2 ||
          i3 !== v3 ||
          x0 >>> 0 >= limit ||
          x1 >>> 0 >= limit ||
          x2 >>> 0 >= limit ||
          x3 >>> 0 >= limit
        )
          break;
        const h0 = table[x0] as number;
        const h1 = table[x1] as number;
        const h2 = table[x2] as number;
        const h3 = table[x3] as number;
        if (h0 === 0 || h1 === 0 || h2 === 0 || h3 === 0) break;
        dstCodes[k] = rowToCode[h0 - 1] as number;
        dstCodes[k + 1] = rowToCode[h1 - 1] as number;
        dstCodes[k + 2] = rowToCode[h2 - 1] as number;
        dstCodes[k + 3] = rowToCode[h3 - 1] as number;
      }
      for (; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (iv !== v || idx >>> 0 >= limit) break;
        const head = table[idx] as number;
        if (head === 0) break;
        dstCodes[k] = rowToCode[head - 1] as number;
      }
      if (k === count) return count;
      for (let j = 0; j < k; j++) outRows[j] = j;
      let outCount = k;
      for (; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (iv === v && idx >>> 0 < limit) {
          const head = table[idx] as number;
          if (head !== 0) {
            dstCodes[k] = rowToCode[head - 1] as number;
            outRows[outCount++] = k;
          }
        }
      }
      return outCount;
    }
    for (; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv !== v || idx >>> 0 >= limit) break;
      const head = table[idx] as number;
      if (head === 0) break;
      dstCodes[k] = head - 1;
    }
    if (k === count) return count;
    for (let j = 0; j < k; j++) outRows[j] = j;
    let outCount = k;
    for (; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dstCodes[k] = head - 1;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  let outCount = 0;
  if (rowToCode !== null) {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dstCodes[row] = rowToCode[head - 1] as number;
          outRows[outCount++] = row;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        dstCodes[row] = head - 1;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

function lookupDirectFloatInnerGather2F64DictSingle(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  srcNum: Float64Array,
  dstNum: Float64Array,
  rowToCode: Int32Array | null,
  dstCodes: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    if (rowToCode !== null) {
      for (let k = 0; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (iv === v && idx >>> 0 < limit) {
          const head = table[idx] as number;
          if (head !== 0) {
            const bRow = head - 1;
            dstNum[k] = srcNum[bRow] as number;
            dstCodes[k] = rowToCode[bRow] as number;
            outRows[outCount++] = k;
          }
        }
      }
      return outCount;
    }
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dstNum[k] = srcNum[bRow] as number;
          dstCodes[k] = bRow;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  if (rowToCode !== null) {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dstNum[row] = srcNum[bRow] as number;
          dstCodes[row] = rowToCode[bRow] as number;
          outRows[outCount++] = row;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        const bRow = head - 1;
        dstNum[row] = srcNum[bRow] as number;
        dstCodes[row] = bRow;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

function lookupDirectFloatInnerGather2F64DictChunked(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  srcChunks: readonly Float64Array[],
  chunkShift: number,
  chunkMask: number,
  dstNum: Float64Array,
  rowToCode: Int32Array | null,
  dstCodes: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (rows === null) {
    if (rowToCode !== null) {
      for (let k = 0; k < count; k++) {
        const v = values[k] as number;
        const iv = v | 0;
        const idx = iv - min;
        if (iv === v && idx >>> 0 < limit) {
          const head = table[idx] as number;
          if (head !== 0) {
            const bRow = head - 1;
            dstNum[k] = (srcChunks[bRow >>> chunkShift] as Float64Array)[
              bRow & chunkMask
            ] as number;
            dstCodes[k] = rowToCode[bRow] as number;
            outRows[outCount++] = k;
          }
        }
      }
      return outCount;
    }
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dstNum[k] = (srcChunks[bRow >>> chunkShift] as Float64Array)[bRow & chunkMask] as number;
          dstCodes[k] = bRow;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  if (rowToCode !== null) {
    for (let k = 0; k < count; k++) {
      const row = rows[k] as number;
      const v = values[row] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          const bRow = head - 1;
          dstNum[row] = (srcChunks[bRow >>> chunkShift] as Float64Array)[
            bRow & chunkMask
          ] as number;
          dstCodes[row] = rowToCode[bRow] as number;
          outRows[outCount++] = row;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        const bRow = head - 1;
        dstNum[row] = (srcChunks[bRow >>> chunkShift] as Float64Array)[bRow & chunkMask] as number;
        dstCodes[row] = bRow;
        outRows[outCount++] = row;
      }
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return outCount;
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function lookupDirectFloatInnerGather1F64(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  src: Float64Array,
  dst: Float64Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  if (rows === null) {
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dst[k] = src[head - 1] as number;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        dst[row] = src[head - 1] as number;
        outRows[outCount++] = row;
      }
    }
  }
  return outCount;
}

function lookupDirectFloatInnerGather1I32(
  values: Float64Array,
  rows: Uint16Array | null,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  src: Int32Array,
  dst: Int32Array,
  outRows: Uint16Array,
): number {
  const limit = table.length < range ? table.length : range;
  let outCount = 0;
  if (rows === null) {
    for (let k = 0; k < count; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dst[k] = src[head - 1] as number;
          outRows[outCount++] = k;
        }
      }
    }
    return outCount;
  }
  for (let k = 0; k < count; k++) {
    const row = rows[k] as number;
    const v = values[row] as number;
    const iv = v | 0;
    const idx = iv - min;
    if (iv === v && idx >>> 0 < limit) {
      const head = table[idx] as number;
      if (head !== 0) {
        dst[row] = src[head - 1] as number;
        outRows[outCount++] = row;
      }
    }
  }
  return outCount;
}

function lookupDirectFloatLeftGather1F64(
  values: Float64Array,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  src: Float64Array,
  dst: Float64Array,
  outerValidity: Uint32Array,
): number {
  const limit = table.length < range ? table.length : range;
  const words = (count + 31) >>> 5;
  let anyMiss = 0;
  for (let w = 0; w < words; w++) {
    const base = w << 5;
    const end = base + 32 < count ? base + 32 : count;
    let bits = 0;
    for (let k = base; k < end; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dst[k] = src[head - 1] as number;
          bits |= 1 << (k - base);
        }
      }
    }
    outerValidity[w] = bits;
    const full = end - base === 32 ? -1 : (1 << (end - base)) - 1;
    if ((bits | 0) !== full) anyMiss = 1;
  }
  return anyMiss;
}

function lookupDirectFloatLeftGather1I32(
  values: Float64Array,
  count: number,
  min: number,
  range: number,
  table: Int32Array,
  src: Int32Array,
  dst: Int32Array,
  outerValidity: Uint32Array,
): number {
  const limit = table.length < range ? table.length : range;
  const words = (count + 31) >>> 5;
  let anyMiss = 0;
  for (let w = 0; w < words; w++) {
    const base = w << 5;
    const end = base + 32 < count ? base + 32 : count;
    let bits = 0;
    for (let k = base; k < end; k++) {
      const v = values[k] as number;
      const iv = v | 0;
      const idx = iv - min;
      if (iv === v && idx >>> 0 < limit) {
        const head = table[idx] as number;
        if (head !== 0) {
          dst[k] = src[head - 1] as number;
          bits |= 1 << (k - base);
        }
      }
    }
    outerValidity[w] = bits;
    const full = end - base === 32 ? -1 : (1 << (end - base)) - 1;
    if ((bits | 0) !== full) anyMiss = 1;
  }
  return anyMiss;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

function gatherBuildFastAligned(
  fast: BuildFastCol,
  dst: FlatVector,
  heads: Int32Array,
  rows: Uint16Array | null,
  count: number,
  batchLength: number,
  validity: Uint32Array | null,
  chunkShift: number,
  chunkMask: number,
  allMatched = false,
): void {
  dst.length = batchLength;
  dst.validity = validity;
  const single = fast.single;
  const dData = dst.data;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (fast.layout === "i32" && dData.layout === "i32") {
    const d = dData.values;
    if (single !== null) {
      const s = single as Int32Array;
      if (allMatched) {
        if (rows === null) {
          for (let k = 0; k < count; k++) d[k] = s[(heads[k] as number) - 1] as number;
        } else {
          for (let k = 0; k < count; k++)
            d[rows[k] as number] = s[(heads[k] as number) - 1] as number;
        }
      } else if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) d[k] = s[head - 1] as number;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) d[rows[k] as number] = s[head - 1] as number;
        }
      }
    } else {
      const chunks = fast.chunks as readonly Int32Array[];
      if (allMatched) {
        if (rows === null) {
          for (let k = 0; k < count; k++) {
            const b = (heads[k] as number) - 1;
            d[k] = (chunks[b >>> chunkShift] as Int32Array)[b & chunkMask] as number;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const b = (heads[k] as number) - 1;
            d[rows[k] as number] = (chunks[b >>> chunkShift] as Int32Array)[
              b & chunkMask
            ] as number;
          }
        }
      } else if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) {
            const b = head - 1;
            d[k] = (chunks[b >>> chunkShift] as Int32Array)[b & chunkMask] as number;
          }
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) {
            const b = head - 1;
            d[rows[k] as number] = (chunks[b >>> chunkShift] as Int32Array)[
              b & chunkMask
            ] as number;
          }
        }
      }
    }
    return;
  }
  if (
    (fast.layout === "f64" && dData.layout === "f64") ||
    (fast.layout === "int64" && dData.layout === "int64" && dData.values.repr === "safe")
  ) {
    const d =
      dData.layout === "f64" ? dData.values : (dData.values as { values: Float64Array }).values;
    if (single !== null) {
      const s = single as Float64Array;
      if (allMatched) {
        const end4 = count - 3;
        let k = 0;
        if (rows === null) {
          for (; k < end4; k += 4) {
            d[k] = s[(heads[k] as number) - 1] as number;
            d[k + 1] = s[(heads[k + 1] as number) - 1] as number;
            d[k + 2] = s[(heads[k + 2] as number) - 1] as number;
            d[k + 3] = s[(heads[k + 3] as number) - 1] as number;
          }
          for (; k < count; k++) d[k] = s[(heads[k] as number) - 1] as number;
        } else {
          for (; k < end4; k += 4) {
            d[rows[k] as number] = s[(heads[k] as number) - 1] as number;
            d[rows[k + 1] as number] = s[(heads[k + 1] as number) - 1] as number;
            d[rows[k + 2] as number] = s[(heads[k + 2] as number) - 1] as number;
            d[rows[k + 3] as number] = s[(heads[k + 3] as number) - 1] as number;
          }
          for (; k < count; k++) d[rows[k] as number] = s[(heads[k] as number) - 1] as number;
        }
      } else if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) d[k] = s[head - 1] as number;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) d[rows[k] as number] = s[head - 1] as number;
        }
      }
    } else {
      const chunks = fast.chunks as readonly Float64Array[];
      if (allMatched) {
        if (rows === null) {
          for (let k = 0; k < count; k++) {
            const b = (heads[k] as number) - 1;
            d[k] = (chunks[b >>> chunkShift] as Float64Array)[b & chunkMask] as number;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const b = (heads[k] as number) - 1;
            d[rows[k] as number] = (chunks[b >>> chunkShift] as Float64Array)[
              b & chunkMask
            ] as number;
          }
        }
      } else if (rows === null) {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) {
            const b = head - 1;
            d[k] = (chunks[b >>> chunkShift] as Float64Array)[b & chunkMask] as number;
          }
        }
      } else {
        for (let k = 0; k < count; k++) {
          const head = heads[k] as number;
          if (head !== 0) {
            const b = head - 1;
            d[rows[k] as number] = (chunks[b >>> chunkShift] as Float64Array)[
              b & chunkMask
            ] as number;
          }
        }
      }
    }
    return;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  const dArr = fastArrayOf(dst);
  if (dArr === null) return;
  if (single !== null) {
    if (rows === null) {
      for (let k = 0; k < count; k++) {
        const head = heads[k] ?? 0;
        if (head !== 0) dArr[k] = single[head - 1] ?? 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const head = heads[k] ?? 0;
        if (head !== 0) dArr[rows[k] ?? 0] = single[head - 1] ?? 0;
      }
    }
    return;
  }
  const chunks = fast.chunks;
  if (rows === null) {
    for (let k = 0; k < count; k++) {
      const head = heads[k] ?? 0;
      if (head !== 0) {
        const b = head - 1;
        const chunk = chunks[b >>> chunkShift];
        dArr[k] = chunk !== undefined ? (chunk[b & chunkMask] ?? 0) : 0;
      }
    }
  } else {
    for (let k = 0; k < count; k++) {
      const head = heads[k] ?? 0;
      if (head !== 0) {
        const b = head - 1;
        const chunk = chunks[b >>> chunkShift];
        dArr[rows[k] ?? 0] = chunk !== undefined ? (chunk[b & chunkMask] ?? 0) : 0;
      }
    }
  }
}

/** Key work one visited mark candidate (a chain step and its tests) costs. */
const CANDIDATE_WORK = 16;

/**
 * Rows with a null tested key in the group starting at build row `head` (memoised): a walk
 * of the group that spends key work per row, so a large group spans steps.
 */
function* groupNullCountJob(
  level: Level,
  head: number,
  nextInGroup: (row: number) => number,
  work: KeyWork,
  slice: Slice,
): SlicedJob<number> {
  const memo = level.groupNulls;
  const cached = memo?.[head] ?? -1;
  if (cached >= 0) return cached;
  let count = 0;
  for (let cursor = head + 1; cursor !== 0;) {
    const row = cursor - 1;
    if ((level.tNull?.[row] ?? 0) === 1) count++;
    cursor = nextInGroup(row);
    if (work.spend(CANDIDATE_WORK, slice)) yield;
  }
  if (memo !== null) memo[head] = count;
  return count;
}

/** A mark join's per-tested-key scratch (operator-owned: a comparison spans yields). */
interface CompatScratch {
  readonly probe: KeyScratch;
  readonly build: KeyScratch;
  readonly ids: Int32Array;
}

/**
 * Mark NULL test: every tested key is equal, or null on one side. Keys are extracted without
 * hashing and compared through `equalJob` (resumable within a key).
 */
function* compatibleJob(
  shared: Shared,
  batch: Batch,
  row: number,
  store: ColumnStore,
  buildRow: number,
): SlicedJob<boolean> {
  const probeKeys = shared.spec.probeKeys;
  for (let i = shared.correlated; i < probeKeys.length; i++) {
    const scratch = shared.compat[i];
    if (scratch === undefined) continue;
    scratch.ids[0] = row;
    extractKeys(
      [columnOf(batch.columns, probeKeys[i] ?? 0)],
      scratch.ids,
      0,
      1,
      scratch.probe,
      false,
    );
    const column = shared.spec.buildKeys[i] ?? 0;
    scratch.ids[0] = buildRow & store.chunkMask;
    extractKeys(
      [store.chunk(column, buildRow >>> store.chunkShift)],
      scratch.ids,
      0,
      1,
      scratch.build,
      false,
    );
    if ((scratch.probe.nulls[0] ?? 0) !== 0 || (scratch.build.nulls[0] ?? 0) !== 0) continue;
    if (!(yield* sameKeyJob(scratch.probe, scratch.build, shared.work, shared.slice))) return false;
  }
  return true;
}

function* sameKeyJob(
  a: KeyScratch,
  b: KeyScratch,
  work: KeyWork,
  slice: Slice,
): SlicedJob<boolean> {
  const layout = a.layout;
  if (layout.family === "words") {
    for (let w = 0; w < layout.width; w++) if (a.words[w] !== b.words[w]) return false;
    return true;
  }
  if (layout.family === "raw") {
    const x = a.rawData;
    const y = b.rawData;
    if (x === null || y === null) return false;
    const i = a.slots[0] ?? 0;
    const j = b.slots[0] ?? 0;
    return yield* equalJob(
      x.bytes,
      x.offsets[i] ?? 0,
      x.offsets[i + 1] ?? 0,
      y.bytes,
      y.offsets[j] ?? 0,
      y.offsets[j + 1] ?? 0,
      work,
      slice,
    );
  }
  const x = a.encoded;
  const y = b.encoded;
  if (x === null || y === null) return false;
  return yield* equalJob(
    x.writer.bytes,
    x.offsets[0] ?? 0,
    x.offsets[1] ?? 0,
    y.writer.bytes,
    y.offsets[0] ?? 0,
    y.offsets[1] ?? 0,
    work,
    slice,
  );
}

const KEY_TYPE: PhysicalType = { kind: "int32", bits: 32 };
const KEY_VALUE: FlatVector = {
  form: "flat",
  type: KEY_TYPE,
  length: 1,
  validity: null,
  data: { layout: "i32", values: new Int32Array(1) },
};

/**
 * A join with no equality keys, only a residual (PostgreSQL refuses a FULL JOIN
 * without a hash- or merge-joinable condition for an implementation reason; this engine keeps
 * the well-defined result). It runs as the keyed join over one constant key: every build row
 * is a candidate for every probe row and the residual decides, so outer rows, matched bits,
 * spilling (one partition that does not split: chunk mode) and slicing are the keyed join's.
 * Both inputs get a constant int column appended; the residual sees the declared columns, and
 * the output drops the constant ones.
 */
class Keyless {
  readonly spec: HashJoinSpec;
  readonly #probeWidth: number;
  readonly #buildWidth: number;

  constructor(declared: HashJoinSpec) {
    if (declared.kind === "mark") throw new TypeError("A mark join tests at least one key");
    if (declared.publishes.length > 0)
      throw new TypeError("A join without keys publishes no runtime filters");
    const p = declared.probeTypes.length;
    const b = declared.buildTypes.length;
    this.#probeWidth = p;
    this.#buildWidth = b;
    const residual = declared.residual;
    const unknown =
      residual?.unknown === undefined
        ? undefined
        : (batch: Batch, out: Selection) => residual.unknown?.(batch, out) ?? out;
    this.spec = {
      ...declared,
      probeTypes: [...declared.probeTypes, KEY_TYPE],
      buildTypes: [...declared.buildTypes, KEY_TYPE],
      probeKeys: [p],
      buildKeys: [b],
      nullSafe: [false],
      residual:
        residual === null
          ? null
          : {
              filter: (batch, out) => residual.filter(this.#pairs(batch), out),
              ...(unknown === undefined
                ? {}
                : {
                    unknown: (batch: Batch, out: Selection) => unknown(this.#pairs(batch), out),
                  }),
              ...(residual.expr === undefined
                ? {}
                : {
                    expr: residual.expr,
                    leftColumns: residual.leftColumns ?? p,
                  }),
            },
    };
  }

  /** A pair batch (probe ++ build, each with its key) as the declared columns. */
  #pairs(batch: Batch): Batch {
    const p = this.#probeWidth;
    const columns = batch.columns;
    return {
      ...batch,
      columns: [...columns.slice(0, p), ...columns.slice(p + 1, p + 1 + this.#buildWidth)],
    };
  }

  /** An input operator that appends the constant key to each batch. */
  input(operator: Operator): Operator {
    return {
      push: (batch, transfer) =>
        operator.push(
          {
            ...batch,
            columns: [
              ...batch.columns,
              { form: "constant", type: KEY_TYPE, length: batch.length, value: KEY_VALUE },
            ],
          },
          transfer,
        ),
      ready: () => operator.ready(),
      finish: () => operator.finish(),
      abort: (reason) => {
        operator.abort(reason);
      },
    };
  }

  /** The downstream, seeing the declared output: the constant key columns dropped. */
  output(downstream: Operator): Operator {
    const p = this.#probeWidth;
    const b = this.#buildWidth;
    return {
      push: (batch, transfer) => {
        const columns = batch.columns;
        // probe ++ key (++ build ++ key): semi and anti emit probe columns only.
        const kept =
          columns.length > p + 1
            ? [...columns.slice(0, p), ...columns.slice(p + 1, p + 1 + b)]
            : columns.slice(0, p);
        return downstream.push({ ...batch, columns: kept }, transfer);
      },
      ready: () => downstream.ready(),
      finish: () => downstream.finish(),
      abort: (reason) => {
        downstream.abort(reason);
      },
    };
  }
}

/**
 * A hash join (see the module comment). `build` is the build pipeline's sink; `probe(down)` is
 * the probe pipeline's operator. The join owns its grant: closed when the probe finishes, or
 * when the join is aborted or fails.
 */
export class HashJoin {
  readonly spec: HashJoinSpec;
  readonly build: Operator;
  /** Runtime filters, set when the build finishes (none when the build spilled). */
  runtimeFilters: readonly JoinRuntimeFilter[] = [];
  /** The first failure closing spill files after the join ended (also `closed`'s rejection). */
  cleanupError: unknown = undefined;
  readonly #shared: Shared;
  readonly #prober: Prober;
  #level: Level;
  #built = false;
  #pending: Promise<void> | null = null;
  #closed = false;
  #cleanup: Promise<void> | null = null;
  #phaseWork: Promise<void> | null = null;
  #checkpointed = false;
  #restoreStarted = false;
  #finishing = false;
  #priorSpilled = 0;

  /** A join without keys: its inputs carry one constant key column each. */
  readonly #keyless: Keyless | null;

  constructor(spec: HashJoinSpec, context: HashJoinContext, saved?: JoinCheckpoint) {
    const keyless = spec.probeKeys.length === 0 && spec.buildKeys.length === 0;
    this.#keyless = keyless ? new Keyless(spec) : null;
    // A keyless join runs as the keyed join over its constant key (`spec` is that form).
    this.spec = this.#keyless?.spec ?? spec;
    this.#shared = new Shared(this.spec, context, saved?.hasMatches === true);
    this.#prober = new Prober(this.#shared);
    this.#level = new Level(this.#shared, 0, true);
    const build = new BuildSink(this);
    this.build = this.#keyless?.input(build) ?? build;
  }

  get profile(): HashJoinProfile {
    const shared = this.#shared;
    shared.profile.peakHeldBytes = shared.charge.peak;
    shared.profile.spilledBytes = this.#priorSpilled + shared.files.written;
    shared.profile.loans = shared.pool.loans;
    shared.profile.largestLoan = shared.pool.largestLoan;
    return shared.profile;
  }

  /** The probe pipeline's operator, emitting into `downstream`. */
  probe(downstream: Operator): Operator {
    const keyless = this.#keyless;
    this.#shared.downstream = keyless?.output(downstream) ?? downstream;
    const probe = new ProbeOperator(this);
    return keyless?.input(probe) ?? probe;
  }

  get buildComplete(): boolean {
    return this.#built;
  }

  /** At a child-ready boundary, save values and exact match bits, never rerun a
   * consumed source or residual. No active probe/finish continuation may cross this seam. */
  checkpoint(): Promise<JoinCheckpoint> {
    if (this.#checkpointed || this.#phaseWork || this.#finishing || this.#closed)
      return Promise.reject(new TypeError("Join checkpoint requires an unfinished input boundary"));
    const prior = this.#pending;
    const work = (async () => {
      await prior;
      const shared = this.#shared,
        level = this.#level;
      shared.checkAborted();
      shared.reset(shared.probeOut);
      shared.reset(shared.buildOut);
      shared.reset(shared.buildPart);
      shared.closeProbeDicts();
      const matches = shared.kind === "right" || shared.kind === "full";
      const types = matches
        ? [...this.spec.buildTypes, { kind: "bool" } as PhysicalType]
        : this.spec.buildTypes;
      const build = new RecordCheckpoint(
        shared.io,
        shared.context.spill,
        types,
        this.spec.buildKeys,
      );
      let probe: RecordCheckpoint | null = null;
      try {
        await level.flushStaging("build");
        await level.flushStaging("probe");
        for (let k = 0; k < level.store.chunkCount; k++) {
          shared.checkAborted();
          const columns: Vector[] = this.spec.buildTypes.map((_, c) => level.chunkVector(c, k));
          const rows = columns[0]?.length ?? 0;
          if (matches)
            columns.push(
              matchVector(
                rows,
                level.matched?.subarray(
                  k * level.store.chunkRows,
                  k * level.store.chunkRows + rows,
                ),
              ),
            );
          await build.write(columns, 0, rows);
        }
        const copy = async (
          run: SpilledRun,
          records: RecordCheckpoint,
          side: "build" | "probe",
        ) => {
          const sourceTypes = side === "build" ? shared.buildTypes : this.spec.probeTypes;
          for (let p = 0; p < run.pages.length; p++) {
            shared.checkAborted();
            const ref = run.pages[p];
            if (!ref) throw new Error("Missing checkpoint source page");
            await shared.need(6 * ref.length + 64 * 1024);
            const page = await shared.readPage(run, p);
            try {
              const decoded = await shared.decode(page, sourceTypes);
              const columns: readonly Vector[] =
                side === "build" && matches && shared.initialMatchColumn < 0
                  ? [...decoded.columns, matchVector(decoded.rows)]
                  : decoded.columns;
              await records.write(columns, 0, decoded.rows);
            } finally {
              shared.releasePage(page);
            }
          }
        };
        const parts = level.parts;
        if (parts) {
          if (parts.nullBuild && parts.nullBuild.rows > 0)
            await copy(parts.nullBuild, build, "build");
          for (let p = 0; p < parts.fanout; p++) {
            const run = parts.build[p];
            if (run && !parts.resident[p]) await copy(run, build, "build");
          }
        }
        await build.seal();
        probe = new RecordCheckpoint(
          shared.io,
          shared.context.spill,
          this.spec.probeTypes,
          this.spec.probeKeys,
        );
        if (parts)
          for (let p = 0; p < parts.fanout; p++) {
            const run = parts.probe[p];
            if (run && !parts.resident[p]) await copy(run, probe, "probe");
          }
        await probe.seal();
        shared.checkAborted();
        this.#checkpointed = true;
        return new JoinCheckpoint(build, probe, this.#built, matches, { ...this.profile });
      } catch (error) {
        await Promise.allSettled([build.close(), probe?.close()]);
        throw error;
      }
    })();
    this.#trackPhase(work);
    return work;
  }

  /** Copies into new admitted state; the saved owner closes only after success.
   * Prior resident probes are absent. Deferred probes stay deferred until finish. */
  restore(saved: JoinCheckpoint): Promise<void> {
    if (
      this.#phaseWork ||
      this.#built ||
      this.#level.totalBuildRows ||
      this.#closed ||
      this.#restoreStarted
    )
      return Promise.reject(new TypeError("Join restore requires a new admitted operator"));
    this.#restoreStarted = true;
    const work = (async () => {
      const shared = this.#shared,
        level = this.#level;
      shared.checkAborted();
      if (saved.hasMatches !== shared.initialMatchColumn >= 0)
        throw new TypeError("Join restore schema was not selected at construction");
      await level.spill();
      await saved.build.read(
        shared.io,
        async (columns, rows) => {
          await level.addBuild(columns, null, 0, rows);
          await level.flushStaging("build");
        },
        saved.progressBytes,
      );
      if (saved.buildComplete) {
        if (!(await shared.sliced(level.buildTableJob(shared.pool))))
          throw noRoom("join", JoinTable.estimateBytes(shared.layout, 0), "an empty table");
        this.#built = true;
      }
      await saved.probe.read(
        shared.io,
        async (columns, rows) => {
          const parts = level.parts;
          if (!parts) throw new Error("Missing restored join partitions");
          const keys = this.spec.probeKeys.map((c) => columnOf(columns, c));
          for (let at = 0, n = rows; at < rows; at += n) {
            const most = Math.min(2 * n, rows - at);
            n = await extractSome(shared, keys, null, at, most, shared.scratch);
            const counts = level.groupByPartition(null, at, n, false);
            // `order` is overwritten by the next rows; the keys' room is the staging step's.
            const order = shared.order.slice(0, n);
            shared.resetKeys();
            for (let p = 0; p < parts.fanout; p++) {
              const start = counts[p] ?? 0;
              const count = (counts[p + 1] ?? 0) - start;
              if (count) await level.stageProbe(p, columns, order, start, count);
            }
          }
          await level.flushStaging("probe");
        },
        saved.progressBytes,
      );
      shared.checkAborted();
      Object.assign(shared.profile, saved.profile);
      await saved.close();
      this.#priorSpilled = saved.spilledBytes;
    })();
    this.#trackPhase(work);
    return work;
  }

  #trackPhase(work: Promise<unknown>): void {
    const settled = work.then(
      () => undefined,
      () => undefined,
    );
    this.#phaseWork = settled;
    void settled.then(() => {
      if (this.#phaseWork === settled) this.#phaseWork = null;
    });
  }

  #fail(error: unknown): never {
    this.abort(error);
    throw error;
  }

  /** @internal */
  pushBuild(batch: Batch, transfer?: Transfer): PushResult {
    if (this.#built) throw new TypeError("The join's build has finished");
    if (this.#checkpointed || this.#phaseWork)
      throw new TypeError("The join's input is checkpointed");
    const shared = this.#shared;
    if (shared.initialMatchColumn >= 0)
      batch = {
        ...batch,
        columns: [...batch.columns, matchVector(batch.length)],
      };
    shared.checkAborted();
    const count = batch.selection === null ? batch.length : batch.selection.count;
    shared.profile.buildRows += count;
    const ids = batch.selection?.rows ?? null;
    let result: MaybePromise<void>;
    if (shared.layout.family === "enc") {
      const keys = this.spec.buildKeys.map((c) => columnOf(batch.columns, c));
      const first = keyStepRows(keys, ids, 0, count, KEY_STEP_BYTES / 2);
      if (first < count) result = this.#buildParts(batch.columns, ids, count, keys, first);
      else result = this.#level.addBuild(batch.columns, ids, 0, count);
    } else {
      result = this.#level.addBuild(batch.columns, ids, 0, count);
    }
    if (!isPromise(result)) {
      transfer?.release();
      return "ready";
    }
    this.#pending = result.then(
      () => transfer?.release(),
      (error: unknown) => {
        transfer?.release();
        this.#fail(error);
      },
    );
    return "blocked";
  }

  /**
   * A build batch with more key bytes than one step: added in parts of at most that (one row at
   * least), a task yield and the abort check between them.
   */
  async #buildParts(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    keys: readonly Vector[],
    first: number,
  ): Promise<void> {
    const shared = this.#shared;
    let at = 0;
    let n = first;
    for (;;) {
      const added = this.#level.addBuild(columns, ids, at, n);
      if (isPromise(added)) await added;
      at += n;
      if (at >= count) return;
      await yieldTask();
      shared.checkAborted();
      n = keyStepRows(keys, ids, at, count - at, KEY_STEP_BYTES / 2);
    }
  }

  /** @internal */
  ready(): Promise<void> {
    const pending = this.#pending ?? Promise.resolve();
    this.#pending = null;
    return pending;
  }

  /** @internal */
  finishBuild(): MaybePromise<void> {
    const shared = this.#shared;
    let result: MaybePromise<void>;
    try {
      shared.checkAborted();
      result = this.#level.endBuild();
    } catch (error) {
      this.#fail(error);
    }
    // Then the runtime filters, sliced too; the probe may start once they are published.
    const publish = (): MaybePromise<void> => {
      const published = shared.sliced(this.#publishJob());
      if (!isPromise(published)) {
        this.#built = true;
        return;
      }
      return published.then(
        () => {
          this.#built = true;
        },
        (error: unknown) => this.#fail(error),
      );
    };
    if (!isPromise(result)) {
      try {
        return publish();
      } catch (error) {
        this.#fail(error);
      }
    }
    return result.then(publish, (error: unknown) => this.#fail(error));
  }

  *#publishJob(): SlicedJob<void> {
    const level = this.#level;
    if (level.parts !== null || this.spec.publishes.length === 0) return;
    const filters: JoinRuntimeFilter[] = [];
    for (const { id, key } of this.spec.publishes) {
      const column = this.spec.buildKeys[key];
      if (column === undefined) throw new RangeError("Runtime filter key out of range");
      let filter = yield* JoinRuntimeFilter.buildJob(
        id,
        level.store,
        column,
        this.spec.nullSafe[key] === true,
        this.#shared.charge,
        BATCH_ROWS,
        this.#shared.slice,
      );
      if (filter === null && level.releaseOptionalBuildDicts()) {
        filter = yield* JoinRuntimeFilter.buildJob(
          id,
          level.store,
          column,
          this.spec.nullSafe[key] === true,
          this.#shared.charge,
          BATCH_ROWS,
          this.#shared.slice,
        );
      }
      if (filter !== null) filters.push(filter);
    }
    this.runtimeFilters = filters;
  }

  /** @internal */
  pushProbe(batch: Batch): PushResult {
    if (!this.#built) throw new TypeError("The join's build has not finished");
    if (this.#checkpointed || this.#phaseWork)
      throw new TypeError("The join's input is checkpointed");
    this.#shared.checkAborted();
    // No fresh slice per push: the task clock's start is the task's, so short pushes
    // whose output blocks with a resolved ready still come due and yield.
    // More key bytes than one step: the batch goes through in parts (raw keys count a
    // dictionary once, since they hash and look up each distinct entry once).
    const selection = batch.selection;
    const active = selection === null ? batch.length : selection.count;
    // Encoded keys are encoded per part (by logical bytes); raw and word keys spend the work
    // budget inside the probe itself (hashing and comparing resume across yields).
    if (this.#shared.layout.family === "enc") {
      const keys = this.spec.probeKeys.map((c) => columnOf(batch.columns, c));
      const ids = selection?.rows ?? null;
      const first = keyStepRows(keys, ids, 0, active, KEY_STEP_BYTES / 2);
      if (first < active) {
        this.#pending = this.#probeParts(batch, keys, active, first, false).catch(
          (error: unknown) => this.#fail(error),
        );
        return "blocked";
      }
    }
    this.#prober.start(batch, this.#level, null);
    let step: Step;
    try {
      step = this.#prober.run();
    } catch (error) {
      this.#fail(error);
    }
    if (step === DONE) return "ready";
    this.#pending = this.#prober.continue(step).catch((error: unknown) => this.#fail(error));
    return "blocked";
  }

  /** A probe batch in parts of at most one step of key bytes (ascending sub-selections). */
  async #probeParts(
    batch: Batch,
    keys: readonly Vector[],
    active: number,
    first: number,
    raw: boolean,
  ): Promise<void> {
    const shared = this.#shared;
    const ids = batch.selection?.rows ?? null;
    let at = 0;
    let n = first;
    for (;;) {
      const rows = new Uint16Array(n);
      for (let k = 0; k < n; k++) rows[k] = ids === null ? at + k : (ids[at + k] ?? 0);
      this.#prober.start(
        { length: batch.length, columns: batch.columns, selection: { rows, count: n } },
        this.#level,
        null,
      );
      await this.#prober.continue(this.#prober.run());
      at += n;
      if (at >= active) return;
      await yieldTask();
      shared.checkAborted();
      n = keyStepRows(keys, ids, at, active - at, KEY_STEP_BYTES / 2, !raw);
    }
  }

  /** @internal */
  finishProbe(): MaybePromise<void> {
    this.#finishing = true;
    const shared = this.#shared;
    const level = this.#level;
    const downstream = shared.downstream;
    if (downstream === null) throw new TypeError("The join's probe has no downstream");
    try {
      shared.checkAborted();
    } catch (error) {
      this.#fail(error);
    }
    if (level.parts === null && level.matched === null) {
      this.#release();
      return downstream.finish();
    }
    return this.#finishLevel(level).then(
      async () => {
        this.#release();
        // A spilled join ends only once its spill space is given back (or fails with why not).
        await this.closed;
        await downstream.finish();
      },
      (error: unknown) => this.#fail(error),
    );
  }

  /**
   * Ends one round of probe rows and keeps the build for the next (exec/recursive.ts: each level
   * of a recursion probes the same build side). A resident build already emitted every row. A
   * spilled one now joins the probe rows held back for its spilled partitions, reading those
   * build partitions again each round.
   */
  finishRound(): MaybePromise<void> {
    const level = this.#level;
    if (level.matched !== null) throw new TypeError("A right or full join has no rounds");
    if (level.parts === null) return;
    return this.#finishLevel(level, true).catch((error: unknown) => this.#fail(error));
  }

  /** Ends a round and drops the build rows, so that another build can follow. */
  async rebuild(): Promise<void> {
    await this.finishRound();
    const shared = this.#shared;
    shared.checkAborted();
    const parts = this.#level.parts;
    this.#prober.release();
    shared.closeProbeDicts();
    this.#level.close();
    if (parts !== null) {
      if (parts.nullBuild !== null) await shared.files.release(parts.nullBuild);
      for (const run of parts.build) await shared.files.release(run);
    }
    this.#level = new Level(shared, 0, true);
    this.#built = false;
  }

  /**
   * Emits `level`'s unmatched build rows (right/full) and joins its spilled partitions. With
   * `keep`, the build stays and the probe side starts again empty.
   */
  async #finishLevel(level: Level, keep = false): Promise<void> {
    const shared = this.#shared;
    await level.flushStaging("probe");
    if (!keep) await this.#emitUnmatchedBuild(level);
    const parts = level.parts;
    const total = level.totalBuildRows;
    if (!keep) level.close();
    if (parts === null) return;
    if (!keep && parts.nullBuild !== null) {
      if (parts.nullBuild.rows > 0) await this.#emitUnmatchedSpilledBuild(parts.nullBuild);
      await shared.files.release(parts.nullBuild);
    }
    for (let p = 0; p < parts.fanout; p++) {
      shared.checkAborted();
      const paced = shared.pace();
      if (paced !== null) await paced;
      const build = parts.build[p];
      const probe = parts.probe[p];
      if (build === undefined || probe === undefined || parts.resident[p] === true) continue;
      if (this.#partitionMatters(build, probe)) {
        shared.releaseOutputs();
        shared.fillPool();
        if (probe.rows === 0 && (this.spec.kind === "right" || this.spec.kind === "full")) {
          await this.#emitUnmatchedSpilledBuild(build);
        } else {
          shared.profile.spillPasses++;
          const heavy =
            parts.fanout === 1 ||
            build.rows === 0 ||
            (build.rows > 1 && build.rows === total) ||
            level.level + 1 > MAX_LEVEL ||
            ((build.rows === 1 || parts.sameHash[p] === 1) && this.#rowsFitChunks(build, probe));
          if (heavy) await this.#chunked(level.level + 1, build, probe);
          else if (
            this.#canSwap(build, probe) &&
            (await this.#trySwappedJoin(level.level + 1, build, probe))
          ) {
            shared.profile.swappedPartitions = (shared.profile.swappedPartitions ?? 0) + 1;
          } else {
            await this.#subJoin(level.level + 1, build, probe);
          }
        }
      }
      if (!keep) await shared.files.release(build);
      await shared.files.release(probe);
      if (keep) parts.probe[p] = new SpilledRun(null, parts.probeFile);
    }
  }

  #partitionMatters(build: SpilledRun, probe: SpilledRun): boolean {
    const kind = this.spec.kind;
    if (kind === "inner" || kind === "semi") return build.rows > 0 && probe.rows > 0;
    if (kind === "right") return build.rows > 0;
    if (kind === "full") return build.rows > 0 || probe.rows > 0;
    return probe.rows > 0;
  }

  /**
   * Whether chunk mode holds any row of the pair without a loan: a page, its row in the store or as
   * a key, and a probe page beside them. Splitting cannot part build rows of one hash, but it parts
   * them from probe rows of another, and then a wide row that nothing matches is never loaded.
   */
  #rowsFitChunks(build: SpilledRun, probe: SpilledRun): boolean {
    let buildPage = 0;
    for (const ref of build.pages) buildPage = Math.max(buildPage, ref.length);
    let probePage = 0;
    for (const ref of probe.pages) probePage = Math.max(probePage, ref.length);
    return 4 * buildPage + 2 * probePage <= this.#shared.pool.room;
  }

  /**
   * Whether a spilled partition pair may swap build and probe to build on the smaller probe side.
   * An `oldestFirst` join never does: a swapped table is not chained oldest first, so the rows of
   * one side would meet their matches out of order.
   */
  #canSwap(build: SpilledRun, probe: SpilledRun): boolean {
    const kind = this.spec.kind;
    if (kind !== "inner" && kind !== "left" && kind !== "right" && kind !== "full") return false;
    if (
      this.spec.residual !== null ||
      this.spec.oldestFirst === true ||
      this.#shared.initialMatchColumn >= 0
    )
      return false;
    if (probe.rows === 0 || build.rows === 0) return false;
    if (probe.bytes >= build.bytes * 0.75) return false;
    const { pageTarget, pageFixed } = this.#shared.buffers;
    const maxNormalPage = pageTarget + pageFixed + 16 * 1024;
    for (const ref of probe.pages) if (ref.length > maxNormalPage) return false;
    for (const ref of build.pages) if (ref.length > maxNormalPage) return false;
    return true;
  }

  /**
   * Builds a hash table on the smaller spilled `probe` partition in `SubCharge` and streams the
   * larger `build` partition through it, preserving exact `[probeCols, buildCols]` output order.
   * Returns false (leaving all charges released) if `probe` does not fit in memory.
   */
  async #trySwappedJoin(level: number, build: SpilledRun, probe: SpilledRun): Promise<boolean> {
    const shared = this.#shared;
    const kind = this.spec.kind;
    const probeKeySet = new Set(this.spec.probeKeys);
    const droppedProbe = new Set<number>();
    for (const c of shared.unusedProbe) if (!probeKeySet.has(c)) droppedProbe.add(c);
    let buildPage = 0;
    for (const ref of build.pages) buildPage = Math.max(buildPage, ref.length);
    let probePage = 0;
    for (const ref of probe.pages) probePage = Math.max(probePage, ref.length);
    const keyPage = shared.keyPages.get(build) ?? 0;
    const outputReserve = 64 * 1024;
    const probeTiers = shared.runTiers.get(probe);
    const buildTiers = shared.runTiers.get(build);
    const probeVarlens = varlenCount(this.spec.probeTypes, shared.probeGatherColumns);
    const buildVarlens = varlenCount(shared.buildTypes, shared.gatherColumns);
    const probeRowReserve =
      shared.probeGatherColumns.length === 0
        ? 0
        : shared.probeOut.stepBytesForTiers(probeTiers, shared.probeGatherColumns) +
          oneRowVarlenReserve(probeVarlens, probePage, shared.probeOut.targetBytes);
    const buildRowReserve =
      shared.gatherColumns.length === 0
        ? 0
        : shared.buildPart.stepBytesForTiers(buildTiers, shared.gatherColumns) +
          oneRowVarlenReserve(buildVarlens, buildPage, shared.buildPart.targetBytes);
    const keep = shared.replayKeep(
      buildPage + Math.max(2 * keyPage, probeRowReserve + buildRowReserve) + outputReserve,
    );
    const subCharge = new SubCharge(shared.charge, shared.pool, keep);
    const swapChunkRows = fitSpillChunkRows(
      this.spec.probeTypes,
      droppedProbe,
      probe.rows,
      Math.max(shared.buffers.leastStore, (shared.pool.lastingRoom - keep) >>> 1),
    );
    const swapStore = new ColumnStore(this.spec.probeTypes, subCharge, {
      chunkRows: swapChunkRows,
      ...(droppedProbe.size > 0 ? { skipped: droppedProbe } : {}),
    });
    let swapTable: JoinTable | null = null;
    let swapMatched: Uint8Array | null = null;
    let swapMatchedBytes = 0;
    const step = new RowStep(shared.io, "join", "one pair of rows");
    const loans = shared.pool.loans;
    try {
      for (let i = 0; i < probe.pages.length; i++) {
        const paced = shared.pace();
        if (paced !== null) await paced;
        const page = await shared.readPage(probe, i);
        try {
          const { rows, columns } = await shared.decode(page, this.spec.probeTypes);
          shared.checkAborted();
          if (swapStore.append(columns, null, 0, rows) < rows) return false;
        } finally {
          shared.releasePage(page);
        }
      }
      const built = await shared.sliced(
        JoinTable.buildJob(
          swapStore,
          this.spec.probeKeys,
          shared.layout,
          level,
          subCharge,
          shared.scratch,
          shared.slice,
          { direct: false, slotScratch: shared.slotScratch },
        ),
      );
      if (built === null) return false;
      swapTable = built;
      if (kind === "left" || kind === "full") {
        if (!subCharge.allocate(swapStore.rows)) return false;
        swapMatchedBytes = swapStore.rows;
        swapMatched = new Uint8Array(swapStore.rows);
      }
      shared.profile.maxLevel = Math.max(shared.profile.maxLevel ?? 0, level);
      const next = swapTable.next;
      const trackBuildMiss = kind === "right" || kind === "full";
      const gatherBuildCols = new Array<Vector>(shared.gatherColumns.length);

      const flushPairs = async (buildCols: readonly Vector[], pairCount: number): Promise<void> => {
        if (pairCount === 0) return;
        for (let j = 0; j < shared.gatherColumns.length; j++)
          gatherBuildCols[j] = columnOf(buildCols, shared.gatherColumns[j] ?? 0);
        let at = 0;
        while (at < pairCount) {
          if (!step.held) {
            shared.reset(shared.probeOut);
            shared.reset(shared.buildPart);
          }
          const left = pairCount - at;
          const tried = step.held ? 1 : Math.min(left, shared.pairLimit);
          let limit = tried;
          let taken: number;
          for (;;) {
            taken =
              shared.probeGatherColumns.length === 0
                ? limit
                : shared.probeOut.appendFrom(
                    swapStore,
                    shared.probeGatherColumns,
                    shared.pairBuild,
                    at,
                    limit,
                  );
            const built =
              shared.gatherColumns.length === 0
                ? taken
                : shared.buildPart.append(gatherBuildCols, shared.pairProbe, at, taken);
            if (built > 0 || taken <= 1) {
              if (built < taken) {
                if (shared.probeGatherColumns.length > 0) shared.probeOut.truncate(built);
                taken = built;
              }
              break;
            }
            shared.probeOut.reset(true);
            shared.buildPart.reset(true);
            limit = Math.max(1, taken >> 1);
          }
          if (!step.held) shared.tookPairs(taken, tried, left);
          if (taken === 0) {
            shared.probeOut.reset(true);
            shared.buildPart.reset(true);
            await step.ask(
              (shared.probeGatherColumns.length === 0
                ? 0
                : shared.probeOut.appendFromNeed(
                    swapStore,
                    shared.probeGatherColumns,
                    shared.pairBuild[at] ?? 0,
                  )) +
                (shared.gatherColumns.length === 0
                  ? 0
                  : shared.buildPart.appendNeed(gatherBuildCols, shared.pairProbe[at] ?? 0)),
            );
            shared.checkAborted();
            continue;
          }
          const pCols = shared.matchedProbeColumns(taken);
          const bCols = shared.matchedBuildColumns(pCols, taken);
          const outCols = shared.outColumns;
          const pLen = pCols.length;
          for (let c = 0; c < pLen; c++) outCols[c] = columnOf(pCols, c);
          for (let c = 0; c < bCols.length; c++) outCols[pLen + c] = columnOf(bCols, c);
          if (
            shared.emit({ length: taken, columns: outCols.slice(), selection: null }) === BLOCKED
          ) {
            await shared.waitDownstream();
            shared.checkAborted();
          }
          step.end();
          at += taken;
          const paced = shared.pace();
          if (paced !== null) await paced;
        }
      };

      for (let i = 0; i < build.pages.length; i++) {
        const paced = shared.pace();
        if (paced !== null) await paced;
        shared.reset(shared.probeOut);
        shared.reset(shared.buildOut);
        shared.reset(shared.buildPart);
        shared.resetKeys();
        const ref = build.pages[i];
        if (!ref) throw new Error("Missing build spill page");
        const rowPairReserve =
          (shared.probeGatherColumns.length === 0
            ? 0
            : shared.probeOut.stepBytesFromStore(swapStore, shared.probeGatherColumns) +
              oneRowVarlenReserve(probeVarlens, probePage, shared.probeOut.targetBytes)) +
          (shared.gatherColumns.length === 0
            ? 0
            : shared.buildPart.stepBytesForTiers(buildTiers, shared.gatherColumns) +
              oneRowVarlenReserve(buildVarlens, ref.length, shared.buildPart.targetBytes));
        const keyPage = shared.keyPages.get(build) ?? 0;
        const wanted = ref.length + Math.max(2 * keyPage, rowPairReserve) + 64 * 1024;
        shared.yieldOutputs(wanted);
        await shared.needUpTo(ref.length + keyPage + 64 * 1024, wanted);
        const unpin = shared.pool.pinStep();
        const page = await shared.readPage(build, i);
        try {
          const { rows, columns } = await shared.decode(page, shared.buildTypes);
          shared.checkAborted();
          const keyCols = this.spec.buildKeys.map((c) => columnOf(columns, c));
          let missN = 0;
          const missRows = shared.out.rows;
          for (let at = 0, n = rows; at < rows; at += n) {
            const most = Math.min(2 * n, rows - at);
            n = await extractSome(shared, keyCols, null, at, most, shared.scratch);
            await shared.sliced(
              swapTable.lookupJob(shared.scratch, n, shared.heads, shared.work, shared.slice),
            );
            shared.resetKeys();
            let pairN = 0;
            for (let k = 0; k < n; k++) {
              let cur = shared.heads[k] ?? 0;
              if (cur === 0) {
                if (trackBuildMiss) missRows[missN++] = at + k;
                continue;
              }
              while (cur !== 0) {
                const pRow = cur - 1;
                if (swapMatched !== null) swapMatched[pRow] = 1;
                shared.pairBuild[pairN] = pRow;
                shared.pairProbe[pairN] = at + k;
                pairN++;
                cur = next === null ? 0 : (next[pRow] ?? 0);
                if (pairN === BATCH_ROWS) {
                  await flushPairs(columns, pairN);
                  pairN = 0;
                }
              }
            }
            if (pairN > 0) await flushPairs(columns, pairN);
          }
          if (missN > 0) {
            shared.out.count = missN;
            const outCols = [
              ...shared.probeNulls.map((v) => withLength(v, rows)),
              ...columns.slice(0, this.spec.buildTypes.length),
            ];
            if (
              shared.emit({ length: rows, columns: outCols, selection: shared.out }) === BLOCKED
            ) {
              await shared.waitDownstream();
              shared.checkAborted();
            }
          }
        } finally {
          shared.releasePage(page);
          unpin();
        }
      }

      if (swapMatched !== null) {
        const ids = shared.pairBuild;
        let n = 0;
        const flushUnmatchedProbe = async () => {
          let at = 0;
          while (at < n) {
            if (!step.held) shared.reset(shared.probeOut);
            const taken =
              shared.probeGatherColumns.length === 0
                ? n - at
                : shared.probeOut.appendFrom(
                    swapStore,
                    shared.probeGatherColumns,
                    ids,
                    at,
                    step.held ? 1 : n - at,
                  );
            if (taken === 0) {
              shared.probeOut.reset(true);
              await step.ask(
                shared.probeOut.appendFromNeed(swapStore, shared.probeGatherColumns, ids[at] ?? 0),
              );
              shared.checkAborted();
              continue;
            }
            const outCols = [
              ...shared.matchedProbeColumns(taken),
              ...shared.buildNulls.map((v) => withLength(v, taken)),
            ];
            if (shared.emit({ length: taken, columns: outCols, selection: null }) === BLOCKED) {
              await shared.waitDownstream();
              shared.checkAborted();
            }
            step.end();
            at += taken;
            const p = shared.pace();
            if (p !== null) await p;
          }
          n = 0;
        };
        for (let pRow = 0; pRow < swapStore.rows; pRow++) {
          if ((pRow & (SLICE_ROWS - 1)) === SLICE_ROWS - 1) {
            const p = shared.pace();
            if (p !== null) await p;
          }
          if (swapMatched[pRow] === 1) continue;
          ids[n++] = pRow;
          if (n === BATCH_ROWS) await flushUnmatchedProbe();
        }
        if (n > 0) await flushUnmatchedProbe();
      }
      shared.noteReplayLoans(loans);
      return true;
    } finally {
      step.end();
      swapTable?.close();
      if (swapMatchedBytes > 0) subCharge.free(swapMatchedBytes);
      swapStore.close();
      shared.reset(shared.probeOut);
      shared.reset(shared.buildOut);
      shared.reset(shared.buildPart);
      shared.resetKeys();
      shared.pool.settle();
    }
  }

  /** Right/full: streams a spilled build run of unmatched rows directly to downstream. */
  async #emitUnmatchedSpilledBuild(run: SpilledRun): Promise<void> {
    const shared = this.#shared;
    const matchCol = shared.initialMatchColumn;
    for (let i = 0; i < run.pages.length; i++) {
      const paced = shared.pace();
      if (paced !== null) await paced;
      const ref = run.pages[i];
      if (!ref) throw new Error("Missing unmatched build spill page");
      await shared.need(ref.length + 64 * 1024);
      const page = await shared.readPage(run, i);
      try {
        const { rows, columns } = await shared.decode(page, shared.buildTypes);
        shared.checkAborted();
        if (rows === 0) continue;
        let selection: Selection | null = null;
        if (matchCol >= 0) {
          const flags = (columnOf(columns, matchCol).data as { values: Uint8Array }).values;
          shared.out.count = 0;
          for (let r = 0; r < rows; r++)
            if (flags[r] !== 1) shared.out.rows[shared.out.count++] = r;
          if (shared.out.count === 0) continue;
          selection = shared.out;
        }
        const outCols = [
          ...shared.probeNulls.map((v) => withLength(v, rows)),
          ...columns.slice(0, this.spec.buildTypes.length),
        ];
        if (shared.emit({ length: rows, columns: outCols, selection }) === BLOCKED) {
          await shared.waitDownstream();
          shared.checkAborted();
        }
      } finally {
        shared.releasePage(page);
      }
    }
  }

  /** Joins one spilled partition pair one level down (it may partition again). */
  async #subJoin(level: number, build: SpilledRun, probe: SpilledRun): Promise<void> {
    const shared = this.#shared;
    shared.profile.maxLevel = Math.max(shared.profile.maxLevel ?? 0, level);
    let buildPage = 0;
    for (const ref of build.pages) buildPage = Math.max(buildPage, ref.length);
    let probePage = 0;
    for (const ref of probe.pages) probePage = Math.max(probePage, ref.length);
    const keyPage = shared.keyPages.get(probe) ?? 0;
    const outputReserve = 64 * 1024;
    const buildTiers = shared.runTiers.get(build);
    const probeTiers = shared.runTiers.get(probe);
    const buildVarlens = varlenCount(shared.buildTypes);
    const probeVarlens = varlenCount(this.spec.probeTypes, shared.probeGatherColumns);
    const needsBuildOut =
      shared.gatherColumns.length > 0 || this.spec.kind === "right" || this.spec.kind === "full";
    const buildRowReserve = !needsBuildOut
      ? 0
      : Math.max(
          shared.buildOut.stepBytesForTiers(buildTiers, shared.buildColumns),
          shared.buildPart.stepBytesForTiers(buildTiers, shared.gatherColumns),
        ) + oneRowVarlenReserve(buildVarlens, buildPage, shared.buildOut.targetBytes);
    const probeRowReserve =
      shared.probeGatherColumns.length === 0
        ? 0
        : shared.probeOut.stepBytesForTiers(probeTiers, shared.probeGatherColumns) +
          oneRowVarlenReserve(probeVarlens, probePage, shared.probeOut.targetBytes);
    // A partition that splits again stages its rows beside the store.
    const staging = stagingBytes(shared.buildTypes, shared.buffers) + shared.buffers.pageTarget;
    const replayStep =
      probePage + Math.max(2 * keyPage, probeRowReserve + buildRowReserve) + outputReserve;
    const replayKeep = shared.replayKeep(Math.max(replayStep, staging), staging);
    const subCharge = new SubCharge(shared.charge, shared.pool, replayKeep);
    const subChunkRows = fitSpillChunkRows(
      shared.buildTypes,
      shared.droppedBuild,
      build.rows,
      Math.max(shared.buffers.leastStore, (shared.pool.lastingRoom - replayKeep) >>> 1),
    );
    const sub = new Level(shared, level, true, subCharge, subChunkRows);
    sub.maxBuildPage = buildPage;
    let fallbackToChunked = false;
    try {
      for (let i = 0; i < build.pages.length; i++) {
        const paced = shared.pace();
        if (paced !== null) await paced;
        const ref = build.pages[i];
        if (!ref) throw new Error("Missing build spill page");
        const step = 2 * ref.length + (shared.keyPages.get(build) ?? 0) + 64 * 1024;
        await sub.pageRoom("build", step, step);
        const page = await shared.readPage(build, i);
        try {
          const { rows, columns } = await shared.decode(page, shared.buildTypes);
          shared.checkAborted();
          if (!(await sub.addPage(page.bytes, rows, columns, build.bytes))) {
            fallbackToChunked = true;
            break;
          }
        } finally {
          shared.resetKeys();
          shared.releasePage(page);
        }
      }
      if (!fallbackToChunked) {
        if (sub.parts === null && sub.store.rows <= 1) {
          if (!(await shared.sliced(sub.buildTableJob()))) {
            fallbackToChunked = true;
          }
        } else {
          await sub.endBuild(build.bytes);
        }
      }
      if (!fallbackToChunked) {
        await this.#replay(probe, sub, null);
        await this.#finishLevel(sub);
      }
    } finally {
      sub.close();
    }
    if (fallbackToChunked) await this.#chunked(level, build, probe);
  }

  /** Streams a probe run's pages through `level`. */
  async #replay(probe: SpilledRun, level: Level, chunk: ChunkState | null): Promise<void> {
    const shared = this.#shared;
    const loans = shared.pool.loans;
    let ordinal = 0;
    for (let i = 0; i < probe.pages.length; i++) {
      const paced = shared.pace();
      if (paced !== null) await paced;
      shared.reset(shared.probeOut);
      shared.reset(shared.buildOut);
      shared.reset(shared.buildPart);
      shared.resetKeys();
      const ref = probe.pages[i];
      if (!ref) throw new Error("Missing probe spill page");
      const keyBytes = shared.keyPages.get(probe) ?? 0;
      // A pair of rows is gathered while the page's step is held, so the step covers both. The one
      // row of a single-row table is lent to the output as it is, and needs no room there.
      const pinProbe = level.parts === null;
      // Rows that go on to partitions of their own pair up without the step where the pool holds
      // the floor of the full buffers.
      const pairReserve =
        pinProbe || shared.buffers !== FULL_BUFFERS
          ? (shared.probeGatherColumns.length === 0
              ? 0
              : shared.probeOut.stepBytesForTiers(
                  shared.runTiers.get(probe),
                  shared.probeGatherColumns,
                ) +
                oneRowVarlenReserve(
                  varlenCount(this.spec.probeTypes, shared.probeGatherColumns),
                  ref.length,
                  shared.probeOut.targetBytes,
                )) +
            (shared.gatherColumns.length === 0 || level.store.rows <= 1
              ? 0
              : shared.buildPart.stepBytesFromStore(level.store, shared.gatherColumns) +
                oneRowVarlenReserve(
                  varlenCount(shared.buildTypes, shared.gatherColumns),
                  level.maxBuildPage,
                  shared.buildPart.targetBytes,
                ))
          : 0;
      const pageStep =
        ref.length +
        (chunk === null && level.parts !== null
          ? Math.min(ref.length, shared.buffers.pageTarget)
          : 0) +
        keyBytes +
        64 * 1024;
      const wanted = pageStep + pairReserve + (pinProbe ? keyBytes : 0);
      shared.yieldOutputs(wanted);
      await level.pageRoom("probe", pageStep, wanted);
      const unpin = pinProbe ? shared.pool.pinStep() : null;
      const page = await shared.readPage(probe, i);
      try {
        const { rows, columns } = await shared.decode(page, this.spec.probeTypes);
        shared.checkAborted();
        if (rows > BATCH_ROWS) throw new RangeError("A probe spill page holds more than a batch");
        if (chunk === null && (await level.forwardPage("probe", page.bytes, rows, columns))) {
          ordinal += rows;
          continue;
        }
        if (chunk !== null) chunk.base = ordinal;
        this.#prober.start({ length: rows, columns, selection: null }, level, chunk);
        await this.#prober.continue(this.#prober.run());
        ordinal += rows;
      } finally {
        shared.releasePage(page);
        unpin?.();
      }
    }
    // A level that split again also borrows for the rows it stages, beside no store.
    if (level.parts === null) shared.noteReplayLoans(loans);
  }

  /**
   * Chunk mode: tables over as many build pages as fit, the whole probe run replayed against
   * each, per-probe-row state kept across chunks, then a final replay for unmatched/mark rows.
   */
  async #chunked(level: number, build: SpilledRun, probe: SpilledRun): Promise<void> {
    const shared = this.#shared;
    shared.profile.maxLevel = Math.max(shared.profile.maxLevel ?? 0, level);
    shared.resetKeys();
    const kind = this.spec.kind;
    const groupLayout =
      kind === "mark" && shared.correlated > 0
        ? new KeyLayout(
            shared.layout.types.slice(0, shared.correlated),
            shared.layout.nullSafe.slice(0, shared.correlated),
          )
        : null;
    const groupBytes =
      kind === "mark"
        ? 5 +
          (groupLayout
            ? KeyScratch.bytes(groupLayout, BATCH_ROWS) +
              KeyScratch.bytes(groupLayout, 0) +
              JoinTable.estimateBytes(groupLayout, 1)
            : 0)
        : 0;
    const words = Math.ceil(probe.rows / 32) + 1;
    const stateBytes = words * 8;
    // The state lives across every chunk: from the pool's idle staging room, else the grant.
    const stateCharge: ByteCharge = shared.pool.allocate(stateBytes) ? shared.pool : shared.charge;
    if (stateCharge === shared.charge && !shared.charge.allocate(stateBytes))
      throw noRoom("join", stateBytes, "the matches of a spilled partition");
    const chunk: ChunkState = {
      matched: new Uint32Array(words),
      nulls: new Uint32Array(words),
      base: 0,
    };
    // The largest probe and build pages: one bounded step of the replay and unmatched output.
    let probePage = 0;
    for (const ref of probe.pages) probePage = Math.max(probePage, ref.length);
    let buildPage = 0;
    for (const ref of build.pages) buildPage = Math.max(buildPage, ref.length);
    try {
      // Rows load in row units from a cursor (page, row): a page is never one value.
      let page = 0;
      let row = 0;
      while (page < build.pages.length) {
        shared.checkAborted();
        shared.profile.chunkPasses++;
        // A chunk fills the pool's idle room but leaves the replay's steps theirs: one page in
        // flight and the output chunks' growth (including widest build row for multi-row chunks).
        const keyPage = shared.keyPages.get(probe) ?? 0;
        const outputReserve = 64 * 1024;
        const baseKeep = Math.max(probePage, keyPage) + probePage + outputReserve;
        const buildTiers = shared.runTiers.get(build);
        const probeTiers = shared.runTiers.get(probe);
        const buildVarlens = varlenCount(shared.buildTypes);
        const probeVarlens = varlenCount(this.spec.probeTypes, shared.probeGatherColumns);
        const needsBuildOut =
          shared.gatherColumns.length > 0 || kind === "right" || kind === "full";
        const buildRowReserve = !needsBuildOut
          ? 0
          : Math.max(
              shared.buildOut.stepBytesForTiers(buildTiers, shared.buildColumns),
              shared.buildPart.stepBytesForTiers(buildTiers, shared.gatherColumns),
            ) + oneRowVarlenReserve(buildVarlens, buildPage, shared.buildOut.targetBytes);
        const probeRowReserve =
          shared.probeGatherColumns.length === 0
            ? 0
            : shared.probeOut.stepBytesForTiers(probeTiers, shared.probeGatherColumns) +
              oneRowVarlenReserve(probeVarlens, probePage, shared.probeOut.targetBytes);
        const keep = shared.replayKeep(
          Math.max(
            baseKeep,
            probePage + Math.max(2 * keyPage, probeRowReserve + buildRowReserve) + outputReserve,
          ),
        );
        // A single-row chunk lends its build row to the output. A probe page of one row is lent as
        // well; a page of more has its pairs gathered, one probe row at a time if need be.
        // The output stores keep the fixed buffers their first batch creates, so a step pinned
        // across the replay owns those as well.
        const singleRowReplay =
          (shared.sharedPages.has(probe)
            ? Math.max(baseKeep, probePage + Math.max(2 * keyPage, probeRowReserve) + outputReserve)
            : probePage + 2 * keyPage + outputReserve) + shared.uncreatedOutputBytes(build, probe);
        // Only a reserved single-row load may use replay headroom temporarily.
        // Multi-row chunks use governor grant growth when free and fall back to pool lastingRoom.
        let loadingFirst = false;
        const subChunkCharge = new SubCharge(shared.charge, shared.pool, keep);
        let firstPoolBytes = 0;
        const chunkCharge: ByteCharge = {
          allocate: (bytes) => {
            if (loadingFirst) {
              if (!shared.pool.allocate(bytes, 0)) return false;
              firstPoolBytes += bytes;
              return true;
            }
            return subChunkCharge.allocate(bytes);
          },
          free: (bytes) => {
            const fromFirst = Math.min(bytes, firstPoolBytes);
            if (fromFirst > 0) {
              firstPoolBytes -= fromFirst;
              shared.pool.free(fromFirst);
            }
            const rest = bytes - fromFirst;
            if (rest > 0) subChunkCharge.free(rest);
          },
        };
        const chunkStoreRows = fitSpillChunkRows(
          shared.buildTypes,
          shared.droppedBuild,
          build.rows,
          // The page the rows come from is held beside the store.
          Math.max(shared.buffers.leastStore, (shared.pool.lastingRoom - keep - buildPage) >>> 1),
        );
        const sub = new Level(shared, level, false, chunkCharge, chunkStoreRows);
        sub.maxBuildPage = buildPage;
        const loaded: Array<{ page: number; from: number; count: number }> = [];
        let releaseStep: (() => void) | null = null;
        try {
          let reserved = false;
          while (page < build.pages.length) {
            const paced = shared.pace();
            if (paced !== null) await paced;
            const bytes = await shared.readPage(build, page);
            let full = false;
            let retry = 0;
            let retryAtLeast = 0;
            try {
              const { rows, columns } = await shared.decode(bytes, shared.buildTypes);
              shared.checkAborted();
              loadingFirst = reserved && sub.store.rows === 0;
              let taken = sub.store.append(columns, null, row, loadingFirst ? 1 : rows - row);
              loadingFirst = false;
              if (taken === 0 && sub.store.rows === 0) {
                if (reserved) throw noRoom("join", sub.store.appendNeed(columns, row), "a row");
                // Give the page back before reserving the step. Loading holds the page;
                // replay holds its headroom after that page is released. These peaks
                // overlap the build row/table, but not each other.
                const encodedKey =
                  shared.layout.family === "enc"
                    ? joinKeyPageBytes(
                        shared.spec.buildKeys.map((c) => columnOf(columns, c)),
                        rows,
                      )
                    : 0;
                const encodedGroup =
                  groupLayout?.family === "enc"
                    ? joinKeyPageBytes(
                        shared.spec.buildKeys
                          .slice(0, shared.correlated)
                          .map((c) => columnOf(columns, c)),
                        rows,
                      )
                    : 0;
                const loading = Math.max(bytes.charged, encodedKey + encodedGroup);
                retryAtLeast =
                  sub.store.appendNeed(columns, row) +
                  JoinTable.estimateBytes(shared.layout, 1) +
                  encodedKey +
                  encodedGroup +
                  loading +
                  groupBytes +
                  64 * 1024;
                retry = retryAtLeast + Math.max(0, singleRowReplay - loading);
                taken = 0;
              }
              if (taken > 0) loaded.push({ page, from: row, count: taken });
              row += taken;
              if (retry > 0) full = false;
              else if (row >= rows) {
                page++;
                row = 0;
              } else full = true;
            } finally {
              shared.releasePage(bytes);
            }
            if (retry > 0) {
              releaseStep ??= shared.pool.pinStep();
              await shared.needUpTo(retryAtLeast, retry);
              reserved = true;
              continue;
            }
            if (full || (reserved && sub.store.rows > 0)) break;
          }
          // The chunk's table; give rows back (halving) while it does not fit.
          // A single row cannot be halved: its complete table/key/replay transition
          // shares one pinned preflight through all intervening allocations/frees.
          const buildTable = async () => {
            if (sub.store.rows === 1) {
              shared.resetKeys();
              const key =
                shared.layout.family === "enc"
                  ? joinKeyPageBytes(
                      shared.spec.buildKeys.map((c) => sub.store.chunk(c, 0)),
                      1,
                    )
                  : 0;
              const groupKey =
                groupLayout?.family === "enc"
                  ? joinKeyPageBytes(
                      shared.spec.buildKeys
                        .slice(0, shared.correlated)
                        .map((c) => sub.store.chunk(c, 0)),
                      1,
                    )
                  : 0;
              releaseStep ??= shared.pool.pinStep();
              // The copied table key coexists with the encoder or replay peak.
              // Both bounds project the full key multiset, never the stored row.
              // The row may fit without using replay headroom while its encoded
              // table does not. Preflight BEFORE either table/key allocation.
              const table =
                JoinTable.estimateBytes(shared.layout, 1) +
                2 * (key + groupKey) +
                groupBytes +
                64 * 1024;
              await shared.needUpTo(table, table + Math.max(0, singleRowReplay - key - groupKey));
            }
            return shared.sliced(
              sub.buildTableJob(sub.store.rows === 1 ? shared.pool : chunkCharge),
            );
          };
          while (!(await buildTable())) {
            if (sub.store.rows <= 1)
              throw noRoom("join", JoinTable.estimateBytes(shared.layout, 1), "one row's table");
            let drop = sub.store.rows >> 1;
            sub.store.truncate(sub.store.rows - drop);
            while (drop > 0) {
              const last = loaded[loaded.length - 1];
              if (last === undefined) break;
              const take = Math.min(drop, last.count);
              last.count -= take;
              drop -= take;
              page = last.page;
              row = last.from + last.count;
              if (last.count === 0) loaded.pop();
            }
          }
          shared.resetKeys();
          if (probe.rows > 0) await this.#replay(probe, sub, chunk);
          await this.#emitUnmatchedBuild(sub);
        } finally {
          sub.close();
          shared.probeOut.reset(true);
          shared.buildOut.reset(true);
          shared.buildPart.reset(true);
          shared.resetKeys();
          releaseStep?.();
          shared.pool.settle();
        }
      }
      if (kind === "left" || kind === "full" || kind === "anti" || kind === "mark")
        await this.#emitFromState(probe, chunk);
    } finally {
      stateCharge.free(stateBytes);
    }
  }

  /** Final replay of chunk mode: probe rows by their folded state. */
  async #emitFromState(probe: SpilledRun, chunk: ChunkState): Promise<void> {
    const shared = this.#shared;
    const kind = this.spec.kind;
    let ordinal = 0;
    for (let i = 0; i < probe.pages.length; i++) {
      const paced = shared.pace();
      if (paced !== null) await paced;
      const page = await shared.readPage(probe, i);
      try {
        const { rows, columns } = await shared.decode(page, this.spec.probeTypes);
        shared.checkAborted();
        const out = shared.out;
        out.count = 0;
        let batch: Batch;
        if (kind === "mark") {
          const mark = shared.markOut;
          const values = (mark.data as { values: Uint8Array }).values;
          let validity: Uint32Array | null = null;
          for (let r = 0; r < rows; r++) {
            const isTrue = getBit(chunk.matched, ordinal + r);
            values[r] = isTrue ? 1 : 0;
            if (!isTrue && getBit(chunk.nulls, ordinal + r)) {
              if (validity === null) {
                validity = shared.markValidity;
                validity.fill(0xffff_ffff);
              }
              validity[r >>> 5] = (validity[r >>> 5] ?? 0) & ~(1 << (r & 31));
            }
          }
          mark.length = rows;
          mark.validity = validity;
          batch = { length: rows, columns: [...columns, mark], selection: null };
        } else {
          for (let r = 0; r < rows; r++)
            if (!getBit(chunk.matched, ordinal + r)) out.rows[out.count++] = r;
          batch =
            kind === "anti"
              ? { length: rows, columns, selection: out }
              : {
                  length: rows,
                  columns: [
                    ...columns,
                    ...shared.buildNulls.map((vector) => withLength(vector, rows)),
                  ],
                  selection: out,
                };
        }
        if (shared.emit(batch) === BLOCKED) {
          await shared.waitDownstream();
          shared.checkAborted();
        }
        ordinal += rows;
      } finally {
        shared.releasePage(page);
      }
    }
  }

  /** Right/full: emits the build rows of `level` that no probe row matched. */
  async #emitUnmatchedBuild(level: Level): Promise<void> {
    const matched = level.matched;
    if (matched === null) return;
    const shared = this.#shared;
    const store = level.store;
    if (store.rows === 1) {
      if (matched[0] !== 1) {
        const buildCols: Vector[] = shared.buildColumns.map((c) => level.chunkVector(c, 0));
        if (level.anyBuildFast) {
          for (let j = 0; j < shared.gatherColumns.length; j++) {
            const col = shared.gatherColumns[j] ?? 0;
            const dict = level.buildDicts[j];
            if (dict !== null && dict !== undefined) buildCols[col] = dict.chunkVector(0, 1);
          }
        }
        const columns = [...shared.probeNulls.map((vector) => withLength(vector, 1)), ...buildCols];
        if (shared.emit({ length: 1, columns, selection: null }) === BLOCKED) {
          await shared.waitDownstream();
          shared.checkAborted();
        }
      }
      return;
    }
    let hasUnmatchedDict = false;
    let hasUnmatchedSlow = false;
    const unmatchedCols = shared.buildColumns.slice();
    if (level.anyBuildFast) {
      for (let j = 0; j < shared.gatherColumns.length; j++) {
        const col = shared.gatherColumns[j] ?? 0;
        if (level.buildDicts[j] !== null && level.buildDicts[j] !== undefined) {
          unmatchedCols[col] = -1;
          hasUnmatchedDict = true;
        }
      }
    }
    for (const c of unmatchedCols) {
      if (c >= 0) {
        hasUnmatchedSlow = true;
        break;
      }
    }
    const ids = shared.pairBuild;
    let n = 0;
    const step = new RowStep(shared.io, "join", "an unmatched row");
    const flush = async () => {
      let at = 0;
      while (at < n) {
        let taken: number;
        if (hasUnmatchedSlow) {
          if (!step.held) shared.reset(shared.buildOut);
          taken = shared.buildOut.appendFrom(store, unmatchedCols, ids, at, step.held ? 1 : n - at);
          if (taken === 0) {
            // The replay before this may still hold its step's loan in buffers no row here uses.
            shared.releaseOutputs();
            await step.ask(shared.buildOut.appendFromNeed(store, unmatchedCols, ids[at] ?? 0));
            shared.checkAborted();
            continue;
          }
        } else {
          taken = n - at;
        }
        const buildCols: Vector[] = shared.buildColumns.map((c) => {
          if ((unmatchedCols[c] ?? -1) < 0) {
            const nulls = shared.buildNulls[c];
            return nulls !== undefined
              ? withLength(nulls, taken)
              : shared.buildOut.chunkVector(c, 0);
          }
          return shared.buildOut.chunkVector(c, 0);
        });
        if (hasUnmatchedDict) {
          const sliceIds = at === 0 ? ids : ids.subarray(at, at + taken);
          for (let j = 0; j < shared.gatherColumns.length; j++) {
            const col = shared.gatherColumns[j] ?? 0;
            const dict = level.buildDicts[j];
            if (dict !== null && dict !== undefined) {
              buildCols[col] = dict.gatherPairs(sliceIds, taken);
            }
          }
        }
        const columns = [
          ...shared.probeNulls.map((vector) => withLength(vector, taken)),
          ...buildCols,
        ];
        if (shared.emit({ length: taken, columns, selection: null }) === BLOCKED) {
          await shared.waitDownstream();
          shared.checkAborted();
        }
        step.end();
        at += taken;
        const paced = shared.pace();
        if (paced !== null) await paced;
      }
      n = 0;
    };
    try {
      for (let row = 0; row < store.rows; row++) {
        if ((row & (SLICE_ROWS - 1)) === SLICE_ROWS - 1) {
          const paced = shared.pace();
          if (paced !== null) await paced;
        }
        if (matched[row] === 1) continue;
        ids[n++] = row;
        if (n === BATCH_ROWS) await flush();
      }
      if (n > 0) await flush();
    } finally {
      step.end();
    }
  }

  #releaseOwned(): void {
    const shared = this.#shared;
    try {
      this.#prober.release();
      shared.closeProbeDicts();
      this.#level.close();
      for (const filter of this.runtimeFilters) filter.close();
      shared.closeProbeOut();
      shared.closeBuildOut();
      shared.closeBuildPart();
      shared.scratch.encoded?.close();
      shared.scratch.encodedParts?.close();
      for (const c of shared.compat) {
        c?.probe.encoded?.close();
        c?.probe.encodedParts?.close();
        c?.build.encoded?.close();
        c?.build.encodedParts?.close();
      }
      shared.pages.close();
      shared.pool.close();
      shared.releaseScratch();
    } finally {
      shared.profile.peakHeldBytes = shared.charge.peak;
      shared.context.grant.close();
    }
  }

  #release(): void {
    if (this.#closed) return;
    this.#closed = true;
    const shared = this.#shared;
    // Publish the fence before calling external close implementations, which may reenter.
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    this.#cleanup = new Promise<void>((yes, no) => {
      resolve = yes;
      reject = no;
    });
    void this.#cleanup.catch((error: unknown) => {
      this.cleanupError ??= error;
    });
    const phaseWork = this.#phaseWork;
    const drain = (shared.hasFiles && shared.files.needsDrain) || phaseWork !== null;
    const finish = (failed: boolean, error?: unknown) => {
      try {
        if (drain) this.#releaseOwned();
      } catch (releaseError) {
        if (!failed) error = releaseError;
        failed = true;
      }
      if (failed) reject(error);
      else resolve();
    };
    const closing = phaseWork
      ? phaseWork.catch(() => undefined).then(() => shared.closeFiles())
      : shared.closeFiles();
    // Resident completion remains synchronous. Spill pages, stores, pool and grant stay
    // owned until every append and file close has stopped borrowing their charged buffers.
    if (!drain) this.#releaseOwned();
    void closing.then(
      () => finish(false),
      (error: unknown) => finish(true, error),
    );
  }

  /** After termination, settles once spill borrows drain and all charges release; resolved before termination. */
  get closed(): Promise<void> {
    return this.#cleanup ?? Promise.resolve();
  }

  /** Releases everything (grant, spill files, tables); idempotent. */
  abort(reason: unknown): void {
    const shared = this.#shared;
    if (shared.aborted === undefined) shared.aborted = reason ?? new Error("Aborted");
    this.#release();
  }
}

class BuildSink implements Operator {
  constructor(readonly join: HashJoin) {}
  push(batch: Batch, transfer?: Transfer): PushResult {
    return this.join.pushBuild(batch, transfer);
  }
  ready(): Promise<void> {
    return this.join.ready();
  }
  finish(): MaybePromise<void> {
    return this.join.finishBuild();
  }
  abort(reason: unknown): void {
    this.join.abort(reason);
  }
}

class ProbeOperator implements Operator {
  constructor(readonly join: HashJoin) {}
  push(batch: Batch, transfer?: Transfer): PushResult {
    if (transfer !== undefined) throw new TypeError("The join's probe borrows its input");
    return this.join.pushProbe(batch);
  }
  ready(): Promise<void> {
    return this.join.ready();
  }
  finish(): MaybePromise<void> {
    return this.join.finishProbe();
  }
  abort(reason: unknown): void {
    this.join.abort(reason);
  }
}
