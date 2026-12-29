/** Size a complete source step before admitting any execution-owned buffers. */
type MaybePromise<T> = T | Promise<T>;
type ReadJob<T> = Generator<Promise<void>, T, void>;
import type { ByteBudget, ExtentReader as SpaceReader, BlobRef } from "../storage/extents.js";
import { retryGuard } from "../memory/retry-guard.js";
import { blobAddress, ReadDeniedError } from "../storage/extents.js";
import { MetadataReader, metadataCachesFor } from "../format/metadata-reader.js";
import type { QueryRoots, ScanRootFacts } from "./query-roots.js";
import { directoryCacheFor } from "./directory-cache.js";
import {
  checkDirectoryWithin,
  pageIndexOf,
  pagesForPickedRows,
  type ChunkDirectory,
} from "./directory.js";
import { chunkTagOf } from "./format.js";
import { parseCharge, ParseBudgetError } from "../format/manifest-codec.js";
import type { ColumnChunk } from "../format/manifest.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import { admitWorkingSet } from "../memory/working-set.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { blobOf, ChunkReader, DECODE_MEMO_BYTES, PageBudgetError } from "../page/reader.js";
import { inflatedLength } from "./gzip.js";
import { isGzipPage, PageNeed, pageNeed, type PageQuestion } from "./sizing-need.js";
import { admitAhead, ColumnsAhead } from "./columns-ahead.js";
import { MAX_VALUE_BYTES } from "./large-value.js";
import { MAX_BLOB_BYTES, MAX_READ_BYTES } from "../storage/extents.js";
import { BATCH_ROWS as SHARED_BATCH_ROWS, dataBytes } from "../vector/vector.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { INT32_MAX, type PhysicalType } from "../types.js";
import { clockFor, pauseIfDue } from "../task.js";
import { Int32DomainCertificate, type Int32Domain } from "./domain-certificate.js";
import { groupAggregateMinimum } from "./group-aggregate.js";

// Module-local copies of imported bindings read inside per-row loops. A local binding is a
// plain constant load; an imported one is a live-binding read on every iteration, which V8 does
// not hoist out of the loop (and is a getter call under SSR-style module transforms).
const BATCH_ROWS = SHARED_BATCH_ROWS;
/**
 * Copies of a window's out-of-line values (page/large-value.ts) a stored scan holds at once while
 * it decodes them: the values assembled from their parts (leased, `loadValues`) and the decoded
 * output (exec/table-scan.ts `#workingSet` charges exactly these two). The output's byte buffer
 * gives its old bytes back before it grows, and grows to the need rather than twice the last
 * buffer (exec/column-target.ts `#varlen`), so the last batch's buffer is never a third copy. The
 * parts are read through the read step's own bounded I/O (`MAX_READ_BYTES`), counted in `io`.
 *
 * The ordinary recipe still counts `ENVELOPE_VALUE_COPIES`: later phases of the same statement
 * (an aggregate's output after a spill, say) are admitted after the scan and are not sized
 * beside it, and that headroom is what has kept them inside the cap. Only a source the planner
 * would otherwise refuse is sized with `compactValues` (exec/plan.ts), at the two copies a scan
 * really holds: a legal 64 MiB value at a 256 MiB cap asked 275-342 MB with four.
 */
const LARGE_VALUE_COPIES = 2;
const ENVELOPE_VALUE_COPIES = 4;
/** A row of a memory summary above this is measured where the view sees few rows. */
const WIDE_SUMMARY_BYTES = 65536;

interface Snapshot {
  readonly pages: SpaceReader;
  table(
    id: number,
    options: { budget: ByteBudget },
  ): MaybePromise<{
    readonly liveRowCount?: number;
    readonly columns: ReadonlyArray<{ readonly id: number }>;
    readonly segments: ReadonlyArray<
      | {
          readonly kind: "memory";
          readonly rowCount: number;
          readonly liveRowCount?: number;
          /** Structural subset of access/MemorySegment: page stays below access. */
          readHint?: (
            request: {
              readonly columns: readonly number[];
              readonly chunk: number;
              readonly startRow: number;
              readonly maxRows: number;
              readonly targetBytes: number;
            },
            context: {
              readonly budget: ByteBudget;
              readonly pages: SpaceReader;
              readonly signal: AbortSignal;
            },
          ) => MaybePromise<{
            readonly rowCount: number;
            readonly outputBytes: number;
            readonly residentBytes: number;
            readonly scratchBytes: number;
            readonly ioBytes: number;
          }>;
          /** Structural subset of access/MemorySegment.readSummary (one-row sizing of a chunk). */
          readSummary?: (
            request: {
              readonly columns: readonly number[];
              readonly chunk: number;
              readonly rows: number;
            },
            context: {
              readonly budget: ByteBudget;
              readonly pages: SpaceReader;
              readonly signal: AbortSignal;
            },
          ) => MaybePromise<{
            readonly rowBytes: number;
            readonly totalBytes: number;
            readonly residentBytes: number;
            readonly scratchBytes: number;
            readonly ioBytes: number;
          } | null>;
          /** Structural subset of access/MemorySegment.sizingIdentity (bounded sizing cache key). */
          sizingIdentity?: () => {
            readonly id: number;
            readonly epoch: number;
            readonly schema: number;
            readonly retained: boolean;
          } | null;
        }
      | {
          readonly kind: "group";
          readonly rowCount: number;
          readonly liveRowCount?: number;
          readonly group: {
            readonly root: BlobRef;
            readonly deletions?: BlobRef | null;
            /** Rows the group stores. A re-pointed memory snapshot sees fewer (`rowCount`). */
            readonly rowCount?: number;
          };
        }
    >;
  }>;
}
function run<T>(
  job: ReadJob<T>,
  step: IteratorResult<Promise<void>, T> = job.next(),
): MaybePromise<T> {
  return step.done
    ? step.value
    : step.value.then(
        () => run(job),
        // A rejected task yield must unwind the generator's owned sizing grant/readers.
        (error: unknown) => run(job, job.throw(error)),
      );
}

export interface ReadSource {
  /** Pressure-only unfiltered scan step. The executor enforces this row bound. */
  readonly batchRows?: 1;
  /**
   * Rows of a stored group whose pages the scan holds together, and the most it emits at once: a
   * power of two, a whole batch by default. The scan is given the same bound (`intervalRows`).
   */
  readonly spanRows?: number;
  /** A physical locator is selected before decoding, with no pushed predicates.
   * At most one data page per column is live, rather than a whole scan interval. */
  readonly selectedRow?: true;
  /** Also measure the largest cell of one selected key column, without a batch sum. */
  readonly singleValueBound?: boolean;
  /**
   * With `singleValueBound`: a value is bounded by the length of the page (or dictionary) that
   * holds it, which the directory gives, instead of its own length, which only the page does. The
   * planner asks for exact lengths when the looser bound does not fit easily (exec/plan.ts).
   */
  readonly coarseValue?: boolean;
  /** Explicit terminal export: sizing misses must not pollute the shared cache. */
  readonly retain?: boolean;
  /**
   * Count the two copies of each out-of-line value a scan holds (`LARGE_VALUE_COPIES`), not the
   * four-copy envelope: the planner's last recipe before refusing a statement (exec/plan.ts).
   */
  readonly compactValues?: boolean;
  readonly id: number;
  readonly tableId: number;
  readonly columns: readonly number[];
  readonly types: readonly PhysicalType[];
  readonly windowBytes: number;
  readonly stagingBytes: number;
  /** A proven unfiltered input prefix; null means the complete input can be reached. */
  readonly rows: number | null;
  /** Optional exact int32 address certificate for a complete, unfiltered source. */
  readonly domainColumn?: number;
  /**
   * The only segments (indexes into the pinned table's segments, ascending and distinct) the
   * source can read: a locator window's segments. Others are neither read nor sized. The bound is exact for
   * those segments only, so the caller must read no other segment of the same pinned view.
   */
  readonly segments?: Uint32Array;
  /**
   * With `selectedRow`: the only locators the source reads (ascending, distinct; a lookup's
   * probe of the same pinned view). A memory segment is then sized from these rows' own widths,
   * not from its chunks' maxima: a small selected row beside a wide one is not sized as the wide
   * one. Without it, a selected-row source is sized for any one row of its segments.
   */
  readonly locators?: Float64Array;
  /**
   * The batch byte target the source would have in a plan with room, when its own is smaller. One
   * row can be wider than the smaller one: the bound then has room for its page values, up to
   * this many bytes.
   */
  readonly fullTarget?: number;
}
export interface ReadBound {
  readonly batchRows?: 1;
  /** The read interval `bytes` was sized for, when shorter than a batch (`ReadSource.spanRows`). */
  readonly spanRows?: number;
  /** The most rows a segment of the source has. */
  readonly segmentRows?: number;
  /** The most rows a stored segment of the source has. */
  readonly groupRows?: number;
  readonly retain?: boolean;
  readonly bytes: number;
  readonly io: number;
  readonly progress: number;
  /** Conservative logical column-value bound, without the progress-lane floor.
   * A selected key column can be sized independently from other row payloads. */
  readonly valueBytes?: number;
  readonly windowBytes: number;
  readonly domain?: Int32Domain;
  /**
   * Whole-scan safe-float64 certificate bitmask (bit c < 31): every non-empty segment is a stored
   * group, total scanned rows <= 2^26, and column c has chunk.type.kind === "float64" with every
   * non-null value finite and |v| <= 1e120 (< 2^400). Proves AVG(float64) cannot overflow Sx or Sxx.
   */
  readonly safeFloatMask?: number;
  /**
   * A selected-row source (`ReadSource.selectedRow`): `bytes` already funds the complete read
   * step of any row it reads (sized from those rows, never a byte target), so the source's own
   * progress lane funds nothing beyond it. `progress` keeps its meaning (four copies of the
   * largest value) for every other operator's envelope.
   */
  readonly stepCovered?: true;
  /** True when sizing encountered an unretained memory segment and reserved its publication envelope. */
  readonly unretainedMemory?: true;
  /** True when sizing visited at least one non-empty memory segment (unpublished memtable). */
  readonly hasMemorySegment?: true;
  /** The batch byte target that `bytes` was sized for. */
  readonly targetBytes?: number;
}

/** A sizing pass cannot grow or hold a partial reservation while awaiting a bigger one. */
class SizingBudget implements ByteBudget {
  allocated = 0;
  required = 0;
  constructor(
    readonly owner: ByteBudget,
    readonly capacity: number,
  ) {}
  allocate(bytes: number): boolean {
    const needed = this.allocated + bytes;
    this.required = Math.max(this.required, needed);
    if (needed > this.capacity || !this.owner.allocate(bytes)) return false;
    this.allocated = needed;
    return true;
  }
  optionalAllocate(bytes: number): boolean {
    if (this.allocated + bytes > this.capacity || !this.owner.allocate(bytes)) return false;
    this.allocated += bytes;
    return true;
  }
  free(bytes: number): void {
    this.owner.free(bytes);
    this.allocated -= bytes;
  }
}

export const NO_ALLOCATION: ByteBudget = { allocate: () => false, free: () => undefined };

/** Whether `columns` are all of the table's, in order: only such a read has a read-ahead window. */
export function readsEveryColumn(
  columns: readonly number[],
  table: { readonly columns: ReadonlyArray<{ readonly id: number }> },
): boolean {
  return (
    columns.length === table.columns.length && columns.every((id, k) => id === table.columns[k]?.id)
  );
}

// A driver may stop awaiting a cancelled sizing job before its borrowed IO unwinds.
// No registry entry or wrapper is allocated for a synchronous sizing result.
const sizingJobs = new WeakMap<AbortSignal, Set<Promise<unknown>>>();

/** Registers an asynchronous sizing job so `sizingSettled` waits for its readers to unwind (as a
 * resource fence separate from outcome completion), and also tracks an aborted table scan's
 * in-flight read (`exec/table-scan.ts` `retire`). Only an Execution's own signal (`exec/run.ts`)
 * and a native input's (`owner/native-input.ts`) are awaited for it. */
export function trackSizing<T>(signal: AbortSignal, result: MaybePromise<T>): MaybePromise<T> {
  if (result instanceof Promise) {
    let jobs = sizingJobs.get(signal);
    if (jobs === undefined) sizingJobs.set(signal, (jobs = new Set()));
    jobs.add(result);
    const complete = () => {
      jobs.delete(result);
      if (jobs.size === 0) sizingJobs.delete(signal);
    };
    void result.then(complete, complete);
  }
  return result;
}

export function sizingSettled(signal: AbortSignal): Promise<void> | undefined {
  if (!sizingJobs.has(signal)) return undefined;
  return (async () => {
    for (;;) {
      const jobs = sizingJobs.get(signal);
      if (jobs === undefined || jobs.size === 0) return;
      await Promise.allSettled(jobs);
    }
  })();
}

/**
 * Only metadata is read for ordinary inline pages; a gzip page's stored bytes give its raw length
 * and are never inflated for it. Pages are parsed only for the length of single values
 * (`pageNeed`, sizing-need.ts); out-of-line payloads are never read. Each sizing attempt is
 * itself one fully admitted bounded step and closes all readers before it retries admission.
 * Already-read blobs that were not cached by the page layer may remain charged on optional
 * non-blocking read-ahead grants across a retry when the larger retry grant is admitted without
 * waiting, and are dropped before any wait or when the segment finishes.
 * Its tables are used only for immutable segment descriptors, never for borrowed row values.
 */
export function scratchMinimum(
  governor: MemoryGovernor,
  label: string,
  minimumBytes: number,
  signal: AbortSignal,
): MaybePromise<Grant> {
  const admitted = admitWorkingSet(governor, {
    label,
    includesProgress: true,
    signal,
    grants: [{ label, minimumBytes, spillable: false }],
  });
  const first = (parts: readonly Grant[]): Grant => {
    const grant = parts[0];
    if (!grant) throw new Error("source sizing did not receive its native minimum");
    return grant;
  };
  return admitted instanceof Promise ? admitted.then(first) : first(admitted);
}

const SAFE_FLOAT_MAX_ABS = 1e120;
const SAFE_FLOAT_MAX_ROWS = 1 << 26;

interface CachedGroupBound {
  readonly maxBytes: number;
  readonly io: number;
  readonly largestValue: number;
  readonly valueBytes: number;
  readonly minSizingCap: number;
  readonly safeFloatMask: number;
  readonly rowCount: number;
}

const MAX_CACHED_GROUP_BOUNDS = 4096;
const groupBoundCaches = new WeakMap<SpaceReader, Map<string, CachedGroupBound>>();

interface CachedMemoryBound {
  readonly maxBytes: number;
  readonly io: number;
  readonly largestValue: number;
  readonly valueBytes: number;
  readonly unretained: boolean;
  readonly minSizingCap: number;
}

const MAX_CACHED_MEMORY_BOUNDS = 2048;
const memoryBoundCaches = new WeakMap<SpaceReader, Map<string, CachedMemoryBound>>();

function boundCacheFor<T>(
  map: WeakMap<SpaceReader, Map<string, T>>,
  pages: SpaceReader,
): Map<string, T> {
  let cache = map.get(pages);
  if (cache === undefined) {
    cache = new Map();
    map.set(pages, cache);
  }
  return cache;
}

function putBounded<T>(cache: Map<string, T>, key: string, value: T, limit: number): void {
  if (cache.size >= limit) {
    const firstKey = cache.keys().next().value;
    if (firstKey !== undefined) cache.delete(firstKey);
  }
  cache.set(key, value);
}

function validCachedBound<T extends { readonly minSizingCap: number }>(
  cache: Map<string, T>,
  key: string,
  governor: MemoryGovernor,
): T | undefined {
  const hit = cache.get(key);
  const availableRoom = governor.capBytes - governor.reserveBytes - governor.usedBytes;
  return hit === undefined ||
    hit.minSizingCap > availableRoom ||
    hit.minSizingCap > governor.capBytes
    ? undefined
    : hit;
}

export function boundSource(
  view: Snapshot,
  source: ReadSource,
  governor: MemoryGovernor,
  signal: AbortSignal,
  target: number,
  // One-row result-copy sizing must not repeatedly inspect a whole remaining interval.
  prefixRows = BATCH_ROWS,
  caches?: QueryRoots,
): MaybePromise<ReadBound> {
  signal.throwIfAborted();
  const directoryCache = directoryCacheFor(view.pages);
  const single = source.singleValueBound === true;
  const coarse = single && source.coarseValue === true;
  const copies = source.compactValues === true ? LARGE_VALUE_COPIES : ENVELOPE_VALUE_COPIES;
  const spanRows = source.spanRows ?? BATCH_ROWS;
  const rowTarget = Math.max(target, source.fullTarget ?? 0);
  if (single && source.columns.length !== 1)
    throw new TypeError("Single-value sizing needs one column");
  let floatColsMask = 0;
  for (let c = 0; c < source.types.length && c < 31; c++) {
    if (source.types[c]?.kind === "float64") floatColsMask |= 1 << c;
  }
  const allFloatMask =
    source.rows === null && source.segments === undefined && !source.selectedRow
      ? floatColsMask
      : 0;
  const typesKey = source.types.map((t) => t.kind).join(",");
  const memoryCacheEligible =
    source.segments === undefined && !source.selectedRow && source.locators === undefined;
  const columnsKey = memoryCacheEligible ? source.columns.join(",") : "";
  const batchRowsKey = source.batchRows ?? 0;
  const memKeyOf = (
    ident: {
      readonly id: number;
      readonly epoch: number;
      readonly schema: number;
      readonly retained: boolean;
    },
    rowCount: number,
    rows: number,
  ): string =>
    [
      source.tableId,
      ident.id,
      ident.epoch,
      ident.schema,
      ident.retained ? 1 : 0,
      rows === rowCount ? 1 : 0,
      rows,
      source.stagingBytes,
      target,
      prefixRows,
      batchRowsKey,
      spanRows,
      columnsKey,
      typesKey,
    ].join("|");
  const groupKeyOf = (
    root: BlobRef,
    rows: number,
    windowBytes: number,
    bitmapBytes: number,
  ): string =>
    [
      source.tableId,
      root.extent.offset,
      root.extent.length,
      root.offset,
      root.length,
      root.checksum,
      rows,
      windowBytes,
      target,
      rowTarget,
      batchRowsKey,
      single ? 1 : 0,
      bitmapBytes,
      columnsKey,
      typesKey,
      copies,
      coarse ? 1 : 0,
      spanRows,
    ].join("|");
  const cacheEligibleBase =
    directoryCache !== undefined && memoryCacheEligible && source.domainColumn === undefined;
  let preloadedTable: ReturnType<Snapshot["table"]> | undefined;
  if (memoryCacheEligible && source.domainColumn === undefined) {
    preloadedTable = view.table(source.tableId, { budget: NO_ALLOCATION });
    if (!(preloadedTable instanceof Promise)) {
      const table = preloadedTable;
      const fullColumns = readsEveryColumn(source.columns, table);
      const retain = !(source.retain === false && fullColumns);
      if (retain) {
        const windowBytes = fullColumns ? source.windowBytes : 0;
        const lazy = table as {
          readonly segmentAt?: (index: number) => (typeof table.segments)[number] | undefined;
          readonly segmentCount?: number;
        };
        const visits = lazy.segmentCount ?? table.segments.length;
        const groupBounds =
          directoryCache === undefined ? null : boundCacheFor(groupBoundCaches, view.pages);
        const memoryBounds = boundCacheFor(memoryBoundCaches, view.pages);
        let maximum = 0;
        let io = 0;
        let largestValue = 0;
        let valueBytes = 0;
        let safeFloatMask = allFloatMask;
        let totalRows = 0;
        let segmentRows = 0;
        let groupRows = 0;
        let remaining = source.rows;
        let unretainedMemory = false;
        let hasMemorySegment = false;
        let allHit = true;
        for (let at = 0; at < visits; at++) {
          if (remaining === 0) break;
          const segment = lazy.segmentAt === undefined ? table.segments[at] : lazy.segmentAt(at);
          if (segment === undefined || segment.rowCount === 0) continue;
          const live = segment.liveRowCount;
          const rows =
            live === segment.rowCount
              ? Math.min(segment.rowCount, remaining ?? segment.rowCount)
              : segment.rowCount;
          if (remaining !== null)
            remaining = live === undefined ? null : Math.max(0, remaining - live);
          segmentRows = Math.max(segmentRows, rows);
          if (segment.kind === "group") groupRows = Math.max(groupRows, rows);
          if (segment.kind === "memory") {
            hasMemorySegment = true;
            safeFloatMask = 0;
            if (segment.readHint === undefined || source.columns.length === 0) {
              allHit = false;
              break;
            }
            const ident = segment.sizingIdentity?.() ?? null;
            if (ident === null) {
              allHit = false;
              break;
            }
            const memKey = memKeyOf(ident, segment.rowCount, rows);
            const hit = validCachedBound(memoryBounds, memKey, governor);
            if (hit === undefined) {
              allHit = false;
              break;
            }
            if (hit.unretained) unretainedMemory = true;
            if (hit.maxBytes > maximum) maximum = hit.maxBytes;
            if (hit.io > io) io = hit.io;
            if (hit.largestValue > largestValue) largestValue = hit.largestValue;
            if (hit.valueBytes > valueBytes) valueBytes = hit.valueBytes;
            continue;
          }
          if (groupBounds === null) {
            allHit = false;
            break;
          }
          const bitmapBytes = segment.group.deletions?.length ?? 0;
          const key = groupKeyOf(segment.group.root, rows, windowBytes, bitmapBytes);
          const hit =
            view.pages.peek(segment.group.root) === null
              ? undefined
              : validCachedBound(groupBounds, key, governor);
          if (hit === undefined) {
            allHit = false;
            break;
          }
          if (hit.maxBytes > maximum) maximum = hit.maxBytes;
          if (hit.io > io) io = hit.io;
          if (hit.largestValue > largestValue) largestValue = hit.largestValue;
          if (hit.valueBytes > valueBytes) valueBytes = hit.valueBytes;
          safeFloatMask &= hit.safeFloatMask;
          totalRows += hit.rowCount;
        }
        if (allHit) {
          if (totalRows > SAFE_FLOAT_MAX_ROWS) safeFloatMask = 0;
          return {
            ...(source.batchRows === undefined ? {} : { batchRows: source.batchRows }),
            ...(spanRows === BATCH_ROWS ? {} : { spanRows }),
            segmentRows,
            groupRows,
            bytes: maximum,
            io,
            progress: Math.max(65536, 4 * largestValue),
            valueBytes,
            windowBytes,
            targetBytes: target,
            ...(safeFloatMask !== 0 ? { safeFloatMask } : {}),
            ...(unretainedMemory ? { unretainedMemory: true as const } : {}),
            ...(hasMemorySegment ? { hasMemorySegment: true as const } : {}),
          };
        }
      }
    }
  }
  return trackSizing(signal, run(size()));
  function* size(): ReadJob<ReadBound> {
    const table = yield* readValue(
      preloadedTable ?? view.table(source.tableId, { budget: NO_ALLOCATION }),
    );
    const certificate = new Int32DomainCertificate(
      source.domainColumn,
      table.liveRowCount,
      source.rows === null && source.segments === undefined,
    );
    const fullColumns = readsEveryColumn(source.columns, table);
    const windowBytes = fullColumns ? source.windowBytes : 0;
    const retention = source.retain === false && fullColumns ? { retain: false } : {};
    const cacheEligible = cacheEligibleBase && retention.retain !== false;
    const groupBounds = cacheEligible ? boundCacheFor(groupBoundCaches, view.pages) : null;
    const memoryBounds = memoryCacheEligible ? boundCacheFor(memoryBoundCaches, view.pages) : null;
    const sizingPages: SpaceReader =
      retention.retain === false
        ? {
            ...(view.pages.dataLength === undefined ? {} : { dataLength: view.pages.dataLength }),
            peek: (ref, options) => view.pages.peek(ref, { ...options, once: true }),
            read: (refs, options) => view.pages.read(refs, { ...options, ...retention }),
          }
        : view.pages;
    // Blobs a sizing attempt read and the page cache did not keep, held until the segment is
    // sized: a retry with more memory does not read them again. Each has an optional grant.
    const carried = new Map<number, { readonly bytes: Uint8Array; readonly grant: Grant }>();
    const admitCarried = admitAhead(governor, "read-step/read-ahead");
    let carryEpoch = 0;
    const peekCarried = (ref: BlobRef): Uint8Array | null => {
      const bytes = carried.get(blobAddress(ref))?.bytes;
      return bytes?.length === ref.length ? bytes : null;
    };
    const dropCarried = (): void => {
      carryEpoch++;
      for (const { grant } of carried.values()) grant.close();
      carried.clear();
    };
    const carrying = (pages: SpaceReader): SpaceReader => ({
      ...(pages.dataLength === undefined ? {} : { dataLength: pages.dataLength }),
      peek: (ref, options) => peekCarried(ref) ?? pages.peek(ref, options),
      parsed: (ref) => pages.parsed?.(ref) ?? null,
      attach: (ref, parsed, bytes, of) => pages.attach?.(ref, parsed, bytes, of) ?? false,
      read: async (refs, options) => {
        const epoch = carryEpoch;
        const lease = await pages.read(refs, options);
        // A read that ends after its segment was sized has no one left to drop its blobs.
        if (epoch !== carryEpoch || signal.aborted) return lease;
        for (const [k, ref] of refs.entries()) {
          const bytes = lease.bytes[k];
          if (bytes?.length !== ref.length || carried.has(blobAddress(ref))) continue;
          if (view.pages.peek(ref, { once: true }) !== null) continue;
          const grant = admitCarried(ref.length);
          if (grant !== null) carried.set(blobAddress(ref), { bytes: bytes.slice(), grant });
        }
        return lease;
      },
    });
    const carriedPages = carrying(sizingPages);
    const carriedViewPages = carrying(view.pages);
    const sharedMetadata = retention.retain === false ? undefined : metadataCachesFor(view.pages);
    const metadata = new MetadataReader(
      {
        peek: (ref, options) => carriedPages.peek(ref, options),
        read: (refs, options) =>
          carriedPages.read(refs, { ...options, ...retention, signal, reuseBuffers: false }),
      },
      sharedMetadata,
    );
    const task = { clock: clockFor(), signal };
    let maximum = 0,
      io = 0,
      largestValue = 0,
      valueBytes = 0,
      safeFloatMask = allFloatMask,
      totalRows = 0,
      segmentRows = 0,
      groupRows = 0,
      remaining = source.rows;
    // Only the segments the source lists, when it lists them (a key read's, in ascending order):
    // the others are never touched, so a view that builds its segment wrappers on demand (a point
    // read's recipe, write/view.ts `prepareRead`) builds none for them.
    const listed = source.segments;
    // One segment at a time when the view builds them so (`segmentAt`): a listed source reads
    // only its own instead of building every wrapper in `table.segments`.
    const lazy = table as {
      readonly segmentAt?: (index: number) => (typeof table.segments)[number] | undefined;
      readonly segmentCount?: number;
    };
    const segmentOf = (index: number) =>
      lazy.segmentAt === undefined ? table.segments[index] : lazy.segmentAt(index);
    const queryColumns =
      source.domainColumn === undefined ? source.columns : [...source.columns, source.domainColumn];
    const cachePages: SpaceReader = {
      peek: (ref, options) => carriedPages.peek(ref, options),
      read: (refs, options) => carriedPages.read(refs, { ...options, signal, reuseBuffers: false }),
    };
    const peekOptions = retention.retain === false ? ({ once: true } as const) : undefined;
    const dirPinning =
      directoryCache === undefined || retention.retain === false
        ? ({ once: true } as const)
        : undefined;
    const visits =
      listed === undefined ? (lazy.segmentCount ?? table.segments.length) : listed.length;
    let unretainedMemory = false;
    let hasMemorySegment = false;
    for (let at = 0; at < visits; at++) {
      signal.throwIfAborted();
      if (remaining === 0) break;
      if (listed !== undefined && at > 0 && listed[at] === listed[at - 1]) continue;
      const index = listed === undefined ? at : (listed[at] ?? 0);
      const segment = segmentOf(index);
      if (segment === undefined) continue;
      if (segment.rowCount === 0) continue;
      // LIMIT counts live rows. A sparse/deleted group may reach any stored position,
      // including its last page, before it produces the requested live prefix.
      const live = segment.liveRowCount;
      const rows =
        live === segment.rowCount
          ? Math.min(segment.rowCount, remaining ?? segment.rowCount)
          : segment.rowCount;
      if (remaining !== null) remaining = live === undefined ? null : Math.max(0, remaining - live);
      segmentRows = Math.max(segmentRows, rows);
      if (segment.kind === "group") groupRows = Math.max(groupRows, rows);
      if (segment.kind === "memory") {
        hasMemorySegment = true;
        safeFloatMask = 0;
        if (segment.liveRowCount !== 0) certificate.unknown();
        if (segment.readHint !== undefined && source.columns.length > 0) {
          const memIdent = memoryBounds === null ? null : (segment.sizingIdentity?.() ?? null);
          const memCacheKey = memIdent === null ? null : memKeyOf(memIdent, segment.rowCount, rows);
          if (memCacheKey !== null && memoryBounds !== null) {
            const hit = validCachedBound(memoryBounds, memCacheKey, governor);
            if (hit !== undefined) {
              if (hit.unretained) unretainedMemory = true;
              maximum = Math.max(maximum, hit.maxBytes);
              io = Math.max(io, hit.io);
              largestValue = Math.max(largestValue, hit.largestValue);
              valueBytes = Math.max(valueBytes, hit.valueBytes);
              continue;
            }
          }
          let capacity = Math.min(governor.capBytes, 65536);
          // Unretained memory segments charge WORK (2 * MAX_BLOB_BYTES + 512 KiB) plus per-column
          // overhead. Try a non-blocking grant of that size once first so warm sizing never throws
          // and retries PageBudgetError, falling back to the 64 KiB minimum under memory pressure.
          const preferredMemCapacity = Math.min(
            governor.capBytes,
            2 * MAX_BLOB_BYTES + 512 * 1024 + 65536 + source.columns.length * 256,
          );
          let tryPreferred =
            preferredMemCapacity > capacity &&
            preferredMemCapacity <= governor.capBytes - governor.reserveBytes;
          for (;;) {
            signal.throwIfAborted();
            const immediate = tryPreferred
              ? governor.tryAdmit({
                  label: "read-step/memory-sizing",
                  minimumBytes: preferredMemCapacity,
                  spillable: false,
                })
              : null;
            tryPreferred = false;
            const grant =
              immediate ??
              (yield* readValue(
                scratchMinimum(governor, "read-step/memory-sizing", capacity, signal),
              ));
            const budgetCapacity = immediate === null ? capacity : preferredMemCapacity;
            const budget = new SizingBudget(grant, budgetCapacity);
            let retry = false,
              required = budgetCapacity,
              totalOutput = 0,
              largestOutput = 0,
              resident = 0,
              scratch = 0,
              segIo = 0,
              segValueBytes = 0;
            try {
              // Named selected rows are sized from their own widths, one exact hint each.
              const selected =
                source.selectedRow === true && source.locators !== undefined
                  ? positionsIn(source.locators, index)
                  : null;
              for (const position of selected ?? []) {
                const hint = yield* readValue(
                  segment.readHint(
                    {
                      columns: source.columns,
                      chunk: Math.floor(position / BATCH_ROWS),
                      startRow: position % BATCH_ROWS,
                      maxRows: 1,
                      targetBytes: target,
                    },
                    { budget, pages: sizingPages, signal },
                  ),
                );
                if (hint.rowCount !== 1)
                  throw new RangeError("Memory sizing hint made no bounded progress");
                totalOutput += Math.min(hint.outputBytes, Math.max(0, target - totalOutput));
                largestOutput = Math.max(largestOutput, hint.outputBytes);
                resident = Math.max(resident, hint.residentBytes);
                scratch = Math.max(scratch, hint.scratchBytes);
                segIo = Math.max(segIo, hint.ioBytes);
                segValueBytes = Math.max(segValueBytes, hint.outputBytes);
                const pause = pauseIfDue(task);
                if (pause) yield pause;
              }
              // One summary of every sized row instead of one hint per step: the same terms, as
              // upper bounds, at a cost independent of the rows. The hints of a published chunk
              // read its pages to measure each step; those of a retained one read nothing, and
              // bound a single chunk a little closer.
              const oneRow = source.batchRows === 1 || prefixRows === 1;
              const read =
                selected === null && segment.readSummary !== undefined
                  ? yield* readValue(
                      segment.readSummary(
                        { columns: source.columns, chunk: 0, rows },
                        { budget, pages: sizingPages, signal },
                      ),
                    )
                  : null;
              // It also counts rows that this view does not see, such as those of a refused
              // statement: a wide one says nothing about the few rows of an unpublished chunk.
              const summary =
                read !== null &&
                (rows > BATCH_ROWS ||
                  read.residentBytes > 0 ||
                  (oneRow && read.rowBytes <= WIDE_SUMMARY_BYTES))
                  ? read
                  : null;
              if (summary !== null) {
                totalOutput += Math.min(summary.totalBytes, Math.max(0, target - totalOutput));
                largestOutput = Math.max(largestOutput, summary.rowBytes);
                resident = Math.max(resident, summary.residentBytes);
                // The scan reads a batch at a step within the output counted below.
                scratch = Math.max(scratch, summary.scratchBytes + 8 * Math.min(spanRows, rows));
                segIo = Math.max(segIo, summary.ioBytes);
                segValueBytes = Math.max(
                  segValueBytes,
                  summary.rowBytes,
                  oneRow ? 0 : Math.min(summary.totalBytes, target),
                );
              }
              for (
                let first = 0;
                selected === null && summary === null && first < rows;
                first += BATCH_ROWS
              ) {
                const end = Math.min(BATCH_ROWS, rows - first);
                for (let start = 0; start < end;) {
                  const hint = yield* readValue(
                    segment.readHint(
                      {
                        columns: source.columns,
                        chunk: first / BATCH_ROWS,
                        startRow: start,
                        maxRows: Math.min(
                          source.batchRows ?? Math.min(prefixRows, spanRows),
                          end - start,
                        ),
                        targetBytes: target,
                      },
                      { budget, pages: sizingPages, signal },
                    ),
                  );
                  if (
                    !Number.isInteger(hint.rowCount) ||
                    hint.rowCount < 1 ||
                    hint.rowCount > end - start
                  )
                    throw new RangeError("Memory sizing hint made no bounded progress");
                  // A later prefix cannot exceed the total output measured over this
                  // logical segment. Clamp that total at target to avoid accumulating
                  // unused rows or overflowing safe accounting units. Oversized rows
                  // still form their own prefix and retain their full measured bound.
                  totalOutput += Math.min(hint.outputBytes, Math.max(0, target - totalOutput));
                  largestOutput = Math.max(largestOutput, hint.outputBytes);
                  resident = Math.max(resident, hint.residentBytes);
                  scratch = Math.max(scratch, hint.scratchBytes);
                  segIo = Math.max(segIo, hint.ioBytes);
                  segValueBytes = Math.max(segValueBytes, hint.outputBytes);
                  start += hint.rowCount;
                  const pause = pauseIfDue(task);
                  if (pause) yield pause;
                }
              }
            } catch (error) {
              if (!(
                error instanceof ReadDeniedError ||
                error instanceof PageBudgetError ||
                error instanceof ParseBudgetError
              ))
                throw error;
              retry = true;
              required = Math.max(budgetCapacity * 2, budget.required);
            } finally {
              grant.close();
            }
            if (!retry) {
              const segUnretained = source.locators === undefined && resident > 0;
              if (segUnretained) unretainedMemory = true;
              // The union of all measured prefixes bounds a short complete source,
              // including shifted starts. A LIMIT covering only part of the physical
              // source cannot certify that union: retain the byte-target floor there.
              const covered = Math.max(totalOutput, largestOutput);
              const output = rows === segment.rowCount ? covered : Math.max(target, covered);
              const segMax =
                source.stagingBytes +
                resident +
                scratch +
                2 * output +
                8192 +
                source.columns.length * 4096;
              maximum = Math.max(maximum, segMax);
              io = Math.max(io, segIo);
              largestValue = Math.max(largestValue, output);
              valueBytes = Math.max(valueBytes, segValueBytes);
              if (memCacheKey !== null && memoryBounds !== null) {
                putBounded(
                  memoryBounds,
                  memCacheKey,
                  {
                    maxBytes: segMax,
                    io: segIo,
                    largestValue: output,
                    valueBytes: segValueBytes,
                    unretained: segUnretained,
                    minSizingCap: Math.max(65536, budget.required),
                  },
                  MAX_CACHED_MEMORY_BOUNDS,
                );
              }
              break;
            }
            if (budgetCapacity === governor.capBytes)
              throw new MemoryAdmissionError(
                "read-step/memory-sizing",
                Math.max(required, budgetCapacity + 1),
                governor.capBytes,
              );
            capacity = Math.min(required, governor.capBytes);
          }
          continue;
        }
        // Compatibility for legacy callers without readHint. Production uses the bounded
        // provider above. An unbounded chunk() can decode the
        // entire remaining 2048-row interval before the output builder stops. One
        // logical value can span 64MiB; neither the byte target nor a 1MiB blob bounds it.
        const columns = source.types.length;
        const variable = source.types.filter((type) =>
          ["text", "bytes", "decimal", "array", "json", "enum"].includes(type.kind),
        ).length;
        // Resident varlen buffers use signed int32 offsets; do not assume that the
        // eventual persisted-value limit was already checked before publication.
        const valueLimit = Math.max(INT32_MAX, MAX_VALUE_BYTES);
        const logical = Math.min(BATCH_ROWS, segment.rowCount) * variable * valueLimit;
        // 64MiB per selected column conservatively covers a maximum directory and its
        // parsed descriptors, both boundary pages/inflation, one header per interval row,
        // dictionary, decode temporaries and buffer overlap. 8x logical bytes covers
        // fragments, separate assembly, decoder copy and old/new output capacities.
        const worst =
          columns === 0
            ? source.stagingBytes
            : source.stagingBytes +
              parseCharge(MAX_BLOB_BYTES) +
              MAX_BLOB_BYTES +
              columns * 64 * 1024 * 1024 +
              8 * logical;
        if (!Number.isSafeInteger(worst) || worst > governor.capBytes)
          throw new MemoryAdmissionError(
            "read-step/legacy-memory-interval",
            worst,
            governor.capBytes,
          );
        maximum = Math.max(maximum, worst);
        io = Math.max(io, columns === 0 ? 0 : MAX_READ_BYTES);
        largestValue = Math.max(largestValue, logical);
        valueBytes = Math.max(valueBytes, logical);
        const pause = pauseIfDue(task);
        if (pause) yield pause;
        continue;
      }
      const segBitmapBytes = segment.group.deletions?.length ?? 0;
      const segCacheKey =
        groupBounds !== null
          ? groupKeyOf(segment.group.root, rows, windowBytes, segBitmapBytes)
          : null;
      if (segCacheKey !== null && groupBounds !== null) {
        const hit =
          view.pages.peek(segment.group.root) === null
            ? undefined
            : validCachedBound(groupBounds, segCacheKey, governor);
        if (hit !== undefined) {
          if (hit.maxBytes > maximum) maximum = hit.maxBytes;
          if (hit.io > io) io = hit.io;
          if (hit.largestValue > largestValue) largestValue = hit.largestValue;
          if (hit.valueBytes > valueBytes) valueBytes = hit.valueBytes;
          safeFloatMask &= hit.safeFloatMask;
          totalRows += hit.rowCount;
          continue;
        }
      }
      let segSafeFloatMask: number;
      let capacity = Math.min(
        governor.capBytes,
        Math.max(65536, parseCharge(segment.group.root.length) + segment.group.root.length),
      );
      const guard = retryGuard("read-step sizing");
      let nextGrant: { readonly grant: Grant; readonly capacity: number } | null = null;
      const preferredFor = (cap: number): number =>
        Math.max(
          cap,
          caches?.sizingBytes(segment.group.root.length) ??
            (sharedMetadata?.validatedRoots === true
              ? 2 * parseCharge(segment.group.root.length) + 2 * segment.group.root.length + 4096
              : 0),
        );
      try {
        for (;;) {
          // Progress: each retry sizes with a larger capacity.
          guard.round(capacity);
          signal.throwIfAborted();
          const preferred = preferredFor(capacity);
          let grant: Grant;
          let budgetCapacity: number;
          if (nextGrant !== null) {
            grant = nextGrant.grant;
            budgetCapacity = nextGrant.capacity;
            nextGrant = null;
          } else {
            // Optional recipe construction must never wait, jump FIFO or raise the ordinary
            // source-sizing minimum. Pressure and a queued admission use the old path unchanged.
            const immediate =
              preferred > capacity && preferred <= governor.capBytes - governor.reserveBytes
                ? governor.tryAdmit({
                    label: "read-step/sizing",
                    minimumBytes: preferred,
                    spillable: false,
                  })
                : null;
            grant =
              immediate ??
              (yield* readValue(scratchMinimum(governor, "read-step/sizing", capacity, signal)));
            budgetCapacity = immediate === null ? capacity : preferred;
          }
          const budget = new SizingBudget(grant, budgetCapacity);
          const readers: ChunkReader[] = [];
          const bitmapBytes = segBitmapBytes;
          let root: import("../format/reachable.js").Held<ScanRootFacts> | null = null;
          let retry = false,
            required = capacity;
          let segMax = 0,
            segIo: number,
            segLargestValue = 0,
            segValueBytes = 0;
          segSafeFloatMask = 0;
          try {
            const rootIo = Math.min(MAX_READ_BYTES, segment.group.root.length);
            const delIo = Math.min(MAX_READ_BYTES, bitmapBytes);
            segIo = Math.max(rootIo, delIo);
            io = Math.max(io, segIo);
            root = yield* readValue(
              retention.retain === false || caches === undefined
                ? metadata.groupRoot(segment.group.root, budget)
                : caches.read(source.tableId, segment.group.root, cachePages, budget, queryColumns),
            );
            const rootCols = root.value.columns;
            // Statistics count the whole stored group, also the rows a re-pointed memory snapshot
            // does not see: against its own `rowCount`, those rows' NULLs could pass for all of them.
            const storedRows = segment.group.rowCount ?? segment.rowCount;
            let colMap: Map<number, (typeof rootCols)[number]> | null = null;
            const findChunk = (columnId: number, hintIndex: number) => {
              const direct = rootCols[hintIndex];
              if (direct?.columnId === columnId) return direct;
              if (colMap === null) {
                colMap = new Map();
                for (const col of rootCols) colMap.set(col.columnId, col);
              }
              return colMap.get(columnId);
            };
            if (source.domainColumn !== undefined && segment.liveRowCount !== 0)
              certificate.stored(storedRows, findChunk(source.domainColumn, 0));
            if (floatColsMask !== 0) {
              for (let c = 0; c < source.columns.length && c < 31; c++) {
                if ((floatColsMask & (1 << c)) === 0) continue;
                const colId = source.columns[c];
                if (colId === undefined) continue;
                const ch = findChunk(colId, c);
                if (ch?.type.kind !== "float64") continue;
                const stats = ch.statistics;
                if (
                  stats.nullCount === storedRows ||
                  (typeof stats.min === "number" &&
                    typeof stats.max === "number" &&
                    Math.abs(stats.min) <= SAFE_FLOAT_MAX_ABS &&
                    Math.abs(stats.max) <= SAFE_FLOAT_MAX_ABS)
                ) {
                  segSafeFloatMask |= 1 << c;
                }
              }
            }
            let stored = 0;
            if (!source.selectedRow && windowBytes !== 0) {
              for (let c = 0; c < source.columns.length; c++) {
                const colId = source.columns[c];
                if (colId === undefined) continue;
                const ch = findChunk(colId, c);
                if (ch !== undefined) stored += ch.data.length;
              }
            }
            // Named selected rows (a lookup's locators): only their pages and their values are read.
            const picked =
              source.selectedRow === true && source.locators !== undefined
                ? positionsIn(source.locators, index)
                : null;
            const pickedRows =
              picked !== null && picked.length > 0 ? Uint32Array.from(picked) : null;
            const span = source.selectedRow
              ? Math.max(1, rows)
              : windowBytes === 0
                ? spanRows
                : Math.max(
                    BATCH_ROWS,
                    Math.floor(
                      (windowBytes * segment.rowCount) / Math.max(1, stored) / BATCH_ROWS,
                    ) * BATCH_ROWS,
                  );
            const windows = Math.ceil(rows / span),
              arrayBytes = 24 * windows;
            if (!budget.allocate(arrayBytes)) throw new PageBudgetError(arrayBytes);
            const held = new Float64Array(windows),
              values = new Float64Array(windows),
              encodedBytes = new Float64Array(windows);
            let directories = parseCharge(segment.group.root.length),
              dictionaries = 0,
              largestOpen = segment.group.root.length,
              groupSummaryBytes = 0,
              groupSummaryIo = 0;
            const canSummarizeGroup =
              (segment.group.deletions === null || segment.group.deletions === undefined) &&
              (segment.liveRowCount === undefined || segment.liveRowCount === segment.rowCount);
            // Encoded reads and parsed holders stay within this admitted sizing attempt.
            // On release, only the owner cache may fund idle retention. Peeked pages are
            // charged to `budget` by `ChunkReader.#loadCached` before installation, so
            // resident dictionaries and pages stay synchronous without relaxing admission.
            const ahead = new ColumnsAhead(carriedViewPages, {
              ...retention,
              directories: directoryCache,
              signal,
              // One grant beside the sizing's own that never waits, so it cannot raise the minimum.
              admit: admitAhead(governor, "read-step/read-ahead"),
            });
            const pages: SpaceReader = {
              ...(view.pages.dataLength === undefined ? {} : { dataLength: view.pages.dataLength }),
              peek: (ref, options) =>
                ahead.peek(ref) ??
                carriedViewPages.peek(
                  ref,
                  peekOptions === undefined ? options : { ...options, once: true },
                ),
              parsed: (ref) => view.pages.parsed?.(ref) ?? null,
              attach: (ref, parsed, bytes, of) =>
                view.pages.attach?.(ref, parsed, bytes, of) ?? false,
              read: (refs, options) =>
                carriedViewPages.read(refs, {
                  ...options,
                  ...retention,
                  once: false,
                  reuseBuffers: false,
                  signal,
                }),
            };
            const ask = (type: PhysicalType): PageQuestion => ({
              longestValue: single && !coarse && isVarlen(type),
              rowValues: single || source.batchRows === 1,
              rows,
              span,
            });
            const chunkAt = (c: number): ColumnChunk | undefined => {
              const id = source.columns[c];
              return id === undefined ? undefined : findChunk(id, c);
            };
            /** The chunks of the columns from `c` on. */
            const chunksFrom = function* (c: number): Generator<ColumnChunk> {
              for (let k = c; k < source.columns.length; k++) {
                const chunk = chunkAt(k);
                if (chunk !== undefined) yield chunk;
              }
            };
            /**
             * What sizing reads from page `from` of column `c` (-1: its dictionary) onwards; `open`
             * is that column's directory.
             */
            const blobsFrom = function* (
              c: number,
              from: number,
              open: ChunkDirectory,
            ): Generator<BlobRef> {
              for (let k = c; k < source.columns.length; k++) {
                const chunk = chunkAt(k),
                  type = source.types[k];
                if (chunk === undefined || type === undefined) continue;
                const directory = k === c ? open : ahead.directory(chunk);
                if (directory === null) return;
                const question = ask(type);
                const { dictionary } = directory;
                if (
                  dictionary !== null &&
                  (k > c || from < 0) &&
                  (question.longestValue || isGzipPage(dictionary))
                )
                  yield blobOf(chunk, dictionary);
                const visited =
                  pickedRows === null ? null : pagesForPickedRows(directory.pages, pickedRows);
                const count = visited === null ? directory.pages.length : visited.length;
                for (let at = 0; at < count; at++) {
                  const index = visited === null ? at : (visited[at] ?? at);
                  if (k === c && index < from) continue;
                  const page = directory.pages[index];
                  if (page === undefined || page.firstRow >= rows) break;
                  if (pageNeed(page, question) !== PageNeed.none) yield blobOf(chunk, page);
                }
              }
            };
            /** A gzip blob's raw length: its first word, once its bytes are verified. */
            const rawLength = function* (ref: BlobRef): ReadJob<number> {
              const resident = pages.peek(ref);
              if (resident !== null) return inflatedLength(resident);
              const lease = yield* readValue(pages.read([ref], { budget }));
              try {
                return inflatedLength(lease.bytes[0] ?? new Uint8Array(0));
              } finally {
                lease.release();
              }
            };
            const noteIo = (bytes: number): void => {
              const clamped = Math.min(MAX_READ_BYTES, bytes);
              if (clamped > segIo) segIo = clamped;
              if (clamped > io) io = clamped;
            };
            const noteValue = (bytes: number): void => {
              if (bytes > segValueBytes) segValueBytes = bytes;
              if (bytes > valueBytes) valueBytes = bytes;
            };
            /** The longest dictionary or page of each column: no value in it is longer. */
            const longest = new Array<number>(source.columns.length).fill(0);
            const noteLongest = (c: number, bytes: number): void => {
              longest[c] = Math.max(longest[c] ?? 0, bytes);
            };
            const addWindowBytes = (
              first: number,
              last: number,
              bytes: number,
              encoded: number,
            ): void => {
              for (let w = first; w <= last; w++) {
                held[w] = (held[w] ?? 0) + bytes;
                encodedBytes[w] = (encodedBytes[w] ?? 0) + encoded;
              }
            };
            try {
              for (let c = 0; c < source.columns.length; c++) {
                const column = source.columns[c],
                  type = source.types[c];
                if (column === undefined || type === undefined)
                  throw new TypeError("read bound column");
                const chunk = findChunk(column, c);
                if (!chunk) continue;
                if (canSummarizeGroup && chunk.aggregateSummary !== null) {
                  groupSummaryBytes += groupAggregateMinimum(chunk);
                  groupSummaryIo += chunk.aggregateSummary.length;
                }
                const question = ask(type);
                const isWide64 =
                  type.kind === "int64" || type.kind === "timestamp" || type.kind === "time";
                // Fast path: a cached directory whose dictionary and visited pages it already bounds
                // (none is gzip or holds out-of-line values, and no exact value length is asked)
                // needs no ChunkReader instance at all.
                if (directoryCache !== undefined && !question.longestValue) {
                  const hit = directoryCache.pin(chunk.directory, dirPinning);
                  if (hit !== null) {
                    let handled = false;
                    try {
                      const dir = hit.value;
                      if (dir.tag === chunkTagOf(chunk.type)) {
                        const dictionary = dir.dictionary;
                        const dictFast = dictionary === null || !isGzipPage(dictionary);
                        if (dictFast) {
                          const dirPages = dir.pages;
                          const singlePicked =
                            pickedRows !== null && pickedRows.length === 1
                              ? pageIndexOf(dirPages, pickedRows[0] ?? 0)
                              : -1;
                          const fastPicked =
                            pickedRows !== null && singlePicked < 0
                              ? pagesForPickedRows(dirPages, pickedRows)
                              : null;
                          const fastCount =
                            picked !== null
                              ? singlePicked >= 0
                                ? 1
                                : fastPicked === null
                                  ? 0
                                  : fastPicked.length
                              : dirPages.length;
                          let needsLoad = false;
                          for (let pi = 0; pi < fastCount; pi++) {
                            const pageIndex =
                              singlePicked >= 0
                                ? singlePicked
                                : fastPicked !== null
                                  ? (fastPicked[pi] ?? pi)
                                  : pi;
                            const page = dirPages[pageIndex];
                            if (page === undefined || page.firstRow >= rows) break;
                            if (page.largeRegion != null || isGzipPage(page)) {
                              needsLoad = true;
                              break;
                            }
                          }
                          if (!needsLoad) {
                            checkDirectoryWithin(dir, chunk.data.length);
                            const dirSize = hit.size + DECODE_MEMO_BYTES;
                            if (!budget.allocate(dirSize)) throw new PageBudgetError(dirSize);
                            try {
                              directories += dirSize;
                              largestOpen = Math.max(largestOpen, chunk.directory.length);
                              noteIo(chunk.directory.length);
                              if (dictionary !== null) {
                                const dictionaryBytes =
                                  2 * dictionary.length + 4 * dictionary.rowCount + 1024;
                                dictionaries += dictionaryBytes;
                                noteLongest(c, dictionary.length);
                                noteValue(single ? dictionary.length : dictionaryBytes);
                                noteIo(dictionary.length);
                              }
                              let selectedHeld = 0,
                                selectedEncoded = 0;
                              for (let pi = 0; pi < fastCount; pi++) {
                                const pageIndex =
                                  singlePicked >= 0
                                    ? singlePicked
                                    : fastPicked !== null
                                      ? (fastPicked[pi] ?? pi)
                                      : pi;
                                const page = dirPages[pageIndex];
                                if (page === undefined || page.firstRow >= rows) break;
                                const encoded = page.length;
                                const pageHeld =
                                  encoded + encoded + (isWide64 ? 8 * page.rowCount : 0) + 1024;
                                noteIo(encoded);
                                noteValue(encoded);
                                noteLongest(c, encoded);
                                if (source.selectedRow) {
                                  selectedHeld = Math.max(selectedHeld, pageHeld);
                                  selectedEncoded = Math.max(selectedEncoded, encoded);
                                } else {
                                  addWindowBytes(
                                    Math.floor(page.firstRow / span),
                                    Math.floor(
                                      (Math.min(rows, page.firstRow + page.rowCount) - 1) / span,
                                    ),
                                    pageHeld,
                                    encoded,
                                  );
                                }
                                if ((pi & 63) === 0 && pi > 0) {
                                  const pause = pauseIfDue(task);
                                  if (pause) yield pause;
                                }
                              }
                              if (source.selectedRow) {
                                held[0] = (held[0] ?? 0) + selectedHeld;
                                encodedBytes[0] = (encodedBytes[0] ?? 0) + selectedEncoded;
                              }
                            } finally {
                              budget.free(dirSize);
                            }
                            handled = true;
                          }
                        }
                      }
                    } finally {
                      directoryCache.unpin(chunk.directory, dirPinning);
                    }
                    if (handled) {
                      if ((c & 15) === 15) {
                        const pause = pauseIfDue(task);
                        if (pause) yield pause;
                      }
                      continue;
                    }
                  }
                }
                const directoriesRead = ahead.open(chunk, () => chunksFrom(c));
                if (directoriesRead !== null) yield* readValue(directoriesRead);
                const before = budget.allocated;
                const reader = yield* readValue(
                  ChunkReader.open(pages, chunk, {
                    budget,
                    // Ordinary sizing may share its independently funded parse with
                    // execution. Non-retaining exports only borrow preexisting hits.
                    once: directoryCache === undefined || retention.retain === false,
                    ...(directoryCache === undefined ? {} : { directories: directoryCache }),
                    signal,
                    task,
                  }),
                );
                readers.push(reader);
                directories += budget.allocated - before;
                largestOpen = Math.max(largestOpen, chunk.directory.length);
                noteIo(chunk.directory.length);
                const dictionary = reader.directory.dictionary;
                if (dictionary) {
                  const ref = blobOf(chunk, dictionary);
                  if (question.longestValue || isGzipPage(dictionary)) {
                    const read = ahead.load([ref], () => blobsFrom(c, -1, reader.directory));
                    if (read !== null) yield* readValue(read);
                  }
                  const raw = isGzipPage(dictionary)
                    ? Math.max(dictionary.length, yield* rawLength(ref))
                    : dictionary.length;
                  const dictionaryBytes = dictionary.length + raw + 4 * dictionary.rowCount + 1024;
                  dictionaries += dictionaryBytes;
                  noteLongest(c, raw);
                  const decoded = question.longestValue
                    ? yield* readValue(reader.loadDictionary())
                    : null;
                  if (decoded?.data.layout === "varlen") {
                    for (let row = 0; row < decoded.length; row++) {
                      noteValue(
                        (decoded.data.offsets[row + 1] ?? 0) - (decoded.data.offsets[row] ?? 0),
                      );
                      if ((row & 1023) === 0) {
                        const pause = pauseIfDue(task);
                        if (pause) yield pause;
                      }
                    }
                  } else {
                    noteValue(single ? raw : dictionaryBytes);
                  }
                  noteIo(dictionary.length);
                }
                let selectedHeld = 0,
                  selectedEncoded = 0,
                  selectedValues = 0;
                const dirPages = reader.directory.pages;
                const pickedIndices = pickedRows !== null ? reader.pagesForRows(pickedRows) : null;
                const pageCount =
                  picked !== null
                    ? pickedIndices === null
                      ? 0
                      : pickedIndices.length
                    : dirPages.length;
                for (let pi = 0; pi < pageCount; pi++) {
                  const pageIndex = pickedIndices !== null ? (pickedIndices[pi] ?? pi) : pi;
                  const page = dirPages[pageIndex];
                  if (page === undefined) break;
                  if (page.firstRow >= rows) break;
                  const encoded = page.length;
                  let raw = encoded;
                  const lane = isWide64 ? 8 * page.rowCount : 0;
                  const first = Math.floor(page.firstRow / span),
                    last = Math.floor((Math.min(rows, page.firstRow + page.rowCount) - 1) / span);
                  noteIo(encoded);
                  const need = pageNeed(page, question);
                  if (need !== PageNeed.none) {
                    const ref = blobOf(chunk, page);
                    const read = ahead.load([ref], () => blobsFrom(c, pageIndex, reader.directory));
                    if (read !== null) yield* readValue(read);
                    if (need === PageNeed.length) raw = Math.max(encoded, yield* rawLength(ref));
                    else {
                      const beforePage = budget.allocated;
                      yield* readValue(reader.load([pageIndex]));
                      raw = Math.max(encoded, budget.allocated - beforePage);
                      if (!page.largeRegion) {
                        const stop = Math.min(rows, page.firstRow + page.rowCount);
                        noteValue(reader.maxVarlenRowBytes(pageIndex, page.firstRow, stop));
                      }
                    }
                  }
                  if (!page.largeRegion && !question.longestValue) noteValue(raw);
                  noteLongest(c, raw);
                  const pageHeld = encoded + raw + lane + 1024;
                  if (source.selectedRow) {
                    selectedHeld = Math.max(selectedHeld, pageHeld);
                    selectedEncoded = Math.max(selectedEncoded, encoded);
                  } else {
                    addWindowBytes(first, last, pageHeld, encoded);
                  }
                  if (page.largeRegion) {
                    for (let w = first; w <= last; w++) {
                      const from = Math.max(w * span, page.firstRow),
                        to = Math.min(rows, (w + 1) * span, page.firstRow + page.rowCount);
                      // An enforced one-row scan never assembles all large values in
                      // this metadata interval together. Keep encoded page/directory
                      // overlap unchanged; only the decoded multi-blob payload is a max.
                      let large = 0;
                      if (need !== PageNeed.values) large = page.largeRegion.length;
                      else if (source.batchRows === 1) {
                        for (let row = from; row < to; row++) {
                          if (picked !== null && !picked.includes(row)) continue;
                          large = Math.max(large, reader.largeValueBytes(row, row + 1));
                          if ((row & 1023) === 0) {
                            const pause = pauseIfDue(task);
                            if (pause) yield pause;
                          }
                        }
                      } else large = reader.largeValueBytes(from, to);
                      if (source.selectedRow) selectedValues = Math.max(selectedValues, large);
                      else values[w] = (values[w] ?? 0) + large;
                      segLargestValue = Math.max(segLargestValue, large);
                      largestValue = Math.max(largestValue, large);
                      if (single) {
                        for (let row = from; row < to; row++) {
                          noteValue(reader.largeValueBytes(row, row + 1));
                          if ((row & 1023) === 0) {
                            const pause = pauseIfDue(task);
                            if (pause) yield pause;
                          }
                        }
                      } else {
                        noteValue(large);
                      }
                      noteIo(large);
                    }
                  }
                  reader.release([pageIndex]);
                  if ((pi & 63) === 0) {
                    const pause = pauseIfDue(task);
                    if (pause) yield pause;
                  }
                }
                if (source.selectedRow) {
                  held[0] = (held[0] ?? 0) + selectedHeld;
                  encodedBytes[0] = (encodedBytes[0] ?? 0) + selectedEncoded;
                  values[0] = (values[0] ?? 0) + selectedValues;
                }
                reader.close();
                readers.pop();
                const pause = pauseIfDue(task);
                if (pause) yield pause;
              }
              const rowCount = Math.max(64, Math.min(BATCH_ROWS, rows));
              const fixed = source.types.reduce(
                (sum, type) =>
                  sum +
                  dataBytes(type, rowCount) +
                  4 * Math.ceil(rowCount / 32) +
                  (type.kind === "text" ? 4 * rowCount : 0),
                0,
              );
              // The recipe already reserves one target of output; add the fixed arrays and
              // resize overlap here, rather than reserving that same target twice. A row wider than
              // a target below the full one is a batch of its own.
              const variable = source.types.map((type) =>
                ["text", "bytes", "decimal", "array", "json", "enum"].includes(type.kind),
              );
              const row = longest.reduce((sum, bytes, c) => sum + (variable[c] ? bytes : 0), 0);
              const output =
                2 * fixed +
                (variable.includes(true) ? Math.max(target, Math.min(rowTarget, row)) : 0);
              for (let w = 0; w < windows; w++) {
                const v = values[w] ?? 0;
                segLargestValue = Math.max(segLargestValue, v);
                largestValue = Math.max(largestValue, v);
                const wIo = Math.min(MAX_READ_BYTES, (encodedBytes[w] ?? 0) + dictionaries);
                segIo = Math.max(segIo, wIo);
                io = Math.max(io, wIo);
                const wMax =
                  directories +
                  dictionaries +
                  largestOpen +
                  (held[w] ?? 0) +
                  copies * v +
                  output +
                  bitmapBytes;
                segMax = Math.max(segMax, wMax);
                maximum = Math.max(maximum, wMax);
              }
              if (groupSummaryBytes > 0) {
                // Ensure deletion-free stored groups with MAGS1 summaries have enough TableScan
                // memory and ReadStep I/O credit to read all column summary blobs in one coalesced batch.
                const summaryNeed =
                  parseCharge(segment.group.root.length) +
                  segment.group.root.length +
                  groupSummaryBytes +
                  4096;
                segMax = Math.max(segMax, summaryNeed);
                maximum = Math.max(maximum, summaryNeed);
                const summaryIo = Math.min(MAX_READ_BYTES, groupSummaryIo);
                segIo = Math.max(segIo, summaryIo);
                io = Math.max(io, summaryIo);
              }
            } finally {
              ahead.drop();
              budget.free(arrayBytes);
            }
            if (segCacheKey !== null && groupBounds !== null) {
              putBounded(
                groupBounds,
                segCacheKey,
                {
                  maxBytes: segMax,
                  io: segIo,
                  largestValue: segLargestValue,
                  valueBytes: segValueBytes,
                  minSizingCap: Math.max(capacity, budget.required),
                  safeFloatMask: segSafeFloatMask,
                  rowCount: segment.rowCount,
                },
                MAX_CACHED_GROUP_BOUNDS,
              );
            }
          } catch (error) {
            if (!(
              error instanceof ReadDeniedError ||
              error instanceof PageBudgetError ||
              error instanceof ParseBudgetError
            ))
              throw error;
            retry = true;
            required = Math.max(capacity * 2, budget.required);
          } finally {
            for (const reader of readers) reader.close();
            root?.release();
            grant.close();
          }
          if (!retry) {
            safeFloatMask &= segSafeFloatMask;
            totalRows += segment.rowCount;
            break;
          }
          if (capacity === governor.capBytes)
            throw new MemoryAdmissionError(
              "read-step/sizing",
              Math.max(required, capacity + 1),
              governor.capBytes,
            );
          capacity = Math.min(required, governor.capBytes);
          // Keep carried blobs across a retry only when the larger retry grant is admitted without
          // waiting; otherwise drop them first so waiting holds nothing.
          const nextPreferred = preferredFor(capacity);
          const tryRetry = (bytes: number): Grant | null =>
            bytes <= governor.capBytes - governor.reserveBytes
              ? governor.tryAdmit({
                  label: "read-step/sizing",
                  minimumBytes: bytes,
                  spillable: false,
                })
              : null;
          let retryCapacity = nextPreferred;
          let retryGrant = tryRetry(nextPreferred);
          if (retryGrant === null && nextPreferred > capacity) {
            retryCapacity = capacity;
            retryGrant = tryRetry(capacity);
          }
          if (retryGrant !== null) {
            nextGrant = { grant: retryGrant, capacity: retryCapacity };
          } else {
            dropCarried();
          }
        }
      } finally {
        nextGrant?.grant.close();
        dropCarried();
      }
    }
    const domain = certificate.result();
    if (totalRows > SAFE_FLOAT_MAX_ROWS) safeFloatMask = 0;
    return {
      ...(source.batchRows === undefined ? {} : { batchRows: source.batchRows }),
      ...(spanRows === BATCH_ROWS ? {} : { spanRows }),
      segmentRows,
      groupRows,
      bytes: maximum,
      io,
      progress: Math.max(65536, 4 * largestValue),
      valueBytes,
      windowBytes,
      targetBytes: target,
      ...retention,
      ...(domain === undefined ? {} : { domain }),
      ...(safeFloatMask !== 0 ? { safeFloatMask } : {}),
      ...(source.selectedRow === true ? { stepCovered: true as const } : {}),
      ...(unretainedMemory ? { unretainedMemory: true as const } : {}),
      ...(hasMemorySegment ? { hasMemorySegment: true as const } : {}),
    };
  }
}

/** A read interval that holds less than this saves no memory worth its per-interval work. */
export const LEAST_INTERVAL_BYTES = 256 * 1024;

/**
 * `boundSource` with a read interval that holds about `most` bytes, where a whole batch of the
 * source's rows holds more. 2,048 rows of 1.6 KB hold 6.7 MB of pages: two such scans at a 32 MiB
 * cap left a join no memory for one build row, and out-of-line values put the read over the cap,
 * which then went one row at a time. Sizing repeats only for sources over `most`, and each stored
 * group's result is cached. `most` is `LEAST_INTERVAL_BYTES` at least, so an interval of very few
 * rows is one of very wide rows.
 */
export function boundSpan(
  most: number,
  size: (spanRows: number) => MaybePromise<ReadBound>,
): MaybePromise<ReadBound> {
  const shrink = (bound: ReadBound): MaybePromise<ReadBound> => {
    const span = Math.min(bound.spanRows ?? BATCH_ROWS, bound.segmentRows ?? BATCH_ROWS);
    if (bound.bytes <= most || span <= 1) return bound;
    const fits = 2 ** Math.floor(Math.log2((span * most) / bound.bytes));
    const next = size(Math.max(1, Math.min(Math.floor(span / 2), fits)));
    // What does not shrink with the interval (directories, one large value) ends the search.
    const take = (shorter: ReadBound): MaybePromise<ReadBound> =>
      4 * shorter.bytes > 3 * bound.bytes ? bound : shrink(shorter);
    return next instanceof Promise ? next.then(take) : take(next);
  };
  const first = size(BATCH_ROWS);
  return first instanceof Promise ? first.then(shrink) : shrink(first);
}

const isVarlen = (type: PhysicalType): boolean =>
  type.kind === "text" ||
  type.kind === "bytes" ||
  type.kind === "json" ||
  type.kind === "array" ||
  type.kind === "enum";

/** The positions within segment `index` of the ascending `locators`. */
function positionsIn(locators: Float64Array, index: number): number[] {
  const out: number[] = [];
  let low = 0,
    high = locators.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    if (locatorSegment(locators[mid] ?? 0) < index) low = mid + 1;
    else high = mid;
  }
  for (let k = low; k < locators.length; k++) {
    const locator = locators[k] ?? 0;
    if (locatorSegment(locator) !== index) break;
    out.push(locatorPosition(locator));
  }
  return out;
}

/** Resume inside the generator even on rejection, so its finally blocks release all holds. */
export function* readValue<T>(value: MaybePromise<T>): ReadJob<T> {
  if (!(value instanceof Promise)) return value;
  let result!: T;
  const failure: { error: unknown; failed: boolean } = { error: undefined, failed: false };
  yield value.then(
    (got) => {
      result = got;
    },
    (error: unknown) => {
      failure.error = error;
      failure.failed = true;
    },
  );
  if (failure.failed) throw failure.error;
  return result;
}
