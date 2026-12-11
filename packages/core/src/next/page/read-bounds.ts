/** Size a complete source step before admitting any execution-owned buffers. */
type MaybePromise<T> = T | Promise<T>;
type ReadJob<T> = Generator<Promise<void>, T, void>;
import type { ByteBudget, ExtentReader as SpaceReader, BlobRef } from "../storage/extents.js";
import { retryGuard } from "../memory/retry-guard.js";
import { ReadDeniedError } from "../storage/extents.js";
import { MetadataReader, metadataCachesFor } from "../format/metadata-reader.js";
import type { QueryRoots, ScanRootFacts } from "./query-roots.js";
import { directoryCacheFor } from "./directory-cache.js";
import { checkDirectoryWithin, pageIndexOf } from "./directory.js";
import { chunkTagOf } from "./format.js";
import { parseCharge, ParseBudgetError } from "../format/manifest-codec.js";
import { PageEncoding, type PageEntry } from "../format/manifest.js";
import type { Grant, MemoryGovernor } from "../memory/governor.js";
import { admitWorkingSet } from "../memory/working-set.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { ChunkReader, DECODE_MEMO_BYTES, PageBudgetError } from "../page/reader.js";
import { MAX_VALUE_BYTES } from "./large-value.js";
import { MAX_BLOB_BYTES, MAX_READ_BYTES } from "../storage/extents.js";
import { BATCH_ROWS, dataBytes } from "../vector/vector.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { INT32_MAX, type PhysicalType } from "../types.js";
import { clockFor, pauseIfDue } from "../task.js";
import { Int32DomainCertificate, type Int32Domain } from "./domain-certificate.js";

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
        }
      | {
          readonly kind: "group";
          readonly rowCount: number;
          readonly liveRowCount?: number;
          readonly group: { readonly root: BlobRef; readonly deletions?: BlobRef | null };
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
  /** A physical locator is selected before decoding, with no pushed predicates.
   * At most one data page per column is live, rather than a whole scan interval. */
  readonly selectedRow?: true;
  /** Also measure the largest cell of one selected key column, without a batch sum. */
  readonly singleValueBound?: boolean;
  /** Explicit terminal export: sizing misses must not pollute the shared cache. */
  readonly retain?: boolean;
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
}
export interface ReadBound {
  readonly batchRows?: 1;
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
   * A selected-row source (`ReadSource.selectedRow`): `bytes` already funds the complete read
   * step of any row it reads (sized from those rows, never a byte target), so the source's own
   * progress lane funds nothing beyond it. `progress` keeps its meaning (four copies of the
   * largest value) for every other operator's envelope.
   */
  readonly stepCovered?: true;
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

const NO_ALLOCATION: ByteBudget = { allocate: () => false, free: () => undefined };

// A driver may stop awaiting a cancelled sizing job before its borrowed IO unwinds.
// No registry entry or wrapper is allocated for a synchronous sizing result.
const sizingJobs = new WeakMap<AbortSignal, Set<Promise<unknown>>>();

/** Resource fence for the native execution's signal, separate from outcome completion. */
/** Registers an asynchronous sizing job so `sizingSettled` waits for its readers to unwind; also
 * an aborted table scan's read still in flight (exec/table-scan.ts `retire`). Only an
 * Execution's own signal is awaited for it (exec/run.ts), and a native input's
 * (owner/native-input.ts). */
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
 * Only metadata is read for ordinary inline pages. Large-value header pages are inspected to
 * find their exact logical lengths; out-of-line payloads are not read. Each sizing attempt is
 * itself one fully admitted bounded step and closes all readers before it retries admission.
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
  return trackSizing(signal, run(size()));
  function* size(): ReadJob<ReadBound> {
    const directoryCache = directoryCacheFor(view.pages);
    const table = yield* readValue(view.table(source.tableId, { budget: NO_ALLOCATION }));
    const certificate = new Int32DomainCertificate(
      source.domainColumn,
      table.liveRowCount,
      source.rows === null && source.segments === undefined,
    );
    const fullColumns =
      source.columns.length === table.columns.length &&
      source.columns.every((id, k) => id === table.columns[k]?.id);
    const windowBytes = fullColumns ? source.windowBytes : 0;
    const retention = source.retain === false && fullColumns ? { retain: false } : {};
    const sizingPages: SpaceReader =
      retention.retain === false
        ? {
            ...(view.pages.dataLength === undefined ? {} : { dataLength: view.pages.dataLength }),
            peek: (ref, options) => view.pages.peek(ref, { ...options, once: true }),
            read: (refs, options) => view.pages.read(refs, { ...options, ...retention }),
          }
        : view.pages;
    const sharedMetadata = retention.retain === false ? undefined : metadataCachesFor(view.pages);
    const metadata = new MetadataReader(
      {
        peek: (ref, options) => sizingPages.peek(ref, options),
        read: (refs, options) =>
          sizingPages.read(refs, { ...options, ...retention, signal, reuseBuffers: false }),
      },
      sharedMetadata,
    );
    const task = { clock: clockFor(), signal };
    let maximum = 0,
      io = 0,
      largestValue = 0,
      valueBytes = 0,
      remaining = source.rows;
    const single = source.singleValueBound === true;
    if (single && source.columns.length !== 1)
      throw new TypeError("Single-value sizing needs one column");
    // Only the segments the source lists, when it lists them (a key read's, in ascending order):
    // the others are never touched, so a view that builds its segment wrappers on demand (a point
    // read's recipe, write/view.ts `prepareRead`) builds none for them (#82 round 3: every key read
    // built a wrapper per stored group, 2,049 beside 2,048 groups, kept by a transaction's view).
    const listed = source.segments;
    // One segment at a time when the view builds them so (`segmentAt`): a listed source reads
    // only its own (#82 round 5 review, P2: a stored point read's sizing built every wrapper).
    const lazy = table as {
      readonly segmentAt?: (index: number) => (typeof table.segments)[number] | undefined;
      readonly segmentCount?: number;
    };
    const segmentOf = (index: number) =>
      lazy.segmentAt === undefined ? table.segments[index] : lazy.segmentAt(index);
    const visits =
      listed === undefined ? (lazy.segmentCount ?? table.segments.length) : listed.length;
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
      if (segment.kind === "memory") {
        if (segment.liveRowCount !== 0) certificate.unknown();
        if (segment.readHint !== undefined && source.columns.length > 0) {
          let capacity = Math.min(governor.capBytes, 65536);
          for (;;) {
            const grant = yield* readValue(
              scratchMinimum(governor, "read-step/memory-sizing", capacity, signal),
            );
            const budget = new SizingBudget(grant, capacity);
            let retry = false,
              required = capacity,
              totalOutput = 0,
              largestOutput = 0,
              resident = 0,
              scratch = 0;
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
                io = Math.max(io, hint.ioBytes);
                valueBytes = Math.max(valueBytes, hint.outputBytes);
                const pause = pauseIfDue(task);
                if (pause) yield pause;
              }
              // One-row sizing reads one summary of every sized row instead of one hint per
              // row: the same terms, as upper bounds, at a cost independent of the rows.
              const summary =
                selected === null && source.batchRows === 1 && segment.readSummary !== undefined
                  ? yield* readValue(
                      segment.readSummary(
                        { columns: source.columns, chunk: 0, rows },
                        { budget, pages: sizingPages, signal },
                      ),
                    )
                  : null;
              if (summary !== null) {
                totalOutput += Math.min(summary.totalBytes, Math.max(0, target - totalOutput));
                largestOutput = Math.max(largestOutput, summary.rowBytes);
                resident = Math.max(resident, summary.residentBytes);
                scratch = Math.max(scratch, summary.scratchBytes);
                io = Math.max(io, summary.ioBytes);
                valueBytes = Math.max(valueBytes, summary.rowBytes);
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
                        maxRows: Math.min(source.batchRows ?? prefixRows, end - start),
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
                  io = Math.max(io, hint.ioBytes);
                  valueBytes = Math.max(valueBytes, hint.outputBytes);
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
              required = Math.max(capacity * 2, budget.required);
            } finally {
              grant.close();
            }
            if (!retry) {
              // B5's union of all measured prefixes bounds a short complete source,
              // including shifted starts. A LIMIT covering only part of the physical
              // source cannot certify that union: retain the byte-target floor there.
              const covered = Math.max(totalOutput, largestOutput);
              const output = rows === segment.rowCount ? covered : Math.max(target, covered);
              maximum = Math.max(
                maximum,
                source.stagingBytes +
                  resident +
                  scratch +
                  2 * output +
                  8192 +
                  source.columns.length * 4096,
              );
              largestValue = Math.max(largestValue, output);
              break;
            }
            if (capacity === governor.capBytes)
              throw new MemoryAdmissionError(
                "read-step/memory-sizing",
                Math.max(required, capacity + 1),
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
      let capacity = Math.min(
        governor.capBytes,
        Math.max(65536, parseCharge(segment.group.root.length) + segment.group.root.length),
      );
      const guard = retryGuard("read-step sizing");
      for (;;) {
        // Progress: each retry sizes with a larger capacity.
        guard.round(capacity);
        signal.throwIfAborted();
        const preferred = Math.max(
          capacity,
          caches?.sizingBytes(segment.group.root.length) ??
            (sharedMetadata?.validatedRoots === true
              ? 2 * parseCharge(segment.group.root.length) + 2 * segment.group.root.length + 4096
              : 0),
        );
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
        const grant =
          immediate ??
          (yield* readValue(scratchMinimum(governor, "read-step/sizing", capacity, signal)));
        const budget = new SizingBudget(grant, immediate === null ? capacity : preferred);
        const readers: ChunkReader[] = [];
        const bitmapBytes = segment.group.deletions?.length ?? 0;
        let root: import("../format/reachable.js").Held<ScanRootFacts> | null = null;
        let retry = false,
          required = capacity;
        try {
          io = Math.max(io, Math.min(MAX_READ_BYTES, segment.group.root.length));
          // The scan reads this group's deletion bitmap through its own budget (write/view.ts
          // deletions()): its bytes belong to the same bound as the group's other reads.
          io = Math.max(io, Math.min(MAX_READ_BYTES, bitmapBytes));
          root = yield* readValue(
            retention.retain === false || caches === undefined
              ? metadata.groupRoot(segment.group.root, budget)
              : caches.read(
                  source.tableId,
                  segment.group.root,
                  {
                    peek: (ref, options) => sizingPages.peek(ref, options),
                    read: (refs, options) =>
                      sizingPages.read(refs, { ...options, signal, reuseBuffers: false }),
                  },
                  budget,
                  source.domainColumn === undefined
                    ? source.columns
                    : [...source.columns, source.domainColumn],
                ),
          );
          const rootCols = root.value.columns;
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
            certificate.stored(segment.rowCount, findChunk(source.domainColumn, 0));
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
          const pickedRows = picked !== null && picked.length > 0 ? Uint32Array.from(picked) : null;
          const span = source.selectedRow
            ? Math.max(1, rows)
            : windowBytes === 0
              ? BATCH_ROWS
              : Math.max(
                  BATCH_ROWS,
                  Math.floor((windowBytes * segment.rowCount) / Math.max(1, stored) / BATCH_ROWS) *
                    BATCH_ROWS,
                );
          const windows = Math.ceil(rows / span),
            arrayBytes = 24 * windows;
          if (!budget.allocate(arrayBytes)) throw new PageBudgetError(arrayBytes);
          const held = new Float64Array(windows),
            values = new Float64Array(windows),
            encodedBytes = new Float64Array(windows);
          let directories = parseCharge(segment.group.root.length),
            dictionaries = 0,
            largestOpen = segment.group.root.length;
          // Encoded reads and parsed holders stay within this admitted sizing attempt.
          // On release, only the owner cache may fund idle retention. Peeked pages are
          // charged to `budget` by `ChunkReader.#loadCached` before installation, so
          // resident dictionaries and pages stay synchronous without relaxing admission.
          const peekOptions = retention.retain === false ? { once: true as const } : undefined;
          const pages: SpaceReader = {
            ...(view.pages.dataLength === undefined ? {} : { dataLength: view.pages.dataLength }),
            peek: (ref, options) =>
              view.pages.peek(
                ref,
                peekOptions === undefined ? options : { ...options, once: true },
              ),
            parsed: (ref) => view.pages.parsed?.(ref) ?? null,
            attach: (ref, parsed, bytes, of) =>
              view.pages.attach?.(ref, parsed, bytes, of) ?? false,
            read: (refs, options) =>
              view.pages.read(refs, {
                ...options,
                ...retention,
                once: false,
                reuseBuffers: false,
                signal,
              }),
          };
          const dirPinning =
            directoryCache === undefined || retention.retain === false
              ? ({ once: true } as const)
              : undefined;
          try {
            for (let c = 0; c < source.columns.length; c++) {
              const column = source.columns[c],
                type = source.types[c];
              if (column === undefined || type === undefined)
                throw new TypeError("read bound column");
              const chunk = findChunk(column, c);
              if (!chunk) continue;
              const isVarlenKind =
                type.kind === "text" ||
                type.kind === "bytes" ||
                type.kind === "json" ||
                type.kind === "array" ||
                type.kind === "enum";
              const singleVarlen = single && isVarlenKind;
              const isWide64 =
                type.kind === "int64" || type.kind === "timestamp" || type.kind === "time";
              // Fast path: a cached directory whose dictionary (if any) is non-gzip and already
              // resident+validated in the page cache, and whose visited pages need no decode
              // (no largeRegion, gzip, or singleVarlen), needs no ChunkReader instance at all.
              if (directoryCache !== undefined && !singleVarlen) {
                const hit = directoryCache.pin(chunk.directory, dirPinning);
                if (hit !== null) {
                  let handled = false;
                  try {
                    const dir = hit.value;
                    if (dir.tag === chunkTagOf(chunk.type)) {
                      const dictionary = dir.dictionary;
                      let dictFast = dictionary === null;
                      if (
                        !dictFast &&
                        dictionary !== null &&
                        !single &&
                        (dictionary.encoding & PageEncoding.gzip) === 0
                      ) {
                        const dictRef: BlobRef = {
                          extent: chunk.data.extent,
                          offset: chunk.data.offset + dictionary.offset,
                          length: dictionary.length,
                          checksum: dictionary.checksum,
                        };
                        dictFast =
                          view.pages.peek(dictRef, peekOptions) !== null &&
                          (view.pages.parsed?.(dictRef) ?? null) !== null;
                      }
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
                          if (
                            page.largeRegion != null ||
                            (page.encoding & PageEncoding.gzip) !== 0
                          ) {
                            needsLoad = true;
                            break;
                          }
                        }
                        if (!needsLoad) {
                          checkDirectoryWithin(dir, chunk.data.length);
                          const dirSize = hit.size + DECODE_MEMO_BYTES;
                          const peakSize = dirSize + (dictionary !== null ? dictionary.length : 0);
                          if (!budget.allocate(peakSize)) throw new PageBudgetError(peakSize);
                          try {
                            directories += dirSize;
                            largestOpen = Math.max(largestOpen, chunk.directory.length);
                            io = Math.max(io, Math.min(MAX_READ_BYTES, chunk.directory.length));
                            if (dictionary !== null) {
                              const dictionaryBytes =
                                2 * dictionary.length + 4 * dictionary.rowCount + 1024;
                              dictionaries += dictionaryBytes;
                              valueBytes = Math.max(valueBytes, dictionaryBytes);
                              io = Math.max(io, Math.min(MAX_READ_BYTES, dictionary.length));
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
                              const lane = isWide64 ? 8 * page.rowCount : 0;
                              io = Math.max(io, Math.min(MAX_READ_BYTES, encoded));
                              valueBytes = Math.max(valueBytes, encoded);
                              if (source.selectedRow) {
                                selectedHeld = Math.max(
                                  selectedHeld,
                                  encoded + encoded + lane + 1024,
                                );
                                selectedEncoded = Math.max(selectedEncoded, encoded);
                              } else {
                                const first = Math.floor(page.firstRow / span),
                                  last = Math.floor(
                                    (Math.min(rows, page.firstRow + page.rowCount) - 1) / span,
                                  );
                                for (let w = first; w <= last; w++) {
                                  held[w] = (held[w] ?? 0) + encoded + encoded + lane + 1024;
                                  encodedBytes[w] = (encodedBytes[w] ?? 0) + encoded;
                                }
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
                            budget.free(peakSize);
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
              io = Math.max(io, Math.min(MAX_READ_BYTES, chunk.directory.length));
              const dictionary = reader.directory.dictionary;
              if (dictionary) {
                const beforeDictionary = budget.allocated;
                const decoded = yield* readValue(reader.loadDictionary());
                const dictionaryBytes =
                  dictionary.length +
                  budget.allocated -
                  beforeDictionary +
                  4 * dictionary.rowCount +
                  1024;
                dictionaries += dictionaryBytes;
                if (single && decoded?.data.layout === "varlen") {
                  for (let row = 0; row < decoded.length; row++) {
                    valueBytes = Math.max(
                      valueBytes,
                      (decoded.data.offsets[row + 1] ?? 0) - (decoded.data.offsets[row] ?? 0),
                    );
                    if ((row & 1023) === 0) {
                      const pause = pauseIfDue(task);
                      if (pause) yield pause;
                    }
                  }
                } else
                  valueBytes = Math.max(
                    valueBytes,
                    dictionaryBytes,
                    decoded?.data.layout === "varlen" ? decoded.data.bytes.byteLength : 0,
                  );
                io = Math.max(io, Math.min(MAX_READ_BYTES, dictionary.length));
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
                const lane =
                  type.kind === "int64" || type.kind === "timestamp" || type.kind === "time"
                    ? 8 * page.rowCount
                    : 0;
                const first = Math.floor(page.firstRow / span),
                  last = Math.floor((Math.min(rows, page.firstRow + page.rowCount) - 1) / span);
                io = Math.max(io, Math.min(MAX_READ_BYTES, encoded));
                if (page.largeRegion || page.encoding & PageEncoding.gzip || singleVarlen) {
                  const beforePage = budget.allocated;
                  yield* readValue(reader.load([pageIndex]));
                  raw = Math.max(encoded, budget.allocated - beforePage);
                  if (!page.largeRegion && isVarlenKind) {
                    const stop = Math.min(rows, page.firstRow + page.rowCount);
                    if (single) {
                      // Every code on a validated dictionary page indexes the already-measured
                      // dictionary, so only non-dictionary pages need per-row width inspection.
                      if (dictionary === null || (page.encoding & PageEncoding.dictionary) === 0) {
                        valueBytes = Math.max(
                          valueBytes,
                          reader.maxVarlenRowBytes(pageIndex, page.firstRow, stop),
                        );
                      }
                    } else
                      valueBytes = Math.max(valueBytes, reader.varlenBytes(page.firstRow, stop));
                  }
                }
                if (!page.largeRegion && !singleVarlen) valueBytes = Math.max(valueBytes, raw);
                for (let w = first; w <= last; w++) {
                  if (source.selectedRow) {
                    selectedHeld = Math.max(selectedHeld, encoded + raw + lane + 1024);
                    selectedEncoded = Math.max(selectedEncoded, encoded);
                  } else {
                    held[w] = (held[w] ?? 0) + encoded + raw + lane + 1024;
                    encodedBytes[w] = (encodedBytes[w] ?? 0) + encoded;
                  }
                  if (page.largeRegion) {
                    const from = Math.max(w * span, page.firstRow),
                      to = Math.min(rows, (w + 1) * span, page.firstRow + page.rowCount);
                    // An enforced one-row scan never assembles all large values in
                    // this metadata interval together. Keep encoded page/directory
                    // overlap unchanged; only the decoded multi-blob payload is a max.
                    let large = 0;
                    if (source.batchRows === 1) {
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
                    largestValue = Math.max(largestValue, large);
                    if (single) {
                      for (let row = from; row < to; row++) {
                        valueBytes = Math.max(valueBytes, reader.largeValueBytes(row, row + 1));
                        if ((row & 1023) === 0) {
                          const pause = pauseIfDue(task);
                          if (pause) yield pause;
                        }
                      }
                    } else valueBytes = Math.max(valueBytes, large);
                    io = Math.max(io, Math.min(MAX_READ_BYTES, large));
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
            // resize overlap here, rather than reserving that same target twice.
            const variableOutput = source.types.some((type) =>
              ["text", "bytes", "decimal", "array", "json", "enum"].includes(type.kind),
            );
            const output = 2 * fixed + (variableOutput ? target : 0);
            for (let w = 0; w < windows; w++) {
              largestValue = Math.max(largestValue, values[w] ?? 0);
              io = Math.max(io, Math.min(MAX_READ_BYTES, (encodedBytes[w] ?? 0) + dictionaries));
              maximum = Math.max(
                maximum,
                directories +
                  dictionaries +
                  largestOpen +
                  (held[w] ?? 0) +
                  4 * (values[w] ?? 0) +
                  output +
                  bitmapBytes,
              );
            }
          } finally {
            budget.free(arrayBytes);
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
        if (!retry) break;
        if (capacity === governor.capBytes)
          throw new MemoryAdmissionError(
            "read-step/sizing",
            Math.max(required, capacity + 1),
            governor.capBytes,
          );
        capacity = Math.min(required, governor.capBytes);
      }
    }
    const domain = certificate.result();
    return {
      ...(source.batchRows === undefined ? {} : { batchRows: source.batchRows }),
      bytes: maximum,
      io,
      progress: Math.max(65536, 4 * largestValue),
      valueBytes,
      windowBytes,
      ...retention,
      ...(domain === undefined ? {} : { domain }),
      ...(source.selectedRow === true ? { stepCovered: true as const } : {}),
    };
  }
}

/** Distinct page indices holding ascending `rows` (mirrors `ChunkReader.pagesForRows`). */
function pagesForPickedRows(pages: readonly PageEntry[], rows: Uint32Array): number[] {
  const out: number[] = [];
  let page = -1,
    pageEnd = 0;
  for (const row of rows) {
    if (page >= 0 && row < pageEnd) continue;
    page = pageIndexOf(pages, row);
    const entry = pages[page];
    pageEnd = entry === undefined ? 0 : entry.firstRow + entry.rowCount;
    if (out[out.length - 1] !== page) out.push(page);
  }
  return out;
}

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
