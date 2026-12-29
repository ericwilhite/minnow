/** A dictionary-only certificate on the same pinned snapshot, before execution admission.
 * It retains no source values or grants while the complete execution minimum waits.
 */
import type { Snapshot } from "../../access/snapshot.js";
import type { MemoryGovernor } from "../../memory/governor.js";
import type { ReadBound } from "../../page/read-bounds.js";
import type { PhysicalType } from "../../types.js";
import { admitWorkingSet } from "../../memory/working-set.js";
import { readTable } from "../read-table.js";
import { engineChunkReads, type ChunkPages, type ChunkReads } from "../scan.js";
import type { SpaceReader } from "../../access/space.js";
import { ColumnTarget } from "../column-target.js";
import { readRefused } from "../../page/read-ahead.js";
import { PageBudgetError } from "../../page/reader.js";
import { ReadDeniedError } from "../../access/space.js";
import { BATCH_ROWS, type FlatVector } from "../../vector/vector.js";
import { Slice, runSliced, type SlicedJob } from "../slices.js";
import { readValue } from "../../page/read-bounds.js";
import type { MaybePromise } from "../../access/key-index.js";
import { YIELD_INTERVAL_MS } from "../pipeline.js";
import { TableScan } from "../table-scan.js";
import { OutputArena } from "../kernels/vectors.js";
import { MemoryAdmissionError, batchTargetFor, type Grant } from "../../memory/governor.js";
import { SnapshotReleasedError } from "../../access/snapshot.js";
import { GROUP_PROBE_BYTES, GroupPartitionProbe, type PartitionBounds } from "./partition-probe.js";

export interface DictionaryProbeSource {
  readonly tableId: number;
  readonly keys: readonly number[];
  readonly types: readonly PhysicalType[];
  readonly payloads: readonly number[];
}
interface CachedDictProbe {
  readonly bounds: PartitionBounds | null;
}

/** What a probe's reads ask for at most: 0.1 to 2.7 MB is usual, and values of 30 KB took 8 MB. */
const PROBE_READER_BYTES = 4 << 20;
const MAX_DICT_PROBE_CACHE = 256;
const dictProbeCaches = new WeakMap<SpaceReader, Map<string, CachedDictProbe>>();

function dictProbeCacheFor(pages: SpaceReader): Map<string, CachedDictProbe> {
  let cache = dictProbeCaches.get(pages);
  if (cache === undefined) {
    cache = new Map();
    dictProbeCaches.set(pages, cache);
  }
  return cache;
}

export function probeDictionaryGroups(
  view: Pick<Snapshot, "table" | "pages" | "released">,
  source: DictionaryProbeSource,
  reads: ChunkReads,
  governor: MemoryGovernor,
  read: ReadBound,
  signal: AbortSignal,
  label = "aggregate-domain-planning",
  maxGroups = 1024,
  allowScan = false,
  /** Null only for want of memory: with more of it the answer may differ. */
  onRefused?: () => void,
): MaybePromise<PartitionBounds | null> {
  signal.throwIfAborted();
  if (view.released) throw new SnapshotReleasedError();
  // The read bound covers a scan step over every column with its output, about 30 MB; the probe
  // reads one column's dictionary, or one window, at a time. Asking for the whole bound made it
  // most of a small cap, and a wait for that kept every other statement behind work this one can
  // do without. So it asks for what it uses, within the reserve that ordinary admissions leave
  // free: less than the statement's own next step does, so it waits for nothing the statement
  // would not. It grows past that only when memory is free at once: nothing that reads through a
  // grant waits for it, and a refused read ends the probe (`probeRefused`).
  const readerBytes = Math.min(
    read.bytes + read.io + read.progress,
    PROBE_READER_BYTES,
    Math.max(0, governor.reserveBytes - GROUP_PROBE_BYTES),
  );
  const probeBytes = GROUP_PROBE_BYTES + readerBytes;
  if (probeBytes > governor.capBytes) return null;
  const cacheEligible = engineChunkReads(reads) && !allowScan;
  let cacheKey: string | null = null;
  if (cacheEligible) {
    const rawTable = view.table(source.tableId, {
      budget: { allocate: () => false, free: () => undefined },
    });
    if (!(rawTable instanceof Promise)) {
      let keyParts = `${String(source.tableId)}|${String(maxGroups)}|${source.keys.join(",")}|${source.payloads.join(",")}|${String(rawTable.liveRowCount)}|${String(read.bytes)}|${String(read.io)}|${String(read.progress)}|${String(read.windowBytes)}|${String(read.batchRows ?? 0)}`;
      let allGroupsResident = true;
      for (const seg of rawTable.segments) {
        if (seg.liveRowCount === 0) continue;
        if (seg.kind !== "group" || view.pages.peek(seg.group.root) === null) {
          allGroupsResident = false;
          break;
        }
        const r = seg.group.root;
        keyParts += `|${String(r.extent.offset)}:${String(r.extent.length)}:${String(r.offset)}:${String(r.length)}:${String(r.checksum)}:${String(seg.rowCount)}`;
      }
      if (allGroupsResident) {
        cacheKey = keyParts;
        const hit = dictProbeCacheFor(view.pages).get(cacheKey);
        const availableRoom = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        if (hit !== undefined && probeBytes <= availableRoom) return hit.bounds;
      }
    }
  }
  const slice = new Slice(YIELD_INTERVAL_MS);
  return runSliced(certify(), slice, () => undefined);
  function* certify(): SlicedJob<PartitionBounds | null> {
    signal.throwIfAborted();
    const parts = yield* readValue(
      optional(() =>
        admitWorkingSet(governor, {
          label,
          includesProgress: true,
          signal,
          grants: [
            { label: "domains", minimumBytes: GROUP_PROBE_BYTES, spillable: false },
            // Spillable so that it can grow; it has nothing to spill.
            { label: "reader", minimumBytes: readerBytes, spillable: true },
          ],
        }),
      ),
    );
    if (parts === null) {
      onRefused?.();
      return null;
    }
    const domains = parts[0],
      budget = parts[1];
    if (!domains || !budget) throw new Error("Missing dictionary planning minimum");
    // The probe ends by itself, so its growth may take what other holders keep idle.
    budget.takesIdle = true;
    let probe: GroupPartitionProbe | null = null;
    const check = () => {
      signal.throwIfAborted();
      if (view.released) throw new SnapshotReleasedError();
    };
    try {
      check();
      probe = new GroupPartitionProbe(source.types, source.payloads.length, domains, maxGroups, 1);
      const table = readTable(
        yield* readValue(view.table(source.tableId, { budget })),
        view.pages,
        budget,
        check,
      );
      probe.sourceRows(table.liveRowCount);
      const scanRows = function* (): SlicedJob<PartitionBounds | null> {
        const activeProbe = probe;
        if (!activeProbe) throw new Error("Missing exact domain probe");
        // The pinned rows can repoint at publication. Reuse the public bounded scan contract,
        // with only key/payload columns, instead of borrowing an unbounded legacy memory chunk.
        const columns = [...new Set([...source.keys, ...source.payloads])];
        const input = columns.map((id) => {
          const type = table.columns.find((column) => column.id === id)?.type;
          if (!type) throw new Error("Missing memory domain column");
          return type;
        });
        const arena = new OutputArena(budget, 2048);
        let scan: TableScan | null = null;
        try {
          scan = new TableScan({
            table,
            pages: view.pages,
            reads,
            budget,
            columns,
            filter: null,
            emitLocator: false,
            context: { arena, input, params: { slots: [] } },
            targetBytes: read.targetBytes ?? batchTargetFor(governor.capBytes, 4),
            boundedMemory: true,
            // One-row steps are for out-of-line values only, as in the statement's own scan. A
            // recent row's step opens the published column again, so a step per row read 6,000
            // rows in five seconds beside a full page cache.
            singleRows: read.batchRows !== undefined,
            intervalRows: read.spanRows ?? BATCH_ROWS,
          });
          for (;;) {
            check();
            const item = yield* readValue(scan.next());
            if (item === null) break;
            try {
              const keys = source.keys.map((id) => {
                const vector = item.batch.columns[columns.indexOf(id)];
                if (!vector) throw new Error("Missing memory domain key");
                return vector;
              });
              const payloads = source.payloads.map((id) => {
                const vector = item.batch.columns[columns.indexOf(id)];
                if (!vector) throw new Error("Missing memory domain payload");
                return vector;
              });
              if (!activeProbe.offer(keys, payloads, item.batch.length, item.batch.selection, true))
                return null;
            } finally {
              item.transfer?.release();
            }
            if (slice.due()) {
              yield;
              check();
            }
          }
          return activeProbe.seal();
        } finally {
          scan?.abort();
          arena.close();
        }
      };
      if (table.segments.some((segment) => segment.kind === "memory" && segment.liveRowCount !== 0))
        return yield* scanRows();
      let scanFlat = false;
      let sawPlain = false;
      segments: for (const segment of table.segments) {
        check();
        if (segment.liveRowCount === 0) continue;
        // Memory rows were handled through the publication-stable bounded scan above.
        if (segment.kind !== "group") return null;
        try {
          yield* readValue(segment.root());
          for (let k = 0; k < source.keys.length + source.payloads.length; k++) {
            check();
            const key = k < source.keys.length,
              index = key ? k : k - source.keys.length;
            const column = key ? source.keys[index] : source.payloads[index];
            if (column === undefined) throw new Error("Missing dictionary planning column");
            const chunk = segment.chunk(column);
            if (chunk === null) {
              const missing = table.columns.find((c) => c.id === column)?.missing;
              if (missing == null) {
                if (key && !probe.offerDomain(index, null, true)) return null;
              } else if (
                key
                  ? !probe.offerDomain(index, missing, false)
                  : !probe.offerPayload(index, missing)
              )
                return null;
              continue;
            }
            const nullable = chunk.statistics.nullCount > 0;
            // Of the stored group's rows: a re-pointed memory snapshot sees fewer (`rowCount`), and
            // the NULLs of rows it does not see must not pass for its own.
            if (chunk.statistics.nullCount === segment.group.rowCount) {
              if (key && !probe.offerDomain(index, null, true)) return null;
              continue;
            }
            const pages = yield* readValue(
              reads.open(view.pages, chunk, {
                budget,
                signal,
                once: true,
                task: { clock: slice.clock, signal },
              }),
            );
            try {
              const activeProbe = probe;
              // Plain windows add values, not codebook entries (agg/hash-bound.ts sizes from those).
              const offer = (values: FlatVector, codebook: boolean) =>
                key
                  ? activeProbe.offerDomain(index, values, nullable, codebook)
                  : activeProbe.offerPayload(index, values, codebook);
              // The writer turns a chunk plain partway under memory pressure. Its plain rows
              // join the codebook, read a bounded window at a time; only a refusal of this
              // probe's own read bound keeps the whole-table answer.
              const plain = !pages.isDictionaryRange(0, pages.rowCount);
              if (plain) {
                sawPlain = true;
                const type = table.columns.find((c) => c.id === column)?.type;
                if (!type) throw new Error("Missing dictionary planning column type");
                const offered = yield* offerPlainRows(
                  pages,
                  type,
                  budget,
                  read.batchRows ?? BATCH_ROWS,
                  (values) => offer(values, false),
                  slice,
                  check,
                );
                if (offered === null) {
                  if (!allowScan) {
                    onRefused?.();
                    return null;
                  }
                  scanFlat = true;
                  break segments;
                }
                if (!offered) return null;
              }
              const dictionary = yield* readValue(pages.loadDictionary());
              // A completed read is not a slice boundary: cancellation is checked before offering.
              check();
              if (dictionary === null) {
                if (!plain) return null;
              } else if (!offer(dictionary, true)) return null;
            } finally {
              pages.close();
            }
            if (slice.due()) {
              yield;
              check();
            }
          }
        } finally {
          segment.releaseRoot?.();
        }
      }
      const sealed = scanFlat ? yield* scanRows() : probe.seal();
      if (!scanFlat && !sawPlain && cacheKey !== null) {
        const cache = dictProbeCacheFor(view.pages);
        if (cache.size >= MAX_DICT_PROBE_CACHE) {
          const first = cache.keys().next().value;
          if (first !== undefined) cache.delete(first);
        }
        cache.set(cacheKey, { bounds: sealed });
      }
      return sealed;
    } catch (error) {
      if (!probeRefused(error)) throw error;
      onRefused?.();
      return null;
    } finally {
      probe?.close();
      for (const part of parts) part.close();
    }
  }
}

/** Whether the probe ended only for want of memory: the plan then does without its answer. */
function probeRefused(error: unknown): boolean {
  return readRefused(error) || error instanceof MemoryAdmissionError;
}

/**
 * Offers the values of a chunk's plain pages, one window of at most `windowRows` rows (the read
 * bound's batch rows) at a time; a window that also covers dictionary pages decodes those rows
 * flat, the same values. False when the probe refuses a value; null when the probe's read bound
 * refuses a window (page bytes or out-of-line values), so the caller keeps its fallback.
 * Cancellation and corruption propagate: `check` runs after every read and before every offer.
 * A page stays loaded until a window no longer covers it, so a one-row window reads each page
 * once; out-of-line values are released after every window.
 */
function* offerPlainRows(
  pages: ChunkPages,
  type: PhysicalType,
  budget: Grant,
  windowRows: number,
  offer: (values: FlatVector) => boolean,
  slice: Slice,
  check: () => void,
): SlicedJob<boolean | null> {
  const target = new ColumnTarget(type, windowRows, {
    take: (bytes) => {
      if (!budget.allocate(bytes)) throw new PageBudgetError(bytes);
    },
    give: (bytes) => {
      budget.free(bytes);
    },
  });
  let held: number[] = [];
  try {
    for (let from = 0; from < pages.rowCount; from += windowRows) {
      check();
      const to = Math.min(pages.rowCount, from + windowRows);
      if (pages.isDictionaryRange(from, to)) continue;
      const [first, end] = pages.pagesInRange(from, to);
      const window = Array.from({ length: end - first }, (_, k) => first + k);
      const done = held.filter((page) => page < first);
      if (done.length > 0) pages.release(done);
      held = window;
      try {
        yield* readValue(pages.load(window));
        check();
        yield* readValue(pages.loadValues(from, to));
        check();
        const values = target.decode(pages, { from, to });
        if (values.form !== "flat") throw new Error("A plain window decoded as codes");
        if (!offer(values)) return false;
      } finally {
        pages.releaseValues();
      }
      if (slice.due()) {
        yield;
        check();
      }
    }
    return true;
  } catch (error) {
    if (error instanceof PageBudgetError || error instanceof ReadDeniedError) return null;
    throw error;
  } finally {
    if (held.length > 0) pages.release(held);
    target.shrink();
  }
}

/** An optional working set: null when the governor refuses it typed (53200). */
function optional(
  admit: () => MaybePromise<readonly Grant[]>,
): MaybePromise<readonly Grant[] | null> {
  const refused = (error: unknown) => {
    if (error instanceof MemoryAdmissionError) return null;
    throw error;
  };
  try {
    const admitted = admit();
    return admitted instanceof Promise ? admitted.catch(refused) : admitted;
  } catch (error) {
    return refused(error);
  }
}
