/**
 * The first levels of a recursive step's join, read through an index (exec/recursive.ts).
 *
 * A join of a recursive step keeps its build side for every level, so it reads that side once. A
 * recursion that touches a few rows (the ancestors of one row) need not read it at all: while the
 * keys are few, each batch of probe rows gets a build of its own, of the rows an index holds for
 * its keys. The lookups are ordinary `keyLookup` plans (exec/index-access.ts), and the joining is
 * `HashJoin`'s, so NULL keys, residual conditions and LEFT, SEMI and ANTI joins need no rule here.
 *
 * The budget holds for the whole recursion, not per level. Past it the side is read whole, once, and stays: at worst a recursion pays one scan and
 * as much again in lookups.
 */
import type { IndexCursor, IndexReader, MaybePromise } from "../access/key-index.js";
import {
  MetadataReader,
  metadataCachesFor,
  type GroupRoot,
  type Held,
} from "../access/metadata.js";
import {
  MEMORY_CHUNK_ROWS,
  type MemorySegment,
  type Segment,
  type TableSnapshot,
} from "../access/snapshot.js";
import type { Grant } from "../memory/governor.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { readRefused } from "../page/read-ahead.js";
import { taskClock, yieldTask } from "../task.js";
import type { ScalarExpr, Rel } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { isValid, setValid } from "../vector/validity.js";
import {
  allocateData,
  BATCH_ROWS,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import { releaseIdle } from "./admission.js";
import { nullConstant } from "./column-store.js";
import { isValidSlot } from "./kernels/vectors.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { HashJoin } from "./join.js";
import { isPromise, type Operator, type Transfer } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import type { ChunkPages } from "./scan.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type TableScanRel = Extract<Rel, { op: "scan" }>;

/** Key tuples one recursion may look up, whatever the table's size: they are compared in memory. */
const MAX_KEYS = 256;
const KEY_BYTES = 64 << 10;

/** What one recursion may look up in a table of `liveRows` rows: each key is a plan run of its own. */
export function recursionLookupLimits(liveRows: number): {
  readonly maxProbes: number;
  readonly maxFetchRows: number;
} {
  const share = Math.floor(liveRows / 1800);
  return {
    maxProbes: Math.min(MAX_KEYS, Math.max(8, share)),
    maxFetchRows: Math.min(BATCH_ROWS - 1, Math.max(32, share)),
  };
}
const MAX_KEY_BYTES = 1024;

type KeyLookupRel = Extract<Rel, { op: "keyLookup" }>;

/**
 * Operators the side may have over its scan. Each gives a key's rows from the scan's rows of that
 * key alone: a lookup's keys are columns that groups are formed by (lower/recursive.ts).
 */
const passesKeys = (rel: Rel) =>
  rel.op === "project" || rel.op === "filter" || rel.op === "aggregate" || rel.op === "distinct"
    ? rel
    : null;

/** The table scan a join's lookup replaces. */
export function lookupScan(right: Rel): TableScanRel | null {
  let node = right;
  for (let over = passesKeys(node); over !== null; over = passesKeys(node)) node = over.input;
  return node.op === "scan" && !node.emitLocator ? node : null;
}

/** `rel.right` for one tuple of its join keys, held in the parameters `slots`. */
export function lookupSide(
  rel: JoinRel,
  slots: readonly number[],
  nextId: () => number,
): { readonly side: Rel; readonly found: KeyLookupRel } {
  const { lookup } = rel,
    scan = lookupScan(rel.right);
  if (lookup === undefined || scan === null) throw new TypeError("Join without an index");
  const found: KeyLookupRel = {
    op: "keyLookup",
    id: nextId(),
    tableId: scan.tableId,
    indexId: lookup.indexId,
    keys: [
      lookup.keys.map((key, k): ScalarExpr => {
        const slot = slots[k],
          type = rel.leftKeys[key]?.type;
        if (slot === undefined || type === undefined) throw new RangeError("Join key out of range");
        return { op: "param", slot, type };
      }),
    ],
    columns: scan.columns,
    output: scan.output,
  };
  // One key of many rows spends the budget at once: read no more of them than show it.
  const limited: Rel = {
    op: "limit",
    id: nextId(),
    input: found,
    limit: { kind: "const", value: BATCH_ROWS },
    offset: null,
    output: scan.output,
  };
  const visit = (node: Rel): Rel => {
    const over = passesKeys(node);
    if (over !== null) return { ...over, id: nextId(), input: visit(over.input) };
    return scan.filter === null
      ? limited
      : {
          op: "filter",
          id: nextId(),
          input: limited,
          predicate: scan.filter,
          output: scan.output,
        };
  };
  return { side: visit(rel.right), found };
}

export const lookupMinimumBytes = (keys: number): number =>
  2 * KEY_BYTES + 8192 + keys * SORT_ROW_VIEW_BYTES;

interface JoinLookupContext {
  readonly join: HashJoin;
  /** Computes the join keys of the side's rows, and builds. */
  readonly build: Operator;
  /** Probe columns of the index's key, in its order. */
  readonly keys: readonly number[];
  readonly admit: () => MaybePromise<Grant>;
  readonly limits: (
    grant: Grant,
  ) => MaybePromise<{ readonly maxProbes: number; readonly maxFetchRows: number }>;
  /** Reads the side's rows of one key tuple into `sink`; answers how many the index had. */
  readonly find: (key: readonly FlatVector[], sink: Operator) => MaybePromise<number>;
  /** Reads the whole side into the build, and ends it. */
  readonly whole: () => MaybePromise<void>;
}

function columnOf(batch: Batch, column: number): Vector {
  const vector = batch.columns[column];
  if (vector === undefined) throw new RangeError("Join key out of range");
  return vector;
}

/** Stands before a join's probe side: gives each batch its build rows, until the build is whole. */
export class JoinLookup {
  #whole = false;
  #probes = 0;
  #rows = 0;
  #grant: Grant | null = null;
  #maxProbes = 0;
  #maxFetchRows = 0;

  constructor(readonly context: JoinLookupContext) {}

  async open(): Promise<void> {
    const grant = (this.#grant = await this.context.admit());
    const { maxProbes, maxFetchRows } = await this.context.limits(grant);
    this.#maxProbes = maxProbes;
    this.#maxFetchRows = maxFetchRows;
  }

  close(): void {
    this.#grant?.close();
    this.#grant = null;
  }

  /** `probe`, with the build side of every batch in place. */
  before(probe: Operator): Operator {
    let pending: Promise<void> | null = null;
    return {
      push: (batch: Batch, transfer?: Transfer) => {
        if (this.#whole) return probe.push(batch, transfer);
        pending = this.#round(batch, probe).finally(() => transfer?.release());
        return "blocked";
      },
      ready: () => {
        const round = pending;
        pending = null;
        return round ?? probe.ready();
      },
      finish: async () => {
        if (!this.#whole) await this.context.build.finish();
        await probe.finish();
      },
      abort: (reason) => {
        probe.abort(reason);
      },
    };
  }

  async #round(batch: Batch, probe: Operator): Promise<void> {
    const { join } = this.context;
    const found = await this.#build(batch);
    if (found) await join.build.finish();
    else {
      await join.rebuild();
      await this.context.whole();
      this.#whole = true;
    }
    if (probe.push(batch) === "blocked") await probe.ready();
    if (found) await join.rebuild();
  }

  /** Builds the rows of the batch's keys; false once the budget is spent. */
  async #build(batch: Batch): Promise<boolean> {
    const { build, find } = this.context;
    const rows = this.#distinct(batch, this.#maxProbes - this.#probes);
    if (rows === null) return false;
    const sink: Operator = {
      push: (found, transfer) => build.push(found, transfer),
      ready: () => build.ready(),
      finish: () => undefined,
      abort: (reason) => {
        build.abort(reason);
      },
    };
    for (const row of rows) {
      this.#probes++;
      this.#rows += await find(
        this.context.keys.map((column) => sortRowView(columnOf(batch, column), row)),
        sink,
      );
      if (this.#rows > this.#maxFetchRows) return false;
    }
    return true;
  }

  /** The first row of each distinct key without a NULL, or null when there are more than `most`. */
  #distinct(batch: Batch, most: number): number[] | null {
    const { keys } = this.context,
      grant = this.#grant;
    if (grant === null) throw new TypeError("Join lookup is not open");
    const columns = keys.map((column) => columnOf(batch, column));
    const count = batch.selection?.count ?? batch.length,
      active = batch.selection?.rows ?? null;
    const encoded = new KeyBatch(grant, Infinity);
    const seen = new Set<string>(),
      rows: number[] = [];
    let bytes = 0;
    try {
      const one = { rows: new Uint16Array(1), count: 1 };
      for (let k = 0; k < count; k++) {
        const row = active === null ? k : (active[k] ?? 0);
        if (columns.some((column) => !isValidSlot(column, row))) continue;
        one.rows[0] = row;
        const done = encodeKeyBatch(
          "equality",
          columns.map((vector) => ({ vector, direction: "asc" as const, nulls: "last" as const })),
          { length: batch.length, selection: one },
          encoded,
        ).done;
        const key = encoded.key(0);
        bytes += key.length;
        // An index key's workspace is small, and the whole side costs less than many long keys.
        if (!done || key.length > MAX_KEY_BYTES || bytes > KEY_BYTES) return null;
        let text = "";
        for (const byte of key) text += String.fromCharCode(byte);
        if (seen.has(text)) {
          bytes -= key.length;
          continue;
        }
        if (rows.length === most) return null;
        seen.add(text);
        rows.push(row);
      }
      return rows;
    } finally {
      encoded.close();
    }
  }
}

// --- Direct batched probe-first index lookup for non-recursive joins -------------------------

const DIRECT_MIN_TABLE_ROWS = 128;
const DIRECT_MAX_PROBES = 256;
const DIRECT_MAX_VARLEN_BYTES = 256 * 1024;

const DIRECT_FETCH_KINDS = new Set([
  "bool",
  "int32",
  "date",
  "int64",
  "time",
  "timestamp",
  "float32",
  "float64",
  "text",
  "bytes",
  "enum",
  "uuid",
]);

function indexBaseType(type: PhysicalType): PhysicalType {
  if (type.kind === "decimal") return { kind: "decimal", precision: null, scale: null };
  if (type.kind === "text") return { kind: "text" };
  return type;
}

function sameDirectIndexKeyType(a: PhysicalType, b: PhysicalType): boolean {
  if (a.kind === "json" || a.kind === "array" || a.kind === "locator") return false;
  return samePhysicalType(indexBaseType(a), indexBaseType(b));
}

function isDirectVarlen(type: PhysicalType): boolean {
  return type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
}

function isDirectInt64(type: PhysicalType): boolean {
  return type.kind === "int64" || type.kind === "time" || type.kind === "timestamp";
}

export interface DirectJoinIndexSpec {
  readonly tableId: number;
  readonly indexId: number;
  readonly unique: boolean;
  readonly probeKeyIndexes: readonly number[];
  readonly columns: readonly number[];
  readonly outputTypes: readonly PhysicalType[];
}

/** Static eligibility for runtime probe-first batched index lookup on a non-recursive join. */
export function canDirectJoinLookup(
  rel: JoinRel,
  isRecursive: boolean,
  volatile: boolean,
  jsonDescendants: ReadonlySet<number>,
  hybridDescendants: ReadonlySet<number>,
): boolean {
  if (isRecursive || volatile) return false;
  if (rel.algorithm !== "hash") return false;
  if (rel.kind !== "inner" && rel.kind !== "left") return false;
  if (rel.leftKeys.length === 0 || rel.keySlots !== undefined) return false;
  if (jsonDescendants.has(rel.id) || hybridDescendants.has(rel.id)) return false;
  if (rel.right.op !== "scan" || rel.right.emitLocator || rel.right.filter !== null) return false;
  if (!rel.rightKeys.every((expr) => expr.op === "column")) return false;
  return rel.right.output.every((col) => DIRECT_FETCH_KINDS.has(col.type.kind));
}

/** Eligibility for direct unique-index probe-and-emit bypassing HashJoin construction. */
export function canDirectUniqueJoin(
  rel: JoinRel,
  spec: DirectJoinIndexSpec,
  leftIdentity: boolean,
  rightIdentity: boolean,
): boolean {
  if (!spec.unique) return false;
  if (rel.kind !== "left" && rel.kind !== "inner") return false;
  if (rel.residual !== null || (rel.filter ?? null) !== null) return false;
  if (!leftIdentity || !rightIdentity) return false;
  if (spec.probeKeyIndexes.length !== rel.leftKeys.length) return false;
  return rel.nullSafe.every((ns) => !ns);
}

/** Finds a full-key index on `rel.right` (a plain scan) covered by non-nullSafe join keys. */
export function findDirectJoinIndex(
  rel: JoinRel,
  probeKeyIndexes: readonly number[],
  catalog: QueryRuntime["view"]["catalog"],
): DirectJoinIndexSpec | null {
  if (rel.right.op !== "scan" || rel.right.emitLocator || rel.right.filter !== null) return null;
  const scan = rel.right;
  const table = catalog.table(scan.tableId);
  if (table === undefined || table.indexes.length === 0) return null;

  const keysByColId = new Map<number, number>();
  for (let k = 0; k < rel.rightKeys.length; k++) {
    const rk = rel.rightKeys[k];
    const lk = rel.leftKeys[k];
    if (rk?.op !== "column" || lk === undefined || rel.nullSafe[k] === true) continue;
    const colId = scan.columns[rk.index];
    const stored =
      colId === undefined ? undefined : table.columns.find((col) => col.id === colId)?.type;
    if (colId === undefined || stored === undefined) continue;
    if (
      (lk.type.kind === "text" && lk.type.fixed === true) ||
      (stored.kind === "text" && stored.fixed === true)
    )
      continue;
    if (sameDirectIndexKeyType(lk.type, stored) && !keysByColId.has(colId)) {
      keysByColId.set(colId, k);
    }
  }
  if (keysByColId.size === 0) return null;

  let best: { readonly indexId: number; readonly unique: boolean; readonly keys: number[] } | null =
    null;
  for (const index of table.indexes) {
    if (index.invalid === true || index.columnIds.length === 0) continue;
    const covered: number[] = [];
    for (const colId of index.columnIds) {
      const k = keysByColId.get(colId);
      if (k === undefined) break;
      covered.push(k);
    }
    if (covered.length !== index.columnIds.length) continue;
    const mapped = covered.map((k) => {
      const idx = probeKeyIndexes[k];
      if (idx === undefined) throw new RangeError("Probe key index out of range");
      return idx;
    });
    if (index.unique) {
      return {
        tableId: scan.tableId,
        indexId: index.id,
        unique: true,
        probeKeyIndexes: mapped,
        columns: scan.columns,
        outputTypes: scan.output.map((col) => col.type),
      };
    }
    if (best === null || mapped.length > best.keys.length) {
      best = { indexId: index.id, unique: false, keys: mapped };
    }
  }
  if (best === null) return null;
  return {
    tableId: scan.tableId,
    indexId: best.indexId,
    unique: best.unique,
    probeKeyIndexes: best.keys,
    columns: scan.columns,
    outputTypes: scan.output.map((col) => col.type),
  };
}

function tableSegmentAt(table: TableSnapshot, index: number): Segment | undefined {
  return table.segmentAt ? table.segmentAt(index) : table.segments[index];
}

function allocDirectFlat(
  type: PhysicalType,
  count: number,
  safeInt64: boolean,
  varlenBytes: number,
): FlatVector {
  return {
    form: "flat",
    type,
    length: count,
    validity: new Uint32Array((count + 31) >>> 5),
    data: allocateData(type, count, varlenBytes, safeInt64 ? "safe" : "int64"),
  };
}

function clearDirectValidityIfAllValid(vec: FlatVector, count: number): void {
  const v = vec.validity;
  if (v === null) return;
  for (let i = 0; i < count; i++) {
    if (!isValid(v, i)) return;
  }
  vec.validity = null;
}

function resolveDirectSlot(
  src: Vector,
  srcRow: number,
): { readonly flat: FlatVector; readonly slot: number } | null {
  if (src.form === "flat") {
    return src.validity === null || isValid(src.validity, srcRow)
      ? { flat: src, slot: srcRow }
      : null;
  }
  if (src.form === "constant") {
    return src.value.validity === null || isValid(src.value.validity, 0)
      ? { flat: src.value, slot: 0 }
      : null;
  }
  if (src.validity !== null && !isValid(src.validity, srcRow)) return null;
  const flat = src.dictionary;
  const slot = src.codes[srcRow] ?? 0;
  return flat.validity !== null && !isValid(flat.validity, slot) ? null : { flat, slot };
}

function freeRoom(grant: Grant): number {
  return Math.max(0, grant.held - grant.allocated - grant.loaned);
}

function copyDirectSlot(
  src: Vector,
  srcRow: number,
  dst: FlatVector,
  dstRow: number,
  varlenOut: { bytes: Uint8Array; used: number } | undefined,
  grant: Grant,
  charged: { bytes: number },
): boolean {
  const resolved = resolveDirectSlot(src, srcRow);
  const valid = resolved !== null;
  if (dst.validity !== null) setValid(dst.validity, dstRow, valid);
  const dd = dst.data;
  if (!valid) {
    if (dd.layout === "varlen" && varlenOut !== undefined) {
      dd.offsets[dstRow] = varlenOut.used;
      dd.offsets[dstRow + 1] = varlenOut.used;
    }
    return true;
  }
  const { flat, slot } = resolved;
  const sd = flat.data;
  if (sd.layout !== dd.layout) return false;
  switch (dd.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      dd.values[dstRow] = (sd as typeof dd).values[slot] ?? 0;
      return true;
    case "int64": {
      const s = (sd as typeof dd).values;
      if (dd.values.repr === "safe") {
        if (s.repr !== "safe") return false;
        dd.values.values[dstRow] = s.values[slot] ?? 0;
      } else {
        dd.values.values[dstRow] =
          s.repr === "safe" ? BigInt(s.values[slot] ?? 0) : (s.values[slot] ?? 0n);
      }
      return true;
    }
    case "fixed16":
      dd.bytes.set((sd as typeof dd).bytes.subarray(slot * 16, slot * 16 + 16), dstRow * 16);
      return true;
    case "varlen": {
      if (varlenOut === undefined) return false;
      const sv = sd as typeof dd;
      const start = sv.offsets[slot] ?? 0;
      const end = sv.offsets[slot + 1] ?? 0;
      const len = end - start;
      if (varlenOut.used + len > DIRECT_MAX_VARLEN_BYTES) return false;
      if (varlenOut.used + len > varlenOut.bytes.byteLength) {
        const nextCap = Math.min(
          DIRECT_MAX_VARLEN_BYTES,
          Math.max(varlenOut.used + len, varlenOut.bytes.byteLength * 2, 64),
        );
        const extra = nextCap - varlenOut.bytes.byteLength;
        if (extra > freeRoom(grant) || !grant.allocate(extra)) return false;
        charged.bytes += extra;
        const grown = new Uint8Array(nextCap);
        grown.set(varlenOut.bytes.subarray(0, varlenOut.used));
        varlenOut.bytes = grown;
        (dd as { bytes: Uint8Array }).bytes = grown;
      }
      varlenOut.bytes.set(sv.bytes.subarray(start, end), varlenOut.used);
      dd.offsets[dstRow] = varlenOut.used;
      varlenOut.used += len;
      dd.offsets[dstRow + 1] = varlenOut.used;
      return true;
    }
    default:
      return false;
  }
}

function fixedAllocBytes(type: PhysicalType, count: number, varlenBytes: number): number {
  const validity = ((count + 31) >>> 5) * 4;
  switch (type.kind) {
    case "bool":
      return validity + count;
    case "int32":
    case "date":
    case "float32":
      return validity + count * 4;
    case "int64":
    case "time":
    case "timestamp":
    case "float64":
      return validity + count * 8;
    case "uuid":
      return validity + count * 16;
    case "text":
    case "bytes":
    case "enum":
      return validity + (count + 1) * 4 + varlenBytes;
    default:
      return validity + count * 16;
  }
}

function sortAndDedupLocators(buf: Float64Array, count: number): number {
  if (count <= 1) return count;
  const sub = buf.subarray(0, count);
  sub.sort();
  let write = 1;
  let prev = sub[0] ?? 0;
  for (let i = 1; i < count; i++) {
    const cur = sub[i] ?? 0;
    if (cur !== prev) {
      sub[write++] = cur;
      prev = cur;
    }
  }
  return write;
}

async function fetchDirectRows(
  runtime: QueryRuntime,
  table: TableSnapshot,
  spec: DirectJoinIndexSpec,
  grant: Grant,
  locators: Float64Array,
  count: number,
  charged: { bytes: number },
): Promise<FlatVector[] | null> {
  const signal = runtime.signal;
  const colCount = spec.columns.length;
  const outCols = new Array<FlatVector>(colCount);
  const varlenStates = new Array<{ bytes: Uint8Array; used: number } | undefined>(colCount);

  // Group sorted locators by segment index.
  const runs: Array<{ readonly segIdx: number; readonly start: number; readonly end: number }> = [];
  for (let i = 0; i < count;) {
    const segIdx = locatorSegment(locators[i] ?? 0);
    let j = i + 1;
    while (j < count && locatorSegment(locators[j] ?? 0) === segIdx) j++;
    runs.push({ segIdx, start: i, end: j });
    i = j;
  }

  for (let c = 0; c < colCount; c++) {
    const type = spec.outputTypes[c];
    if (type === undefined) return null;
    const isVarlen = isDirectVarlen(type);
    const initVarlen = isVarlen ? Math.min(DIRECT_MAX_VARLEN_BYTES, Math.max(64, count * 16)) : 0;
    const bytes = fixedAllocBytes(type, count, initVarlen);
    if (bytes > freeRoom(grant) || !grant.allocate(bytes)) return null;
    charged.bytes += bytes;
    const vec = allocDirectFlat(type, count, isDirectInt64(type), initVarlen);
    outCols[c] = vec;
    if (isVarlen && vec.data.layout === "varlen") {
      varlenStates[c] = { bytes: vec.data.bytes, used: 0 };
    }
  }

  const openReaders: ChunkPages[] = [];
  const openedRoots: Array<Held<GroupRoot>> = [];
  const borrowedSegs: MemorySegment[] = [];
  let dirs: ReturnType<typeof directoryCacheFor> | null = null;
  let meta: MetadataReader | null = null;

  try {
    for (const run of runs) {
      signal.throwIfAborted();
      const seg = tableSegmentAt(table, run.segIdx);
      if (seg === undefined) return null;
      const runCount = run.end - run.start;

      if (seg.kind === "memory") {
        if (seg.portableChunk === undefined) return null;
        const memSeg = seg as MemorySegment & {
          readonly borrowing?: boolean;
          endBorrow?: () => void;
        };
        const alreadyBorrowing = memSeg.borrowing === true;
        let borrowed = false;
        for (let c = 0; c < colCount; c++) {
          const colId = spec.columns[c];
          const dst = outCols[c];
          if (colId === undefined || dst === undefined) return null;
          const vState = varlenStates[c];
          let i = run.start;
          while (i < run.end) {
            const pos0 = locatorPosition(locators[i] ?? 0);
            if (pos0 >= seg.rowCount) return null;
            const chunkIdx = Math.floor(pos0 / MEMORY_CHUNK_ROWS);
            let j = i + 1;
            while (j < run.end) {
              const posJ = locatorPosition(locators[j] ?? 0);
              if (posJ >= seg.rowCount || Math.floor(posJ / MEMORY_CHUNK_ROWS) !== chunkIdx) break;
              j++;
            }
            const pChunkMaybe = seg.portableChunk(colId, chunkIdx);
            if (isPromise(pChunkMaybe)) {
              pChunkMaybe.catch(() => undefined);
              return null;
            }
            if (pChunkMaybe.kind !== "resident") return null;
            if (!borrowed && !alreadyBorrowing) {
              borrowed = true;
              borrowedSegs.push(seg);
            }
            for (let k = i; k < j; k++) {
              const srcRow = locatorPosition(locators[k] ?? 0) - pChunkMaybe.firstRow;
              if (!copyDirectSlot(pChunkMaybe.vector, srcRow, dst, k, vState, grant, charged))
                return null;
            }
            i = j;
          }
        }
        continue;
      }

      // Stored group segment.
      const positions = new Uint32Array(runCount);
      for (let k = 0; k < runCount; k++) {
        const pos = locatorPosition(locators[run.start + k] ?? 0);
        if (pos >= seg.rowCount) return null;
        positions[k] = pos;
      }
      dirs ??= directoryCacheFor(runtime.view.pages);
      meta ??= new MetadataReader(runtime.view.pages, metadataCachesFor(runtime.view.pages));
      const rootMaybe = meta.groupRoot(seg.group.root, grant);
      const held = isPromise(rootMaybe) ? await rootMaybe : rootMaybe;
      openedRoots.push(held);
      signal.throwIfAborted();
      const groupCols = held.value.columns;

      for (let c = 0; c < colCount; c++) {
        const colId = spec.columns[c];
        const type = spec.outputTypes[c];
        const dst = outCols[c];
        if (colId === undefined || type === undefined || dst === undefined) return null;
        const chunk = groupCols.find((candidate) => candidate.columnId === colId);
        if (chunk === undefined) return null;
        const readerMaybe = runtime.request.reads.open(runtime.view.pages, chunk, {
          budget: grant,
          ...(dirs === undefined ? {} : { directories: dirs }),
        });
        const reader = isPromise(readerMaybe) ? await readerMaybe : readerMaybe;
        openReaders.push(reader);
        signal.throwIfAborted();
        const pages = reader.pagesForRows(positions);
        if (!pages.every((page) => reader.isLoaded(page))) {
          const loaded = reader.load(pages);
          if (isPromise(loaded)) await loaded;
          signal.throwIfAborted();
        }
        if (reader.dictionary === null) {
          const dict = reader.loadDictionary();
          if (isPromise(dict)) await dict;
          signal.throwIfAborted();
        }
        if (reader.hasLarge === true && reader.largeValueBytesOf(positions) > 0) return null;
        const isVarlen = isDirectVarlen(type);
        const gatherBytes = isVarlen ? reader.gatherBytes(positions) : 0;
        if (gatherBytes > DIRECT_MAX_VARLEN_BYTES) return null;
        const firstPage = pages[0] ?? 0;
        const lastPage = pages[pages.length - 1] ?? 0;
        const safeInt64 = isDirectInt64(type) && reader.isSafe(firstPage, lastPage + 1);
        const tmpBytes = fixedAllocBytes(type, runCount, gatherBytes);
        if (tmpBytes > freeRoom(grant) || !grant.allocate(tmpBytes)) return null;
        charged.bytes += tmpBytes;
        const tmp = allocDirectFlat(type, runCount, safeInt64, gatherBytes);
        reader.gather(positions, tmp);
        reader.close();
        const idx = openReaders.indexOf(reader);
        if (idx >= 0) openReaders.splice(idx, 1);

        const vState = varlenStates[c];
        for (let k = 0; k < runCount; k++) {
          if (!copyDirectSlot(tmp, k, dst, run.start + k, vState, grant, charged)) return null;
        }
        grant.free(tmpBytes);
        charged.bytes -= tmpBytes;
      }
      held.release();
      const rIdx = openedRoots.indexOf(held);
      if (rIdx >= 0) openedRoots.splice(rIdx, 1);
    }

    for (let c = 0; c < colCount; c++) {
      const vec = outCols[c];
      if (vec !== undefined) clearDirectValidityIfAllValid(vec, count);
    }
    return outCols;
  } catch (error) {
    if (readRefused(error)) return null;
    throw error;
  } finally {
    for (let i = openReaders.length - 1; i >= 0; i--) openReaders[i]?.close();
    for (let i = openedRoots.length - 1; i >= 0; i--) openedRoots[i]?.release();
    for (let i = borrowedSegs.length - 1; i >= 0; i--) {
      const seg = borrowedSegs[i] as (MemorySegment & { endBorrow?: () => void }) | undefined;
      seg?.endBorrow?.();
    }
  }
}

export interface DirectJoinLookupContext {
  readonly runtime: QueryRuntime;
  readonly join: HashJoin;
  readonly build: Operator;
  readonly grant: Grant;
  readonly spec: DirectJoinIndexSpec;
  readonly scan: TableScanRel;
  readonly whole: () => MaybePromise<void>;
}

/**
 * Adaptive probe-first batched index lookup for non-recursive inner/left joins.
 * When the probe side produces few distinct keys relative to the right table's row count, probes
 * the right index in one batch and gathers only matching rows into `HashJoin` using headroom
 * already admitted on the join's grant; gives up to a full right-side scan once the probe or
 * fetched-row budget is exceeded, or if headroom or storage format requires the full scan.
 */
export class DirectJoinLookup {
  #whole = false;
  #builtForBatch = false;
  #probes = 0;
  #rows = 0;
  #maxProbes = 0;
  #maxFetchRows = 0;
  #table: TableSnapshot | null = null;
  #index: IndexReader | null = null;

  constructor(readonly context: DirectJoinLookupContext) {}

  async open(): Promise<void> {
    const { runtime, grant, spec, whole } = this.context;
    let table: TableSnapshot;
    try {
      table = await runtime.table(spec.tableId, grant);
    } catch (error) {
      if (readRefused(error)) {
        await whole();
        this.#whole = true;
        return;
      }
      throw error;
    }
    const liveRows = table.liveRowCount;
    if (liveRows < DIRECT_MIN_TABLE_ROWS) {
      await whole();
      this.#whole = true;
      return;
    }
    this.#table = table;
    this.#index = runtime.view.index(spec.tableId, spec.indexId);
    this.#maxProbes = Math.min(DIRECT_MAX_PROBES, Math.max(48, Math.floor(liveRows / 4)));
    this.#maxFetchRows = Math.min(BATCH_ROWS - 1, Math.max(64, Math.floor(liveRows / 3)));
  }

  close(): void {
    this.#table = null;
    this.#index = null;
  }

  before(probe: Operator): Operator {
    let pending: Promise<void> | null = null;
    return {
      push: (batch: Batch, transfer?: Transfer) => {
        if (this.#whole) return probe.push(batch, transfer);
        pending = this.#round(batch, probe).finally(() => transfer?.release());
        return "blocked";
      },
      ready: () => {
        const round = pending;
        pending = null;
        return round ?? probe.ready();
      },
      finish: async () => {
        if (!this.#whole && !this.#builtForBatch) {
          await this.context.build.finish();
        }
        await probe.finish();
      },
      abort: (reason) => {
        probe.abort(reason);
      },
    };
  }

  async #round(batch: Batch, probe: Operator): Promise<void> {
    const { join, build, whole, runtime } = this.context;
    runtime.signal.throwIfAborted();
    if (this.#builtForBatch) {
      await join.rebuild();
      this.#builtForBatch = false;
    }
    const built = await this.#buildBatch(batch);
    if (built) {
      await build.finish();
      this.#builtForBatch = true;
    } else {
      await whole();
      this.#whole = true;
    }
    if (probe.push(batch) === "blocked") await probe.ready();
  }

  #extractDistinctKeys(batch: Batch, most: number): Uint8Array[] | null {
    const { spec, grant } = this.context;
    const count = batch.selection?.count ?? batch.length;
    const active = batch.selection?.rows ?? null;
    if (count === 0) return [];
    const columns = spec.probeKeyIndexes.map((col) => columnOf(batch, col));
    const room = freeRoom(grant);
    if (room < 1024) return null;
    let encoded: KeyBatch;
    try {
      encoded = new KeyBatch(grant, Math.min(KEY_BYTES, room), 256);
    } catch (error) {
      if (error instanceof RangeError) return null;
      throw error;
    }
    const seen = new Set<string>();
    const keys: Uint8Array[] = [];
    let totalBytes = 0;
    try {
      const keyCols: KeyColumn[] = columns.map((vector) => ({
        vector,
        direction: "asc" as const,
        nulls: "last" as const,
      }));
      const one = { rows: new Uint16Array(1), count: 1 };
      for (let k = 0; k < count; k++) {
        const row = active === null ? k : (active[k] ?? 0);
        let hasNull = false;
        for (const col of columns) {
          if (!isValidSlot(col, row)) {
            hasNull = true;
            break;
          }
        }
        if (hasNull) continue;
        one.rows[0] = row;
        const res = encodeKeyBatch(
          "equality",
          keyCols,
          { length: batch.length, selection: one },
          encoded,
        );
        if (!res.done) return null;
        const key = encoded.key(0);
        if (key.length > MAX_KEY_BYTES) return null;
        let text = "";
        for (const byte of key) text += String.fromCharCode(byte);
        if (seen.has(text)) continue;
        totalBytes += key.length;
        if (totalBytes > KEY_BYTES || keys.length === most) return null;
        seen.add(text);
        keys.push(Uint8Array.from(key));
      }
      return keys;
    } finally {
      encoded.close();
    }
  }

  async #probeKeys(
    keys: readonly Uint8Array[],
    maxLocators: number,
  ): Promise<{ readonly locators: Float64Array; readonly count: number } | null> {
    const index = this.#index;
    const { grant, runtime } = this.context;
    const signal = runtime.signal;
    if (index?.planProbe === undefined) return null;
    const buf = new Float64Array(maxLocators + 1);
    let filled = 0;
    for (const key of keys) {
      signal.throwIfAborted();
      let cursor: IndexCursor | null = null;
      try {
        const plan = index.planProbe(key);
        if (freeRoom(grant) < plan.minimumBytes) return null;
        cursor = plan.open({ budget: grant, signal });
        for (;;) {
          const sub = buf.subarray(filled, maxLocators + 1);
          const gotMaybe = cursor.next(sub);
          const got = isPromise(gotMaybe) ? await gotMaybe : gotMaybe;
          signal.throwIfAborted();
          if (got === 0) break;
          filled += got;
          if (filled > maxLocators) return null;
        }
      } catch (error) {
        if (readRefused(error)) return null;
        throw error;
      } finally {
        cursor?.close();
      }
    }
    const count = sortAndDedupLocators(buf, filled);
    return { locators: buf, count };
  }

  async #fetchMatchedBatch(
    locators: Float64Array,
    count: number,
    charged: { bytes: number },
  ): Promise<Batch | null> {
    const table = this.#table;
    if (table === null) return null;
    const cols = await fetchDirectRows(
      this.context.runtime,
      table,
      this.context.spec,
      this.context.grant,
      locators,
      count,
      charged,
    );
    return cols === null ? null : { length: count, selection: null, columns: cols };
  }

  async #buildBatch(batch: Batch): Promise<boolean> {
    const { build, grant, runtime, scan } = this.context;
    const remProbes = this.#maxProbes - this.#probes;
    if (remProbes <= 0) return false;
    const keys = this.#extractDistinctKeys(batch, remProbes);
    if (keys === null) return false;
    if (keys.length === 0) return true;
    this.#probes += keys.length;
    const remRows = this.#maxFetchRows - this.#rows;
    if (remRows < 0) return false;
    const probed = await this.#probeKeys(keys, remRows);
    if (probed === null) return false;
    if (probed.count === 0) return true;
    this.#rows += probed.count;
    const charged = { bytes: 0 };
    try {
      const fetched = await this.#fetchMatchedBatch(probed.locators, probed.count, charged);
      if (fetched === null) return false;
      runtime.profile(scan).rowsOut += fetched.length;
      if (build.push(fetched) === "blocked") await build.ready();
      return true;
    } finally {
      if (charged.bytes > 0) grant.free(charged.bytes);
    }
  }
}

// --- Direct unique-index probe-and-emit (bypasses HashJoin construction) --------------------

export interface DirectUniqueFallback {
  readonly join: HashJoin;
  readonly build: Operator;
  readonly probe: Operator;
  readonly whole: () => MaybePromise<void>;
}

export interface DirectUniqueJoinContext {
  readonly runtime: QueryRuntime;
  readonly grant: Grant;
  readonly fallbackMinimum: number;
  readonly kind: "left" | "inner";
  readonly spec: DirectJoinIndexSpec;
  readonly scan: TableScanRel;
  readonly downstream: Operator;
  readonly createFallback: () => DirectUniqueFallback;
}

type DirectEmitOutcome =
  | { readonly kind: "fallback" }
  | { readonly kind: "skip" }
  | { readonly kind: "emit"; readonly batch: Batch; readonly charged: number };

/**
 * Direct unique-index probe-and-emit for simple LEFT/INNER joins without residuals or filters.
 * Probes the right table's unique index for distinct probe keys and scatters matched right columns
 * directly onto the probe batch without constructing `HashJoin` or copying probe columns. Falls
 * back lazily to `HashJoin` on probe-budget exhaustion, duplicate locators, tight headroom, or
 * unsupported storage layouts.
 */
export class DirectUniqueJoin {
  #table: TableSnapshot | null = null;
  #index: IndexReader | null = null;
  #liveRows = 0;
  #probes = 0;
  #maxProbes = 0;
  #aborted = false;
  #fallbackJoin: HashJoin | null = null;
  #fallbackProbe: Operator | null = null;

  constructor(readonly context: DirectUniqueJoinContext) {}

  get fallbackJoin(): HashJoin | null {
    return this.#fallbackJoin;
  }

  get emptyRight(): boolean {
    if (this.#fallbackJoin !== null) {
      return this.#fallbackJoin.buildComplete && this.#fallbackJoin.profile.buildRows === 0;
    }
    return this.#liveRows === 0;
  }

  get closed(): MaybePromise<void> {
    return this.#fallbackJoin?.closed;
  }

  async open(): Promise<void> {
    const { runtime, grant, fallbackMinimum, spec } = this.context;
    // Keep the join's admitted minimum reserved until close or HashJoin fallback takes ownership.
    grant.onReclaimRequest(() => releaseIdle(grant, fallbackMinimum));
    let table: TableSnapshot;
    try {
      table = await runtime.table(spec.tableId, grant);
    } catch (error) {
      if (readRefused(error)) {
        await this.#enterFallback();
        return;
      }
      throw error;
    }
    this.#table = table;
    this.#liveRows = table.liveRowCount;
    if (this.#liveRows > 0) {
      this.#index = runtime.view.index(spec.tableId, spec.indexId);
      this.#maxProbes = Math.min(DIRECT_MAX_PROBES, Math.max(64, Math.floor(this.#liveRows / 4)));
    }
  }

  close(): void {
    this.#table = null;
    this.#index = null;
  }

  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#fallbackJoin?.abort(reason);
    if (this.#fallbackProbe !== null) this.#fallbackProbe.abort(reason);
    else this.context.downstream.abort(reason);
  }

  probe(): Operator {
    const { downstream } = this.context;
    let pending: Promise<void> | null = null;
    return {
      push: (batch: Batch, transfer?: Transfer) => {
        if (this.#fallbackProbe !== null) return this.#fallbackProbe.push(batch, transfer);
        const count = batch.selection?.count ?? batch.length;
        if (count === 0) {
          transfer?.release();
          return "ready";
        }
        if (this.#liveRows === 0) {
          if (this.context.kind === "inner") {
            transfer?.release();
            return "ready";
          }
          const outBatch: Batch = {
            length: batch.length,
            selection: batch.selection,
            columns: [...batch.columns, ...this.#nullCols(batch.length)],
          };
          const pushed = downstream.push(outBatch);
          if (pushed === "blocked") {
            pending = downstream.ready().finally(() => transfer?.release());
            return "blocked";
          }
          transfer?.release();
          return "ready";
        }
        pending = this.#round(batch).finally(() => transfer?.release());
        return "blocked";
      },
      ready: () => {
        const round = pending;
        pending = null;
        return round ?? (this.#fallbackProbe ?? downstream).ready();
      },
      finish: async () => {
        if (this.#fallbackProbe !== null) await this.#fallbackProbe.finish();
        else await downstream.finish();
      },
      abort: (reason) => {
        this.abort(reason);
      },
    };
  }

  #nullCols(length: number): Vector[] {
    return this.context.spec.outputTypes.map((type) => nullConstant(type, length));
  }

  async #round(batch: Batch): Promise<void> {
    const { downstream, grant, runtime } = this.context;
    runtime.signal.throwIfAborted();
    const outcome = await this.#tryDirectBatch(batch);
    if (outcome.kind === "skip") return;
    if (outcome.kind === "emit") {
      try {
        if (downstream.push(outcome.batch) === "blocked") await downstream.ready();
      } finally {
        if (outcome.charged > 0) grant.free(outcome.charged);
      }
      return;
    }
    await this.#enterFallback();
    const fallbackProbe = this.#fallbackProbe;
    if (fallbackProbe === null) throw new TypeError("Missing fallback join probe");
    if (fallbackProbe.push(batch) === "blocked") await fallbackProbe.ready();
  }

  async #enterFallback(): Promise<void> {
    if (this.#fallbackProbe !== null) return;
    const { runtime, createFallback } = this.context;
    runtime.signal.throwIfAborted();
    const fallback = createFallback();
    this.#fallbackJoin = fallback.join;
    this.#fallbackProbe = fallback.probe;
    if (this.#aborted) {
      fallback.join.abort(runtime.signal.reason);
      runtime.signal.throwIfAborted();
    }
    const built = fallback.whole();
    if (isPromise(built)) await built;
    runtime.signal.throwIfAborted();
    if (!fallback.join.buildComplete) {
      const done = fallback.build.finish();
      if (isPromise(done)) await done;
    }
  }

  #extractDistinct(
    batch: Batch,
    most: number,
  ): { readonly keys: Uint8Array[]; readonly rowToDistinct: Int32Array } | null {
    const { spec, grant } = this.context;
    const count = batch.selection?.count ?? batch.length;
    const active = batch.selection?.rows ?? null;
    const columns = spec.probeKeyIndexes.map((col) => columnOf(batch, col));

    // Zero-allocation fast numeric bailout for single-column non-null flat numeric keys:
    // detect `distinct > most` in ~2us before allocating rowToDistinct/nonNullRows/KeyBatch.
    if (columns.length === 1) {
      const col0 = columns[0];
      if (col0?.form === "flat" && col0.validity === null) {
        const d0 = col0.data;
        const numVals: Float64Array | Int32Array | null =
          d0.layout === "f64" || d0.layout === "i32"
            ? d0.values
            : d0.layout === "int64" && d0.values.repr === "safe"
              ? d0.values.values
              : null;
        if (numVals !== null) {
          if (count === 0) return { keys: [], rowToDistinct: new Int32Array(0) };
          const seenNum = new Map<number, number>();
          let uniqueCount = 0;
          if (count > most) {
            // Probe for early bailout first without allocating any typed arrays.
            if (active === null) {
              for (let i = 0; i < count; i++) {
                const raw = numVals[i] ?? 0;
                const keyVal = raw === 0 ? 0 : raw;
                if (!seenNum.has(keyVal)) {
                  if (uniqueCount === most) return null;
                  seenNum.set(keyVal, uniqueCount++);
                }
              }
            } else {
              for (let k = 0; k < count; k++) {
                const raw = numVals[active[k] ?? 0] ?? 0;
                const keyVal = raw === 0 ? 0 : raw;
                if (!seenNum.has(keyVal)) {
                  if (uniqueCount === most) return null;
                  seenNum.set(keyVal, uniqueCount++);
                }
              }
            }
          }
          // Distinct count fits within `most`: populate `rowToDistinct` and `uniqueRows`.
          const rowToDistinct = new Int32Array(count);
          const uniqueRows = new Uint16Array(Math.min(count, most));
          if (seenNum.size > 0) {
            let filled = 0;
            const picked = new Uint8Array(uniqueCount);
            for (let k = 0; k < count; k++) {
              const row = active === null ? k : (active[k] ?? 0);
              const raw = numVals[row] ?? 0;
              const idx = seenNum.get(raw === 0 ? 0 : raw) ?? 0;
              rowToDistinct[k] = idx;
              if (picked[idx] === 0) {
                picked[idx] = 1;
                uniqueRows[idx] = row;
                filled++;
              }
            }
            if (filled !== uniqueCount) return null;
          } else {
            for (let k = 0; k < count; k++) {
              const row = active === null ? k : (active[k] ?? 0);
              const raw = numVals[row] ?? 0;
              const keyVal = raw === 0 ? 0 : raw;
              let idx = seenNum.get(keyVal);
              if (idx === undefined) {
                if (uniqueCount === most) return null;
                idx = uniqueCount++;
                seenNum.set(keyVal, idx);
                uniqueRows[idx] = row;
              }
              rowToDistinct[k] = idx;
            }
          }
          const room = freeRoom(grant);
          if (room < 1024) return null;
          let encoded: KeyBatch;
          try {
            encoded = new KeyBatch(
              grant,
              Math.min(KEY_BYTES, room),
              Math.max(256, uniqueCount * 16),
            );
          } catch (error) {
            if (error instanceof RangeError) return null;
            throw error;
          }
          try {
            const keyCols: KeyColumn[] = [
              { vector: col0, direction: "asc" as const, nulls: "last" as const },
            ];
            const res = encodeKeyBatch(
              "equality",
              keyCols,
              { length: batch.length, selection: { rows: uniqueRows, count: uniqueCount } },
              encoded,
            );
            if (!res.done || res.encoded !== uniqueCount) return null;
            const keys = new Array<Uint8Array>(uniqueCount);
            let totalBytes = 0;
            for (let i = 0; i < uniqueCount; i++) {
              const key = encoded.key(i);
              if (key.length > MAX_KEY_BYTES) return null;
              totalBytes += key.length;
              if (totalBytes > KEY_BYTES) return null;
              keys[i] = Uint8Array.from(key);
            }
            return { keys, rowToDistinct };
          } finally {
            encoded.close();
          }
        }
      }
    }

    const rowToDistinct = new Int32Array(count).fill(-1);

    const nonNullRows = new Uint16Array(count);
    const nonNullPos = new Int32Array(count);
    let nnCount = 0;
    for (let k = 0; k < count; k++) {
      const row = active === null ? k : (active[k] ?? 0);
      let hasNull = false;
      for (const col of columns) {
        if (!isValidSlot(col, row)) {
          hasNull = true;
          break;
        }
      }
      if (!hasNull) {
        nonNullRows[nnCount] = row;
        nonNullPos[nnCount] = k;
        nnCount++;
      }
    }
    if (nnCount === 0) return { keys: [], rowToDistinct };

    // Fast numeric pre-dedup for single-column nullable flat numeric keys.
    if (columns.length === 1) {
      const col0 = columns[0];
      if (col0?.form === "flat") {
        const d0 = col0.data;
        const numVals: Float64Array | Int32Array | null =
          d0.layout === "f64" || d0.layout === "i32"
            ? d0.values
            : d0.layout === "int64" && d0.values.repr === "safe"
              ? d0.values.values
              : null;
        if (numVals !== null) {
          const seenNum = new Map<number, number>();
          const uniqueRows = new Uint16Array(Math.min(nnCount, most));
          let uniqueCount = 0;
          for (let i = 0; i < nnCount; i++) {
            const row = nonNullRows[i] ?? 0;
            const raw = numVals[row] ?? 0;
            // Normalize -0 to +0 to match SQL equality semantics; Map treats all NaNs as equal.
            const keyVal = raw === 0 ? 0 : raw;
            let idx = seenNum.get(keyVal);
            if (idx === undefined) {
              if (uniqueCount === most) return null;
              idx = uniqueCount++;
              seenNum.set(keyVal, idx);
              uniqueRows[idx] = row;
            }
            rowToDistinct[nonNullPos[i] ?? 0] = idx;
          }
          const room = freeRoom(grant);
          if (room < 1024) return null;
          let encoded: KeyBatch;
          try {
            encoded = new KeyBatch(
              grant,
              Math.min(KEY_BYTES, room),
              Math.max(256, uniqueCount * 16),
            );
          } catch (error) {
            if (error instanceof RangeError) return null;
            throw error;
          }
          try {
            const keyCols: KeyColumn[] = [
              { vector: col0, direction: "asc" as const, nulls: "last" as const },
            ];
            const res = encodeKeyBatch(
              "equality",
              keyCols,
              { length: batch.length, selection: { rows: uniqueRows, count: uniqueCount } },
              encoded,
            );
            if (!res.done || res.encoded !== uniqueCount) return null;
            const keys = new Array<Uint8Array>(uniqueCount);
            let totalBytes = 0;
            for (let i = 0; i < uniqueCount; i++) {
              const key = encoded.key(i);
              if (key.length > MAX_KEY_BYTES) return null;
              totalBytes += key.length;
              if (totalBytes > KEY_BYTES) return null;
              keys[i] = Uint8Array.from(key);
            }
            return { keys, rowToDistinct };
          } finally {
            encoded.close();
          }
        }
      }
    }

    const room = freeRoom(grant);
    if (room < 1024) return null;
    let encoded: KeyBatch;
    try {
      encoded = new KeyBatch(grant, Math.min(KEY_BYTES, room), Math.max(256, nnCount * 16));
    } catch (error) {
      if (error instanceof RangeError) return null;
      throw error;
    }
    try {
      const keyCols: KeyColumn[] = columns.map((vector) => ({
        vector,
        direction: "asc" as const,
        nulls: "last" as const,
      }));
      const res = encodeKeyBatch(
        "equality",
        keyCols,
        { length: batch.length, selection: { rows: nonNullRows, count: nnCount } },
        encoded,
      );
      if (!res.done || res.encoded !== nnCount) return null;

      const seen = new Map<string, number>();
      const keys: Uint8Array[] = [];
      let totalBytes = 0;
      for (let i = 0; i < nnCount; i++) {
        const key = encoded.key(i);
        if (key.length > MAX_KEY_BYTES) return null;
        let text = "";
        for (const byte of key) text += String.fromCharCode(byte);
        let idx = seen.get(text);
        if (idx === undefined) {
          totalBytes += key.length;
          if (totalBytes > KEY_BYTES || keys.length === most) return null;
          idx = keys.length;
          seen.set(text, idx);
          keys.push(Uint8Array.from(key));
        }
        rowToDistinct[nonNullPos[i] ?? 0] = idx;
      }
      return { keys, rowToDistinct };
    } finally {
      encoded.close();
    }
  }

  async #probeUniqueKeys(keys: readonly Uint8Array[]): Promise<Float64Array | null> {
    const index = this.#index;
    const { grant, runtime } = this.context;
    const signal = runtime.signal;
    if (index?.planProbe === undefined) return null;
    const distinctToLocator = new Float64Array(keys.length).fill(-1);
    const pair = new Float64Array(2);
    for (let d = 0; d < keys.length; d++) {
      signal.throwIfAborted();
      if ((d & 63) === 63 && taskClock.due()) {
        await yieldTask();
        signal.throwIfAborted();
      }
      const key = keys[d];
      if (key === undefined) return null;
      let cursor: IndexCursor | null = null;
      try {
        const plan = index.planProbe(key);
        if (freeRoom(grant) < plan.minimumBytes) return null;
        cursor = plan.open({ budget: grant, signal });
        let foundLoc = -1;
        for (;;) {
          const gotMaybe = cursor.next(pair);
          const got = isPromise(gotMaybe) ? await gotMaybe : gotMaybe;
          signal.throwIfAborted();
          if (got === 0) break;
          for (let i = 0; i < got; i++) {
            const loc = pair[i] ?? 0;
            if (foundLoc === -1) foundLoc = loc;
            else if (loc !== foundLoc) return null;
          }
        }
        distinctToLocator[d] = foundLoc;
      } catch (error) {
        if (readRefused(error)) return null;
        throw error;
      } finally {
        cursor?.close();
      }
    }
    return distinctToLocator;
  }

  #scatterRight(
    batch: Batch,
    fetchedCols: readonly FlatVector[],
    rowToDistinct: Int32Array,
    distinctToFetched: Int32Array,
    outCharged: { bytes: number },
  ): { readonly columns: FlatVector[]; readonly selection: Selection | null } | null {
    const { spec, grant, kind } = this.context;
    const count = batch.selection?.count ?? batch.length;
    const active = batch.selection?.rows ?? null;
    const length = batch.length;
    const colCount = spec.columns.length;

    let outSelection: Selection | null = batch.selection;
    if (kind === "inner") {
      const matchedRows = new Uint16Array(count);
      let matchedCount = 0;
      for (let k = 0; k < count; k++) {
        const d = rowToDistinct[k] ?? -1;
        if (d >= 0 && (distinctToFetched[d] ?? -1) >= 0) {
          matchedRows[matchedCount++] = active === null ? k : (active[k] ?? 0);
        }
      }
      if (matchedCount === 0) return null;
      outSelection =
        matchedCount === length && active === null
          ? null
          : { rows: matchedRows, count: matchedCount };
    }

    const outCols = new Array<FlatVector>(colCount);
    for (let c = 0; c < colCount; c++) {
      const type = spec.outputTypes[c];
      const src = fetchedCols[c];
      if (type === undefined || src === undefined) return null;
      const sd = src.data;
      let varlenTotal = 0;
      if (sd.layout === "varlen") {
        for (let k = 0; k < count; k++) {
          const d = rowToDistinct[k] ?? -1;
          const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
          if (f < 0) continue;
          if (src.validity !== null && !isValid(src.validity, f)) continue;
          varlenTotal += (sd.offsets[f + 1] ?? 0) - (sd.offsets[f] ?? 0);
        }
        if (varlenTotal > DIRECT_MAX_VARLEN_BYTES) return null;
      }
      const safeInt64 = sd.layout === "int64" ? sd.values.repr === "safe" : isDirectInt64(type);
      const bytes = fixedAllocBytes(type, length, varlenTotal);
      if (bytes > freeRoom(grant) || !grant.allocate(bytes)) return null;
      outCharged.bytes += bytes;
      const dst = allocDirectFlat(type, length, safeInt64, varlenTotal);
      outCols[c] = dst;

      const dd = dst.data;
      const dstVal = dst.validity;
      let allValid = active === null && kind === "left";
      if (dd.layout === "varlen" && sd.layout === "varlen") {
        let used = 0;
        let fillFrom = 0;
        for (let k = 0; k < count; k++) {
          const dstRow = active === null ? k : (active[k] ?? 0);
          while (fillFrom <= dstRow) dd.offsets[fillFrom++] = used;
          const d = rowToDistinct[k] ?? -1;
          const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
          if (f < 0 || (src.validity !== null && !isValid(src.validity, f))) {
            allValid = false;
            dd.offsets[dstRow + 1] = used;
            fillFrom = dstRow + 1;
            continue;
          }
          const start = sd.offsets[f] ?? 0;
          const end = sd.offsets[f + 1] ?? 0;
          const len = end - start;
          if (len > 0) dd.bytes.set(sd.bytes.subarray(start, end), used);
          used += len;
          dd.offsets[dstRow + 1] = used;
          fillFrom = dstRow + 1;
          if (dstVal !== null) setValid(dstVal, dstRow, true);
        }
        while (fillFrom <= length) dd.offsets[fillFrom++] = used;
      } else {
        const srcVal = src.validity;
        switch (dd.layout) {
          case "bool":
          case "i32":
          case "f32":
          case "f64": {
            const dstArr = dd.values;
            const srcArr = (sd as typeof dd).values;
            if (active === null && srcVal === null) {
              for (let k = 0; k < count; k++) {
                const d = rowToDistinct[k] ?? -1;
                const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
                if (f < 0) {
                  allValid = false;
                  continue;
                }
                if (dstVal !== null) dstVal[k >>> 5] = (dstVal[k >>> 5] ?? 0) | (1 << (k & 31));
                dstArr[k] = srcArr[f] ?? 0;
              }
            } else {
              for (let k = 0; k < count; k++) {
                const dstRow = active === null ? k : (active[k] ?? 0);
                const d = rowToDistinct[k] ?? -1;
                const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
                if (f < 0 || (srcVal !== null && !isValid(srcVal, f))) {
                  allValid = false;
                  continue;
                }
                if (dstVal !== null) setValid(dstVal, dstRow, true);
                dstArr[dstRow] = srcArr[f] ?? 0;
              }
            }
            break;
          }
          case "int64": {
            const sv = (sd as typeof dd).values;
            if (dd.values.repr === "safe") {
              if (sv.repr !== "safe") return null;
              const dstArr = dd.values.values;
              const srcArr = sv.values;
              for (let k = 0; k < count; k++) {
                const dstRow = active === null ? k : (active[k] ?? 0);
                const d = rowToDistinct[k] ?? -1;
                const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
                if (f < 0 || (srcVal !== null && !isValid(srcVal, f))) {
                  allValid = false;
                  continue;
                }
                if (dstVal !== null) setValid(dstVal, dstRow, true);
                dstArr[dstRow] = srcArr[f] ?? 0;
              }
            } else {
              const dstArr = dd.values.values;
              for (let k = 0; k < count; k++) {
                const dstRow = active === null ? k : (active[k] ?? 0);
                const d = rowToDistinct[k] ?? -1;
                const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
                if (f < 0 || (srcVal !== null && !isValid(srcVal, f))) {
                  allValid = false;
                  continue;
                }
                if (dstVal !== null) setValid(dstVal, dstRow, true);
                dstArr[dstRow] =
                  sv.repr === "safe" ? BigInt(sv.values[f] ?? 0) : (sv.values[f] ?? 0n);
              }
            }
            break;
          }
          case "fixed16": {
            const srcBytes = (sd as typeof dd).bytes;
            const dstBytes = dd.bytes;
            for (let k = 0; k < count; k++) {
              const dstRow = active === null ? k : (active[k] ?? 0);
              const d = rowToDistinct[k] ?? -1;
              const f = d >= 0 ? (distinctToFetched[d] ?? -1) : -1;
              if (f < 0 || (srcVal !== null && !isValid(srcVal, f))) {
                allValid = false;
                continue;
              }
              if (dstVal !== null) setValid(dstVal, dstRow, true);
              dstBytes.set(srcBytes.subarray(f * 16, f * 16 + 16), dstRow * 16);
            }
            break;
          }
          default:
            return null;
        }
      }
      if (allValid) dst.validity = null;
    }
    return { columns: outCols, selection: outSelection };
  }

  async #tryDirectBatch(batch: Batch): Promise<DirectEmitOutcome> {
    const table = this.#table;
    if (table === null) return { kind: "fallback" };
    const { grant, runtime, spec, scan, kind } = this.context;
    const remProbes = this.#maxProbes - this.#probes;
    if (remProbes <= 0) return { kind: "fallback" };
    const extracted = this.#extractDistinct(batch, remProbes);
    if (extracted === null) return { kind: "fallback" };
    const { keys, rowToDistinct } = extracted;
    if (keys.length === 0) {
      if (kind === "inner") return { kind: "skip" };
      return {
        kind: "emit",
        batch: {
          length: batch.length,
          selection: batch.selection,
          columns: [...batch.columns, ...this.#nullCols(batch.length)],
        },
        charged: 0,
      };
    }

    this.#probes += keys.length;
    const distinctToLocator = await this.#probeUniqueKeys(keys);
    if (distinctToLocator === null) return { kind: "fallback" };

    const matchedOrder: number[] = [];
    for (let d = 0; d < keys.length; d++) {
      if ((distinctToLocator[d] ?? -1) >= 0) matchedOrder.push(d);
    }
    const matchedDistinct = matchedOrder.length;
    if (matchedDistinct === 0) {
      if (kind === "inner") return { kind: "skip" };
      return {
        kind: "emit",
        batch: {
          length: batch.length,
          selection: batch.selection,
          columns: [...batch.columns, ...this.#nullCols(batch.length)],
        },
        charged: 0,
      };
    }

    matchedOrder.sort((a, b) => (distinctToLocator[a] ?? 0) - (distinctToLocator[b] ?? 0));
    const sortedLocators = new Float64Array(matchedDistinct);
    const distinctToFetched = new Int32Array(keys.length).fill(-1);
    for (let i = 0; i < matchedDistinct; i++) {
      const d = matchedOrder[i] ?? 0;
      sortedLocators[i] = distinctToLocator[d] ?? 0;
      distinctToFetched[d] = i;
    }

    const fetchCharged = { bytes: 0 };
    const outCharged = { bytes: 0 };
    let keepOut = false;
    try {
      const fetchedCols = await fetchDirectRows(
        runtime,
        table,
        spec,
        grant,
        sortedLocators,
        matchedDistinct,
        fetchCharged,
      );
      if (fetchedCols === null) return { kind: "fallback" };
      const scattered = this.#scatterRight(
        batch,
        fetchedCols,
        rowToDistinct,
        distinctToFetched,
        outCharged,
      );
      if (scattered === null) return { kind: "fallback" };
      runtime.profile(scan).rowsOut += matchedDistinct;
      keepOut = true;
      return {
        kind: "emit",
        batch: {
          length: batch.length,
          selection: scattered.selection,
          columns: [...batch.columns, ...scattered.columns],
        },
        charged: outCharged.bytes,
      };
    } finally {
      if (fetchCharged.bytes > 0) grant.free(fetchCharged.bytes);
      if (!keepOut && outCharged.bytes > 0) grant.free(outCharged.bytes);
    }
  }
}
