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
import type { ScalarExpr, Rel } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { isValid, setValid } from "../vector/validity.js";
import {
  allocateData,
  BATCH_ROWS,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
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
  if (rel.kind !== "inner" && rel.kind !== "left" && rel.kind !== "semi" && rel.kind !== "anti")
    return false;
  if (rel.leftKeys.length === 0 || rel.keySlots !== undefined) return false;
  if (jsonDescendants.has(rel.id) || hybridDescendants.has(rel.id)) return false;
  if (rel.right.op !== "scan" || rel.right.emitLocator || rel.right.filter !== null) return false;
  if (!rel.rightKeys.every((expr) => expr.op === "column")) return false;
  return rel.right.output.every((col) => DIRECT_FETCH_KINDS.has(col.type.kind));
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
 * Adaptive probe-first batched index lookup for non-recursive inner/left/semi/anti joins.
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
    const table = await runtime.table(spec.tableId, grant);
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
      const plan = index.planProbe(key);
      if (freeRoom(grant) < plan.minimumBytes) return null;
      const cursor: IndexCursor = plan.open({ budget: grant, signal });
      try {
        for (;;) {
          const sub = buf.subarray(filled, maxLocators + 1);
          const gotMaybe = cursor.next(sub);
          const got = isPromise(gotMaybe) ? await gotMaybe : gotMaybe;
          signal.throwIfAborted();
          if (got === 0) break;
          filled += got;
          if (filled > maxLocators) return null;
        }
      } finally {
        cursor.close();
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
    const { spec, grant, runtime } = this.context;
    const signal = runtime.signal;
    if (table === null) return null;
    const colCount = spec.columns.length;
    const outCols = new Array<FlatVector>(colCount);
    const varlenStates = new Array<{ bytes: Uint8Array; used: number } | undefined>(colCount);

    // Group sorted locators by segment index.
    const runs: Array<{ readonly segIdx: number; readonly start: number; readonly end: number }> =
      [];
    for (let i = 0; i < count;) {
      const segIdx = locatorSegment(locators[i] ?? 0);
      let j = i + 1;
      while (j < count && locatorSegment(locators[j] ?? 0) === segIdx) j++;
      runs.push({ segIdx, start: i, end: j });
      i = j;
    }

    // Allocate output vectors up front (int64 uses safe unless a source chunk requires bigint).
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
                if (posJ >= seg.rowCount || Math.floor(posJ / MEMORY_CHUNK_ROWS) !== chunkIdx)
                  break;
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
      return { length: count, selection: null, columns: outCols };
    } finally {
      for (let i = openReaders.length - 1; i >= 0; i--) openReaders[i]?.close();
      for (let i = openedRoots.length - 1; i >= 0; i--) openedRoots[i]?.release();
      for (let i = borrowedSegs.length - 1; i >= 0; i--) {
        const seg = borrowedSegs[i] as (MemorySegment & { endBorrow?: () => void }) | undefined;
        seg?.endBorrow?.();
      }
    }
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
